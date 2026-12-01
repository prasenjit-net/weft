//! Shutdown, retirement, liveness timers, and flow-control safety nets.

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use bytes::Bytes;
use common::*;
use http_body_util::{BodyExt, Full};
use weftmux_core::metrics::Observer;
use weftmux_core::{Config, Error, ErrorCode, MemoryBudget, Role, TimeoutKind, handshake};
use weftmux_proto::stream::RETIRE_AFTER;
use weftmux_proto::{Frame, Settings, StreamId};

fn quiet() -> weftmux_core::ConfigBuilder {
    Config::builder().ping_interval(Duration::from_secs(3600))
}

#[tokio::test]
async fn graceful_shutdown_finishes_in_flight_requests() {
    let p = pair(Config::default(), Config::default()).await;
    let mut incoming = p.server_incoming;
    tokio::spawn(async move {
        while let Some(Ok(inbound)) = incoming.next().await {
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(100)).await;
                let _ = inbound
                    .responder
                    .send_response(http::Response::new(Full::new(Bytes::from_static(b"done"))))
                    .await;
            });
        }
    });
    let in_flight: Vec<_> = (0..10)
        .map(|_| {
            let c = p.client.clone();
            tokio::spawn(async move { c.send_request(get("/slow")).await })
        })
        .collect();
    tokio::time::sleep(Duration::from_millis(20)).await;
    p.server.graceful_shutdown();
    tokio::time::timeout(Duration::from_secs(5), p.client.draining())
        .await
        .unwrap();
    for t in in_flight {
        let res = t.await.unwrap().unwrap();
        assert_eq!(res.into_body().collect().await.unwrap().to_bytes(), "done");
    }
    let err = p.client.send_request(get("/late")).await.unwrap_err();
    assert!(err.is_retryable(), "{err:?}");
    assert!(p.server_task.await.unwrap().is_ok());
    assert!(p.client_task.await.unwrap().is_ok());
    assert!(p.client.is_closed());
}

#[tokio::test]
async fn w_stream_02_retires_before_ids_run_out() {
    let client_cfg = Config::builder()
        .first_stream_id(RETIRE_AFTER - 2)
        .build()
        .unwrap();
    let p = pair(Config::default(), client_cfg).await;
    spawn_echo(p.server_incoming);
    // The first request takes the last ID below the threshold and succeeds;
    // the connection then retires, so the next request is retryable
    // elsewhere.
    assert_eq!(
        p.client.send_request(get("/a")).await.unwrap().status(),
        200
    );
    tokio::time::timeout(Duration::from_secs(5), p.client.draining())
        .await
        .expect("retirement started a drain");
    let err = p.client.send_request(get("/b")).await.unwrap_err();
    assert!(err.is_retryable(), "{err:?}");
    assert!(p.client_task.await.unwrap().is_ok());
}

#[derive(Default)]
struct Pings(AtomicUsize);
impl Observer for Pings {
    fn ping_rtt(&self, _: Duration) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }
}

#[tokio::test(start_paused = true)]
async fn idle_connections_stay_alive_with_keepalive() {
    let pings = Arc::new(Pings::default());
    let cfg = Config::builder().observer(pings.clone()).build().unwrap();
    let p = pair(Config::default(), cfg).await;
    spawn_echo(p.server_incoming);
    tokio::time::sleep(Duration::from_secs(600)).await;
    assert!(
        pings.0.load(Ordering::Relaxed) >= 5,
        "keepalive pings were answered"
    );
    assert_eq!(
        p.client
            .send_request(get("/still-alive"))
            .await
            .unwrap()
            .status(),
        200
    );
}

#[tokio::test(start_paused = true)]
async fn a_silent_peer_times_out() {
    let (a, b) = tokio::io::duplex(64 * 1024);
    let (lib, raw) = tokio::join!(
        handshake(a, Role::Client, Config::default()),
        RawPeer::connect(b, Settings::default(), 0)
    );
    let (_handle, _incoming, conn) = lib.unwrap();
    let _raw = raw; // completes the handshake, then never answers anything
    let result = conn.await;
    assert!(
        matches!(result, Err(Error::Timeout(TimeoutKind::Ping))),
        "{result:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn a_peer_that_stops_reading_trips_the_write_stall_timeout() {
    let (a, b) = tokio::io::duplex(64 * 1024);
    let roomy = Settings {
        initial_stream_window: 0x7fff_ffff,
        ..Settings::default()
    };
    let cfg = quiet()
        .write_timeout(Duration::from_secs(5))
        .build()
        .unwrap();
    let (lib, raw) = tokio::join!(
        handshake(a, Role::Client, cfg),
        RawPeer::connect(b, roomy, 0x7fff_0000)
    );
    let (handle, _incoming, conn) = lib.unwrap();
    let _raw = raw; // never reads again
    let task = tokio::spawn(conn);
    let req = http::Request::post("http://t/big")
        .header("content-type", "application/octet-stream")
        .body(Full::new(Bytes::from(vec![0u8; 4 * 1024 * 1024])))
        .unwrap();
    tokio::spawn(async move { handle.send_request(req).await });
    let result = tokio::time::timeout(Duration::from_secs(60), task)
        .await
        .unwrap()
        .unwrap();
    assert!(
        matches!(result, Err(Error::Timeout(TimeoutKind::Write))),
        "{result:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn credit_stall_resets_the_stream() {
    let (a, b) = tokio::io::duplex(1024 * 1024);
    let tiny = Settings {
        initial_stream_window: 1024,
        ..Settings::default()
    };
    let cfg = quiet()
        .credit_stall_timeout(Duration::from_secs(10))
        .build()
        .unwrap();
    let (lib, raw) = tokio::join!(
        handshake(a, Role::Client, cfg),
        RawPeer::connect(b, tiny, 1 << 20)
    );
    let (handle, _incoming, conn) = lib.unwrap();
    tokio::spawn(conn);
    let mut raw = raw;
    let req = http::Request::post("http://t/stalled")
        .header("content-type", "application/octet-stream")
        .body(Full::new(Bytes::from(vec![0u8; 100_000])))
        .unwrap();
    let send = tokio::spawn(async move { handle.send_request(req).await });
    // The peer never grants stream credit beyond the first 1 KiB.
    let rst = raw
        .until(|f| matches!(f, Frame::RstStream { .. }))
        .await
        .unwrap();
    assert_eq!(
        rst,
        Frame::RstStream {
            stream: StreamId::new(2).unwrap(),
            code: ErrorCode::CANCEL
        }
    );
    let err = send.await.unwrap().unwrap_err();
    assert!(
        matches!(
            err.error(),
            Error::Reset {
                code: ErrorCode::CANCEL,
                by_peer: false
            }
        ),
        "{err:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn w_flow_06_credit_reclaim_unfreezes_the_connection() {
    // Small windows: four unread streams use up the connection window.
    let server_cfg = quiet()
        .initial_stream_window(64 * 1024)
        .initial_connection_window(256 * 1024)
        .reclaim_after(Duration::from_secs(5))
        .compression(false)
        .build()
        .unwrap();
    let p = pair(server_cfg, quiet().build().unwrap()).await;
    let mut incoming = p.server_incoming;
    let held = Arc::new(std::sync::Mutex::new(Vec::new()));
    let h2 = held.clone();
    tokio::spawn(async move {
        while let Some(Ok(inbound)) = incoming.next().await {
            if inbound.request.uri().path() == "/stuck" {
                // Accept but never read: holds its credit.
                h2.lock().unwrap().push(inbound);
            } else {
                tokio::spawn(async move {
                    let _ = inbound.request.into_body().collect().await;
                    let _ = inbound
                        .responder
                        .send_response(http::Response::new(Full::new(Bytes::from_static(b"ok"))))
                        .await;
                });
            }
        }
    });
    let stuck: Vec<_> = (0..5)
        .map(|_| {
            let c = p.client.clone();
            tokio::spawn(async move {
                c.send_request(post("/stuck", Bytes::from(vec![1u8; 200_000])))
                    .await
            })
        })
        .collect();
    tokio::time::sleep(Duration::from_secs(1)).await;
    // The connection window is now nearly exhausted by unread data. A fresh
    // request still completes once reclaim resets the stuck streams.
    let res = tokio::time::timeout(
        Duration::from_secs(30),
        p.client
            .send_request(post("/fresh", Bytes::from(vec![2u8; 100_000]))),
    )
    .await
    .expect("reclaim freed the connection")
    .unwrap();
    assert_eq!(res.status(), 200);
    let mut reset = 0;
    for t in stuck {
        if let Ok(Ok(Err(e))) = tokio::time::timeout(Duration::from_secs(30), t).await
            && matches!(
                e.error(),
                Error::Reset {
                    code: ErrorCode::CANCEL,
                    by_peer: true
                }
            )
        {
            reset += 1;
        }
    }
    assert!(reset >= 1, "at least one stuck stream was reclaimed");
}

#[tokio::test]
async fn connections_sharing_an_exhausted_budget_make_progress() {
    let budget = MemoryBudget::new(512 * 1024);
    let cfg = || {
        Config::builder()
            .memory_budget(budget.clone())
            .build()
            .unwrap()
    };
    let mut pairs = Vec::new();
    for _ in 0..4 {
        let p = pair(cfg(), cfg()).await;
        spawn_echo(p.server_incoming);
        pairs.push((p.client, p.server, p.client_task, p.server_task));
    }
    let mut tasks = Vec::new();
    for (client, ..) in &pairs {
        for _ in 0..3 {
            let c = client.clone();
            tasks.push(tokio::spawn(async move {
                let body = Bytes::from(vec![9u8; 2 * 1024 * 1024]);
                let req = http::Request::post("http://t/b")
                    .header("content-type", "application/octet-stream")
                    .body(Full::new(body.clone()))
                    .unwrap();
                let res = c.send_request(req).await.unwrap();
                assert_eq!(res.into_body().collect().await.unwrap().to_bytes(), body);
            }));
        }
    }
    for t in tasks {
        tokio::time::timeout(Duration::from_secs(60), t)
            .await
            .expect("no deadlock")
            .unwrap();
    }
    for (client, server, ct, st) in pairs {
        client.graceful_shutdown();
        server.graceful_shutdown();
        let _ = ct.await;
        let _ = st.await;
    }
    assert_eq!(budget.in_use(), 0, "every reservation was returned");
}
