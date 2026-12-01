//! Cluster admission in the handshake (DESIGN.md section 11, W-ADM-03 to
//! W-ADM-06), and the connection controls `weftmux-cluster` builds on.

mod common;

use std::time::Duration;

use bytes::Bytes;
use common::{RawPeer, goaway_code};
use http_body_util::{BodyExt, Empty, Full};
use weftmux_core::admission::{
    self, Admitted, Arrival, Hello, PendingAdmission, Placement, PlacementEntry, PlacementUpdate,
};
use weftmux_core::{Config, Error, ErrorCode, Handle, Incoming, Role, handshake};
use weftmux_proto::settings::Features;
use weftmux_proto::{Frame, StreamId};

fn hello(token: &'static [u8]) -> Hello {
    Hello {
        version: 1,
        max_connections: 8,
        session_id: [7; 16],
        client_id: "orders-svc/7".into(),
        join_token: Bytes::from_static(token),
    }
}

fn placement(view: u8, nodes: &[&str]) -> PlacementUpdate {
    PlacementUpdate {
        placement: Placement {
            view_id: [view; 8],
            token_ttl: 600,
            join_token: Bytes::from_static(b"token"),
            entries: nodes
                .iter()
                .map(|n| PlacementEntry {
                    node_id: (*n).into(),
                    zone: "z1".into(),
                    address: format!("{n}.example:7443"),
                    tls_name: format!("{n}.example"),
                    connections: 1,
                })
                .collect(),
        },
        release: false,
    }
}

/// Answers every request with its path.
fn answer(mut incoming: Incoming) {
    tokio::spawn(async move {
        while let Some(Ok(inbound)) = incoming.next().await {
            let path = inbound.request.uri().path().to_owned();
            let _ = inbound
                .responder
                .send_response(http::Response::new(Full::new(Bytes::from(path))))
                .await;
        }
    });
}

async fn get(h: &Handle, path: &str) -> Result<String, Error> {
    let req = http::Request::get(format!("http://n.example{path}"))
        .body(Empty::<Bytes>::new())
        .unwrap();
    let res = h.send_request(req).await.map_err(|e| e.into_error())?;
    let body = res.into_body().collect().await?.to_bytes();
    Ok(String::from_utf8(body.to_vec()).unwrap())
}

/// A node on one end of a pipe; `decide` admits or refuses.
async fn node_and_client<F, Fut>(
    decide: F,
) -> (
    Result<Admitted<tokio::io::DuplexStream>, Error>,
    tokio::task::JoinHandle<Option<(Handle, Incoming)>>,
)
where
    F: FnOnce(Box<PendingAdmission<tokio::io::DuplexStream>>) -> Fut + Send + 'static,
    Fut: std::future::Future<Output = Option<(Handle, Incoming)>> + Send,
{
    let (a, b) = tokio::io::duplex(64 * 1024);
    let node = tokio::spawn(async move {
        match admission::accept(a, Config::default()).await.unwrap() {
            Arrival::Hello(pending) => decide(pending).await,
            Arrival::Plain { .. } => panic!("expected HELLO"),
        }
    });
    let client = admission::connect(b, Config::default(), hello(b"")).await;
    (client, node)
}

#[tokio::test]
async fn w_adm_03_hello_then_placement_then_streams() {
    let (client, node) = node_and_client(|pending| async move {
        assert_eq!(pending.hello().client_id, "orders-svc/7");
        assert_eq!(pending.hello().max_connections, 8);
        let (h, inc, conn) = pending.admit(placement(1, &["b", "c"])).unwrap();
        tokio::spawn(conn);
        Some((h, inc))
    })
    .await;
    let client = client.unwrap();
    assert_eq!(client.placement, Some(placement(1, &["b", "c"])));
    tokio::spawn(client.connection);
    answer(client.incoming);
    let (node_handle, node_incoming) = node.await.unwrap().unwrap();
    answer(node_incoming);

    // Requests flow both ways once admitted.
    assert_eq!(get(&node_handle, "/to-client").await.unwrap(), "/to-client");
    assert_eq!(get(&client.handle, "/to-node").await.unwrap(), "/to-node");

    // A fresh PLACEMENT reaches the client's watch.
    let mut watch = client.handle.placements().unwrap();
    let mut update = placement(2, &["c", "d"]);
    update.release = true;
    node_handle.send_placement(update.clone()).unwrap();
    watch.changed().await.unwrap();
    assert_eq!(watch.borrow().clone(), Some(update));

    // Only the node sends PLACEMENT.
    assert!(matches!(
        client.handle.send_placement(placement(3, &[])),
        Err(Error::Unsupported(_))
    ));
}

#[tokio::test]
async fn w_adm_03_node_without_admission_runs_without_placement() {
    let (a, b) = tokio::io::duplex(64 * 1024);
    let server = tokio::spawn(async move {
        let (h, inc, conn) = handshake(a, Role::Server, Config::default()).await.unwrap();
        tokio::spawn(conn);
        answer(inc);
        h
    });
    let client = admission::connect(b, Config::default(), hello(b""))
        .await
        .unwrap();
    assert!(client.placement.is_none());
    assert!(client.handle.placements().is_none());
    tokio::spawn(client.connection);
    let _server = server.await.unwrap();
    // The node ignored the HELLO, and the connection works.
    assert_eq!(get(&client.handle, "/plain").await.unwrap(), "/plain");
}

#[tokio::test]
async fn w_adm_03_client_without_admission_is_plain() {
    let (a, b) = tokio::io::duplex(64 * 1024);
    let node = tokio::spawn(async move { admission::accept(a, Config::default()).await });
    let (client, inc, conn) = handshake(b, Role::Client, Config::default()).await.unwrap();
    tokio::spawn(conn);
    drop(inc);
    match node.await.unwrap().unwrap() {
        Arrival::Plain {
            handle,
            incoming,
            connection,
        } => {
            tokio::spawn(connection);
            answer(incoming);
            assert_eq!(get(&client, "/x").await.unwrap(), "/x");
            // A node that requires admission closes it.
            handle.close(ErrorCode::ADMISSION_FAILED);
            client.closed().await;
            assert_eq!(client.peer_goaway_code(), Some(ErrorCode::ADMISSION_FAILED));
        }
        Arrival::Hello(_) => panic!("the client did not send HELLO"),
    }
}

#[tokio::test]
async fn w_adm_06_refusal_reaches_the_client() {
    for code in [ErrorCode::ADMISSION_FAILED, ErrorCode::ENHANCE_YOUR_CALM] {
        let (client, node) = node_and_client(move |pending| async move {
            pending.refuse(code).await.unwrap();
            None
        })
        .await;
        match client {
            Err(e @ Error::GoAway { .. }) => assert_eq!(e.code(), Some(code)),
            other => panic!("expected GOAWAY {code:?}, got {other:?}"),
        }
        assert!(node.await.unwrap().is_none());
    }
}

#[tokio::test(start_paused = true)]
async fn w_adm_04_admission_is_bounded_by_the_handshake_timeout() {
    let (a, b) = tokio::io::duplex(64 * 1024);
    let node = tokio::spawn(async move {
        let Ok(Arrival::Hello(pending)) = admission::accept(a, Config::default()).await else {
            panic!("expected HELLO");
        };
        assert!(pending.deadline() <= tokio::time::Instant::now() + Duration::from_secs(10));
        // Never decide.
        tokio::time::sleep(Duration::from_secs(3600)).await;
        drop(pending);
    });
    let cfg = Config::builder()
        .handshake_timeout(Duration::from_secs(10))
        .build()
        .unwrap();
    let err = admission::connect(b, cfg, hello(b"")).await.unwrap_err();
    assert!(matches!(
        err,
        Error::Timeout(weftmux_core::TimeoutKind::Handshake)
    ));
    node.abort();
}

fn admission_settings() -> weftmux_proto::Settings {
    weftmux_proto::Settings {
        features: Features::ADMISSION,
        ..Default::default()
    }
}

#[tokio::test]
async fn w_adm_03_hello_must_be_the_first_frame() {
    let (a, b) = tokio::io::duplex(64 * 1024);
    let node = tokio::spawn(async move { admission::accept(a, Config::default()).await });
    let mut raw = RawPeer::connect(b, admission_settings(), 0).await;
    raw.send(&[Frame::Ping {
        ack: false,
        payload: [0; 8],
    }])
    .await;
    let err = node.await.unwrap().unwrap_err();
    assert!(matches!(err, Error::Protocol(ErrorCode::PROTOCOL_ERROR)));
}

#[tokio::test]
async fn w_adm_04_no_stream_before_placement() {
    let (a, b) = tokio::io::duplex(64 * 1024);
    let client =
        tokio::spawn(async move { admission::connect(a, Config::default(), hello(b"")).await });
    let mut raw = RawPeer::connect(b, admission_settings(), 0).await;
    assert!(matches!(raw.next_frame().await, Some(Frame::Hello(_))));
    let headers = raw.request(1, true);
    raw.send(&[headers]).await;
    let err = client.await.unwrap().unwrap_err();
    assert!(matches!(err, Error::Protocol(ErrorCode::PROTOCOL_ERROR)));
}

#[tokio::test]
async fn w_adm_04_control_frames_before_placement_are_kept() {
    let (a, b) = tokio::io::duplex(64 * 1024);
    let client =
        tokio::spawn(async move { admission::connect(a, Config::default(), hello(b"")).await });
    let mut raw = RawPeer::connect(b, admission_settings(), 0).await;
    assert!(matches!(raw.next_frame().await, Some(Frame::Hello(_))));
    let p = placement(9, &["b"]);
    raw.send(&[
        Frame::WindowUpdate {
            stream: StreamId::ZERO,
            increment: 1 << 20,
        },
        Frame::Ping {
            ack: false,
            payload: [0, 1, 2, 3, 4, 5, 6, 7],
        },
        Frame::Placement {
            release: true,
            placement: p.placement.clone(),
        },
    ])
    .await;
    let client = client.await.unwrap().unwrap();
    assert!(client.placement.as_ref().unwrap().release);
    tokio::spawn(client.connection);
    // The PING that came before PLACEMENT is still answered.
    let ack = raw
        .until(|f| matches!(f, Frame::Ping { ack: true, .. }))
        .await
        .unwrap();
    assert!(matches!(
        ack,
        Frame::Ping {
            payload: [0, 1, 2, 3, 4, 5, 6, 7],
            ..
        }
    ));
}

#[tokio::test]
async fn w_adm_05_admission_frames_out_of_place_are_errors() {
    // A second HELLO after admission.
    let (a, b) = tokio::io::duplex(64 * 1024);
    let node = tokio::spawn(async move {
        let Ok(Arrival::Hello(pending)) = admission::accept(a, Config::default()).await else {
            panic!("expected HELLO");
        };
        let (h, _inc, conn) = pending.admit(placement(1, &[])).unwrap();
        (h, conn.await)
    });
    let mut raw = RawPeer::connect(b, admission_settings(), 0).await;
    raw.send(&[Frame::Hello(hello(b""))]).await;
    assert!(matches!(
        raw.until(|f| matches!(f, Frame::Placement { .. })).await,
        Some(Frame::Placement { .. })
    ));
    raw.send(&[Frame::Hello(hello(b"again"))]).await;
    let goaway = raw
        .until(|f| matches!(f, Frame::GoAway { .. }))
        .await
        .unwrap();
    assert_eq!(goaway_code(&goaway), Some(ErrorCode::PROTOCOL_ERROR));
    drop(node.await.unwrap());

    // A PLACEMENT from the client, after admission.
    let (a, b) = tokio::io::duplex(64 * 1024);
    let node = tokio::spawn(async move {
        let Ok(Arrival::Hello(pending)) = admission::accept(a, Config::default()).await else {
            panic!("expected HELLO");
        };
        let (_h, _inc, conn) = pending.admit(placement(1, &[])).unwrap();
        conn.await
    });
    let mut raw = RawPeer::connect(b, admission_settings(), 0).await;
    raw.send(&[Frame::Hello(hello(b""))]).await;
    raw.until(|f| matches!(f, Frame::Placement { .. })).await;
    raw.send(&[Frame::Placement {
        release: false,
        placement: placement(2, &[]).placement,
    }])
    .await;
    let goaway = raw
        .until(|f| matches!(f, Frame::GoAway { .. }))
        .await
        .unwrap();
    assert_eq!(goaway_code(&goaway), Some(ErrorCode::PROTOCOL_ERROR));
    let _ = node.await;

    // A HELLO from the node, after admission.
    let (a, b) = tokio::io::duplex(64 * 1024);
    let client = tokio::spawn(async move {
        let c = admission::connect(a, Config::default(), hello(b""))
            .await
            .unwrap();
        c.connection.await
    });
    let mut raw = RawPeer::connect(b, admission_settings(), 0).await;
    raw.next_frame().await;
    raw.send(&[
        Frame::Placement {
            release: false,
            placement: placement(1, &[]).placement,
        },
        Frame::Hello(hello(b"")),
    ])
    .await;
    let goaway = raw
        .until(|f| matches!(f, Frame::GoAway { .. }))
        .await
        .unwrap();
    assert_eq!(goaway_code(&goaway), Some(ErrorCode::PROTOCOL_ERROR));
    let _ = client.await;
}

#[tokio::test]
async fn w_adm_05_side_without_admission_ignores_admission_frames() {
    let (mut raw, _incoming, _task, server) =
        common::server_with_raw_client(Config::default()).await;
    raw.send(&[
        Frame::Hello(hello(b"")),
        Frame::Placement {
            release: false,
            placement: placement(1, &[]).placement,
        },
        Frame::Ping {
            ack: false,
            payload: [3; 8],
        },
    ])
    .await;
    // Still running: the PING after them is answered.
    let ack = raw
        .until(|f| matches!(f, Frame::Ping { ack: true, .. }))
        .await;
    assert!(ack.is_some());
    assert!(!server.is_closed());
}

#[tokio::test]
async fn graceful_shutdown_and_close_carry_their_code() {
    let p = common::pair(Config::default(), Config::default()).await;
    common::spawn_echo(p.client_incoming);
    // A request in flight finishes during a SESSION_DISPLACED shutdown.
    let slow = {
        let server = p.server.clone();
        tokio::spawn(async move {
            server
                .send_request(common::post("/slow", common::text(64 * 1024)))
                .await
                .map(|r| r.status())
        })
    };
    tokio::task::yield_now().await;
    p.server
        .graceful_shutdown_with(ErrorCode::SESSION_DISPLACED);
    assert_eq!(slow.await.unwrap().unwrap(), http::StatusCode::OK);
    p.client.closed().await;
    assert_eq!(
        p.client.peer_goaway_code(),
        Some(ErrorCode::SESSION_DISPLACED)
    );

    let p = common::pair(Config::default(), Config::default()).await;
    assert_eq!(p.client.peer_goaway_code(), None);
    p.server.close(ErrorCode::ADMISSION_FAILED);
    p.client.closed().await;
    assert_eq!(
        p.client.peer_goaway_code(),
        Some(ErrorCode::ADMISSION_FAILED)
    );
    // Closing on our own decision is not a connection error.
    assert!(p.server_task.await.unwrap().is_ok());
}

#[tokio::test]
async fn in_flight_counts_open_requests() {
    let p = common::pair(Config::default(), Config::default()).await;
    let mut incoming = p.client_incoming;
    assert_eq!(p.server.in_flight(), 0);
    let server = p.server.clone();
    let req = tokio::spawn(async move { server.send_request(common::get("/held")).await });
    let held = incoming.next().await.unwrap().unwrap();
    assert_eq!(p.server.in_flight(), 1);
    held.responder
        .send_response(http::Response::new(Empty::<Bytes>::new()))
        .await
        .unwrap();
    req.await.unwrap().unwrap();
    // The driver publishes the count after its next turn.
    for _ in 0..100 {
        if p.server.in_flight() == 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    assert_eq!(p.server.in_flight(), 0);
}
