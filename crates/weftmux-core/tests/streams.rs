//! Streams: concurrency, trailers, early responses, cancellation, the
//! pending-open queue, and replaying refused requests.

mod common;

use std::convert::Infallible;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use bytes::Bytes;
use common::*;
use http::HeaderMap;
use http_body::Frame;
use http_body_util::{BodyExt, Full, StreamBody};
#[cfg(feature = "zstd")]
use weftmux_core::metrics::Observer;
use weftmux_core::{Config, Error, ErrorCode, ReplayBody};

#[tokio::test]
async fn a_thousand_concurrent_streams() {
    // All 1,000 heads can arrive in one read, so the accept queue must hold
    // them; with the default of 256 the rest are refused (and retryable).
    let counts = Arc::new(Counts::default());
    let server_cfg = Config::builder()
        .accept_queue(1_000)
        .observer(counts.clone())
        .build()
        .unwrap();
    let p = pair(server_cfg, Config::default()).await;
    spawn_echo(p.server_incoming);
    let mut tasks = Vec::new();
    for i in 0..1_000u32 {
        let client = p.client.clone();
        tasks.push(tokio::spawn(async move {
            let body = Bytes::from(format!("request {i}"));
            let res = client.send_request(post("/c", body.clone())).await.unwrap();
            assert_eq!(res.into_body().collect().await.unwrap().to_bytes(), body);
        }));
    }
    for t in tasks {
        t.await.unwrap();
    }
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(counts.opened.load(Ordering::Relaxed), 1_000);
    assert_eq!(
        counts.closed.load(Ordering::Relaxed),
        1_000,
        "every stream closed"
    );
}

#[tokio::test]
async fn more_requests_than_the_peer_allows_wait_for_slots() {
    let server_cfg = Config::builder().max_concurrent_streams(4).build().unwrap();
    let p = pair(server_cfg, Config::default()).await;
    spawn_echo(p.server_incoming);
    let mut tasks = Vec::new();
    for _ in 0..200 {
        let client = p.client.clone();
        tasks.push(tokio::spawn(async move {
            client.send_request(get("/")).await.map(|r| r.status())
        }));
    }
    for t in tasks {
        assert_eq!(t.await.unwrap().unwrap(), 200);
    }
}

#[tokio::test]
async fn trailers_both_ways() {
    let p = pair(Config::default(), Config::default()).await;
    spawn_echo(p.server_incoming);
    let mut trailers = HeaderMap::new();
    trailers.insert("grpc-status", "0".parse().unwrap());
    trailers.insert("x-checksum", "abc".parse().unwrap());
    let frames: Vec<Result<Frame<Bytes>, Infallible>> = vec![
        Ok(Frame::data(text(100_000))),
        Ok(Frame::trailers(trailers.clone())),
    ];
    let req = http::Request::post("http://t/trailers")
        .header("content-type", "text/plain")
        .body(StreamBody::new(iter(frames)))
        .unwrap();
    let res = p.client.send_request(req).await.unwrap();
    let collected = res.into_body().collect().await.unwrap();
    assert_eq!(collected.trailers(), Some(&trailers));
    assert_eq!(collected.to_bytes(), text(100_000));
}

#[tokio::test]
async fn early_response_without_reading_the_upload() {
    let p = pair(Config::default(), Config::default()).await;
    let mut incoming = p.server_incoming;
    tokio::spawn(async move {
        while let Some(Ok(inbound)) = incoming.next().await {
            // Reject without reading; the body is dropped unread.
            drop(inbound.request);
            let res = http::Response::builder()
                .status(413)
                .body(Full::new(Bytes::from_static(b"too big")))
                .unwrap();
            inbound.responder.send_response(res).await.unwrap();
        }
    });
    // An upload far larger than any window.
    let req = http::Request::post("http://t/upload")
        .header("content-type", "application/octet-stream")
        .body(Full::new(Bytes::from(vec![7u8; 8 * 1024 * 1024])))
        .unwrap();
    let res = tokio::time::timeout(Duration::from_secs(10), p.client.send_request(req))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(res.status(), 413);
    assert_eq!(
        res.into_body().collect().await.unwrap().to_bytes(),
        "too big"
    );
    // The connection is still healthy.
    let mut incoming_ok = p.client.send_request(get("/after")).await.unwrap();
    assert_eq!(incoming_ok.status(), 413);
    let _ = incoming_ok.body_mut();
}

#[tokio::test]
async fn dropping_a_response_body_resets_the_stream() {
    let p = pair(Config::default(), Config::default()).await;
    let mut incoming = p.server_incoming;
    let (tx, rx) = tokio::sync::oneshot::channel();
    tokio::spawn(async move {
        let inbound = incoming.next().await.unwrap().unwrap();
        // An endless body: only a reset ends it.
        let (body_tx, body_rx) = tokio::sync::mpsc::channel::<Result<Frame<Bytes>, Infallible>>(1);
        tokio::spawn(async move {
            let chunk = Bytes::from(vec![1u8; 64 * 1024]);
            while body_tx.send(Ok(Frame::data(chunk.clone()))).await.is_ok() {}
            let _ = tx.send(());
        });
        let body = StreamBody::new(tokio_stream(body_rx));
        let res = http::Response::builder().status(200).body(body).unwrap();
        let result = inbound.responder.send_response(res).await;
        assert!(
            matches!(
                result,
                Err(Error::Reset {
                    code: ErrorCode::CANCEL,
                    by_peer: true
                })
            ),
            "{result:?}"
        );
    });
    let res = p.client.send_request(get("/stream")).await.unwrap();
    let mut body = res.into_body();
    let _ = body.frame().await;
    drop(body);
    tokio::time::timeout(Duration::from_secs(5), rx)
        .await
        .unwrap()
        .unwrap();
}

fn tokio_stream<T: Send + 'static>(
    mut rx: tokio::sync::mpsc::Receiver<T>,
) -> impl futures_core::Stream<Item = T> + Send + Unpin {
    struct S<T>(tokio::sync::mpsc::Receiver<T>);
    impl<T> futures_core::Stream for S<T> {
        type Item = T;
        fn poll_next(
            mut self: std::pin::Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Option<T>> {
            self.0.poll_recv(cx)
        }
    }
    let _ = &mut rx;
    S(rx)
}

#[tokio::test]
async fn pending_queue_is_bounded() {
    let server_cfg = Config::builder().max_concurrent_streams(1).build().unwrap();
    let client_cfg = Config::builder().max_pending_opens(2).build().unwrap();
    let p = pair(server_cfg, client_cfg).await;
    let mut incoming = p.server_incoming;
    // Hold the only slot: accept the first request and never answer.
    let held = tokio::spawn(async move {
        let first = incoming.next().await.unwrap().unwrap();
        tokio::time::sleep(Duration::from_secs(3600)).await;
        drop(first);
    });
    let c = p.client.clone();
    let _first = tokio::spawn(async move { c.send_request(get("/held")).await });
    tokio::time::sleep(Duration::from_millis(50)).await;
    let waiting: Vec<_> = (0..2)
        .map(|_| {
            let c = p.client.clone();
            tokio::spawn(async move { c.send_request(get("/queued")).await })
        })
        .collect();
    tokio::time::sleep(Duration::from_millis(50)).await;
    let err = p.client.send_request(get("/overflow")).await.unwrap_err();
    assert!(matches!(err.error(), Error::Overloaded));
    let head = err.into_head().expect("retryable errors return the head");
    assert_eq!(head.uri.path(), "/overflow");
    held.abort();
    for w in waiting {
        w.abort();
    }
}

#[tokio::test(start_paused = true)]
async fn open_timeout() {
    let server_cfg = Config::builder()
        .max_concurrent_streams(1)
        .ping_interval(Duration::from_secs(3600))
        .build()
        .unwrap();
    let client_cfg = Config::builder()
        .open_timeout(Duration::from_secs(2))
        .ping_interval(Duration::from_secs(3600))
        .build()
        .unwrap();
    let p = pair(server_cfg, client_cfg).await;
    let mut incoming = p.server_incoming;
    tokio::spawn(async move {
        let first = incoming.next().await.unwrap().unwrap();
        tokio::time::sleep(Duration::from_secs(3600)).await;
        drop(first);
    });
    let c = p.client.clone();
    tokio::spawn(async move { c.send_request(get("/held")).await });
    tokio::time::sleep(Duration::from_millis(10)).await;
    let start = tokio::time::Instant::now();
    let err = p.client.send_request(get("/late")).await.unwrap_err();
    assert!(matches!(err.error(), Error::Overloaded), "{err:?}");
    let waited = start.elapsed();
    assert!(
        waited >= Duration::from_secs(2) && waited < Duration::from_secs(4),
        "{waited:?}"
    );
}

#[tokio::test]
async fn cancelled_before_written_leaves_no_trace() {
    let counts = Arc::new(Counts::default());
    let server_cfg = Config::builder()
        .max_concurrent_streams(1)
        .observer(counts.clone())
        .build()
        .unwrap();
    let p = pair(server_cfg, Config::default()).await;
    let mut incoming = p.server_incoming;
    let served = Arc::new(AtomicUsize::new(0));
    let s2 = served.clone();
    tokio::spawn(async move {
        while let Some(Ok(inbound)) = incoming.next().await {
            s2.fetch_add(1, Ordering::Relaxed);
            let _ = inbound.request.into_body().collect().await;
            tokio::time::sleep(Duration::from_millis(100)).await;
            let _ = inbound
                .responder
                .send_response(http::Response::new(Full::new(Bytes::new())))
                .await;
        }
    });
    let c = p.client.clone();
    let first = tokio::spawn(async move { c.send_request(get("/one")).await });
    tokio::time::sleep(Duration::from_millis(20)).await;
    // Queued behind the first; dropped before its head is written.
    let queued = tokio::time::timeout(
        Duration::from_millis(20),
        p.client.send_request(get("/two")),
    )
    .await;
    assert!(queued.is_err(), "timed out while queued");
    first.await.unwrap().unwrap();
    let third = p.client.send_request(get("/three")).await.unwrap();
    assert_eq!(third.status(), 200);
    assert_eq!(
        served.load(Ordering::Relaxed),
        2,
        "the cancelled request never reached the server"
    );
    assert_eq!(counts.opened.load(Ordering::Relaxed), 2);
}

#[tokio::test]
async fn refused_request_is_replayed_on_another_connection() {
    // A server whose application never takes requests: the accept queue
    // fills and the next stream is refused.
    let full_cfg = Config::builder().accept_queue(1).build().unwrap();
    let refusing = pair(full_cfg, Config::default()).await;
    let _occupy = refusing.client.clone();
    let c = refusing.client.clone();
    tokio::spawn(async move { c.send_request(get("/occupy")).await });
    tokio::time::sleep(Duration::from_millis(50)).await;

    let healthy = pair(Config::default(), Config::default()).await;
    spawn_echo(healthy.server_incoming);

    let payload = text(20_000);
    let req = post("/replay", payload.clone());
    let (parts, body) = req.into_parts();
    let (body, rewind) = ReplayBody::new(body, 64 * 1024);
    let err = refusing
        .client
        .send_request(http::Request::from_parts(parts, body))
        .await
        .unwrap_err();
    assert!(
        matches!(
            err.error(),
            Error::Reset {
                code: ErrorCode::REFUSED_STREAM,
                by_peer: true
            }
        ),
        "{err:?}"
    );
    let parts = err.into_head().expect("refused requests are retryable");
    let body = rewind.rewind().expect("within the replay limit");
    let res = healthy
        .client
        .send_request(http::Request::from_parts(parts, body))
        .await
        .unwrap();
    assert_eq!(res.into_body().collect().await.unwrap().to_bytes(), payload);
}

#[cfg(feature = "zstd")]
#[derive(Default)]
struct WireBytes(AtomicUsize);
#[cfg(feature = "zstd")]
impl Observer for WireBytes {
    fn frame_sent(&self, frame_type: u8, len: usize) {
        if frame_type == 0 {
            self.0.fetch_add(len, Ordering::Relaxed);
        }
    }
}

#[cfg(feature = "zstd")]
#[tokio::test]
async fn compression_shrinks_text_on_the_wire() {
    let wire = Arc::new(WireBytes::default());
    let client_cfg = Config::builder().observer(wire.clone()).build().unwrap();
    let p = pair(Config::default(), client_cfg).await;
    spawn_echo(p.server_incoming);
    let body = text(1_000_000);
    let res = p
        .client
        .send_request(post("/z", body.clone()))
        .await
        .unwrap();
    assert_eq!(res.into_body().collect().await.unwrap().to_bytes(), body);
    let sent = wire.0.load(Ordering::Relaxed);
    assert!(
        sent < body.len() / 5,
        "sent {sent} bytes for a {} byte text body",
        body.len()
    );
}
