//! Upgrade and CONNECT tunnels, and informational responses.

mod common;

use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use common::*;
use http_body_util::{BodyExt, Full};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use weftmux_core::ext::{OnInformational, Protocol};
use weftmux_core::{Config, Error, Incoming, TunnelOutcome};
use weftmux_proto::{ErrorCode, Frame, Settings, StreamId};

/// Accepts every tunnel and echoes its bytes until the peer half-closes.
fn spawn_tunnel_echo(mut incoming: Incoming) {
    tokio::spawn(async move {
        while let Some(Ok(inbound)) = incoming.next().await {
            tokio::spawn(async move {
                assert!(inbound.responder.is_tunnel());
                let connect = inbound.request.method() == http::Method::CONNECT;
                let status = if connect { 200 } else { 101 };
                let res = http::Response::builder()
                    .status(status)
                    .header("x-accepted", "yes")
                    .body(())
                    .unwrap();
                let mut tunnel = inbound.responder.accept_tunnel(res).await.unwrap();
                let mut buf = vec![0u8; 16 * 1024];
                loop {
                    let n = tunnel.read(&mut buf).await.unwrap();
                    if n == 0 {
                        break;
                    }
                    tunnel.write_all(&buf[..n]).await.unwrap();
                }
                tunnel.shutdown().await.unwrap();
            });
        }
    });
}

fn upgrade(path: &str) -> http::Request<()> {
    http::Request::get(format!("http://tunnel.example{path}"))
        .header("upgrade", "websocket")
        .header("connection", "upgrade")
        .header("sec-websocket-key", "dGhlIHNhbXBsZSBub25jZQ==")
        .body(())
        .unwrap()
}

#[tokio::test]
async fn w_tun_05_upgrade_tunnel_echoes_bytes() {
    let p = pair(Config::default(), Config::default()).await;
    spawn_tunnel_echo(p.server_incoming);
    let TunnelOutcome::Accepted {
        response,
        mut tunnel,
    } = p.client.open_tunnel(upgrade("/ws")).await.unwrap()
    else {
        panic!("rejected")
    };
    assert_eq!(response.status(), 101);
    assert_eq!(response.headers()["x-accepted"], "yes");
    assert!(
        response.headers().get("upgrade").is_none(),
        "hop-by-hop fields are stripped"
    );
    tunnel.write_all(b"hello through the tunnel").await.unwrap();
    tunnel.shutdown().await.unwrap();
    let mut got = Vec::new();
    tunnel.read_to_end(&mut got).await.unwrap();
    assert_eq!(got, b"hello through the tunnel");
}

#[tokio::test]
async fn w_tun_03_inbound_upgrade_carries_its_protocol() {
    let p = pair(Config::default(), Config::default()).await;
    let mut incoming = p.server_incoming;
    let (tx, rx) = tokio::sync::oneshot::channel();
    tokio::spawn(async move {
        let inbound = incoming.next().await.unwrap().unwrap();
        let proto = inbound
            .request
            .extensions()
            .get::<Protocol>()
            .map(|p| p.as_str().to_owned());
        let key = inbound.request.headers().get("sec-websocket-key").cloned();
        let _ = tx.send((proto, key));
        let _ = inbound
            .responder
            .accept_tunnel(http::Response::builder().status(101).body(()).unwrap())
            .await;
    });
    let _ = p.client.open_tunnel(upgrade("/p")).await.unwrap();
    let (proto, key) = rx.await.unwrap();
    assert_eq!(proto.as_deref(), Some("websocket"));
    assert_eq!(key.unwrap(), "dGhlIHNhbXBsZSBub25jZQ==");
}

#[tokio::test]
async fn w_tun_05_connect_tunnel_half_close_and_large_transfers() {
    let p = pair(Config::default(), Config::default()).await;
    spawn_tunnel_echo(p.server_incoming);
    let req = http::Request::connect("db.internal:5432").body(()).unwrap();
    let TunnelOutcome::Accepted { response, tunnel } = p.client.open_tunnel(req).await.unwrap()
    else {
        panic!("rejected")
    };
    assert_eq!(response.status(), 200);
    let payload: Vec<u8> = (0..5_000_000u32).map(|i| (i % 253) as u8).collect();
    let (mut read, mut write) = tokio::io::split(tunnel);
    let expected = payload.clone();
    let writer = tokio::spawn(async move {
        write.write_all(&payload).await.unwrap();
        write.shutdown().await.unwrap();
        write
    });
    let mut got = Vec::new();
    tokio::time::timeout(Duration::from_secs(20), read.read_to_end(&mut got))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(got.len(), expected.len());
    assert!(got == expected);
    let _ = writer.await.unwrap();
}

#[tokio::test]
async fn w_tun_04_an_ordinary_response_rejects_the_tunnel() {
    let (counts, server_cfg) = counted();
    let p = pair(server_cfg, Config::default()).await;
    let mut incoming = p.server_incoming;
    tokio::spawn(async move {
        while let Some(Ok(inbound)) = incoming.next().await {
            let res = http::Response::builder()
                .status(403)
                .body(Full::new(Bytes::from_static(b"no tunnels here")))
                .unwrap();
            inbound.responder.send_response(res).await.unwrap();
        }
    });
    let TunnelOutcome::Rejected(res) = p.client.open_tunnel(upgrade("/ws")).await.unwrap() else {
        panic!("accepted")
    };
    assert_eq!(res.status(), 403);
    assert_eq!(
        res.into_body().collect().await.unwrap().to_bytes(),
        "no tunnels here"
    );
    // Both halves close cleanly and the connection carries on.
    let again = p.client.open_tunnel(upgrade("/again")).await.unwrap();
    assert!(matches!(again, TunnelOutcome::Rejected(_)));
    tokio::time::sleep(Duration::from_millis(50)).await;
    let opened = counts.opened.load(std::sync::atomic::Ordering::Relaxed);
    let closed = counts.closed.load(std::sync::atomic::Ordering::Relaxed);
    assert_eq!((opened, closed), (2, 2));
}

#[tokio::test]
async fn w_tun_01_tunnels_need_the_peer_to_accept_them() {
    let server_cfg = Config::builder().enable_tunnels(false).build().unwrap();
    let p = pair(server_cfg, Config::default()).await;
    let err = p.client.open_tunnel(upgrade("/ws")).await.unwrap_err();
    assert!(matches!(err, Error::Unsupported(_)), "{err:?}");
    let err = p
        .client
        .send_request(
            http::Request::get("http://t/")
                .header("upgrade", "websocket")
                .body(http_body_util::Empty::<Bytes>::new())
                .unwrap(),
        )
        .await
        .unwrap_err();
    assert!(
        matches!(err.error(), Error::Unsupported(_)),
        "send_request never carries a tunnel"
    );
}

#[tokio::test]
async fn dropping_a_tunnel_resets_it() {
    let p = pair(Config::default(), Config::default()).await;
    let mut incoming = p.server_incoming;
    let (tx, rx) = tokio::sync::oneshot::channel();
    tokio::spawn(async move {
        let inbound = incoming.next().await.unwrap().unwrap();
        let mut tunnel = inbound
            .responder
            .accept_tunnel(http::Response::builder().status(101).body(()).unwrap())
            .await
            .unwrap();
        let mut buf = [0u8; 16];
        let _ = tx.send(tunnel.read(&mut buf).await);
    });
    let TunnelOutcome::Accepted { tunnel, .. } =
        p.client.open_tunnel(upgrade("/drop")).await.unwrap()
    else {
        panic!()
    };
    drop(tunnel);
    let result = tokio::time::timeout(Duration::from_secs(5), rx)
        .await
        .unwrap()
        .unwrap();
    assert!(result.is_err(), "the reset reaches the reader: {result:?}");
}

#[tokio::test]
async fn w_tun_02_data_before_acceptance_is_a_stream_error() {
    let (a, b) = tokio::io::duplex(64 * 1024);
    let (lib, raw) = tokio::join!(
        weftmux_core::handshake(a, weftmux_core::Role::Server, Config::default()),
        RawPeer::connect(b, Settings::default(), 0)
    );
    let (_h, mut incoming, conn) = lib.unwrap();
    tokio::spawn(conn);
    tokio::spawn(async move {
        let inbound = incoming.next().await;
        tokio::time::sleep(Duration::from_secs(60)).await;
        drop(inbound);
    });
    let mut raw = raw;
    let fields = vec![
        weftmux_proto::hpack::Field::new(":method", "CONNECT"),
        weftmux_proto::hpack::Field::new(":authority", "target:1"),
    ];
    let mut block = bytes::BytesMut::new();
    raw.hpack_enc.encode(&fields, &mut block);
    let id = StreamId::new(2).unwrap();
    raw.send(&[
        Frame::Headers {
            stream: id,
            end_stream: false,
            tunnel: true,
            prefix: weftmux_proto::HeadersPrefix {
                kind: 0,
                http_version: 2,
                body_codec: 0,
            },
            block: block.freeze(),
        },
        Frame::Data {
            stream: id,
            end_stream: false,
            payload: Bytes::from_static(b"too early"),
        },
    ])
    .await;
    let f = raw
        .until(|f| matches!(f, Frame::RstStream { .. } | Frame::GoAway { .. }))
        .await
        .unwrap();
    assert_eq!(
        f,
        Frame::RstStream {
            stream: id,
            code: ErrorCode::PROTOCOL_ERROR
        }
    );
}

#[tokio::test]
async fn informational_responses_reach_the_requester() {
    let p = pair(Config::default(), Config::default()).await;
    let mut incoming = p.server_incoming;
    tokio::spawn(async move {
        let mut inbound = incoming.next().await.unwrap().unwrap();
        let early = http::Response::builder()
            .status(103)
            .header("link", "</style.css>; rel=preload")
            .body(())
            .unwrap();
        inbound.responder.send_informational(early).await.unwrap();
        let _ = inbound
            .responder
            .send_response(http::Response::new(Full::new(Bytes::from_static(b"page"))))
            .await;
    });
    let seen = Arc::new(Mutex::new(Vec::new()));
    let s2 = seen.clone();
    let mut req = get("/page");
    req.extensions_mut()
        .insert(OnInformational::new(move |res| {
            s2.lock()
                .unwrap()
                .push((res.status().as_u16(), res.headers().get("link").cloned()));
        }));
    let res = p.client.send_request(req).await.unwrap();
    assert_eq!(res.into_body().collect().await.unwrap().to_bytes(), "page");
    let seen = seen.lock().unwrap();
    assert_eq!(seen.len(), 1);
    assert_eq!(seen[0].0, 103);
    assert_eq!(seen[0].1.as_ref().unwrap(), "</style.css>; rel=preload");
}
