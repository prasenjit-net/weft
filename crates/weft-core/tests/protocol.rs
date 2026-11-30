//! Protocol rules and abuse limits, driven by a peer that writes raw frames.

mod common;

use std::time::Duration;

use bytes::Bytes;
use common::*;
use http_body_util::{BodyExt, Full};
use weft_core::{Config, Incoming, Role, handshake};
use weft_proto::{ErrorCode, Frame, Settings, StreamId};

fn id(n: u32) -> StreamId {
    StreamId::new(n).unwrap()
}

/// The library as server, a raw client on the other end.
async fn server_with_raw_client(
    cfg: Config,
) -> (
    RawPeer,
    Incoming,
    tokio::task::JoinHandle<Result<(), weft_core::Error>>,
    weft_core::Handle,
) {
    let (a, b) = tokio::io::duplex(256 * 1024);
    let (lib, raw) = tokio::join!(
        handshake(a, Role::Server, cfg),
        RawPeer::connect(b, Settings::default(), 0)
    );
    let (handle, incoming, conn) = lib.unwrap();
    (raw, incoming, tokio::spawn(conn), handle)
}

fn answer_all(mut incoming: Incoming) {
    tokio::spawn(async move {
        while let Some(Ok(inbound)) = incoming.next().await {
            tokio::spawn(async move {
                let _ = inbound.request.into_body().collect().await;
                let _ = inbound
                    .responder
                    .send_response(http::Response::new(Full::new(Bytes::from_static(b"ok"))))
                    .await;
            });
        }
    });
}

async fn response_status(raw: &mut RawPeer, stream: u32) -> bool {
    raw.until(|f| matches!(f, Frame::Headers { stream: s, .. } if s.get() == stream))
        .await
        .is_some()
}

#[tokio::test]
async fn w_frame_04_unknown_frames_are_ignored() {
    let (mut raw, incoming, _conn, _h) = server_with_raw_client(Config::default()).await;
    answer_all(incoming);
    let req = raw.request(2, true);
    raw.send(&[
        Frame::Unknown {
            frame_type: 0xee,
            flags: 0,
            stream: id(0),
            length: 100,
        },
        req,
    ])
    .await;
    assert!(response_status(&mut raw, 2).await);
}

#[tokio::test]
async fn w_conn_02_second_settings_is_a_connection_error() {
    let (mut raw, incoming, conn, _h) = server_with_raw_client(Config::default()).await;
    answer_all(incoming);
    raw.send(&[Frame::Settings(Settings::default())]).await;
    let f = raw.until(|f| goaway_code(f).is_some()).await.unwrap();
    assert_eq!(goaway_code(&f), Some(ErrorCode::PROTOCOL_ERROR));
    let result = conn.await.unwrap();
    assert!(
        matches!(
            result,
            Err(weft_core::Error::Protocol(ErrorCode::PROTOCOL_ERROR))
        ),
        "{result:?}"
    );
}

#[tokio::test]
async fn w_stream_03_data_on_an_idle_stream_is_a_connection_error() {
    let (mut raw, incoming, _conn, _h) = server_with_raw_client(Config::default()).await;
    answer_all(incoming);
    raw.send(&[Frame::Data {
        stream: id(8),
        end_stream: false,
        payload: Bytes::from_static(b"x"),
    }])
    .await;
    let f = raw.until(|f| goaway_code(f).is_some()).await.unwrap();
    assert_eq!(goaway_code(&f), Some(ErrorCode::PROTOCOL_ERROR));
}

#[tokio::test]
async fn w_stream_05_frames_on_closed_streams_are_absorbed() {
    let (mut raw, incoming, _conn, _h) = server_with_raw_client(Config::default()).await;
    answer_all(incoming);
    let req = raw.request(2, true);
    raw.send(&[req]).await;
    raw.until(|f| {
        matches!(
            f,
            Frame::Data {
                end_stream: true,
                ..
            }
        )
    })
    .await
    .unwrap();
    // Stream 2 is closed; frames that crossed on the wire are absorbed.
    raw.send(&[
        Frame::Data {
            stream: id(2),
            end_stream: false,
            payload: Bytes::from_static(b"late"),
        },
        Frame::WindowUpdate {
            stream: id(2),
            increment: 10,
        },
        Frame::RstStream {
            stream: id(2),
            code: ErrorCode::CANCEL,
        },
    ])
    .await;
    let req = raw.request(4, true);
    raw.send(&[req]).await;
    let mut saw_error = false;
    let got = raw
        .until(|f| {
            saw_error |= matches!(f, Frame::RstStream { .. } | Frame::GoAway { .. });
            matches!(f, Frame::Headers { stream, .. } if stream.get() == 4)
        })
        .await;
    assert!(got.is_some());
    assert!(!saw_error, "no reset or GOAWAY in reply to late frames");
}

#[tokio::test]
async fn w_flow_03_stream_window_overrun_resets_the_stream() {
    let cfg = Config::builder()
        .initial_stream_window(1024)
        .build()
        .unwrap();
    let (mut raw, mut incoming, _conn, _h) = server_with_raw_client(cfg).await;
    tokio::spawn(async move {
        let inbound = incoming.next().await.unwrap().unwrap();
        // Hold it without reading.
        tokio::time::sleep(Duration::from_secs(60)).await;
        drop(inbound);
    });
    let req = raw.request(2, false);
    raw.send(&[
        req,
        Frame::Data {
            stream: id(2),
            end_stream: false,
            payload: Bytes::from(vec![0u8; 2000]),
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
            stream: id(2),
            code: ErrorCode::FLOW_CONTROL_ERROR
        }
    );
}

#[tokio::test]
async fn w_hpack_06_bad_block_is_a_compression_error() {
    let (mut raw, incoming, _conn, _h) = server_with_raw_client(Config::default()).await;
    answer_all(incoming);
    let bad = Frame::Headers {
        stream: id(2),
        end_stream: true,
        tunnel: false,
        prefix: weft_proto::HeadersPrefix {
            kind: 0,
            http_version: 2,
            body_codec: 0,
        },
        block: Bytes::from_static(&[0xbf]),
    };
    raw.send(&[bad]).await;
    let f = raw.until(|f| goaway_code(f).is_some()).await.unwrap();
    assert_eq!(goaway_code(&f), Some(ErrorCode::COMPRESSION_ERROR));
}

#[tokio::test]
async fn w_abuse_01_rapid_reset_is_cut_off() {
    // The application never takes requests, so every reset is of an
    // unaccepted stream: the rapid-reset signature.
    let (mut raw, _incoming, _conn, _h) = server_with_raw_client(Config::default()).await;
    let mut frames = Vec::new();
    for i in 0..250u32 {
        let stream = 2 + 2 * i;
        frames.push(raw.request(stream, true));
        frames.push(Frame::RstStream {
            stream: id(stream),
            code: ErrorCode::CANCEL,
        });
    }
    raw.send(&frames).await;
    let f = raw.until(|f| goaway_code(f).is_some()).await.unwrap();
    assert_eq!(goaway_code(&f), Some(ErrorCode::ENHANCE_YOUR_CALM));
}

#[tokio::test]
async fn browser_style_cancellations_do_not_trip_the_limits() {
    let (mut raw, incoming, _conn, _h) = server_with_raw_client(Config::default()).await;
    answer_all(incoming);
    // Hundreds of accepted, answered streams; a few cancelled mid-way.
    for i in 0..400u32 {
        let stream = 2 + 2 * i;
        let req = raw.request(stream, true);
        raw.send(&[req]).await;
        raw.until(
            |f| matches!(f, Frame::Data { stream: s, end_stream: true, .. } if s.get() == stream),
        )
        .await
        .unwrap();
        if i % 10 == 0 {
            raw.send(&[Frame::RstStream {
                stream: id(stream),
                code: ErrorCode::CANCEL,
            }])
            .await;
        }
    }
    let req = raw.request(2000, true);
    raw.send(&[req]).await;
    let mut goaway = false;
    raw.until(|f| {
        goaway |= goaway_code(f).is_some();
        matches!(f, Frame::Headers { stream, .. } if stream.get() == 2000)
    })
    .await
    .unwrap();
    assert!(!goaway);
}

#[tokio::test]
async fn w_abuse_03_junk_flood_is_cut_off() {
    let (mut raw, incoming, _conn, _h) = server_with_raw_client(Config::default()).await;
    answer_all(incoming);
    let junk: Vec<Frame> = (0..10_500)
        .map(|_| Frame::Unknown {
            frame_type: 0x77,
            flags: 0,
            stream: id(0),
            length: 0,
        })
        .collect();
    raw.send(&junk).await;
    let f = raw.until(|f| goaway_code(f).is_some()).await.unwrap();
    assert_eq!(goaway_code(&f), Some(ErrorCode::ENHANCE_YOUR_CALM));
}

#[tokio::test]
async fn w_abuse_04_ping_flood_with_unread_replies_is_cut_off() {
    let (mut raw, incoming, conn, _h) = server_with_raw_client(Config::default()).await;
    answer_all(incoming);
    // Never read the replies: the transport fills, then the reply queue. The
    // GOAWAY cannot reach a peer that does not read, so check the result.
    let pings: Vec<Frame> = (0..40_000u64)
        .map(|i| Frame::Ping {
            ack: false,
            payload: i.to_be_bytes(),
        })
        .collect();
    tokio::spawn(async move { raw.send_lossy(&pings).await });
    let result = tokio::time::timeout(Duration::from_secs(10), conn)
        .await
        .unwrap()
        .unwrap();
    assert!(
        matches!(
            result,
            Err(weft_core::Error::Protocol(ErrorCode::ENHANCE_YOUR_CALM))
        ),
        "{result:?}"
    );
}

#[tokio::test]
async fn two_phase_goaway_processes_streams_opened_during_the_notice() {
    let (mut raw, incoming, conn, handle) = server_with_raw_client(Config::default()).await;
    answer_all(incoming);
    handle.graceful_shutdown();
    let notice = raw
        .until(|f| matches!(f, Frame::GoAway { .. }))
        .await
        .unwrap();
    assert_eq!(
        notice,
        Frame::GoAway {
            last_stream_id: StreamId::MAX,
            code: ErrorCode::NO_ERROR,
            debug: Bytes::new()
        }
    );
    let Some(Frame::Ping {
        ack: false,
        payload,
    }) = raw.until(|f| matches!(f, Frame::Ping { .. })).await
    else {
        panic!("no shutdown PING")
    };
    // A request that was already in flight when the notice arrived.
    let req = raw.request(2, true);
    raw.send(&[req, Frame::Ping { ack: true, payload }]).await;
    let mut final_last = None;
    let mut answered = false;
    while let Some(f) = raw.next_frame().await {
        match f {
            Frame::GoAway { last_stream_id, .. } => final_last = Some(last_stream_id),
            Frame::Data {
                stream,
                end_stream: true,
                ..
            } if stream.get() == 2 => answered = true,
            _ => {}
        }
    }
    assert_eq!(
        final_last,
        Some(id(2)),
        "the final GOAWAY covers the in-flight stream"
    );
    assert!(answered, "the in-flight stream completed");
    assert!(conn.await.unwrap().is_ok(), "graceful close");
}
