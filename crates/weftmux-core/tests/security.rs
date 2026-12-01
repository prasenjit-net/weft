//! Security tests (DESIGN.md sections 10 and 12): each attack trips its
//! limit with the right code, and the heap stays within the section 10
//! budget while it runs. Legitimate traffic that looks similar must not.
//!
//! The whole test binary runs on a counting allocator. Tests take a lock so
//! one measurement never sees another test's allocations. Peaks are printed;
//! run with `--nocapture` to see them.

// Peaks are reported on stderr. The compressed-body attacks need zstd;
// without it their helpers go unused.
#![allow(clippy::print_stderr)]
#![cfg_attr(not(feature = "zstd"), allow(unused_imports))]

mod common;
mod measure;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use common::*;
use http_body_util::{BodyExt, Full, StreamBody};
use measure::*;
use weftmux_core::{Config, Error, Incoming};
use weftmux_proto::hpack::Field;
use weftmux_proto::{ErrorCode, Frame, HeadersPrefix, Settings, StreamId};

fn id(n: u32) -> StreamId {
    StreamId::new(n).unwrap()
}

fn rst(stream: u32, code: ErrorCode) -> Frame {
    Frame::RstStream {
        stream: id(stream),
        code,
    }
}

/// A request head with `body_codec` set to zstd.
#[cfg(feature = "zstd")]
fn compressed_post(raw: &mut RawPeer, stream: u32) -> Frame {
    let fields = vec![
        Field::new(":method", "POST"),
        Field::new(":scheme", "http"),
        Field::new(":path", "/upload"),
        Field::new(":authority", "attack.example"),
        Field::new("content-type", "text/plain"),
    ];
    let mut block = BytesMut::new();
    raw.hpack_enc.encode(&fields, &mut block);
    Frame::Headers {
        stream: id(stream),
        end_stream: false,
        tunnel: false,
        prefix: HeadersPrefix {
            kind: 0,
            http_version: 2,
            body_codec: 1,
        },
        block: block.freeze(),
    }
}

#[cfg(feature = "zstd")]
fn zstd(data: &[u8]) -> Bytes {
    let mut enc = weftmux_proto::body::BodyEncoder::new(3, 17).unwrap();
    let mut out = BytesMut::new();
    for chunk in data.chunks(MIB) {
        enc.compress(chunk, &mut out).unwrap();
    }
    enc.finish(&mut out).unwrap();
    out.freeze()
}

fn data(stream: u32, payload: Bytes, end: bool) -> Frame {
    Frame::Data {
        stream: id(stream),
        end_stream: end,
        payload,
    }
}

/// The next frame, answering keepalive PINGs on the way like a live peer.
async fn next(raw: &mut RawPeer) -> Option<Frame> {
    loop {
        match raw.next_frame().await? {
            Frame::Ping {
                ack: false,
                payload,
            } => raw.send(&[Frame::Ping { ack: true, payload }]).await,
            f => return Some(f),
        }
    }
}

/// Reads frames until `n` RST_STREAMs have arrived; returns their codes.
async fn resets(raw: &mut RawPeer, n: usize) -> Vec<(u32, ErrorCode)> {
    let mut out = Vec::new();
    while out.len() < n {
        match next(raw).await {
            Some(Frame::RstStream { stream, code }) => out.push((stream.get(), code)),
            Some(Frame::GoAway { code, .. }) => panic!("unexpected GOAWAY {code:?}"),
            Some(_) => {}
            None => panic!("connection closed after {} resets", out.len()),
        }
    }
    out
}

/// The connection is still healthy: a PING is answered.
async fn still_alive(raw: &mut RawPeer) {
    raw.send(&[Frame::Ping {
        ack: false,
        payload: *b"alive?!!",
    }])
    .await;
    let f = raw
        .until(|f| {
            assert!(goaway_code(f).is_none(), "unexpected {f:?}");
            matches!(f, Frame::Ping { ack: true, .. })
        })
        .await;
    assert!(f.is_some(), "the connection closed");
}

// ------------------------------------------------------------- resets

#[test]
fn w_abuse_01_rapid_reset_within_budget() {
    run(false, async {
        let (mut raw, _incoming, _conn, _h) = server_with_raw_client(Config::default()).await;
        let meter = Meter::start();
        // Open and reset streams the application never takes, in batches, until
        // the connection is cut off.
        let mut stream = 2u32;
        for _ in 0..50 {
            let mut batch = Vec::with_capacity(200);
            for _ in 0..100 {
                batch.push(raw.request(stream, false));
                batch.push(rst(stream, ErrorCode::CANCEL));
                stream += 2;
            }
            raw.send_lossy(&batch).await;
        }
        let f = raw.until(|f| goaway_code(f).is_some()).await.unwrap();
        assert_eq!(goaway_code(&f), Some(ErrorCode::ENHANCE_YOUR_CALM));
        meter.check("rapid reset", 2 * MIB);
    });
}

/// Answers each request with a head, then ten body chunks over a second.
fn answer_slowly(mut incoming: Incoming) {
    tokio::spawn(async move {
        while let Some(Ok(inbound)) = incoming.next().await {
            tokio::spawn(async move {
                let chunks = (0..10).map(|_| {
                    Ok::<_, std::convert::Infallible>(http_body::Frame::data(Bytes::from_static(
                        &[b'.'; 512],
                    )))
                });
                let body = StreamBody::new(Ticker::new(chunks.collect()));
                let res = http::Response::builder()
                    .header("content-type", "text/event-stream")
                    .body(body)
                    .unwrap();
                let _ = inbound.responder.send_response(res).await;
            });
        }
    });
}

/// Yields its items 100 ms apart.
struct Ticker<T> {
    items: std::collections::VecDeque<T>,
    sleep: std::pin::Pin<Box<tokio::time::Sleep>>,
}

impl<T> Ticker<T> {
    fn new(items: Vec<T>) -> Self {
        Self {
            items: items.into(),
            sleep: Box::pin(tokio::time::sleep(Duration::from_millis(100))),
        }
    }
}

impl<T: Unpin> futures_core::Stream for Ticker<T> {
    type Item = T;
    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<T>> {
        std::task::ready!(self.sleep.as_mut().poll(cx));
        let next = tokio::time::Instant::now() + Duration::from_millis(100);
        self.sleep.as_mut().reset(next);
        std::task::Poll::Ready(self.items.pop_front())
    }
}

use std::future::Future as _;

#[test]
fn w_abuse_02_browser_cancellation_bursts_are_not_attacks() {
    run(true, async {
        // A browser-like peer: it grants plenty of connection credit.
        let (mut raw, incoming) =
            server_with_client(Config::default(), Settings::default(), 1 << 30).await;
        answer_slowly(incoming);
        let meter = Meter::start();
        // Twenty page loads, one a second. Each opens 100 streaming requests,
        // then navigates away from 30 of them once they are answered, and
        // cancels 10 prefetches before the server could even take them.
        let mut next_id = 2u32;
        for _ in 0..20 {
            let first = next_id;
            let mut burst = Vec::new();
            for _ in 0..100 {
                burst.push(raw.request(next_id, true));
                next_id += 2;
            }
            raw.send(&burst).await;
            let mut answered = std::collections::HashSet::new();
            raw.until(|f| {
                assert!(goaway_code(f).is_none(), "{f:?}");
                if let Frame::Headers { stream, .. } = f {
                    answered.insert(stream.get());
                }
                answered.len() == 100
            })
            .await
            .unwrap();
            let cancels: Vec<Frame> = (0..30)
                .map(|i| rst(first + 2 * i, ErrorCode::CANCEL))
                .collect();
            raw.send(&cancels).await;
            let mut prefetch = Vec::new();
            for _ in 0..10 {
                prefetch.push(raw.request(next_id, true));
                prefetch.push(rst(next_id, ErrorCode::CANCEL));
                next_id += 2;
            }
            raw.send(&prefetch).await;
            let deadline = tokio::time::Instant::now() + Duration::from_secs(1);
            while let Ok(Some(f)) = tokio::time::timeout_at(deadline, raw.next_frame()).await {
                assert!(goaway_code(&f).is_none(), "{f:?}");
            }
        }
        still_alive(&mut raw).await;
        meter.check("browser cancellation bursts", 8 * MIB);
    });
}

// ------------------------------------------------------------- floods

#[test]
fn w_abuse_04_ping_flood_within_budget() {
    run(false, async {
        let (mut raw, incoming, conn, _h) = server_with_raw_client(Config::default()).await;
        answer_all(incoming);
        let meter = Meter::start();
        // Never read the acknowledgements.
        tokio::spawn(async move {
            for batch in 0..100u64 {
                let pings: Vec<Frame> = (0..1000u64)
                    .map(|i| Frame::Ping {
                        ack: false,
                        payload: (batch * 1000 + i).to_be_bytes(),
                    })
                    .collect();
                raw.send_lossy(&pings).await;
            }
            raw
        });
        let result = tokio::time::timeout(Duration::from_secs(10), conn)
            .await
            .unwrap()
            .unwrap();
        assert!(
            matches!(result, Err(Error::Protocol(ErrorCode::ENHANCE_YOUR_CALM))),
            "{result:?}"
        );
        meter.check("ping flood", 2 * MIB);
    });
}

#[test]
fn w_abuse_04_refused_stream_flood_with_unread_replies() {
    run(false, async {
        let cfg = Config::builder().accept_queue(1).build().unwrap();
        let (mut raw, _incoming, conn, _h) = server_with_raw_client(cfg).await;
        let meter = Meter::start();
        // Each HEADERS past the accept queue provokes a REFUSED_STREAM the
        // attacker never reads; the replies may not pile up without bound.
        tokio::spawn(async move {
            let mut stream = 2u32;
            for _ in 0..200 {
                let batch: Vec<Frame> = (0..500)
                    .map(|_| {
                        let f = raw.request(stream, true);
                        stream += 2;
                        f
                    })
                    .collect();
                raw.send_lossy(&batch).await;
            }
            raw
        });
        let result = tokio::time::timeout(Duration::from_secs(20), conn)
            .await
            .unwrap()
            .unwrap();
        assert!(
            matches!(result, Err(Error::Protocol(ErrorCode::ENHANCE_YOUR_CALM))),
            "{result:?}"
        );
        meter.check("refused-stream flood", 2 * MIB);
    });
}

#[test]
fn w_abuse_03_control_frame_flood_on_a_closed_stream() {
    run(false, async {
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
        let meter = Meter::start();
        // Stream 2 is closed: these are all absorbed, so all junk.
        for batch in 0..12u64 {
            let mut frames = Vec::with_capacity(1000);
            for i in 0..1000u64 {
                frames.push(match i % 3 {
                    0 => Frame::Ping {
                        ack: true,
                        payload: (batch * 1000 + i).to_be_bytes(),
                    },
                    1 => Frame::WindowUpdate {
                        stream: id(2),
                        increment: 1,
                    },
                    _ => rst(2, ErrorCode::CANCEL),
                });
            }
            raw.send_lossy(&frames).await;
        }
        let f = raw.until(|f| goaway_code(f).is_some()).await.unwrap();
        assert_eq!(goaway_code(&f), Some(ErrorCode::ENHANCE_YOUR_CALM));
        meter.check("control-frame flood", 2 * MIB);
    });
}

#[test]
fn w_abuse_03_junk_frames_with_payloads_are_not_buffered() {
    run(false, async {
        let (mut raw, incoming, _conn, _h) = server_with_raw_client(Config::default()).await;
        answer_all(incoming);
        let meter = Meter::start();
        // 10,500 unknown frames of 4 KiB each: 41 MiB the driver must skip.
        // Small batches keep the attacker's own buffers out of the reading.
        for _ in 0..105 {
            let junk: Vec<Frame> = (0..100)
                .map(|_| Frame::Unknown {
                    frame_type: 0x77,
                    flags: 0,
                    stream: StreamId::ZERO,
                    length: 4096,
                })
                .collect();
            raw.send_lossy(&junk).await;
        }
        let f = raw.until(|f| goaway_code(f).is_some()).await.unwrap();
        assert_eq!(goaway_code(&f), Some(ErrorCode::ENHANCE_YOUR_CALM));
        meter.check("junk flood", 2 * MIB);
    });
}

// ------------------------------------------------------------- credit

/// The library as server; the raw client grants the given credit only.
async fn server_with_stingy_client(
    stream_window: u32,
    conn_window_update: u32,
) -> (RawPeer, Incoming) {
    let settings = Settings {
        initial_stream_window: stream_window,
        ..Settings::default()
    };
    server_with_client(Config::default(), settings, conn_window_update).await
}

#[test]
fn w_flow_07_zero_stream_window_stall_within_budget() {
    run(true, async {
        let (mut raw, incoming) = server_with_stingy_client(1024, 1 << 30).await;
        answer_lazily(incoming, "application/octet-stream", 256 * KIB);
        let meter = Meter::start();
        let reqs: Vec<Frame> = (0..100).map(|i| raw.request(2 + 2 * i, true)).collect();
        raw.send(&reqs).await;
        // The peer never grants stream credit past the first 1 KiB. After the
        // credit-stall timeout every stream is cancelled.
        let got = resets(&mut raw, 100).await;
        assert!(got.iter().all(|(_, c)| *c == ErrorCode::CANCEL), "{got:?}");
        still_alive(&mut raw).await;
        // At most 64 KiB per stream may sit in the driver's send buffers, and
        // the application has at most one more chunk in hand.
        meter.check(
            "zero stream window",
            100 * 64 * KIB + 100 * 16 * KIB + 2 * MIB,
        );
    });
}

#[test]
fn w_flow_07_withheld_connection_credit_stalls_too() {
    run(true, async {
        // Stream credit is plentiful; connection credit stays at the protocol
        // default and is never topped up.
        let (mut raw, incoming) = server_with_stingy_client(512 * 1024, 0).await;
        answer_lazily(incoming, "application/octet-stream", 256 * KIB);
        let meter = Meter::start();
        let reqs: Vec<Frame> = (0..20).map(|i| raw.request(2 + 2 * i, true)).collect();
        raw.send(&reqs).await;
        let got = resets(&mut raw, 20).await;
        assert!(got.iter().all(|(_, c)| *c == ErrorCode::CANCEL), "{got:?}");
        still_alive(&mut raw).await;
        meter.check(
            "withheld connection credit",
            20 * 256 * KIB + 20 * 64 * KIB + 2 * MIB,
        );
    });
}

#[test]
fn w_flow_06_application_that_stops_reading_within_budget() {
    run(true, async {
        let (mut raw, mut incoming, _conn, _h) = server_with_raw_client(Config::default()).await;
        // Accept every upload and never read it.
        let held = Arc::new(std::sync::Mutex::new(Vec::new()));
        let h2 = held.clone();
        tokio::spawn(async move {
            while let Some(Ok(inbound)) = incoming.next().await {
                h2.lock().unwrap().push(inbound);
            }
        });
        let meter = Meter::start();
        // 31 uploads of a full 512 KiB stream window: 15.5 MiB of the 16 MiB
        // connection window, all buffered and unread.
        let chunk = Bytes::from(vec![7u8; 16 * KIB]);
        for s in 0..31u32 {
            let stream = 2 + 2 * s;
            let mut frames = vec![raw.request(stream, false)];
            for _ in 0..32 {
                frames.push(data(stream, chunk.clone(), false));
            }
            raw.send(&frames).await;
        }
        // Credit reclaim resets the stream holding the most unread bytes, and
        // the connection window opens again.
        let mut reclaimed = false;
        let mut credit = 0u64;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(120);
        while !(reclaimed && credit > 0) {
            match tokio::time::timeout_at(deadline, raw.next_frame()).await {
                Ok(Some(Frame::RstStream { code, .. })) => {
                    assert_eq!(code, ErrorCode::CANCEL);
                    reclaimed = true;
                }
                Ok(Some(Frame::WindowUpdate { stream, increment })) if stream.is_zero() => {
                    credit += u64::from(increment);
                }
                Ok(Some(f)) => assert!(goaway_code(&f).is_none(), "{f:?}"),
                other => panic!("no reclaim: {other:?}"),
            }
        }
        // Buffered inbound bytes are bounded by the connection window.
        meter.check("unread uploads", 16 * MIB + 2 * MIB);
        drop(held);
    });
}

// ------------------------------------------------------------- bombs

/// An HPACK integer with an `n`-bit prefix and the given high bits.
fn hpack_int(out: &mut Vec<u8>, high: u8, n: u32, mut v: usize) {
    let max = (1usize << n) - 1;
    if v < max {
        out.push(high | v as u8);
        return;
    }
    out.push(high | max as u8);
    v -= max;
    while v >= 128 {
        out.push((v % 128) as u8 | 0x80);
        v /= 128;
    }
    out.push(v as u8);
}

#[test]
fn w_hpack_05_expansion_bomb_is_a_stream_error_within_budget() {
    run(false, async {
        let (mut raw, incoming, _conn, _h) = server_with_raw_client(Config::default()).await;
        answer_all(incoming);
        let meter = Meter::start();
        // One 4 KiB table entry, then 4,000 one-byte references to it: about
        // 16 MB of decoded fields from an 8 KB block.
        let mut block = vec![0x82, 0x86, 0x84]; // GET, http, /
        block.push(0x01); // :authority, literal without indexing
        hpack_int(&mut block, 0, 7, 1);
        block.push(b'x');
        block.push(0x40); // literal with incremental indexing, new name
        hpack_int(&mut block, 0, 7, 6);
        block.extend_from_slice(b"x-bomb");
        hpack_int(&mut block, 0, 7, 4000);
        block.extend(std::iter::repeat_n(b'b', 4000));
        block.extend(std::iter::repeat_n(0x80 | 62, 4000)); // indexed: the entry
        raw.send(&[Frame::Headers {
            stream: id(2),
            end_stream: true,
            tunnel: false,
            prefix: HeadersPrefix {
                kind: 0,
                http_version: 2,
                body_codec: 0,
            },
            block: Bytes::from(block),
        }])
        .await;
        let got = resets(&mut raw, 1).await;
        assert_eq!(got, vec![(2, ErrorCode::HEAD_TOO_LARGE)]);
        still_alive(&mut raw).await;
        meter.check("HPACK bomb", MIB);
    });
}

/// Reads every upload to the end, counting bytes; records body errors.
#[cfg(feature = "zstd")]
fn drain_all(mut incoming: Incoming, errors: Arc<AtomicUsize>) {
    tokio::spawn(async move {
        while let Some(Ok(inbound)) = incoming.next().await {
            let errors = errors.clone();
            tokio::spawn(async move {
                let mut body = inbound.request.into_body();
                while let Some(frame) = body.frame().await {
                    if frame.is_err() {
                        errors.fetch_add(1, Ordering::Relaxed);
                        return;
                    }
                }
                let _ = inbound
                    .responder
                    .send_response(http::Response::new(Full::new(Bytes::from_static(b"ok"))))
                    .await;
            });
        }
    });
}

#[cfg(feature = "zstd")]
#[test]
fn w_body_04_decompression_bomb_is_a_stream_error_within_budget() {
    run(false, async {
        let bomb = zstd(&vec![0u8; 256 * MIB]);
        assert!(bomb.len() < 64 * KIB, "{} bytes", bomb.len());
        let (mut raw, incoming, _conn, _h) = server_with_raw_client(Config::default()).await;
        let errors = Arc::new(AtomicUsize::new(0));
        drain_all(incoming, errors.clone());
        let meter = Meter::start();
        let head = compressed_post(&mut raw, 2);
        let mut frames = vec![head];
        let mut rest = bomb.clone();
        while !rest.is_empty() {
            let piece = rest.split_to(rest.len().min(16 * KIB));
            frames.push(data(2, piece, rest.is_empty()));
        }
        raw.send(&frames).await;
        let got = resets(&mut raw, 1).await;
        assert_eq!(got, vec![(2, ErrorCode::COMPRESSION_ERROR)]);
        still_alive(&mut raw).await;
        assert_eq!(errors.load(Ordering::Relaxed), 1);
        // The application reads one 64 KiB chunk at a time; the decoder never
        // inflates more than the ratio allows.
        meter.check("decompression bomb", 2 * MIB);
    });
}

#[cfg(feature = "zstd")]
#[test]
fn decoder_context_exhaustion_is_refused_within_budget() {
    run(false, async {
        let text = text(2 * MIB);
        let frame = zstd(&text);
        let half = frame.slice(..frame.len() / 2);
        let (mut raw, incoming, _conn, _h) = server_with_raw_client(Config::default()).await;
        let errors = Arc::new(AtomicUsize::new(0));
        drain_all(incoming, errors.clone());
        let meter = Meter::start();
        // Seventeen compressed uploads that never finish: sixteen hold decoder
        // contexts, the seventeenth is over MAX_COMPRESSED_STREAMS.
        for s in 0..17u32 {
            let stream = 2 + 2 * s;
            let head = compressed_post(&mut raw, stream);
            let mut frames = vec![head];
            let mut rest = half.clone();
            while !rest.is_empty() {
                let piece = rest.split_to(rest.len().min(16 * KIB));
                frames.push(data(stream, piece, false));
            }
            raw.send(&frames).await;
        }
        let got = resets(&mut raw, 1).await;
        assert_eq!(got, vec![(34, ErrorCode::PROTOCOL_ERROR)]);
        still_alive(&mut raw).await;
        // Section 10: 16 contexts at about 0.3 MiB each, plus the compressed
        // bytes in flight and decoded chunks the application is reading.
        meter.check("decoder contexts", 16 * MIB / 2 + 2 * MIB);
    });
}

// ------------------------------------------------------------- heads

#[test]
fn accept_queue_of_large_heads_within_budget() {
    run(false, async {
        let (mut raw, _incoming, _conn, _h) = server_with_raw_client(Config::default()).await;
        let meter = Meter::start();
        // 300 requests with about 15 KiB of headers each; the application takes
        // none. 256 wait in the accept queue, the rest are refused.
        let value = "v".repeat(1400);
        let mut refused = 0;
        for s in 0..300u32 {
            let mut fields = vec![
                Field::new(":method", "GET"),
                Field::new(":scheme", "http"),
                Field::new(":path", format!("/{s}")),
                Field::new(":authority", "attack.example"),
            ];
            for h in 0..10 {
                fields.push(Field::sensitive(format!("x-filler-{h}"), value.clone()));
            }
            let mut block = BytesMut::new();
            raw.hpack_enc.encode(&fields, &mut block);
            raw.send(&[Frame::Headers {
                stream: id(2 + 2 * s),
                end_stream: true,
                tunnel: false,
                prefix: HeadersPrefix {
                    kind: 0,
                    http_version: 2,
                    body_codec: 0,
                },
                block: block.freeze(),
            }])
            .await;
        }
        while refused < 300 - 256 {
            match raw.next_frame().await {
                Some(Frame::RstStream { code, .. }) => {
                    assert_eq!(code, ErrorCode::REFUSED_STREAM);
                    refused += 1;
                }
                Some(f) => assert!(goaway_code(&f).is_none(), "{f:?}"),
                None => panic!("closed"),
            }
        }
        still_alive(&mut raw).await;
        // Section 10 budgets 256 x 16 KiB = 4 MiB for queued heads; decoded
        // heads carry some overhead on top of their counted size.
        meter.check("accept queue of large heads", 6 * MIB);
    });
}
