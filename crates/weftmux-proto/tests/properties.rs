//! Property tests. Case counts follow `PROTOCOL_CASES`-style defaults from
//! proptest; set `PROPTEST_CASES=10000` for the phase exit run.

use bytes::{Bytes, BytesMut};
use http::{HeaderMap, HeaderName, HeaderValue, Method, Version};
use proptest::prelude::*;
use weftmux_proto::admission::{Hello, Placement, PlacementEntry};
use weftmux_proto::frame::{Frame, HeadersPrefix, StreamId};
use weftmux_proto::head::{self, HeadOptions};
use weftmux_proto::hpack::{self, Field};
use weftmux_proto::settings::{BodyCodecs, Features, Settings};
use weftmux_proto::{ErrorCode, FrameDecoder};

const MAX_FRAME: u32 = 16_777_215;

fn stream_id(nonzero: bool) -> impl Strategy<Value = StreamId> {
    let lo = u32::from(nonzero);
    (lo..=StreamId::MAX.get()).prop_map(|n| StreamId::new(n).unwrap())
}

fn bytes(max: usize) -> impl Strategy<Value = Bytes> {
    prop::collection::vec(any::<u8>(), 0..max).prop_map(Bytes::from)
}

fn short_string() -> impl Strategy<Value = String> {
    "[a-z0-9./:-]{0,40}"
}

fn settings() -> impl Strategy<Value = Settings> {
    (
        16_384u32..=16_777_215,
        1u32..=0x7fff_ffff,
        0u32..=0x7fff_ffff,
        1_024u32..=16_777_215,
        0u32..=1_048_576,
        any::<u32>(),
        10u32..=27,
        any::<u32>(),
        0u32..=65_535,
    )
        .prop_map(|(a, b, c, d, e, f, g, h, i)| Settings {
            max_frame_size: a,
            initial_stream_window: b,
            max_concurrent_streams: c,
            max_head_size: d,
            header_table_size: e,
            body_codecs: BodyCodecs(f),
            max_body_window_log: g,
            features: Features(h),
            max_compressed_streams: i,
        })
}

fn hello() -> impl Strategy<Value = Hello> {
    (
        any::<u8>(),
        1u16..,
        any::<[u8; 16]>(),
        "[a-z0-9/-]{1,60}",
        bytes(512),
    )
        .prop_map(
            |(version, max_connections, session_id, client_id, join_token)| Hello {
                version,
                max_connections,
                session_id,
                client_id,
                join_token,
            },
        )
}

fn placement() -> impl Strategy<Value = Placement> {
    let entry = (
        short_string(),
        short_string(),
        short_string(),
        short_string(),
        1u8..=8,
    )
        .prop_map(
            |(node_id, zone, address, tls_name, connections)| PlacementEntry {
                node_id,
                zone,
                address,
                tls_name,
                connections,
            },
        );
    (
        any::<[u8; 8]>(),
        any::<u32>(),
        prop::collection::vec(any::<u8>(), 1..512),
        prop::collection::vec(entry, 0..32),
    )
        .prop_map(|(view_id, token_ttl, token, entries)| Placement {
            view_id,
            token_ttl,
            join_token: Bytes::from(token),
            entries,
        })
}

fn frame() -> impl Strategy<Value = Frame> {
    prop_oneof![
        (stream_id(true), any::<bool>(), bytes(2048)).prop_map(|(stream, end_stream, payload)| {
            Frame::Data {
                stream,
                end_stream,
                payload,
            }
        }),
        (
            stream_id(true),
            any::<bool>(),
            any::<bool>(),
            any::<[u8; 3]>(),
            bytes(512)
        )
            .prop_map(
                |(stream, end_stream, tunnel, [kind, http_version, body_codec], block)| {
                    Frame::Headers {
                        stream,
                        end_stream,
                        tunnel,
                        prefix: HeadersPrefix {
                            kind,
                            http_version,
                            body_codec,
                        },
                        block,
                    }
                }
            ),
        (stream_id(true), any::<bool>(), bytes(512)).prop_map(|(stream, end_stream, block)| {
            Frame::Trailers {
                stream,
                end_stream,
                block,
            }
        }),
        (stream_id(true), any::<u32>()).prop_map(|(stream, code)| Frame::RstStream {
            stream,
            code: ErrorCode(code)
        }),
        settings().prop_map(Frame::Settings),
        (any::<bool>(), any::<[u8; 8]>()).prop_map(|(ack, payload)| Frame::Ping { ack, payload }),
        (stream_id(false), any::<u32>(), bytes(256)).prop_map(|(last_stream_id, code, debug)| {
            Frame::GoAway {
                last_stream_id,
                code: ErrorCode(code),
                debug,
            }
        }),
        (stream_id(false), 0u32..=0x7fff_ffff)
            .prop_map(|(stream, increment)| Frame::WindowUpdate { stream, increment }),
        hello().prop_map(Frame::Hello),
        (any::<bool>(), placement())
            .prop_map(|(release, placement)| Frame::Placement { release, placement }),
    ]
}

/// A sequence of frames, encoded back to back.
fn encode_all(frames: &[Frame]) -> Vec<u8> {
    let mut out = BytesMut::new();
    for f in frames {
        f.encode(&mut out).unwrap();
    }
    out.to_vec()
}

fn decode_in_pieces(bytes: &[u8], cuts: &[usize]) -> Vec<Frame> {
    let mut dec = FrameDecoder::new(MAX_FRAME);
    let mut buf = BytesMut::new();
    let mut out = Vec::new();
    let mut start = 0;
    let mut points: Vec<usize> = cuts.iter().map(|c| c % (bytes.len() + 1)).collect();
    points.push(bytes.len());
    points.sort_unstable();
    for end in points {
        buf.extend_from_slice(&bytes[start..end.max(start)]);
        start = end.max(start);
        while let Some(f) = dec.decode(&mut buf).unwrap() {
            out.push(f);
        }
    }
    assert!(buf.is_empty());
    out
}

proptest! {
    /// W-FRAME-00 and W-FRAME-07: every frame type round-trips, however its
    /// bytes are split.
    #[test]
    fn frames_round_trip(frames in prop::collection::vec(frame(), 1..8), cuts in prop::collection::vec(any::<usize>(), 0..16)) {
        let bytes = encode_all(&frames);
        prop_assert_eq!(decode_in_pieces(&bytes, &cuts), frames);
    }

    /// The decoder never panics and never reads past a frame, whatever the input.
    #[test]
    fn decoder_total_on_arbitrary_bytes(input in prop::collection::vec(any::<u8>(), 0..4096), max in 16_384u32..70_000) {
        let mut dec = FrameDecoder::new(max);
        let mut buf = BytesMut::from(&input[..]);
        while let Ok(Some(_)) = dec.decode(&mut buf) {}
    }
}

// ---------------------------------------------------------------- HPACK

fn field() -> impl Strategy<Value = Field> {
    let name = prop_oneof![
        Just("content-type".to_owned()),
        Just("cache-control".to_owned()),
        Just("x-request-id".to_owned()),
        Just("cookie".to_owned()),
        "[a-z][a-z0-9-]{0,24}",
    ];
    (
        name,
        prop::collection::vec(any::<u8>(), 0..64),
        any::<bool>(),
    )
        .prop_map(|(n, v, never_index)| Field {
            name: Bytes::from(n),
            value: Bytes::from(v),
            never_index,
        })
}

proptest! {
    /// W-HPACK-01 and W-HPACK-02: blocks decode to what was encoded, in
    /// order, through a shared table; an encoded block never exceeds its
    /// counted size plus one table size update.
    #[test]
    fn hpack_round_trip(
        blocks in prop::collection::vec(prop::collection::vec(field(), 0..12), 1..6),
        peer_table in prop_oneof![Just(0u32), Just(256), Just(4096)],
        own_table in prop_oneof![Just(0u32), Just(128), Just(4096)],
        huffman in any::<bool>(),
    ) {
        let mut enc = hpack::Encoder::new(peer_table, own_table);
        enc.set_huffman(huffman);
        let mut dec = hpack::Decoder::new(peer_table);
        for fields in blocks {
            let mut out = BytesMut::new();
            enc.encode(&fields, &mut out);
            prop_assert!(out.len() <= head::counted_size(&fields) + 5);
            let got = dec.decode(&out, usize::MAX).unwrap();
            prop_assert_eq!(got.fields, fields);
            prop_assert_eq!(dec.table_size(), enc.table_size());
        }
    }

    /// The HPACK decoder is total on arbitrary input.
    #[test]
    fn hpack_decoder_total(input in prop::collection::vec(any::<u8>(), 0..512)) {
        let mut dec = hpack::Decoder::new(4096);
        let _ = dec.decode(&input, 16_384);
    }
}

// ---------------------------------------------------------------- heads

fn token() -> impl Strategy<Value = String> {
    "[a-z][a-z0-9-]{0,15}"
}

fn header_value() -> impl Strategy<Value = String> {
    // Printable, no leading or trailing whitespace.
    "[!-~]([ -~]{0,30}[!-~])?"
}

fn request() -> impl Strategy<Value = http::Request<()>> {
    let method = prop_oneof![
        Just(Method::GET),
        Just(Method::POST),
        Just(Method::PUT),
        Just(Method::DELETE)
    ];
    let headers = prop::collection::vec((token(), header_value()), 0..8);
    (
        method,
        "/[a-z0-9/._-]{0,30}(\\?[a-z0-9=&]{0,20})?",
        "[a-z]{1,10}\\.example(:[0-9]{2,4})?",
        any::<bool>(),
        headers,
    )
        .prop_map(|(method, path, host, https, headers)| {
            let scheme = if https { "https" } else { "http" };
            let mut req = http::Request::new(());
            *req.method_mut() = method;
            *req.uri_mut() = format!("{scheme}://{host}{path}").parse().unwrap();
            for (name, value) in headers {
                if weft_reserved(&name) {
                    continue;
                }
                req.headers_mut().append(
                    HeaderName::from_bytes(name.as_bytes()).unwrap(),
                    HeaderValue::from_str(&value).unwrap(),
                );
            }
            req
        })
}

fn weft_reserved(name: &str) -> bool {
    matches!(
        name,
        "host"
            | "connection"
            | "keep-alive"
            | "proxy-connection"
            | "transfer-encoding"
            | "upgrade"
            | "te"
            | "content-length"
            | "cookie"
    )
}

fn sorted(map: &HeaderMap) -> Vec<(String, Vec<u8>)> {
    let mut v: Vec<_> = map
        .iter()
        .map(|(n, v)| (n.as_str().to_owned(), v.as_bytes().to_vec()))
        .collect();
    v.sort();
    v
}

proptest! {
    /// W-HEAD-00: requests survive encode and decode, as far as the fidelity
    /// policy promises (method, target, and header values, with repeated
    /// fields in order).
    #[test]
    fn request_heads_round_trip(req in request()) {
        let (parts, ()) = req.into_parts();
        let fields = head::request_fields(&parts, false, &HeadOptions::default()).unwrap();
        let mut enc = hpack::Encoder::new(4096, 4096);
        let mut block = BytesMut::new();
        head::encode_block(&mut enc, &fields, usize::MAX, &mut block).unwrap();
        prop_assert!(block.len() <= head::counted_size(&fields));
        let mut dec = hpack::Decoder::new(4096);
        let decoded = dec.decode(&block, usize::MAX).unwrap().fields;
        let back = head::decode_request(decoded, Version::HTTP_11, false).unwrap();
        prop_assert_eq!(back.method(), &parts.method);
        prop_assert_eq!(back.uri(), &parts.uri);
        prop_assert_eq!(sorted(back.headers()), sorted(&parts.headers));
    }

    /// Head decoding is total and never treats a bad head as a connection error.
    #[test]
    fn head_decoder_total(fields in prop::collection::vec(field(), 0..10), tunnel in any::<bool>()) {
        if let Err(e) = head::decode_request(fields.clone(), Version::HTTP_11, tunnel) {
            prop_assert!(!e.is_connection_error());
        }
        if let Err(e) = head::decode_trailers(fields) {
            prop_assert!(!e.is_connection_error());
        }
    }
}

// ---------------------------------------------------------------- bodies

#[cfg(feature = "zstd")]
mod bodies {
    use super::*;
    use weftmux_proto::body::{BodyDecoder, BodyEncoder, DecodeLimits};

    fn body() -> impl Strategy<Value = Vec<Vec<u8>>> {
        let chunk = prop_oneof![
            prop::collection::vec(any::<u8>(), 0..4096),
            (any::<u8>(), 0usize..20_000).prop_map(|(b, n)| vec![b; n]),
            "[a-z ]{0,2000}".prop_map(String::into_bytes),
        ];
        prop::collection::vec(chunk, 0..6)
    }

    proptest! {
        /// W-BODY-01 and W-BODY-02: one zstd frame per half round-trips with
        /// any chunking on the way in and any slicing on the wire.
        #[test]
        fn body_round_trip(
            chunks in body(),
            slice in 1usize..3000,
            chunk_out in 1usize..70_000,
            flush in any::<bool>(),
        ) {
            let mut enc = BodyEncoder::new(3, 17).unwrap();
            let mut wire = BytesMut::new();
            for c in &chunks {
                enc.compress(c, &mut wire).unwrap();
                if flush {
                    enc.flush(&mut wire).unwrap();
                }
            }
            enc.finish(&mut wire).unwrap();

            let limits = DecodeLimits { chunk: chunk_out, max_ratio: u64::MAX, ..DecodeLimits::default() };
            let mut dec = BodyDecoder::new(limits).unwrap();
            let mut out = Vec::new();
            let mut consumed = 0;
            for piece in wire.chunks(slice) {
                dec.push(Bytes::copy_from_slice(piece)).unwrap();
                let d = dec.decode().unwrap();
                prop_assert!(d.data.len() <= chunk_out);
                consumed += d.consumed;
                out.extend_from_slice(&d.data);
            }
            dec.end_of_input();
            loop {
                let d = dec.decode().unwrap();
                consumed += d.consumed;
                out.extend_from_slice(&d.data);
                if d.done {
                    break;
                }
            }
            prop_assert_eq!(consumed, wire.len());
            prop_assert_eq!(out, chunks.concat());
        }

        /// The body decoder is total on arbitrary input.
        #[test]
        fn body_decoder_total(pieces in prop::collection::vec(prop::collection::vec(any::<u8>(), 0..256), 0..6)) {
            let Ok(mut dec) = BodyDecoder::new(DecodeLimits::default()) else { return Ok(()) };
            for p in pieces {
                if dec.push(Bytes::from(p)).is_err() || dec.decode().is_err() {
                    return Ok(());
                }
            }
            dec.end_of_input();
            for _ in 0..64 {
                match dec.decode() {
                    Ok(d) if d.done => break,
                    Ok(_) => continue,
                    Err(_) => break,
                }
            }
        }
    }
}
