//! Every vector in `spec/vectors/`, checked in both directions.

mod support;

use bytes::{Bytes, BytesMut};
use http::{Method, Version};
use weftmux_proto::admission::{Hello, Placement, PlacementEntry};
use weftmux_proto::frame::{self, Frame, HeadersPrefix, StreamId};
use weftmux_proto::head::{self, HeadOptions, HeadPrefix};
use weftmux_proto::hpack::{self, Field};
use weftmux_proto::settings::{BodyCodecs, Settings};
use weftmux_proto::{ErrorCode, FrameDecoder};

fn id(n: u32) -> StreamId {
    StreamId::new(n).unwrap()
}

fn expected_frame(name: &str) -> Frame {
    match name {
        "settings-max-frame-size-65536-zstd" => Frame::Settings(Settings {
            max_frame_size: 65_536,
            body_codecs: BodyCodecs::ZSTD,
            ..Settings::default()
        }),
        "window-update-connection-1mib" => Frame::WindowUpdate {
            stream: StreamId::ZERO,
            increment: 1 << 20,
        },
        "ping" => Frame::Ping {
            ack: false,
            payload: [1, 2, 3, 4, 5, 6, 7, 8],
        },
        "headers-request-get-end-stream" => Frame::Headers {
            stream: id(2),
            end_stream: true,
            tunnel: false,
            prefix: HeadersPrefix {
                kind: 0,
                http_version: 2,
                body_codec: 0,
            },
            block: Bytes::from_static(&[
                0x82, 0x86, 0x84, 0x41, 0x0f, b'w', b'w', b'w', b'.', b'e', b'x', b'a', b'm', b'p',
                b'l', b'e', b'.', b'c', b'o', b'm',
            ]),
        },
        "data-end-stream-hi" => Frame::Data {
            stream: id(4),
            end_stream: true,
            payload: Bytes::from_static(b"hi"),
        },
        "rst-stream-cancel" => Frame::RstStream {
            stream: id(3),
            code: ErrorCode::CANCEL,
        },
        "goaway-notice" => Frame::GoAway {
            last_stream_id: StreamId::MAX,
            code: ErrorCode::NO_ERROR,
            debug: Bytes::new(),
        },
        "hello" => Frame::Hello(Hello {
            version: 1,
            max_connections: 8,
            session_id: [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15],
            client_id: "orders-svc/7".into(),
            join_token: Bytes::new(),
        }),
        "placement-release" => Frame::Placement {
            release: true,
            placement: Placement {
                view_id: [0x11, 0x12, 0x13, 0x14, 0x15, 0x16, 0x17, 0x18],
                token_ttl: 600,
                join_token: Bytes::from_static(b"tok"),
                entries: vec![PlacementEntry {
                    node_id: "n2".into(),
                    zone: "z1".into(),
                    address: "n2.example:7443".into(),
                    tls_name: "n2.example".into(),
                    connections: 1,
                }],
            },
        },
        other => panic!("no expectation for vector {other}"),
    }
}

#[test]
fn w_conn_01_preface_vector() {
    let vectors = support::load("frames.txt");
    assert_eq!(vectors["preface"].bytes(), frame::PREFACE);
}

#[test]
fn w_frame_00_section_4_vectors_decode_and_encode() {
    let vectors = support::load("frames.txt");
    let mut checked = 0;
    for (name, vector) in &vectors {
        if name == "preface" {
            continue;
        }
        let bytes = vector.bytes();
        let expected = expected_frame(name);

        let mut buf = BytesMut::from(&bytes[..]);
        let decoded = FrameDecoder::new(65_536).decode(&mut buf).unwrap().unwrap();
        assert_eq!(decoded, expected, "decode {name}");
        assert!(buf.is_empty(), "decode {name} left bytes");

        let mut out = BytesMut::new();
        expected.encode(&mut out).unwrap();
        assert_eq!(&out[..], &bytes[..], "encode {name}");
        checked += 1;
    }
    assert_eq!(checked, 9);
}

#[test]
fn w_head_00_headers_vector_maps_to_a_request() {
    let vectors = support::load("frames.txt");
    let bytes = vectors["headers-request-get-end-stream"].bytes();
    let Frame::Headers {
        prefix,
        block,
        tunnel,
        ..
    } = FrameDecoder::new(16_384)
        .decode(&mut BytesMut::from(&bytes[..]))
        .unwrap()
        .unwrap()
    else {
        panic!("not HEADERS");
    };
    let prefix = HeadPrefix::parse(prefix).unwrap();
    let mut dec = hpack::Decoder::new(4096);
    let fields = dec.decode(&block, 16_384).unwrap().fields;
    let req = head::decode_request(fields, prefix.version, tunnel).unwrap();
    assert_eq!(req.method(), Method::GET);
    assert_eq!(req.uri(), "http://www.example.com/");
    assert_eq!(req.version(), Version::HTTP_11);

    // And back: the same request encodes to the same bytes, with Huffman off
    // as in RFC 7541 appendix C.3.
    let (parts, ()) = req.into_parts();
    let fields = head::request_fields(&parts, false, &HeadOptions::default()).unwrap();
    let mut enc = hpack::Encoder::new(4096, 4096);
    enc.set_huffman(false);
    let mut block = BytesMut::new();
    head::encode_block(&mut enc, &fields, 16_384, &mut block).unwrap();
    let frame = Frame::Headers {
        stream: id(2),
        end_stream: true,
        tunnel: false,
        prefix: prefix.to_wire(),
        block: block.freeze(),
    };
    let mut out = BytesMut::new();
    frame.encode(&mut out).unwrap();
    assert_eq!(&out[..], &bytes[..]);
}

fn parse_field(line: &str) -> Field {
    // Pseudo-header names start with ':', so split at the first ": " after it.
    let start = usize::from(line.starts_with(':'));
    let at = line[start..].find(": ").expect("name: value") + start;
    Field::new(
        Bytes::copy_from_slice(&line.as_bytes()[..at]),
        Bytes::copy_from_slice(&line.as_bytes()[at + 2..]),
    )
}

#[test]
fn w_hpack_00_rfc7541_appendix_c() {
    let vectors = support::load("hpack-rfc7541.txt");
    assert_eq!(vectors.len(), 16);
    let mut decoders: std::collections::HashMap<String, hpack::Decoder> = Default::default();
    let mut encoders: std::collections::HashMap<String, hpack::Encoder> = Default::default();
    for (name, v) in &vectors {
        let table: u32 = v.get("table").unwrap().parse().unwrap();
        let huffman = v.get("huffman") == Some("yes");
        let chain = v.get("chain").unwrap().to_owned();
        let bytes = v.bytes();
        let fields: Vec<Field> = v.all("field").into_iter().map(parse_field).collect();

        let dec = decoders
            .entry(chain.clone())
            .or_insert_with(|| hpack::Decoder::new(table));
        let got = dec.decode(&bytes, 1 << 20).unwrap();
        assert!(!got.too_large);
        let got: Vec<(Bytes, Bytes)> = got.fields.into_iter().map(|f| (f.name, f.value)).collect();
        let want: Vec<(Bytes, Bytes)> = fields
            .iter()
            .map(|f| (f.name.clone(), f.value.clone()))
            .collect();
        assert_eq!(got, want, "decode {name}");

        // Encoding must match byte for byte where the RFC's choices match
        // Weft's policy. Excluded: C.2 shows single representations; C.6.2
        // Huffman-codes "307" although that is not shorter (W-HPACK-02); and
        // the third response of C.5 and C.6 indexes `set-cookie`, which Weft
        // never does (W-HPACK-04). The rest of the C.6 chain is not compared,
        // since its table already differs after C.6.2.
        if name.starts_with("C.2") || matches!(name.as_str(), "C.5.3" | "C.6.2" | "C.6.3") {
            continue;
        }
        let enc = encoders.entry(chain).or_insert_with(|| {
            let mut e = hpack::Encoder::new(table, table);
            e.set_huffman(huffman);
            e
        });
        let mut out = BytesMut::new();
        enc.encode(&fields, &mut out);
        assert_eq!(&out[..], &bytes[..], "encode {name}");
    }
}
