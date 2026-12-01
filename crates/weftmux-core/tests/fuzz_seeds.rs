//! Writes the seed inputs for the `connection` fuzz target.
//!
//! `cargo test -p weftmux-core --test fuzz_seeds -- --ignored` regenerates
//! `fuzz/seeds/connection/`. Each seed is a flags byte (see
//! `fuzz/fuzz_targets/connection.rs`) followed by the peer's bytes.

use std::path::PathBuf;

use bytes::{Bytes, BytesMut};
use weftmux_proto::hpack::{Encoder, Field};
use weftmux_proto::{ErrorCode, Frame, HeadersPrefix, Settings, StreamId};

const SERVER: u8 = 1;
const PREFIXED: u8 = 2;
const HANG: u8 = 4;

fn step(n: u8) -> u8 {
    n << 4
}

fn id(n: u32) -> StreamId {
    StreamId::new(n).unwrap()
}

struct Seed {
    out: BytesMut,
    hpack: Encoder,
}

impl Seed {
    fn new(flags: u8) -> Self {
        let mut out = BytesMut::new();
        out.extend_from_slice(&[flags]);
        if flags & PREFIXED == 0 {
            out.extend_from_slice(&weftmux_proto::frame::PREFACE);
            Frame::Settings(Settings::default())
                .encode(&mut out)
                .unwrap();
        }
        Self {
            out,
            hpack: Encoder::new(4096, 4096),
        }
    }

    fn frame(&mut self, f: Frame) -> &mut Self {
        f.encode(&mut self.out).unwrap();
        self
    }

    fn headers(
        &mut self,
        stream: u32,
        kind: u8,
        codec: u8,
        end: bool,
        tunnel: bool,
        fields: &[(&str, &str)],
    ) -> &mut Self {
        let fields: Vec<Field> = fields
            .iter()
            .map(|(n, v)| Field::new(n.to_string(), v.to_string()))
            .collect();
        let mut block = BytesMut::new();
        self.hpack.encode(&fields, &mut block);
        self.frame(Frame::Headers {
            stream: id(stream),
            end_stream: end,
            tunnel,
            prefix: HeadersPrefix {
                kind,
                http_version: 2,
                body_codec: codec,
            },
            block: block.freeze(),
        })
    }

    fn request(&mut self, stream: u32, method: &str, end: bool) -> &mut Self {
        self.headers(
            stream,
            0,
            0,
            end,
            false,
            &[
                (":method", method),
                (":scheme", "http"),
                (":path", "/seed"),
                (":authority", "seed.example"),
                ("content-type", "text/plain"),
            ],
        )
    }

    fn data(&mut self, stream: u32, payload: &[u8], end: bool) -> &mut Self {
        self.frame(Frame::Data {
            stream: id(stream),
            end_stream: end,
            payload: Bytes::copy_from_slice(payload),
        })
    }

    fn done(&self) -> Vec<u8> {
        self.out.to_vec()
    }
}

#[cfg(feature = "zstd")]
fn zstd(data: &[u8]) -> Vec<u8> {
    let mut enc = weftmux_proto::body::BodyEncoder::new(3, 17).unwrap();
    let mut out = BytesMut::new();
    enc.compress(data, &mut out).unwrap();
    enc.finish(&mut out).unwrap();
    out.to_vec()
}

#[cfg(not(feature = "zstd"))]
fn zstd(data: &[u8]) -> Vec<u8> {
    data.to_vec()
}

fn seeds() -> Vec<(&'static str, Vec<u8>)> {
    let s = SERVER | PREFIXED;
    let text = b"a body worth compressing, a body worth compressing\n".repeat(40);
    let mut out = Vec::new();

    out.push(("server-get", Seed::new(s).request(2, "GET", true).done()));
    out.push((
        "server-get-unprefixed-bytewise",
        Seed::new(SERVER | step(0)).request(2, "GET", true).done(),
    ));
    out.push((
        "server-post-chunks",
        Seed::new(s | step(3))
            .request(2, "POST", false)
            .data(2, b"hello ", false)
            .data(2, b"world", false)
            .data(2, b"", true)
            .done(),
    ));
    let z = zstd(&text);
    out.push((
        "server-post-zstd",
        Seed::new(s)
            .headers(
                2,
                0,
                1,
                false,
                false,
                &[
                    (":method", "POST"),
                    (":scheme", "http"),
                    (":path", "/z"),
                    (":authority", "seed.example"),
                    ("content-type", "text/plain"),
                ],
            )
            .data(2, &z[..z.len() / 2], false)
            .data(2, &z[z.len() / 2..], true)
            .done(),
    ));
    let mut trailers = Seed::new(s);
    trailers.request(2, "POST", false).data(2, b"body", false);
    let mut block = BytesMut::new();
    trailers
        .hpack
        .encode(&[Field::new("x-checksum", "abc")], &mut block);
    trailers.frame(Frame::Trailers {
        stream: id(2),
        end_stream: true,
        block: block.freeze(),
    });
    out.push(("server-post-trailers", trailers.done()));
    out.push(("server-many-streams", {
        let mut seed = Seed::new(s | step(5));
        for i in 0..50 {
            seed.request(2 + 2 * i, "GET", true);
        }
        seed.done()
    }));
    out.push(("server-rapid-reset", {
        let mut seed = Seed::new(s);
        for i in 0..40 {
            seed.request(2 + 2 * i, "POST", false)
                .frame(Frame::RstStream {
                    stream: id(2 + 2 * i),
                    code: ErrorCode::CANCEL,
                });
        }
        seed.done()
    }));
    out.push((
        "server-connect-tunnel",
        Seed::new(s)
            .headers(
                2,
                0,
                0,
                false,
                true,
                &[(":method", "CONNECT"), (":authority", "db.internal:5432")],
            )
            .frame(Frame::WindowUpdate {
                stream: id(2),
                increment: 1000,
            })
            .data(2, b"tunnel bytes", false)
            .data(2, b"", true)
            .done(),
    ));
    out.push((
        "server-upgrade-tunnel-hang",
        Seed::new(s | HANG)
            .headers(
                2,
                0,
                0,
                false,
                true,
                &[
                    (":method", "GET"),
                    (":protocol", "websocket"),
                    (":scheme", "http"),
                    (":path", "/ws"),
                    (":authority", "seed.example"),
                ],
            )
            .done(),
    ));
    out.push((
        "server-control",
        Seed::new(s)
            .frame(Frame::Ping {
                ack: false,
                payload: *b"pingpong",
            })
            .frame(Frame::WindowUpdate {
                stream: StreamId::ZERO,
                increment: 65_536,
            })
            .frame(Frame::Ping {
                ack: true,
                payload: [0; 8],
            })
            .frame(Frame::GoAway {
                last_stream_id: StreamId::MAX,
                code: ErrorCode::NO_ERROR,
                debug: Bytes::from_static(b"notice"),
            })
            .request(2, "GET", true)
            .frame(Frame::GoAway {
                last_stream_id: id(1),
                code: ErrorCode::NO_ERROR,
                debug: Bytes::new(),
            })
            .done(),
    ));
    out.push(("server-unread-upload-hang", {
        let mut seed = Seed::new(s | HANG);
        seed.request(2, "POST", false);
        for _ in 0..8 {
            seed.data(2, &[b'u'; 16_000], false);
        }
        seed.done()
    }));
    out.push((
        "client-response",
        Seed::new(PREFIXED)
            .headers(
                2,
                1,
                0,
                false,
                false,
                &[(":status", "103"), ("link", "</a>")],
            )
            .headers(
                2,
                2,
                0,
                false,
                false,
                &[(":status", "200"), ("content-type", "text/plain")],
            )
            .data(2, b"response body", true)
            .headers(4, 2, 0, true, false, &[(":status", "204")])
            .frame(Frame::RstStream {
                stream: id(6),
                code: ErrorCode::REFUSED_STREAM,
            })
            .done(),
    ));
    out.push((
        "client-response-zstd",
        Seed::new(PREFIXED | step(4))
            .headers(
                2,
                2,
                1,
                false,
                false,
                &[(":status", "200"), ("content-type", "text/html")],
            )
            .data(2, &z, true)
            .done(),
    ));
    out.push((
        "client-tunnel-accepted",
        Seed::new(PREFIXED | HANG)
            .headers(8, 2, 0, false, false, &[(":status", "200")])
            .data(8, b"pong", true)
            .done(),
    ));
    out.push((
        "client-server-request",
        Seed::new(PREFIXED)
            .request(1, "GET", true)
            .frame(Frame::Ping {
                ack: false,
                payload: [1; 8],
            })
            .done(),
    ));
    out
}

#[test]
#[ignore = "writes files; run to regenerate the fuzz seeds"]
fn write_connection_seeds() {
    let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../fuzz/seeds/connection");
    std::fs::create_dir_all(&dir).unwrap();
    for (name, bytes) in seeds() {
        std::fs::write(dir.join(name), bytes).unwrap();
    }
}

#[test]
fn seeds_build() {
    assert!(seeds().len() >= 10);
}
