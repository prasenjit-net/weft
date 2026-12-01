//! Codec benchmarks (DESIGN.md section 12, "Performance"): frames per
//! second, HPACK speed and ratio on a page load's header sets, and zstd body
//! throughput. `cargo bench -p weftmux-proto`.

#![allow(missing_docs, clippy::print_stderr, clippy::unwrap_used)]

use bytes::{Bytes, BytesMut};
use criterion::{BatchSize, BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use std::hint::black_box;
use weftmux_proto::hpack::{Decoder, Encoder, Field};
use weftmux_proto::{Frame, FrameDecoder, HeadersPrefix, StreamId};

fn frames(c: &mut Criterion) {
    let mut g = c.benchmark_group("frames");
    let stream = StreamId::new(2).unwrap();
    let cases: Vec<(&str, Frame)> = vec![
        (
            "data-16k",
            Frame::Data {
                stream,
                end_stream: false,
                payload: Bytes::from(vec![7u8; 16 * 1024]),
            },
        ),
        (
            "data-1k",
            Frame::Data {
                stream,
                end_stream: false,
                payload: Bytes::from(vec![7u8; 1024]),
            },
        ),
        (
            "headers-200b",
            Frame::Headers {
                stream,
                end_stream: true,
                tunnel: false,
                prefix: HeadersPrefix {
                    kind: 0,
                    http_version: 2,
                    body_codec: 0,
                },
                block: Bytes::from(vec![0x82; 200]),
            },
        ),
        (
            "window-update",
            Frame::WindowUpdate {
                stream,
                increment: 65_536,
            },
        ),
    ];
    const N: usize = 1000;
    for (name, frame) in &cases {
        let mut wire = BytesMut::new();
        for _ in 0..N {
            frame.encode(&mut wire).unwrap();
        }
        let wire = wire.freeze();
        g.throughput(Throughput::Elements(N as u64));
        g.bench_with_input(BenchmarkId::new("encode", name), frame, |b, f| {
            let mut out = BytesMut::with_capacity(wire.len());
            b.iter(|| {
                out.clear();
                for _ in 0..N {
                    f.encode(&mut out).unwrap();
                }
                black_box(out.len())
            })
        });
        g.bench_with_input(BenchmarkId::new("decode", name), &wire, |b, w| {
            b.iter_batched(
                || BytesMut::from(&w[..]),
                |mut buf| {
                    let mut dec = FrameDecoder::new(16_384);
                    let mut n = 0;
                    while let Some(f) = dec.decode(&mut buf).unwrap() {
                        black_box(&f);
                        n += 1;
                    }
                    assert_eq!(n, N);
                },
                BatchSize::LargeInput,
            )
        });
    }
    g.finish();
}

/// The page-load corpus: one field list per header block, in order.
fn corpus() -> Vec<Vec<Field>> {
    let text = include_str!("data/page-load.txt");
    let mut blocks = Vec::new();
    let mut cur: Vec<Field> = Vec::new();
    for line in text.lines() {
        if line.starts_with('#') {
            continue;
        }
        if line.starts_with('>') || line.starts_with('<') || line.is_empty() {
            if !cur.is_empty() {
                blocks.push(std::mem::take(&mut cur));
            }
            continue;
        }
        // Pseudo-header names start with ':', so split after the first
        // character.
        let at = line[1..].find(": ").unwrap() + 1;
        let (name, value) = (&line[..at], &line[at + 2..]);
        let field = match name {
            "authorization" | "cookie" | "set-cookie" => {
                Field::sensitive(name.to_owned(), value.to_owned())
            }
            _ => Field::new(name.to_owned(), value.to_owned()),
        };
        cur.push(field);
    }
    if !cur.is_empty() {
        blocks.push(cur);
    }
    blocks
}

/// Each direction of a connection has its own HPACK context.
fn encode_all(blocks: &[Vec<Field>]) -> Vec<Bytes> {
    let mut req = Encoder::new(4096, 4096);
    let mut res = Encoder::new(4096, 4096);
    blocks
        .iter()
        .enumerate()
        .map(|(i, fields)| {
            let mut out = BytesMut::new();
            let enc = if i % 2 == 0 { &mut req } else { &mut res };
            enc.encode(fields, &mut out);
            out.freeze()
        })
        .collect()
}

fn hpack(c: &mut Criterion) {
    let blocks = corpus();
    let encoded = encode_all(&blocks);
    // As HTTP/1.1 text: "name: value\r\n" per field.
    let raw: Vec<usize> = blocks
        .iter()
        .map(|b| b.iter().map(|f| f.name.len() + f.value.len() + 4).sum())
        .collect();
    let total_raw: usize = raw.iter().sum();
    let total_enc: usize = encoded.iter().map(Bytes::len).sum();
    eprintln!(
        "HPACK on the page-load corpus ({} blocks): {total_raw} bytes as HTTP/1.1 text, \
         {total_enc} encoded ({:.1}%)",
        blocks.len(),
        100.0 * total_enc as f64 / total_raw as f64
    );
    for (i, (r, e)) in raw.iter().zip(&encoded).enumerate().take(4) {
        let dir = if i % 2 == 0 { "request" } else { "response" };
        eprintln!(
            "  block {i} ({dir}): {r} -> {} bytes ({:.1}%)",
            e.len(),
            100.0 * e.len() as f64 / *r as f64
        );
    }
    let later_raw: usize = raw[2..].iter().sum();
    let later_enc: usize = encoded[2..].iter().map(Bytes::len).sum();
    eprintln!(
        "  after the first exchange: {:.1}%",
        100.0 * later_enc as f64 / later_raw as f64
    );

    let mut g = c.benchmark_group("hpack");
    g.throughput(Throughput::Elements(blocks.len() as u64));
    g.bench_function("encode page load", |b| {
        b.iter(|| black_box(encode_all(&blocks)))
    });
    g.bench_function("decode page load", |b| {
        b.iter(|| {
            let mut req = Decoder::new(4096);
            let mut res = Decoder::new(4096);
            for (i, block) in encoded.iter().enumerate() {
                let dec = if i % 2 == 0 { &mut req } else { &mut res };
                black_box(dec.decode(block, 16_384).unwrap());
            }
        })
    });
    g.finish();
}

#[cfg(feature = "zstd")]
fn bodies(c: &mut Criterion) {
    use weftmux_proto::body::{BodyDecoder, BodyEncoder, DecodeLimits};

    fn text(n: usize) -> Vec<u8> {
        let mut out = Vec::with_capacity(n);
        let mut i = 0u64;
        while out.len() < n {
            out.extend_from_slice(
                format!("{{\"id\":{i},\"name\":\"item {i}\",\"price\":{}.99,\"tags\":[\"a\",\"b\"]}},\n", i % 97)
                    .as_bytes(),
            );
            i += 1;
        }
        out.truncate(n);
        out
    }

    fn compress(input: &[u8], level: i32) -> Bytes {
        let mut enc = BodyEncoder::new(level, 17).unwrap();
        let mut out = BytesMut::new();
        for piece in input.chunks(16 * 1024) {
            enc.compress(piece, &mut out).unwrap();
        }
        enc.finish(&mut out).unwrap();
        out.freeze()
    }

    let input = text(1024 * 1024);
    let mut g = c.benchmark_group("zstd body (1 MiB JSON lines)");
    g.throughput(Throughput::Bytes(input.len() as u64));
    for level in [1, 3] {
        let frame = compress(&input, level);
        eprintln!(
            "zstd level {level}: 1 MiB of JSON lines -> {} bytes ({:.1}%)",
            frame.len(),
            100.0 * frame.len() as f64 / input.len() as f64
        );
        g.bench_function(BenchmarkId::new("compress", level), |b| {
            b.iter(|| black_box(compress(&input, level)))
        });
        g.bench_function(BenchmarkId::new("decompress", level), |b| {
            b.iter(|| {
                let mut dec = BodyDecoder::new(DecodeLimits::default()).unwrap();
                let mut n = 0;
                for piece in frame.chunks(16 * 1024) {
                    dec.push(Bytes::copy_from_slice(piece)).unwrap();
                    loop {
                        let d = dec.decode().unwrap();
                        if d.data.is_empty() {
                            break;
                        }
                        n += d.data.len();
                    }
                }
                dec.end_of_input();
                loop {
                    let d = dec.decode().unwrap();
                    n += d.data.len();
                    if d.done {
                        break;
                    }
                }
                assert_eq!(n, input.len());
            })
        });
    }
    g.finish();
}

#[cfg(not(feature = "zstd"))]
fn bodies(_: &mut Criterion) {}

criterion_group!(benches, frames, hpack, bodies);
criterion_main!(benches);
