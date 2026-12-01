//! End-to-end benchmarks over an in-memory transport (DESIGN.md section 12,
//! "Performance"): body throughput with and without zstd, request rate,
//! fairness across concurrent streams, and latency of small requests while
//! bulk transfers share the connection. `cargo bench -p weftmux-core`.
//!
//! The transport is a tokio `duplex` pipe, so the numbers measure the
//! protocol stack (framing, HPACK, flow control, zstd, scheduling), not a
//! network.

#![allow(missing_docs, clippy::print_stderr, clippy::unwrap_used)]

use std::time::{Duration, Instant};

use bytes::Bytes;
use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use http_body_util::{BodyExt, Empty, Full};
use weftmux_core::{Config, Handle, Incoming, Role, handshake};

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap()
}

fn text(n: usize) -> Bytes {
    let mut out = Vec::with_capacity(n);
    let mut i = 0u64;
    while out.len() < n {
        out.extend_from_slice(
            format!(
                "{{\"id\":{i},\"name\":\"item {i}\",\"price\":{}.99,\"tags\":[\"a\",\"b\"]}},\n",
                i % 97
            )
            .as_bytes(),
        );
        i += 1;
    }
    out.truncate(n);
    Bytes::from(out)
}

fn noise(n: usize) -> Bytes {
    let mut x = 0x9e37_79b9_7f4a_7c15u64;
    Bytes::from(
        (0..n)
            .map(|_| {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                x as u8
            })
            .collect::<Vec<u8>>(),
    )
}

/// Serves `GET /<name>` from a fixed set of bodies; anything else gets
/// "ok". Responses share their bytes, so serving costs no copying.
fn serve(mut incoming: Incoming, bodies: Vec<(&'static str, &'static str, Bytes)>) {
    tokio::spawn(async move {
        while let Some(Ok(inbound)) = incoming.next().await {
            let bodies = bodies.clone();
            tokio::spawn(async move {
                let path = inbound.request.uri().path().trim_start_matches('/');
                let (ctype, body) = bodies
                    .iter()
                    .find(|(name, ..)| *name == path)
                    .map(|(_, t, b)| (*t, b.clone()))
                    .unwrap_or(("text/plain", Bytes::from_static(b"ok")));
                let res = http::Response::builder()
                    .header("content-type", ctype)
                    .body(Full::new(body))
                    .unwrap();
                let _ = inbound.responder.send_response(res).await;
            });
        }
    });
}

async fn connect(
    server: Config,
    client: Config,
    bodies: Vec<(&'static str, &'static str, Bytes)>,
) -> Handle {
    let (a, b) = tokio::io::duplex(1024 * 1024);
    let s = tokio::spawn(async move {
        let (h, inc, conn) = handshake(a, Role::Server, server).await.unwrap();
        tokio::spawn(conn);
        (h, inc)
    });
    let (client, _client_incoming, conn) = handshake(b, Role::Client, client).await.unwrap();
    tokio::spawn(conn);
    let (_server, incoming) = s.await.unwrap();
    serve(incoming, bodies);
    client
}

async fn get(client: &Handle, path: &str) -> usize {
    let req = http::Request::get(format!("http://bench.example/{path}"))
        .body(Empty::<Bytes>::new())
        .unwrap();
    let res = client.send_request(req).await.unwrap();
    let mut body = res.into_body();
    let mut n = 0;
    while let Some(frame) = body.frame().await {
        if let Ok(data) = frame.unwrap().into_data() {
            n += data.len();
        }
    }
    n
}

const BODY: usize = 8 * 1024 * 1024;

fn bodies() -> Vec<(&'static str, &'static str, Bytes)> {
    vec![
        ("json", "application/json", text(BODY)),
        ("noise", "application/octet-stream", noise(BODY)),
        ("json-1m", "application/json", text(1024 * 1024)),
        ("noise-1m", "application/octet-stream", noise(1024 * 1024)),
    ]
}

fn throughput(c: &mut Criterion) {
    let rt = runtime();
    let compressing = rt.block_on(connect(Config::default(), Config::default(), bodies()));
    let plain_cfg = || Config::builder().compression(false).build().unwrap();
    let plain = rt.block_on(connect(plain_cfg(), plain_cfg(), bodies()));

    let mut g = c.benchmark_group("download 8 MiB");
    g.throughput(Throughput::Bytes(BODY as u64));
    g.sample_size(20);
    for (name, client, path) in [
        ("json, zstd", &compressing, "json"),
        ("json, uncompressed", &plain, "json"),
        ("noise, not compressible", &compressing, "noise"),
    ] {
        g.bench_function(name, |b| {
            b.to_async(&rt).iter(|| async {
                assert_eq!(get(client, path).await, BODY);
            })
        });
    }
    g.finish();

    let mut g = c.benchmark_group("small requests");
    g.bench_function("one at a time", |b| {
        b.to_async(&rt).iter(|| async {
            assert_eq!(get(&compressing, "small").await, 2);
        })
    });
    for n in [10, 100] {
        g.throughput(Throughput::Elements(n));
        g.bench_function(BenchmarkId::new("concurrent", n), |b| {
            b.to_async(&rt).iter(|| async {
                let tasks: Vec<_> = (0..n)
                    .map(|_| {
                        let c = compressing.clone();
                        tokio::spawn(async move { get(&c, "small").await })
                    })
                    .collect();
                for t in tasks {
                    assert_eq!(t.await.unwrap(), 2);
                }
            })
        });
    }
    g.finish();
}

/// Jain's fairness index of per-stream rates: 1.0 is perfectly fair.
fn jain(rates: &[f64]) -> f64 {
    let sum: f64 = rates.iter().sum();
    let squares: f64 = rates.iter().map(|r| r * r).sum();
    sum * sum / (rates.len() as f64 * squares)
}

fn fairness(c: &mut Criterion) {
    let rt = runtime();
    let client = rt.block_on(connect(Config::default(), Config::default(), bodies()));
    let mut g = c.benchmark_group("fairness");
    g.sample_size(10);
    // Incompressible bodies measure the DATA scheduler alone; compressible
    // ones add each stream's zstd work, which runs on the pump tasks.
    for (kind, path) in [("noise", "noise-1m"), ("json, zstd", "json-1m")] {
        for n in [4usize, 16, 64] {
            let finish: Vec<Duration> = rt.block_on(async {
                let start = Instant::now();
                let tasks: Vec<_> = (0..n)
                    .map(|_| {
                        let c = client.clone();
                        tokio::spawn(async move {
                            assert_eq!(get(&c, path).await, 1024 * 1024);
                            start.elapsed()
                        })
                    })
                    .collect();
                let mut out = Vec::new();
                for t in tasks {
                    out.push(t.await.unwrap());
                }
                out
            });
            let rates: Vec<f64> = finish.iter().map(|d| 1.0 / d.as_secs_f64()).collect();
            let (min, max) = (
                finish.iter().min().unwrap().as_secs_f64(),
                finish.iter().max().unwrap().as_secs_f64(),
            );
            eprintln!(
                "fairness, {n} concurrent 1 MiB downloads ({kind}): Jain index {:.3}, \
                 first done at {:.1} ms, last at {:.1} ms",
                jain(&rates),
                min * 1000.0,
                max * 1000.0
            );
            g.throughput(Throughput::Bytes((n * 1024 * 1024) as u64));
            g.bench_function(
                BenchmarkId::new(format!("1 MiB downloads, {kind}"), n),
                |b| {
                    b.to_async(&rt).iter(|| async {
                        let tasks: Vec<_> = (0..n)
                            .map(|_| {
                                let c = client.clone();
                                tokio::spawn(async move { get(&c, path).await })
                            })
                            .collect();
                        for t in tasks {
                            t.await.unwrap();
                        }
                    })
                },
            );
        }
    }
    g.finish();
}

fn latency_under_load(c: &mut Criterion) {
    let rt = runtime();
    let client = rt.block_on(connect(Config::default(), Config::default(), bodies()));
    // Four streams download continuously while small requests are timed.
    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    for _ in 0..4 {
        let c = client.clone();
        let stop = stop.clone();
        rt.spawn(async move {
            while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                get(&c, "noise").await;
            }
        });
    }
    let mut samples: Vec<Duration> = rt.block_on(async {
        tokio::time::sleep(Duration::from_millis(100)).await;
        let mut out = Vec::with_capacity(2000);
        for _ in 0..2000 {
            let t = Instant::now();
            get(&client, "small").await;
            out.push(t.elapsed());
        }
        out
    });
    samples.sort();
    let pct = |p: f64| samples[((samples.len() as f64 * p) as usize).min(samples.len() - 1)];
    eprintln!(
        "small requests beside 4 bulk downloads: p50 {:?}, p90 {:?}, p99 {:?}, max {:?}",
        pct(0.50),
        pct(0.90),
        pct(0.99),
        samples[samples.len() - 1]
    );
    let mut g = c.benchmark_group("latency under load");
    g.bench_function("small request beside 4 bulk downloads", |b| {
        b.to_async(&rt).iter(|| async {
            assert_eq!(get(&client, "small").await, 2);
        })
    });
    g.finish();
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
}

criterion_group!(benches, throughput, fairness, latency_under_load);
criterion_main!(benches);
