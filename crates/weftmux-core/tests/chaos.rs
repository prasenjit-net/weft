//! Hostile I/O: reads and writes split down to one byte, spurious
//! `Pending`s, short writes, and abrupt closes. Seeded and repeatable.
//!
//! `WEFT_CHAOS_SEEDS=1000 cargo test -p weftmux-core --test chaos --release`
//! runs the phase exit check; the default is a quicker sample.

#![allow(clippy::print_stderr)] // reports how much was verified

mod common;

use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::Bytes;
use common::*;
use http::HeaderMap;
use http_body::Frame;
use http_body_util::{BodyExt, StreamBody};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use weftmux_core::Config;

/// xorshift64*: tiny, seeded, good enough for test choices.
#[derive(Clone)]
struct Rng(u64);
impl Rng {
    fn new(seed: u64) -> Self {
        Self(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1)
    }
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_f491_4f6c_dd1d)
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n.max(1)
    }
}

struct ChaosIo<T> {
    inner: T,
    rng: Rng,
    scratch: Vec<u8>,
    /// Close after this many bytes in either direction.
    budget: Option<u64>,
}

impl<T> ChaosIo<T> {
    fn new(inner: T, seed: u64, close_after: Option<u64>) -> Self {
        Self {
            inner,
            rng: Rng::new(seed),
            scratch: vec![0; 65_536],
            budget: close_after,
        }
    }

    fn limit(&mut self) -> usize {
        match self.rng.below(6) {
            0 => 1,
            1 => 1 + self.rng.below(8) as usize,
            2 => 1 + self.rng.below(100) as usize,
            3 => 1 + self.rng.below(5_000) as usize,
            _ => 65_536,
        }
    }

    fn spurious_pending(&mut self, cx: &mut Context<'_>) -> bool {
        if self.rng.below(8) == 0 {
            cx.waker().wake_by_ref();
            return true;
        }
        false
    }
}

impl<T: AsyncRead + Unpin> AsyncRead for ChaosIo<T> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = &mut *self;
        if this.budget == Some(0) {
            return Poll::Ready(Ok(()));
        }
        if this.spurious_pending(cx) {
            return Poll::Pending;
        }
        let mut n = this.limit().min(buf.remaining()).min(this.scratch.len());
        if let Some(b) = this.budget {
            n = n.min(b as usize);
        }
        let mut sub = ReadBuf::new(&mut this.scratch[..n]);
        match Pin::new(&mut this.inner).poll_read(cx, &mut sub) {
            Poll::Ready(Ok(())) => {
                let got = sub.filled().len();
                buf.put_slice(&this.scratch[..got]);
                if let Some(b) = &mut this.budget {
                    *b -= got as u64;
                }
                Poll::Ready(Ok(()))
            }
            other => other,
        }
    }
}

impl<T: AsyncWrite + Unpin> AsyncWrite for ChaosIo<T> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        data: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = &mut *self;
        if this.budget == Some(0) {
            return Poll::Ready(Err(io::ErrorKind::BrokenPipe.into()));
        }
        if this.spurious_pending(cx) {
            return Poll::Pending;
        }
        let mut n = this.limit().min(data.len());
        if let Some(b) = this.budget {
            n = n.min(b as usize).max(1);
        }
        match Pin::new(&mut this.inner).poll_write(cx, &data[..n]) {
            Poll::Ready(Ok(w)) => {
                if let Some(b) = &mut this.budget {
                    *b = b.saturating_sub(w as u64);
                }
                Poll::Ready(Ok(w))
            }
            other => other,
        }
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

static VERIFIED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

fn seeds(default: u64) -> u64 {
    std::env::var("WEFT_CHAOS_SEEDS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(default)
}

#[allow(clippy::type_complexity)]
fn request(
    rng: &mut Rng,
    i: u64,
) -> (
    http::Request<
        StreamBody<
            impl futures_core::Stream<Item = Result<Frame<Bytes>, std::convert::Infallible>>
            + Send
            + Unpin
            + 'static,
        >,
    >,
    Bytes,
    Option<HeaderMap>,
) {
    let size = match rng.below(4) {
        0 => 0,
        1 => rng.below(300) as usize,
        2 => rng.below(70_000) as usize,
        _ => rng.below(400_000) as usize,
    };
    let compressible = rng.below(2) == 0;
    let body = if compressible {
        text(size)
    } else {
        Bytes::from(
            (0..size)
                .map(|j| (j as u64 * 31 + i) as u8)
                .collect::<Vec<_>>(),
        )
    };
    let trailers = (rng.below(4) == 0).then(|| {
        let mut t = HeaderMap::new();
        t.insert("x-trailer", format!("t{i}").parse().unwrap());
        t
    });
    let pieces = 1 + rng.below(5) as usize;
    let step = body.len().div_ceil(pieces).max(1);
    let mut frames: Vec<Result<Frame<Bytes>, std::convert::Infallible>> = body
        .chunks(step)
        .map(|c| Ok(Frame::data(Bytes::copy_from_slice(c))))
        .collect();
    if let Some(t) = &trailers {
        frames.push(Ok(Frame::trailers(t.clone())));
    }
    let ct = if compressible {
        "text/plain"
    } else {
        "application/octet-stream"
    };
    let req = http::Request::post(format!("http://chaos.example/{i}"))
        .header("content-type", ct)
        .body(StreamBody::new(iter(frames)))
        .unwrap();
    (req, body, trailers)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn exchanges_survive_hostile_io() {
    for seed in 0..seeds(48) {
        let (a, b) = tokio::io::duplex(1 + (seed as usize * 7919) % 300_000);
        let server_io = ChaosIo::new(a, seed * 2 + 1, None);
        let client_io = ChaosIo::new(b, seed * 2 + 2, None);
        let (counts, server_cfg) = counted();
        let p = pair_over(server_io, client_io, server_cfg, Config::default()).await;
        spawn_echo(p.server_incoming);
        let mut rng = Rng::new(seed);
        let n = 4 + rng.below(12);
        let mut tasks = Vec::new();
        for i in 0..n {
            let (req, body, trailers) = request(&mut rng, i);
            let client = p.client.clone();
            tasks.push(tokio::spawn(async move {
                let res = client.send_request(req).await.expect("response");
                let collected = res.into_body().collect().await.expect("body");
                assert_eq!(
                    collected.trailers(),
                    trailers.as_ref(),
                    "seed {seed} request {i}"
                );
                let got = collected.to_bytes();
                VERIFIED.fetch_add(got.len() as u64 + 1, std::sync::atomic::Ordering::Relaxed);
                assert_eq!(got, body, "seed {seed} request {i}");
            }));
        }
        for t in tasks {
            tokio::time::timeout(Duration::from_secs(30), t)
                .await
                .unwrap_or_else(|_| panic!("seed {seed} hung"))
                .unwrap_or_else(|e| panic!("seed {seed}: {e}"));
        }
        p.client.graceful_shutdown();
        tokio::time::timeout(Duration::from_secs(30), p.server_task)
            .await
            .unwrap_or_else(|_| panic!("seed {seed}: no close"))
            .unwrap()
            .ok();
        let opened = counts.opened.load(std::sync::atomic::Ordering::Relaxed);
        let closed = counts.closed.load(std::sync::atomic::Ordering::Relaxed);
        assert_eq!(opened, closed, "seed {seed}: every stream closed");
    }
    eprintln!(
        "chaos verified {} bytes",
        VERIFIED.load(std::sync::atomic::Ordering::Relaxed)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn abrupt_closes_fail_cleanly_without_hanging() {
    for seed in 0..seeds(32) {
        let mut rng = Rng::new(seed + 10_000);
        let close_after = 50 + rng.below(300_000);
        let (a, b) = tokio::io::duplex(64 * 1024);
        let server_io = ChaosIo::new(a, seed * 3 + 1, None);
        let client_io = ChaosIo::new(b, seed * 3 + 2, Some(close_after));
        let (s, c) = tokio::join!(
            weftmux_core::handshake(server_io, weftmux_core::Role::Server, Config::default()),
            weftmux_core::handshake(client_io, weftmux_core::Role::Client, Config::default()),
        );
        let (Ok((_sh, server_incoming, sconn)), Ok((client, _ci, cconn))) = (s, c) else {
            continue; // the close came during the handshake: nothing to check
        };
        let st = tokio::spawn(sconn);
        let ct = tokio::spawn(cconn);
        spawn_echo(server_incoming);
        let mut tasks = Vec::new();
        for i in 0..8 {
            let client = client.clone();
            let size = rng.below(200_000) as usize;
            tasks.push(tokio::spawn(async move {
                let res = client
                    .send_request(post(&format!("/{i}"), text(size)))
                    .await?;
                res.into_body().collect().await.map(|_| ())
            }));
        }
        for t in tasks {
            let r: Result<(), weftmux_core::Error> =
                tokio::time::timeout(Duration::from_secs(30), t)
                    .await
                    .unwrap_or_else(|_| {
                        panic!("seed {seed}: a request hung after the transport closed")
                    })
                    .unwrap();
            let _ = r;
        }
        // If the close point came after all the traffic, the connection is
        // simply healthy: close the server side so the client must end too.
        st.abort();
        tokio::time::timeout(Duration::from_secs(30), ct)
            .await
            .unwrap_or_else(|_| panic!("seed {seed}: client hung"))
            .unwrap()
            .ok();
        drop(client);
    }
}
