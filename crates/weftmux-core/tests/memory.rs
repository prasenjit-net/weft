//! Memory per connection, measured against the budget in DESIGN.md
//! section 10. Each test measures one line of the budget table and asserts
//! it; `--nocapture` prints the numbers that DESIGN.md records.
//!
//! The security tests (`tests/security.rs`) measure the lines an attacker
//! fills: unread bodies, queued heads, and the floods.
//!
//! These counters see the Rust heap only. zstd allocates its contexts with
//! the C allocator; `weftmux-proto`'s `tests/zstd_contexts.rs` measures those,
//! and the budget adds them per context.

#![allow(clippy::print_stderr)] // reports measurements

mod common;
mod measure;

use std::sync::{Arc, Mutex};
use std::time::Duration;

use common::*;
use measure::*;
use weftmux_core::Config;
use weftmux_proto::{ErrorCode, Frame, Settings};

/// Reads until `n` RST_STREAMs arrive, answering keepalive PINGs.
async fn wait_resets(raw: &mut RawPeer, n: usize) {
    let mut seen = 0;
    while seen < n {
        match raw.next_frame().await.expect("connection open") {
            Frame::Ping {
                ack: false,
                payload,
            } => raw.send(&[Frame::Ping { ack: true, payload }]).await,
            Frame::RstStream { code, .. } => {
                assert_eq!(code, ErrorCode::CANCEL);
                seen += 1;
            }
            Frame::GoAway { code, .. } => panic!("GOAWAY {code:?}"),
            _ => {}
        }
    }
}

#[test]
fn idle_connection_footprint() {
    run(false, async {
        const N: usize = 100;
        let m = Meter::start();
        let mut pairs = Vec::with_capacity(N);
        for _ in 0..N {
            pairs.push(pair(Config::default(), Config::default()).await);
        }
        // Let every driver settle after the handshake.
        tokio::time::sleep(Duration::from_millis(50)).await;
        let per_side = m.held() / (2 * N);
        eprintln!(
            "idle connection: {:.1} KiB per side, including its task, HPACK tables, \
             and buffers",
            per_side as f64 / KIB as f64
        );
        assert!(
            per_side <= 128 * KIB,
            "{per_side} bytes per idle connection"
        );
        drop(pairs);
    });
}

#[test]
fn per_stream_state() {
    run(false, async {
        const N: usize = 1000;
        // The whole burst arrives before the application runs; let the
        // accept queue hold all of it.
        let cfg = Config::builder().accept_queue(N).build().unwrap();
        let (mut raw, mut incoming) = server_with_client(cfg, Settings::default(), 1 << 30).await;
        let held = Arc::new(Mutex::new(Vec::with_capacity(N)));
        let h2 = held.clone();
        tokio::spawn(async move {
            while let Some(Ok(inbound)) = incoming.next().await {
                h2.lock().unwrap().push(inbound);
            }
        });
        let m = Meter::start();
        // 1,000 open uploads with no body yet, each accepted and held.
        for batch in 0..(N / 100) as u32 {
            let frames: Vec<Frame> = (0..100)
                .map(|i| raw.request(2 + 2 * (batch * 100 + i), false))
                .collect();
            raw.send(&frames).await;
        }
        while held.lock().unwrap().len() < N {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        let per_stream = m.held() / N;
        eprintln!(
            "open stream (driver state, request head, body channel): {:.2} KiB each",
            per_stream as f64 / KIB as f64
        );
        assert!(per_stream <= 6 * KIB, "{per_stream} bytes per stream");
    });
}

#[test]
fn send_buffer_limit_bounds_stalled_responses() {
    run(true, async {
        const N: usize = 400;
        // A peer that grants 1 KiB per stream and then nothing: every
        // response stalls with a full send buffer.
        let settings = Settings {
            initial_stream_window: 1024,
            ..Settings::default()
        };
        let (mut raw, incoming) = server_with_client(
            Config::builder().accept_queue(1000).build().unwrap(),
            settings,
            1 << 30,
        )
        .await;
        answer_lazily(incoming, "application/octet-stream", MIB);
        let m = Meter::start();
        for batch in 0..(N / 100) as u32 {
            let frames: Vec<Frame> = (0..100)
                .map(|i| raw.request(2 + 2 * (batch * 100 + i), true))
                .collect();
            raw.send(&frames).await;
        }
        wait_resets(&mut raw, N).await;
        // 400 x 64 KiB per-stream buffers would be 25 MiB; the 16 MiB
        // connection limit caps them. Each application body also holds one
        // 16 KiB chunk it is waiting to hand over, and each stream about
        // 6 KiB of state. Without the cap the peak would be about 33 MiB.
        let peak = m.peak();
        eprintln!(
            "{N} stalled responses: peak {:.2} MiB (send_buffer_limit 16 MiB)",
            mib(peak)
        );
        assert!(
            peak <= 16 * MIB + N * 16 * KIB + N * 6 * KIB + MIB,
            "{peak}"
        );
    });
}

#[cfg(feature = "zstd")]
#[test]
fn encoder_contexts_of_stalled_compressed_responses() {
    run(true, async {
        const N: usize = 20;
        let settings = Settings {
            initial_stream_window: 1024,
            ..Settings::default()
        };
        let (mut raw, incoming) = server_with_client(
            Config::builder().accept_queue(1000).build().unwrap(),
            settings,
            1 << 30,
        )
        .await;
        // Compressible responses: 16 get an encoder each, the rest go
        // uncompressed (MAX_COMPRESSED_STREAMS).
        answer_lazily(incoming, "text/plain", 4 * MIB);
        let m = Meter::start();
        let frames: Vec<Frame> = (0..N as u32)
            .map(|i| raw.request(2 + 2 * i, true))
            .collect();
        raw.send(&frames).await;
        wait_resets(&mut raw, N).await;
        let peak = m.peak();
        eprintln!(
            "{N} stalled compressible responses (16 encoders): peak {:.2} MiB",
            mib(peak)
        );
        assert!(
            peak <= 16 * 3 * MIB / 2 + N * 64 * KIB + N * 16 * KIB + 2 * MIB,
            "{peak}"
        );
    });
}
