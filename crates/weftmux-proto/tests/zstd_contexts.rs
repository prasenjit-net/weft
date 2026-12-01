//! zstd context sizes at Weft's defaults (DESIGN.md section 10).
//!
//! zstd allocates its contexts with the C allocator, out of sight of Rust
//! heap counters, so this asks zstd itself (`ZSTD_sizeof_CCtx`,
//! `ZSTD_sizeof_DCtx`) after driving a context the way `BodyEncoder` and
//! `BodyDecoder` do. `--nocapture` prints the numbers DESIGN.md records.
#![cfg(feature = "zstd")]
#![allow(clippy::print_stderr, clippy::unwrap_used, clippy::indexing_slicing)]

use zstd::zstd_safe::{CCtx, CParameter, DCtx, DParameter, InBuffer, OutBuffer};

const MIB: usize = 1024 * 1024;

fn text(n: usize) -> Vec<u8> {
    let mut out = Vec::with_capacity(n);
    let mut i = 0u64;
    while out.len() < n {
        out.extend_from_slice(format!("line {i} of a compressible body\n").as_bytes());
        i += 1;
    }
    out.truncate(n);
    out
}

/// Compresses `input` like `BodyEncoder` at `level` and `window_log`, with a
/// flush after every 16 KiB piece (the pump flushes whenever the body has
/// nothing ready). Returns the frame and the context's size at its largest.
fn encode(input: &[u8], level: i32, window_log: u32) -> (Vec<u8>, usize) {
    let mut cctx = CCtx::create();
    cctx.set_parameter(CParameter::CompressionLevel(level))
        .unwrap();
    cctx.set_parameter(CParameter::WindowLog(window_log))
        .unwrap();
    cctx.set_parameter(CParameter::ChecksumFlag(false)).unwrap();
    let mut frame = Vec::new();
    let mut scratch = vec![0u8; 16 * 1024];
    let mut largest = cctx.sizeof();
    for piece in input.chunks(16 * 1024) {
        let mut inb = InBuffer::around(piece);
        while inb.pos() < piece.len() {
            let mut out = OutBuffer::around(scratch.as_mut_slice());
            cctx.compress_stream2(
                &mut out,
                &mut inb,
                zstd::zstd_safe::zstd_sys::ZSTD_EndDirective::ZSTD_e_continue,
            )
            .unwrap();
            frame.extend_from_slice(out.as_slice());
        }
        loop {
            let mut out = OutBuffer::around(scratch.as_mut_slice());
            let left = cctx.flush_stream(&mut out).unwrap();
            frame.extend_from_slice(out.as_slice());
            if left == 0 {
                break;
            }
        }
        largest = largest.max(cctx.sizeof());
    }
    loop {
        let mut out = OutBuffer::around(scratch.as_mut_slice());
        let left = cctx.end_stream(&mut out).unwrap();
        frame.extend_from_slice(out.as_slice());
        if left == 0 {
            break;
        }
    }
    (frame, largest.max(cctx.sizeof()))
}

/// Decodes `frame` like `BodyDecoder`: 16 KiB of input and 64 KiB of
/// output at a time. Returns the decoded length and the largest context.
fn decode(frame: &[u8], window_log_max: u32) -> (usize, usize) {
    let mut dctx = DCtx::create();
    dctx.set_parameter(DParameter::WindowLogMax(window_log_max))
        .unwrap();
    let mut scratch = vec![0u8; 64 * 1024];
    let mut decoded = 0;
    let mut largest = dctx.sizeof();
    for piece in frame.chunks(16 * 1024) {
        let mut inb = InBuffer::around(piece);
        loop {
            let mut out = OutBuffer::around(scratch.as_mut_slice());
            dctx.decompress_stream(&mut out, &mut inb).unwrap();
            decoded += out.pos();
            let full = out.pos() == out.capacity();
            largest = largest.max(dctx.sizeof());
            if inb.pos() == piece.len() && !full {
                break;
            }
        }
    }
    (decoded, largest)
}

#[test]
fn context_sizes_at_the_defaults() {
    let input = text(4 * MIB);
    for (level, wlog) in [(3, 17), (3, 16), (1, 17), (6, 17)] {
        let (frame, enc) = encode(&input, level, wlog);
        let (n, dec) = decode(&frame, wlog);
        assert_eq!(n, input.len());
        eprintln!(
            "level {level}, window log {wlog}: encoder context {:.2} MiB, decoder context {:.2} MiB",
            enc as f64 / MIB as f64,
            dec as f64 / MIB as f64
        );
        if (level, wlog) == (3, 17) {
            // DESIGN.md section 10 budgets 1.75 MiB and 0.625 MiB (measured
            // 1.62 and 0.59 with zstd 1.6.0).
            assert!(enc <= 7 * MIB / 4, "encoder {enc}");
            assert!(dec <= 5 * MIB / 8, "decoder {dec}");
        }
    }
}
