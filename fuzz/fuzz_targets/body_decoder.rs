//! Arbitrary bytes into the zstd body decoder, in arbitrary pieces.
#![no_main]

use bytes::Bytes;
use libfuzzer_sys::fuzz_target;
use weftmux_proto::body::{BodyDecoder, DecodeLimits};

fuzz_target!(|data: &[u8]| {
    let Some((&step, rest)) = data.split_first() else {
        return;
    };
    let step = usize::from(step).max(1);
    let limits = DecodeLimits::default();
    let Ok(mut dec) = BodyDecoder::new(limits) else {
        return;
    };
    let mut decoded = 0u64;
    for piece in rest.chunks(step) {
        if dec.push(Bytes::copy_from_slice(piece)).is_err() {
            return;
        }
        match dec.decode() {
            Ok(d) => decoded += d.data.len() as u64,
            Err(_) => return,
        }
    }
    dec.end_of_input();
    for _ in 0..10_000 {
        match dec.decode() {
            Ok(d) => {
                assert!(d.data.len() <= limits.chunk);
                decoded += d.data.len() as u64;
                if d.done {
                    break;
                }
            }
            Err(_) => return,
        }
    }
    assert!(decoded <= limits.max_ratio * rest.len() as u64 + limits.grace);
});
