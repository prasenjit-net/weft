//! Arbitrary bytes as a sequence of HPACK blocks sharing one decoder.
#![no_main]

use libfuzzer_sys::fuzz_target;
use weftmux_proto::hpack::Decoder;

fuzz_target!(|data: &[u8]| {
    let mut dec = Decoder::new(4096);
    // A 0xff byte separates blocks, so one input exercises table state
    // carried across blocks.
    for block in data.split(|&b| b == 0xff) {
        let Ok(out) = dec.decode(block, 16_384) else {
            return;
        };
        let size: usize = out.fields.iter().map(|f| f.counted_size()).sum();
        assert!(out.too_large || size <= 16_384);
        assert!(dec.table_size() <= 4096);
    }
});
