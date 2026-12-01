//! Arbitrary bytes into the frame decoder, fed in two pieces.
#![no_main]

use bytes::BytesMut;
use libfuzzer_sys::fuzz_target;
use weftmux_proto::FrameDecoder;

fuzz_target!(|data: &[u8]| {
    let Some((&split, rest)) = data.split_first() else {
        return;
    };
    let cut = usize::from(split).min(rest.len());
    let mut dec = FrameDecoder::new(16_384);
    let mut buf = BytesMut::new();
    for piece in [&rest[..cut], &rest[cut..]] {
        buf.extend_from_slice(piece);
        loop {
            match dec.decode(&mut buf) {
                Ok(Some(frame)) => {
                    // Whatever decodes must encode again without failing.
                    let mut out = BytesMut::new();
                    frame.encode(&mut out).expect("decoded frame re-encodes");
                }
                Ok(None) => break,
                Err(_) => return,
            }
        }
    }
});
