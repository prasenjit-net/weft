//! Arbitrary bytes as an HPACK block, then decoded as a request, response,
//! and trailers. Head errors must never be connection errors.
#![no_main]

use http::Version;
use libfuzzer_sys::fuzz_target;
use weftmux_proto::head::{self, HeadKind};
use weftmux_proto::hpack::Decoder;

fuzz_target!(|data: &[u8]| {
    let Some((&flags, block)) = data.split_first() else {
        return;
    };
    let tunnel = flags & 1 != 0;
    let Ok(out) = Decoder::new(4096).decode(block, 16_384) else {
        return;
    };
    for result in [
        head::decode_request(out.fields.clone(), Version::HTTP_11, tunnel).err(),
        head::decode_response(
            out.fields.clone(),
            HeadKind::Response,
            Version::HTTP_11,
            tunnel,
        )
        .err(),
        head::decode_response(
            out.fields.clone(),
            HeadKind::Informational,
            Version::HTTP_11,
            tunnel,
        )
        .err(),
        head::decode_trailers(out.fields).err(),
    ]
    .into_iter()
    .flatten()
    {
        assert!(!result.is_connection_error());
    }
});
