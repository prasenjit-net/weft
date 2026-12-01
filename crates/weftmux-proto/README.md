# weftmux-proto

Sans-IO codecs for WEFT/1, a protocol that carries HTTP over one persistent, multiplexed, compressed connection (for example, a reverse tunnel from an origin behind NAT to a public edge).

This crate turns bytes into typed values and back. It has no sockets, no async code, and no runtime dependency:

- frames, SETTINGS, and the cluster admission payloads;
- HPACK with never-indexed fields and bounded decoding;
- the mapping between `http` messages and Weft heads, with strict validation;
- the zstd body codec (one frame per message half, lazy bounded decoding, ratio and window limits);
- stream state, flow-control windows, and abuse counters, with time passed in.

All input is treated as untrusted: decoders return errors carrying the code to send, and never panic. The codecs are fuzzed continuously.

Most applications want [`weftmux-core`](../weftmux-core), which runs a connection on tokio. Use this crate directly to build another driver or to test an implementation against the vectors in `spec/vectors/`.

```rust
use bytes::BytesMut;
use weftmux_proto::{Frame, FrameDecoder, StreamId};

let mut wire = BytesMut::new();
Frame::WindowUpdate { stream: StreamId::ZERO, increment: 65_536 }
    .encode(&mut wire)
    .unwrap();

let mut decoder = FrameDecoder::new(16_384);
let frame = decoder.decode(&mut wire).unwrap().unwrap();
assert!(matches!(frame, Frame::WindowUpdate { increment: 65_536, .. }));
```

See [DESIGN.md](https://github.com/prasenjit-net/weftmux/blob/main/DESIGN.md) for the protocol and [spec/WEFT-1.md](https://github.com/prasenjit-net/weftmux/blob/main/spec/WEFT-1.md) for its numbered rules.

Licensed under either of Apache License 2.0 or MIT, at your option.
