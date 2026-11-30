# Weft

Weft carries HTTP messages over one persistent, multiplexed, compressed TCP connection, so a reverse proxy can hand requests to a client that dialed out to it from behind NAT or a firewall. Several server instances can form a cluster, and each client stays connected to several of them.

- [DESIGN.md](DESIGN.md): the protocol (`WEFT/1`), the Rust API, and the rationale. [design-overview.svg](design-overview.svg) summarizes it in one picture.
- [spec/WEFT-1.md](spec/WEFT-1.md): the normative rules, with the IDs that tests cite.
- [IMPLEMENTATION_PLAN.md](IMPLEMENTATION_PLAN.md): the five implementation phases.

## Status

Phase 2 of 5: the wire codecs (`weft-proto`) and the connection engine (`weft-core`) are implemented and tested. `weft-hyper` and `weft-cluster` are placeholders until their phases.

| Crate | What it is | Status |
| --- | --- | --- |
| `weft-proto` | Sans-IO codecs and state: frames, settings, cluster admission payloads, HPACK, HTTP head mapping and validation, zstd bodies, stream grammar, flow-control windows, abuse counters | Phases 1 and 2 |
| `weft-core` | tokio driver: handshake, streams, flow control, shutdown, `Handle`, `Incoming`, `Responder`, `RecvBody`, `ReplayBody`, `MemoryBudget` | Phase 2 |
| `weft-hyper` | hyper and tower glue, tunnel helpers, examples | Phase 3 |
| `weft-cluster` | Cluster admission, placement, pools, forwarding | Phase 5 |

## Building and testing

Requires Rust 1.88 or later.

```sh
cargo test --workspace --all-features
cargo clippy --workspace --all-targets --all-features -- -D warnings
PROPTEST_CASES=10000 cargo test -p weft-proto --release                      # longer property runs
WEFT_CHAOS_SEEDS=1000 cargo test -p weft-core --test chaos --release         # hostile-I/O run
cargo deny check
```

Test vectors shared by every test are in [`spec/vectors/`](spec/vectors/).

## Fuzzing

The fuzz targets need nightly Rust and [`cargo-fuzz`](https://github.com/rust-fuzz/cargo-fuzz). Seed inputs live in `fuzz/seeds/`; libFuzzer writes what it finds to `fuzz/corpus/`, which is not committed.

```sh
cd fuzz
cargo +nightly fuzz list
cargo +nightly fuzz run frame_decoder corpus/frame_decoder seeds/frame_decoder -- -max_total_time=600
```

Targets: `frame_decoder`, `hpack_decoder`, `head_decoder`, and `body_decoder`.

## License

Licensed under either of [Apache License, Version 2.0](LICENSE-APACHE) or [MIT license](LICENSE-MIT), at your option.
