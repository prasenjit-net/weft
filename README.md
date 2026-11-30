# Weft

Weft carries HTTP messages over one persistent, multiplexed, compressed TCP connection, so a reverse proxy can hand requests to a client that dialed out to it from behind NAT or a firewall. Several server instances can form a cluster, and each client stays connected to several of them.

- [DESIGN.md](DESIGN.md): the protocol (`WEFT/1`), the Rust API, and the rationale. [design-overview.svg](design-overview.svg) summarizes it in one picture.
- [spec/WEFT-1.md](spec/WEFT-1.md): the normative rules, with the IDs that tests cite.
- [IMPLEMENTATION_PLAN.md](IMPLEMENTATION_PLAN.md): the five implementation phases.

## Status

Phase 3 of 5: the wire codecs (`weft-proto`), the connection engine with tunnels (`weft-core`), and the hyper adapters (`weft-hyper`) are implemented and tested. `weft-cluster` is a placeholder until phase 5.

| Crate | What it is | Status |
| --- | --- | --- |
| `weft-proto` | Sans-IO codecs and state: frames, settings, cluster admission payloads, HPACK, HTTP head mapping and validation, zstd bodies, stream grammar, flow-control windows, abuse counters | Phases 1 and 2 |
| `weft-core` | tokio driver: handshake, streams, flow control, shutdown, Upgrade and CONNECT tunnels, `Handle`, `Incoming`, `Responder`, `RecvBody`, `Tunnel`, `ReplayBody`, `MemoryBudget` | Phases 2 and 3 |
| `weft-hyper` | `Forwarder` (browser side), `UpstreamProxy` and `serve` (service side), examples | Phase 3 |
| `weft-cluster` | Cluster admission, placement, pools, forwarding | Phase 5 |

## Trying it

Three terminals, from the repository root:

```sh
cargo run -p weft-hyper --example demo_upstream    # the private service, on 127.0.0.1:3000
cargo run -p weft-hyper --example reverse_server   # public: Weft on :7000, browsers on :8080
cargo run -p weft-hyper --example tunnel_client    # dials :7000, proxies to :3000
```

Then `curl http://127.0.0.1:8080/hello`, or open a WebSocket to `ws://127.0.0.1:8080/ws`, which the demo upstream echoes. The requests travel over the one connection the tunnel client dialed out.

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
