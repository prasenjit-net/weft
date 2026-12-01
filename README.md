# weftmux

weftmux implements `WEFT/1` (Weft for short), a protocol that carries HTTP messages over one persistent, multiplexed, compressed TCP connection, so a reverse proxy can hand requests to a client that dialed out to it from behind NAT or a firewall. Several server instances can form a cluster, and each client stays connected to several of them.

- [DESIGN.md](DESIGN.md): the protocol (`WEFT/1`), the Rust API, and the rationale. [design-overview.svg](design-overview.svg) summarizes it in one picture.
- [spec/WEFT-1.md](spec/WEFT-1.md): the normative rules, with the IDs that tests cite.
- [IMPLEMENTATION_PLAN.md](IMPLEMENTATION_PLAN.md): the five implementation phases.
- [CHANGELOG.md](CHANGELOG.md) and [BENCHMARKS.md](BENCHMARKS.md): what each release contains, and the recorded performance baseline.
- [RELEASING.md](RELEASING.md): how a release is cut and published.
- [llms.txt](llms.txt) and [docs/llm/](docs/llm/): guides for using the library, written for AI coding agents, with code that is compiled against the crates.

## Status

All five phases are implemented. Every crate is published on crates.io as `0.1.0-alpha.1`, a pre-release of 0.1.0. The core crates (`weftmux-proto`, `weftmux-core`, `weftmux-hyper`) meet the 0.1.0 release bar; `weftmux-cluster` is tested in one process with a simulated network.

| Crate | What it is | Status |
| --- | --- | --- |
| `weftmux` | The umbrella crate: re-exports the others, with features `hyper`, `cluster`, and `gossip` | 0.1.0-alpha.1 |
| `weftmux-proto` | Sans-IO codecs and state: frames, settings, cluster admission payloads, HPACK, HTTP head mapping and validation, zstd bodies, stream grammar, flow-control windows, abuse counters | 0.1.0-alpha.1 |
| `weftmux-core` | tokio driver: handshake, streams, flow control, shutdown, Upgrade and CONNECT tunnels, `Handle`, `Incoming`, `Responder`, `RecvBody`, `Tunnel`, `ReplayBody`, `MemoryBudget` | 0.1.0-alpha.1 |
| `weftmux-hyper` | `Forwarder` (browser side), `UpstreamProxy` and `serve` (service side), examples | 0.1.0-alpha.1 |
| `weftmux-cluster` | `Node` (admission, placement, join tokens, revocation, peer links, forwarding), `ClientPool`, `Membership` over `chitchat` gossip | 0.1.0-alpha.1 |

## Trying it

Three terminals, from the repository root:

```sh
cargo run -p weftmux-hyper --example demo_upstream    # the private service, on 127.0.0.1:3000
cargo run -p weftmux-hyper --example reverse_server   # public: Weft on :7000, browsers on :8080
cargo run -p weftmux-hyper --example tunnel_client    # dials :7000, proxies to :3000
```

Then `curl http://127.0.0.1:8080/hello`, or open a WebSocket to `ws://127.0.0.1:8080/ws`, which the demo upstream echoes. The requests travel over the one connection the tunnel client dialed out.

Each terminal prints an access log. The reverse server gives every request an `x-request-id`, so one request can be followed through all three:

```text
reverse_server  access 127.0.0.1:51670 "GET /hello HTTP/1.1" 200 1.7ms id=1
tunnel_client   access stream 1 "GET /hello" done in 1.1ms id=1
demo_upstream   access 127.0.0.1:51671 "GET /hello HTTP/1.1" 200 11.1µs id=1
```

The tunnel client's stream number goes up with each request on the same connection. A WebSocket is logged as `101` at the edge and as `tunnel closed after …` by the tunnel client.

A three-node cluster, in five terminals:

```sh
cargo run -p weftmux-cluster --example cluster_node -- 1     # and 2, and 3
cargo run -p weftmux-cluster --example cluster_client -- demo/1
curl http://127.0.0.1:8002/demo/hello                    # any node: 8001 to 8003
```

The client connects through node 1, then to its placement. Stop a node and it stays reachable through the others. The node that took the request logs it with its route (`access … "GET /demo/hello HTTP/1.1" route=demo 200 0.9ms id=node-2-1`), and the client logs the same `id` with the stream the request arrived on.

## Building and testing

Requires Rust 1.88 or later.

```sh
cargo test --workspace --all-features
cargo clippy --workspace --all-targets --all-features -- -D warnings
PROPTEST_CASES=10000 cargo test -p weftmux-proto --release                      # longer property runs
WEFT_CHAOS_SEEDS=1000 cargo test -p weftmux-core --test chaos --release         # hostile-I/O run
cargo test -p weftmux-core --test security --test memory -- --nocapture         # attacks and memory, with measured peaks
cargo test -p weftmux-proto --test zstd_contexts -- --nocapture                 # zstd context sizes
cargo test -p weftmux-cluster --test exit_criteria -- --nocapture             # the cluster's M10 bar
cargo test -p weftmux-docs-check                                                # the code in docs/llm/ (also part of --workspace)
cargo bench -p weftmux-proto && cargo bench -p weftmux-core                         # benchmarks (BENCHMARKS.md)
cargo deny check
```

Test vectors shared by every test are in [`spec/vectors/`](spec/vectors/).

## Fuzzing

The fuzz targets need nightly Rust and [`cargo-fuzz`](https://github.com/rust-fuzz/cargo-fuzz). Hand-written seed inputs live in `fuzz/seeds/`. `fuzz/corpus/` holds the minimized corpus from the release fuzzing campaign; runs add to it. CI fuzzes each target for 60 seconds on every pull request and 30 minutes nightly.

```sh
cd fuzz
cargo +nightly fuzz list
cargo +nightly fuzz run frame_decoder corpus/frame_decoder seeds/frame_decoder -- -max_total_time=600
```

Targets: `frame_decoder`, `hpack_decoder`, `head_decoder`, `body_decoder`, and `connection`, which feeds arbitrary bytes to a whole connection as its peer, with an application answering, and requires it to end within an hour of virtual time. `cargo test -p weftmux-core --test fuzz_seeds -- --ignored` regenerates the `connection` seeds.

## License

Licensed under either of [Apache License, Version 2.0](LICENSE-APACHE) or [MIT license](LICENSE-MIT), at your option.
