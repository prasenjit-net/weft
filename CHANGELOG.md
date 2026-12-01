# Changelog

All notable changes to the weftmux crates. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the crates follow [Semantic Versioning](https://semver.org/). Until 1.0, a minor version may break the API.

## [Unreleased]

### Added

- Guides for AI coding agents: `llms.txt` and `docs/llm/` (concepts, recipes, API references for the three main crates, and rules and troubleshooting). Their code is compiled, and run where it can be, by the unpublished `weftmux-docs-check` crate, so `cargo test --workspace` fails when a guide falls out of step with the API.

### Fixed

- `weftmux-hyper`: the `reverse_server` example now skips draining connections when routing, as its documentation said; before, it skipped only closed ones, so new requests could reach a connection that would refuse them.
- `weftmux-hyper`: `Forwarder::forward`'s documentation lists 504, which timeouts produce.

## [0.1.0-alpha.1] - 2026-12-01

A pre-release of the code that becomes 0.1.0, published to claim the crate names: `weftmux-proto`, `weftmux-core`, `weftmux-hyper`, `weftmux-cluster`, and `weftmux`, a new umbrella crate that re-exports the others (the cluster behind the `cluster` and `gossip` features). Everything listed under 0.1.0 below is included, and `weftmux-cluster` as described there. The API may still change before 0.1.0.

## [0.1.0] - unreleased

The first release of `weftmux-proto`, `weftmux-core`, and `weftmux-hyper`, implementing `WEFT/1` as specified in DESIGN.md v0.4.3 and `spec/WEFT-1.md`. The crates were renamed from `weft-*` to `weftmux-*` before publishing, because `weft-core` and `weft` are other projects' crates; the protocol keeps the name `WEFT/1`. `weftmux-cluster` is published with it as a pre-release only.

### weftmux-proto

- Frame codec for all ten frame types, with an incremental decoder that never panics on input.
- SETTINGS, error codes, and the HELLO and PLACEMENT admission payloads.
- HPACK with never-indexed fields, Huffman only when shorter, and decoding bounded by the head-size limit (expansion bombs are cut off without building fields).
- Mapping between `http` requests, responses, and trailers and Weft heads, with strict validation: pseudo-headers, connection-specific fields, `content-length`, `te`, and `:protocol` for tunnels.
- zstd body codec: one frame per message half, any DATA slicing, lazy decoding in bounded chunks, window, dictionary, trailing-byte, truncation, and ratio checks; and the policy that decides when to compress.
- Stream ID rules and half grammars, flow-control windows on wire bytes with refunds and credit reclaim, and the abuse counters (reset rate, accepted-reset share counted per opened stream, junk-frame budget).

### weftmux-core

- `handshake` over any `AsyncRead + AsyncWrite`, returning a `Handle`, `Incoming`, and the `Connection` future.
- Requests in both directions, streamed bodies with flow control, optional zstd compression per message, trailers, informational responses (`ext::OnInformational`), and early responses.
- Upgrade and CONNECT tunnels (`Handle::open_tunnel`, `Responder::accept_tunnel`) with half-close.
- Retries: `SendError::into_head` returns the head of a request the peer never acted on, and `ReplayBody` replays its body up to a limit.
- Two-phase graceful shutdown, keepalive, write-stall and credit-stall timeouts, stream-ID retirement, and a bounded queue of requests waiting for a stream slot.
- Limits from DESIGN.md section 10, each with a security test that also checks memory: rapid reset, ping, control-frame, junk-frame, and refused-stream floods, zero-window and withheld-connection-credit stalls, unread bodies, HPACK and decompression bombs, and decoder-context exhaustion.
- `MemoryBudget`, shared across connections, turning memory pressure into backpressure.
- `metrics::Observer` callbacks and tracing spans.

- Cluster admission inside the handshake (`admission::connect`, `admission::accept`), and the handle methods the cluster layer needs: `graceful_shutdown_with`, `close`, `peer_goaway_code`, `in_flight`, `is_draining`, `send_placement`, and `placements`.

### weftmux-hyper

- `Forwarder`: a hyper and tower service that forwards browser requests over Weft, retries refused requests on another connection with the body replayed, maps failures to HTTP statuses, and joins Upgrade and CONNECT requests to tunnels.
- `UpstreamProxy` and `serve`: answer requests arriving over Weft from an HTTP/1.1 upstream or any tower service.
- Examples: `reverse_server`, `tunnel_client`, and `demo_upstream`.

### weftmux-cluster (not released with 0.1.0)

- `Node`: admission through an `Admit` hook, with join tokens, revocation, duplicate-ID displacement, admission rate limiting, and memory-based refusal; deterministic placement with landing-connection release; peer links; forwarding with replay, deadlines, and power-of-two-choices load balancing; tunnels relayed hop by hop; metrics.
- `ClientPool`: bootstrap, parallel dials, the view-agreement rule, make-before-break, backoff with full jitter, and a merged `incoming()`.
- `Membership` with `ChitchatMembership` (feature `gossip`) and `MemoryNetwork` for tests.
- Examples: `cluster_node` and `cluster_client`.

### Quality

- Vectors for every frame in DESIGN.md section 4 and RFC 7541 appendix C; property, model-based, chaos-I/O, interop, security, and memory tests.
- Five fuzz targets, including a whole connection fed arbitrary bytes, with a committed corpus. Before release they ran for more than 25 CPU-hours with no findings.
- Criterion benchmarks with a recorded baseline (BENCHMARKS.md).
- A multi-node cluster harness in one process, with placement vectors, membership changes, failures, partitions, reconnect storms, skewed clocks, and the M10 bar.
