# weftmux implementation plan

Nov 30, 2026 · tracks [DESIGN.md](DESIGN.md) draft v0.4

This plan turns the design into code in five phases. Each phase is one pull request, stacked on the one before it, and each ends with working, tested code that the next phase builds on. Work stops after each phase until its pull request has been reviewed.

The phases group the design's milestones (DESIGN.md section 13) into larger steps:

| Phase | Name | Design milestones | Crates touched | Pull request base |
| --- | --- | --- | --- | --- |
| 1 | Foundations and wire codecs | M0, M1, M2, M3 | `weftmux-proto` (codec half), workspace, CI, `spec/` | `main` |
| 2 | Connection engine | M4, M5 | `weftmux-proto` (state half), `weftmux-core` | Phase 1 |
| 3 | Full HTTP surface, tunnels, and adapters | M6, M7, M8 | `weftmux-core`, `weftmux-hyper`, examples | Phase 2 |
| 4 | Hardening and core 0.1.0 | M9 | all core crates, `fuzz/`, `benches/` | Phase 3 |
| 5 | Cluster | M10 | `weftmux-cluster`, examples | Phase 4 |

```text
main ── phase/1-wire-codecs ── phase/2-connection-engine ── phase/3-http-tunnels-adapters ── phase/4-hardening ── phase/5-cluster
```

## How the stacked pull requests work

- **Branches.** Each phase has its own branch, cut from the previous phase's branch. Each pull request targets the previous phase's branch, so its diff shows only that phase's work. Phase 1 targets `main`.
- **Review order.** Pull requests are reviewed and merged bottom-up. When Phase N merges, Phase N+1's base is changed to `main` and it is rebased.
- **Changes after review.** A fix requested on a lower phase is committed on that phase's branch. The branches above it are then rebased with `git rebase --update-refs`, so the whole stack moves in one step and every pull request stays current.
- **Stopping points.** After opening each pull request, work stops until the reviewer says to continue. A phase is not started on top of a pull request that still has open requested changes affecting its interfaces.
- **Commits.** Commits within a phase are kept reviewable: one commit per module or concern (for example, "frame codec", "HPACK", "body codec"), each building and passing tests on its own.
- **Definition of done for every phase.**
  - `cargo fmt --check`, `cargo clippy --all-targets --all-features -- -D warnings`, and `cargo test --all-features` pass locally and in CI.
  - Every public item has rustdoc, and every normative rule the phase implements is cited by rule ID in at least one test.
  - The phase's exit criteria (below) are met and listed in the pull request description with the evidence.
  - DESIGN.md is updated if implementation forced a design change, with a decision-log entry.

## Cross-cutting conventions

- **Rust.** Edition 2024; minimum supported Rust version 1.88 (needed for `let` chains), checked in CI. `#![forbid(unsafe_code)]` in `weftmux-proto` and `weftmux-core`. In `weftmux-proto`, clippy denies `unwrap_used`, `expect_used`, `indexing_slicing`, and `panic` outside tests, because all its input is untrusted.
- **Layering.** `weftmux-proto` never depends on tokio and never performs I/O. CI checks this with `cargo tree -p weftmux-proto` against a deny list.
- **Rule IDs.** `spec/WEFT-1.md` holds the normative rules with IDs such as `W-FRAME-03`. Tests name the rule they check, for example `#[test] fn w_frame_03_ping_length()`, so a failing test points at the rule.
- **Test vectors.** Vectors live in `spec/vectors/*.txt`: `[id]` starts a vector, followed by `key value` lines (`hex` lines hold bytes) and `#` comments. Tests load them, so vectors are shared by every test and by other implementations.
- **Errors.** `weftmux-proto` returns typed errors carrying the `ErrorCode` and whether the error is connection-level or stream-level. It never panics on input.
- **Dependencies.** Added only when the design names them or a phase's plan justifies them. `cargo deny` checks licenses and advisories from Phase 1 on.

## Phase 1: Foundations and wire codecs

**Goal.** Everything that turns bytes into typed values and back, with no connection state: frames, settings, cluster admission payloads, HPACK, the HTTP head mapping with its validation, and the zstd body codec. At the end of this phase, every hex vector in DESIGN.md section 4 round-trips, and every decoder rejects malformed input with the right error code.

**Scope**

1. **Workspace and tooling (M0)**
   - Cargo workspace with `crates/weftmux-proto`, and placeholder `weftmux-core`, `weftmux-hyper`, and `weftmux-cluster` crates so names and layout are fixed early.
   - `rust-toolchain.toml`, `rustfmt.toml`, `clippy.toml`, workspace lints, `deny.toml`, `.gitignore`, README, and the license files (MIT OR Apache-2.0, pending open question 6).
   - GitHub Actions: format, clippy, tests on stable and on the minimum supported version, `cargo deny`, and the `weftmux-proto` no-tokio check.
   - `spec/WEFT-1.md` with numbered rules for the wire format, settings, head mapping, and compression (DESIGN.md sections 3, 4, 6, 7). Later phases add the rules they implement.
   - `spec/vectors/` with the section 4 vectors, plus RFC 7541 appendix C vectors.
2. **Frame codec (M1)**: `frame.rs`, `settings.rs`, `error.rs`, `admission.rs`
   - 9-byte header; all ten frame types, with typed flags.
   - Per-type checks: payload lengths, which stream IDs are allowed, `MAX_FRAME_SIZE`, and the `TRAILERS` frame's required `END_STREAM`.
   - Unknown frame types surface as `Frame::Unknown` with their length, so the driver can count them as junk without buffering them.
   - Incremental decoder: `Decoder::decode(&mut BytesMut) -> Result<Option<Frame>, FrameError>`, which returns `None` on partial input and never panics. Encoder: `Frame::encode(&self, &mut BytesMut)`.
   - SETTINGS: parsing and validation (ranges, duplicate IDs, length a multiple of 6), unknown IDs ignored, protocol defaults applied for missing IDs.
   - Error codes 0 to 14, with unknown codes kept as raw values.
   - HELLO and PLACEMENT payload codecs (section 11), including the exact-fill rule and the `RELEASE` flag. They are pure wire formats, so they belong here even though the cluster arrives in Phase 5.
3. **HPACK (M2)**: `hpack/` with `huffman.rs`, `table.rs`, `encoder.rs`, `decoder.rs`
   - A Weft-owned implementation (the design allows either; no maintained public crate exposes never-indexed literals and a running decoded-size count). Integer and string primitives, the static table, a dynamic table with eviction, and the Huffman code with a canonical decoder that rejects padding longer than 7 bits, EOS, and non-1 padding.
   - Encoder: Huffman only when strictly shorter; never-indexed literals for sensitive names and short cookies; a dynamic table size update at the start of the first block when the encoder's table differs from the decoder's.
   - Decoder: enforces the advertised table size; tracks the decoded size as `name + value + 32` per field; past the limit, it stops building fields but keeps applying table changes, then reports head-too-large.
4. **Head mapping and validation (M2)**: `head.rs`, `validate.rs`
   - `http::Request`/`Response` to an ordered field list and back, for the three head kinds plus trailers. Covers pseudo-headers, `:protocol` for tunnels, `Host` folded into `:authority`, and the HEADERS 4-byte prefix (`kind`, `http_version`, `body_codec`).
   - Validation shared by encoder and decoder: pseudo-header rules, lowercase token names, value bytes, no `host`, connection-specific headers stripped on encode and rejected on decode, `te: trailers` only, `content-length` digits only with repeated equal values collapsed, and trailer filtering.
   - Optional cookie splitting and joining.
   - Size accounting: the sender's limit is `min(peer MAX_HEAD_SIZE, peer MAX_FRAME_SIZE - 16)`, checked before encoding.
5. **Body codec (M3)**: `body_codec.rs`
   - `BodyEncoder`: streaming zstd with level, window log (capped by the peer), `flush()`, and `finish()`. It produces exactly one zstd frame per half, with no dictionary.
   - `BodyDecoder`: takes compressed bytes in any slicing and yields at most `decode_chunk` decoded bytes per call. It rejects, as `COMPRESSION_ERROR`:
     - invalid data;
     - a window above the advertised maximum;
     - a dictionary ID;
     - bytes after the end of the frame;
     - a frame still incomplete at end of half.
     It also enforces the ratio limit after the 1 MiB grace allowance.
   - The compression policy function (section 7, "Choosing the codec"), as a pure function of head fields and counters.

**Tests**

- Unit tests on every hex vector, in both directions.
- Property tests:
  - any frame round-trips, and any split of its bytes decodes the same;
  - random legal heads round-trip after the fidelity policy;
  - random illegal heads are rejected on both sides;
  - an encoded head never exceeds its counted size;
  - body round-trips hold with random chunking and random slicing.
- HPACK: RFC 7541 appendix C (C.2 to C.6), Huffman edge cases, table eviction, and size-update rules.
- Negative tests for every rejection listed above, each citing its rule ID.
- Fuzz targets (`fuzz/`): frame decoder, HPACK decoder, head decoder with validation, and body decoder. In this phase they build and run a short smoke test. Long runs come in Phase 4.

**Exit criteria**

- Every section 4 vector passes in both directions. Every RFC 7541 appendix C vector decodes exactly, and encodes byte for byte except seven where Weft's HPACK policy deliberately differs from the RFC's choices: the four single-representation examples in C.2, plus C.5.3, C.6.2, and C.6.3 (rule W-HPACK-00).
- Property tests pass at 10,000 cases per property.
- Each fuzz target runs 10 minutes without a finding.
- `weftmux-proto` has no tokio dependency, no `unsafe`, and no `unwrap` in decode paths.
- CI is green.

**Risks.** HPACK and Huffman are the most error-prone pieces; the RFC vectors and the fuzz targets are the guard. The zstd crate's streaming API must expose window-log limits and frame-end detection; if it falls short, `zstd-safe` is used directly.

## Phase 2: Connection engine

**Goal.** Two peers can hold a Weft connection over any `AsyncRead + AsyncWrite` and run many concurrent exchanges with correct flow control, shutdown, and cancellation. This is the heart of the protocol; it includes the v0.4 core additions.

**Scope**

1. **Pure state machine (M4)**, in `weftmux-proto`: `stream_state.rs`, `flow.rs`, `limits.rs`, `abuse.rs`
   - Half grammars and stream states, including frames that cross on the wire. Covers closed and skipped streams, the early-response rule (stop stream credit, then RST\_STREAM `NO_ERROR`), and `STREAM_CLOSED` only for real peer bugs.
   - Stream ID rules: parity, strictly increasing, assigned at write time, and retirement at 2^31 − 1 − 2^24.
   - Flow control on wire bytes: stream and connection windows, immediate refunds for discarded DATA, coalesced WINDOW\_UPDATE at half a window, overflow and zero-increment errors.
   - Credit reclaim policy (a quarter of the window, `reclaim_after`) and credit-stall detection, as pure decisions driven by a clock passed in.
   - Abuse counters: unaccepted resets per 10 s, the accepted-reset share over the last 1,000 streams, the junk-frame budget, and the control-reply queue.
   - `MAX_COMPRESSED_STREAMS` accounting in both directions.
2. **Driver (M5)**, in `weftmux-core`: `config.rs`, `conn.rs`, `driver.rs`, `handle.rs`, `incoming.rs`, `pump.rs`, `body.rs`, `shutdown.rs`, `error.rs`
   - `handshake()`: preface, SETTINGS, wait for the peer's SETTINGS, the initial connection WINDOW\_UPDATE, and `handshake_timeout`.
   - Reader and writer tasks:
     - The writer encodes HPACK and assigns stream IDs at write time.
     - It sends control frames first, then queued heads in FIFO order, then round-robin DATA.
     - It enforces the write-buffer high-water mark and `write_timeout`.
   - `Handle` with `send_request` (returning `SendError`), `graceful_shutdown`, `draining`, `closed`, and `peer_settings`.
   - The bounded pending-open queue: `max_pending_opens` and `open_timeout`, failing with `Error::Overloaded`.
   - `Incoming` with its bounded accept queue, which refuses streams with `REFUSED_STREAM` when full. `Responder` with `send_response`, `send_informational`, and `reset`.
   - Body pumps with per-stream and per-connection send-buffer limits, and zstd compression with flush on `Pending`.
   - `RecvBody`:
     - lazy, chunked decoding on the reader's task;
     - credit returned as the application consumes;
     - refunds on drop;
     - `Content-Length` counting.
   - `ReplayBody` and `Rewind`.
   - `MemoryBudget`: connection credit is granted from it, and send buffers and encoders draw from it.
   - Keepalive PING, ping timeout, and two-phase GOAWAY with notice and final, honouring `last_stream_id` rules and retryability.
   - Drain timeout, retirement before stream-ID exhaustion, and cancellation at every step. Dropping a `send_request` future before the head is written leaves no trace.
   - The metrics `Observer` trait with no-op defaults, and tracing spans per connection and per stream.

**Tests**

- Model-based tests of the state machine against a reference model, with random legal and illegal frame sequences, including crossing frames.
- Flow-control conservation properties: no window goes negative or overflows, credit is conserved including refunds, and the sender never exceeds a window.
- Driver tests over tokio `duplex`:
  - 1,000 concurrent streams and large bodies;
  - cancellation at every step;
  - two-phase GOAWAY with streams opened during the notice;
  - retirement with stream IDs started near 2^31 (a test-only config);
  - the full pending-open queue and `open_timeout`;
  - `ReplayBody` below and above its limit;
  - many connections sharing one exhausted `MemoryBudget` without deadlock.
- A `ChaosIo` transport that splits reads and writes down to one byte, injects short writes and delays, stalls writes, and closes abruptly. All tests run seeded under `tokio::time::pause`.

**Exit criteria**

- 1,000 concurrent streams on loopback.
- `ChaosIo` tests pass with 1,000 seeds.
- The stream table and every buffer are empty after every test.
- No test depends on wall-clock time.

**Risks.** Deadlocks between reader, writer, pumps, and the application are the main risk. The design rule that the reader never waits on the writer or the application is enforced structurally, with bounded queues only, and `ChaosIo` with stalls is the test for it.

## Phase 3: Full HTTP surface, tunnels, and adapters

**Goal.** Everything HTTP can carry works end to end through real hyper servers and clients, including WebSockets and CONNECT. The library is usable from an application.

**Scope**

1. **HTTP surface (M6)**
   - Phase 2 already delivers trailers in both directions (including oversize trailers), sending informational responses, early responses, and `Content-Length` checks on both sides, because the driver needed them.
   - Still to do: delivering informational responses to the requester (today they are counted and dropped), the exemptions for tunnels, and an interop check of each item against hyper.
   - Mapping of every error to its HTTP status in the adapter (431, 502, 503, 504).
2. **Tunnels (M7)**
   - `Handle::open_tunnel` returning `TunnelOutcome`; `Responder::accept_tunnel`.
   - The `Tunnel` type (`AsyncRead + AsyncWrite`) with half-close through `poll_shutdown` and reset on drop.
   - Upgrade (`:protocol`) and CONNECT heads, with `FEATURES.TUNNEL` negotiation and `Error::Unsupported` otherwise.
   - DATA before acceptance is a stream error.
3. **Adapters and examples (M8)**, in `weftmux-hyper`
   - `Forwarder`, a `tower::Service` and `hyper::service::Service` over one or more `Handle`s, with the retry loop from DESIGN.md section 9 (`SendError`, `ReplayBody`, at most two attempts). A newtype, because the orphan rule forbids implementing `tower::Service` for `Handle` here.
   - A helper that serves `Incoming` with any `tower::Service`.
   - Tunnel proxying on both sides (in `Forwarder` and `UpstreamProxy`), which rebuilds `Upgrade` and `Connection` headers.
   - Examples: `reverse_server` (hyper listener to `Handle`) and `tunnel_client` (dial out, then proxy to a local upstream).

**Tests**

- An interop suite: browser-like hyper client → hyper edge → Weft → Weft → hyper upstream. It compares responses for:
  - trailers, 100 and 103, HEAD, 204, and early 413;
  - large compressed and uncompressed bodies, and streaming server-sent events, which must not be held back by compression;
  - a WebSocket echo through an Upgrade tunnel, and CONNECT with half-close.

**Exit criteria**

- The interop suite is green.
- Both examples run end to end with `curl` and a WebSocket client.

## Phase 4: Hardening and core 0.1.0

**Goal.** The core crates meet the release bar in DESIGN.md section 12. Publishing to crates.io itself waits for an explicit decision; this phase makes the crates ready.

**Scope**

- **Fuzzing.** Add a whole-`Connection` fuzz target fed arbitrary bytes, and assert bounded memory and time. Commit the corpus. CI runs a 60-second smoke test per target on every pull request, and a scheduled nightly job runs longer.
- **Security tests.** Each asserts that its limit fires with the right code while memory stays within the section 10 budget:
  - rapid reset;
  - ping, control-frame, and junk-frame floods;
  - zero-window stall, and an application that stops reading (credit reclaim);
  - HPACK bomb, decompression bomb, and decoder-context exhaustion.
  A burst of legitimate browser cancellations must not trip the reset limits.
- **Memory measurement.** Measure memory per connection against the published budget, and confirm the zstd context estimates in section 10. Update DESIGN.md with the measured numbers.
- **Benchmarks** (`criterion`):
  - frames per second, and HPACK ratio on a corpus of real header sets;
  - body throughput with and without zstd;
  - fairness across N streams;
  - p99 latency under load.
  Record the results as the baseline.
- **Docs and release.**
  - Crate-level docs, README examples, and `CHANGELOG.md`.
  - `cargo semver-checks` in CI.
  - Crate name availability check (open question 6).
  - Version 0.1.0 in the manifests.

**Exit criteria.** The release bar in DESIGN.md section 12:

- All spec vectors pass, and the interop suite is green.
- The fuzz targets have run at least 24 CPU-hours in total with no open findings.
- The security tests pass, and measured memory stays within budget.
- Benchmarks are recorded.

**As built.** Hardening changed the driver in six places, all recorded in DESIGN.md v0.4.3: closed-stream RST\_STREAM and WINDOW\_UPDATE and unsolicited PING acknowledgements now count as junk; provoked RST\_STREAM replies share the control-reply cap; withheld connection credit starts the credit-stall clock; the accepted-reset share counts streams when they open; delivered DATA is copied out of the read buffer; and Huffman-decoded strings drop their spare capacity. Measuring memory replaced the 58 MiB estimate with about 80 MiB per connection, mostly because zstd contexts are larger than estimated. zstd allocates through the C allocator, so its contexts are measured by asking zstd (`ZSTD_sizeof_*`) rather than by the heap counter the other memory tests use. `weft-core` and `weft` are taken on crates.io, so publishing waits for a naming decision (since settled: the crates are `weftmux-*`); `cargo-semver-checks` runs in CI but skips until the first release gives it a baseline. The release fuzzing ran 25.4 CPU-hours with no findings (each codec target 3.2 hours on one worker, the connection target 3.2 hours on four workers against the final driver), and its minimized corpus is committed. The benchmark baseline is in BENCHMARKS.md.

## Phase 5: Cluster

**Goal.** Several nodes form a cluster, clients keep connections to several nodes, and requests reach a client from any node. Covers DESIGN.md section 11 as of v0.4.

**Scope**, in `weftmux-cluster`: `admit.rs`, `placement.rs`, `token.rs`, `directory.rs`, `peer.rs`, `forward.rs`, `pool.rs`, `node.rs`, `revoke.rs`

- **Admission.** HELLO and PLACEMENT exchange in the driver:
  - negotiated through `FEATURES.ADMISSION`;
  - no streams before admission completes;
  - the `Admit` hook, with `Admission { routes, request_timeout }`;
  - admission rate limiting and memory-budget refusal;
  - landing-connection admission with `RELEASE` instead of refusal.
- **Placement.**
  - Weighted rendezvous hashing with zone spread.
  - The `view_id` digest, and a versioned algorithm where all nodes use the lowest version any live node advertises.
  - Fresh PLACEMENT frames whenever the placement changes and before the token expires.
- **Join tokens.** HMAC-SHA256 over client ID, session ID, expiry, and an optional certificate hash. Two keys for rotation; `token_skew`.
- **Revocation and duplicate IDs.** Revocation list in gossip; optional `revalidate_interval`. Session displacement with `SESSION_DISPLACED`, and `PoolError::Displaced`.
- **Directory.** A membership trait with a gossip implementation; evaluate `chitchat` and `foca` and record the choice in the decision log. It publishes sessions, routes, and load summaries.
- **Peer links.**
  - Full mesh, with the lower node ID dialing.
  - Their own settings profile, up to `max_peer_links` per pair.
  - Make-before-break replacement.
  - mTLS identity checked against the cluster certificate authority.
- **Forwarding.**
  - Choosing a holder by power of two choices with `local_slack`.
  - `weft-hop` and `weft-deadline`.
  - `ReplayBody` for retries after `REFUSED_STREAM`.
  - `forward_attempts`, 502, 503, and 504.
  - Tunnels relayed hop by hop.
- **Client pool.**
  - Bootstrap, then parallel dials with jitter.
  - The view-agreement rule and `placement_dwell`.
  - Make-before-break.
  - Exponential backoff with full jitter.
  - Fallback to the bootstrap address, and the `max_connections` cap.
- **Observability.** Trace context across hops and the cluster metrics from DESIGN.md section 10.
- **Examples.** `cluster_node` and `cluster_client`.

**Tests.** A multi-node harness in one process, with in-memory transports and simulated gossip:

- HELLO and PLACEMENT vectors.
- Placement determinism and zone spread.
- Membership changes:
  - landing release;
  - make-before-break when a node drains;
  - diverging views, and a rolling upgrade of the placement algorithm.
- Forwarding:
  - a stale directory;
  - refused forwards below and above the replay limit;
  - deadlines expiring at each hop;
  - saturated and retiring peer links;
  - load spread across instances of one route.
- Failures:
  - skewed node clocks;
  - node kills, partitions, and reconnect storms.
- Identity:
  - duplicate client IDs;
  - revocation.

**Exit criteria.** The M10 bar from DESIGN.md section 13:

- A 5-node test cluster survives killing or draining any node with no client losing connectivity.
- Forwarding retries pass.
- A reconnect storm stays within admission limits.
- No client re-authenticates during membership changes.

**Risks.** Gossip library fit is the largest unknown. The directory is behind a trait from the start, and a static, file-based membership implementation is built first so every other test can run without gossip.

**As built.**

- **Core changes.** Admission lives in `weftmux-core` (`admission::connect` and `admission::accept`), with handle methods for the cluster: `graceful_shutdown_with`, `close`, `peer_goaway_code`, `in_flight`, `is_draining`, `send_placement`, and `placements`.
- **Membership.** Gossip is `chitchat` (DESIGN.md D33). In place of the planned static, file-based membership, `MemoryNetwork` simulates gossip in process: rounds, failure timeouts, one-way cuts, and partitions. It covered the same need, letting every other test run without gossip, and it can also make views diverge. One test runs real `chitchat` over its in-memory transport.
- **Harness.** Nodes, clients, and the load balancer talk over an in-memory fabric whose partitions stall connections, as TCP does. All tests run under paused time, so a 30-second dwell costs nothing.
- **Design changes.** Implementing and testing changed the design in ten places, recorded in DESIGN.md v0.4.4 and decisions D33 and D34. The main ones:
  - a `weft-route` header;
  - route timeouts carried in the directory;
  - nodes, not clients, releasing connections;
  - a dead view adopted at once;
  - bootstrap connections identified;
  - draining and refusing nodes avoided.
- **Exit criteria, all met:**
  - **Losing any node.** `tests/exit_criteria.rs` kills or drains each of five nodes in turn, then restarts it, under continuous traffic. Measured: no failed requests in about 8,500, no client below two connections, and one full authentication per client.
  - **Forwarding retries.** `tests/forwarding.rs`: a stale directory is refused and retried, a refused body is replayed below the limit and not above it, deadlines expire at each hop, and peer links grow and are replaced.
  - **Reconnect storm.** `tests/failures.rs`: 24 clients reconnecting at once to a restarted node are admitted within its rate limit (10 per second here), and the excess is told to back off.
  - **No re-authentication.** Every membership test asserts one full authentication per client.
- **Examples.** `cluster_node` and `cluster_client` run a three-node cluster on localhost over TCP and UDP gossip.
- **Not done.** Opening extra links to one client when a single connection is the bottleneck (`connections` above 1) is not implemented: placements always ask for 1. Peer links do grow when busy.

## Decisions this plan takes on open questions

The design leaves some questions open (DESIGN.md section 14). Until they are answered, the plan proceeds with these defaults, all of which are cheap to change:

| Question | Default used | Changes needed if answered differently |
| --- | --- | --- |
| 1. Client-to-server requests | Kept (symmetric roles) | Phase 2 could hide the client half of `Handle` |
| 3. Streams and throughput per connection | Design defaults (1,000 streams, 512 KiB and 16 MiB windows) | Config defaults only |
| 6. License and crate names | MIT OR Apache-2.0; names settled after Phase 5 as `weftmux-*` | License files |
| 10. `request_timeout` | 60 s | Phase 5 default only |
| 11. Shared client IDs | Displace by default | Phase 5 default only |
| 12. Replay limit | 64 KiB | Phase 3 and 5 defaults only |
