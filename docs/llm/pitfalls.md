# weftmux rules, pitfalls, and troubleshooting

The rules code using weftmux must follow, the mistakes that compile but misbehave, what each error means, and how to diagnose common symptoms.

## Rules

1. **Spawn the `Connection`.** `handshake` returns a driver future; nothing is sent or received until it is polled. `tokio::spawn(connection)`. Keep the `JoinHandle` if you want the close reason. Dropping the `Connection` itself (not its `JoinHandle`) kills the connection.
2. **Run both handshakes at once.** Each side waits for the other's SETTINGS. In one task, `handshake(a).await` followed by `handshake(b).await` waits `handshake_timeout` (10 s) and fails. Use `tokio::join!` or spawn one side.
3. **Opposite roles.** The side that accepted the transport is `Role::Server`; the side that dialed is `Role::Client`. With two `Server`s or two `Client`s the handshake still succeeds, but the first request kills the connection (`GoAway { code: PROTOCOL_ERROR, .. }`), because both sides use the same stream-ID parity.
4. **Answer every `Inbound`.** Call `send_response`, `accept_tunnel`, or `reset` on its `Responder` exactly once. Dropping a `Responder` resets the stream with `CANCEL`, and the requester sees `Error::Reset { code: CANCEL, by_peer: true }`.
5. **Don't block the `Incoming` loop.** Spawn a task per request. Only `accept_queue` (256) requests wait unaccepted; the rest are refused with `REFUSED_STREAM`.
6. **Read or drop every `RecvBody`.** An unread body holds flow-control credit. The peer's sender stalls, and under pressure the stream is reclaimed (reset) after 30 s. If you don't need a body, drop it.
7. **Tunnels use `open_tunnel`, not `send_request`.** `send_request` rejects CONNECT and any request with an `Upgrade` header (`Error::Unsupported`).
8. **Serve hyper connections with `.with_upgrades()`** at the edge, or WebSockets through `Forwarder` never finish upgrading.
9. **Authenticate outside the library.** Wrap the transport in TLS (with client certificates) before `handshake`, or check credentials before it. Anyone who completes a handshake can serve or send.
10. **Reconnect yourself** with plain `weftmux-core`: loop on dial + `handshake`, and dial the replacement when `handle.draining()` resolves. The cluster `ClientPool` does this for you.
11. **Route around draining connections.** In a `Forwarder::with_router` closure, skip handles where `is_draining()` is true. `is_closed()` alone lets new requests hit a connection that will refuse them.
12. **Retry only what is retryable, and only with a replayed body.** Check `SendError::is_retryable()`, take the head from `into_head()`, and the body from `Rewind::rewind()`. Never resend a body you already gave to `send_request`.
13. **Match `Error` with a wildcard arm.** It is `#[non_exhaustive]`, as are `Config`, `NodeConfig`, `NodeMetrics`, and `PoolMetrics`. Build `Config` with `Config::builder()` or mutate `Config::default()`; a struct literal does not compile.
14. **Keep every weftmux crate on the same version.** They are released together; depend on `"0.1"` for each. Before 1.0, 0.2 may break the API, and mixing versions gives two incompatible copies of types such as `Handle`.
15. **Keep callbacks cheap.** `metrics::Observer` methods and `ext::OnInformational` run on the connection's driver task. Blocking there stalls every stream on the connection.

## Mistakes that compile but misbehave

| Symptom | Cause | Fix |
| --- | --- | --- |
| First request fails with `GoAway { code: PROTOCOL_ERROR, .. }` | Both ends used the same `Role` | The side that accepted is `Server`, the side that dialed is `Client` |
| `handshake` hangs 10 s, then `Timeout(Handshake)` | The other side isn't running `handshake` concurrently, isn't speaking Weft, or the `Connection` of an earlier attempt was never spawned | Run both sides at once; check the peer is a Weft endpoint on that port |
| Requests hang forever | `Connection` not spawned | `tokio::spawn(conn)` |
| Every request fails with `Reset { code: REFUSED_STREAM }` | The receiver dropped its `Incoming`, or never calls `incoming.next()` | Keep the `Incoming` and loop over it on the side that answers |
| Requests fail with `Reset { code: CANCEL, by_peer: true }` | The receiver dropped a `Responder` without answering (early `return`, `?` in a handler) | Always answer, even on errors: `send_response(status_response(500))` or `reset(code)` |
| WebSocket through the edge never opens | hyper served without `.with_upgrades()`; or origin uses `serve` (answers tunnels 501); or the peer set `enable_tunnels(false)` | Add `.with_upgrades()`; use `UpstreamProxy` or `accept_tunnel` on the origin |
| CONNECT gets 403 | `UpstreamProxy` without `allow_connect(true)` | Enable it only if you mean to be a proxy |
| Request fails with `Error::Body` | The body errored, or yielded a different number of bytes than its `Content-Length` | Fix the length header, or omit it for streamed bodies |
| 431 at the edge / `HeadTooLarge` | Headers over 16,368 counted bytes (name + value + 32 each) | Raise `max_head_size` **and** `max_frame_size` on the **receiving** side (the sender's limit comes from the peer's settings) |
| 503 at the edge / `Overloaded` | Peer's `max_concurrent_streams` full for `open_timeout`; often tunnels holding streams | Raise the receiver's `max_concurrent_streams`; add connections |
| Throughput per stream is low on a long-distance link | Per-stream throughput ≤ `initial_stream_window` ÷ RTT (512 KiB / 100 ms ≈ 5 MB/s) | Raise the **receiver's** `initial_stream_window` and `initial_connection_window` |
| Memory grows with many connections | Each connection may buffer about 80 MiB at the defaults | Share a `MemoryBudget`; lower the windows and `send_buffer_limit` |
| Slow handler stalls unrelated requests | Handler runs inline in the `Incoming` loop | One task per request |
| `Host` header missing on the receiver | Weft folds `Host` into the URI authority | Read `request.uri().authority()`; `UpstreamProxy` re-adds `Host` |
| `Transfer-Encoding`, `Connection`, `Upgrade` missing on the receiver | Hop-by-hop headers are removed by design | The HTTP/1.1 side (hyper) rebuilds framing |
| Header name case changed | Names are lowercased on the wire | Don't depend on case |
| The 103 never reaches the browser | `Forwarder` doesn't relay 1xx; `send_request` delivers them only to an `OnInformational` callback | Use `OnInformational` if you send requests yourself |
| Cluster `send_request` returns `NoRoute` right after the client connected | Directory propagation (one gossip round plus a short debounce) | Retry briefly, or wait with `pool.wait_for(..)` |
| `Node::builder(..).start()` fails `Invalid("membership node ID differs ...")` | `GossipConfig::new` / `net.join` given a different ID than `Node::builder` | Use the same string |
| Pool stops with `PoolError::Displaced` | Another process started with the same `client_id` | Unique `client_id` per instance, or `DuplicateClientIds::Allow` on nodes |

## Errors: what they mean and what to do

`weftmux_core::Error`, from `send_request` (inside `SendError`), `open_tunnel`, `Responder` methods, `RecvBody` reads, `Incoming::next`, and the `Connection` future.

| Variant | Retryable | Meaning | Usual action |
| --- | --- | --- | --- |
| `Io(e)` | no | The transport failed | Reconnect |
| `Protocol(code)` | no | The peer broke the protocol, or a body was malformed (`Content-Length` mismatch, corrupt compression); the connection or stream was closed | Log it. Usually a bug or a non-Weft peer |
| `Reset { code, by_peer }` | only `REFUSED_STREAM` | The stream was aborted. `REFUSED_STREAM`: not processed. `CANCEL`: someone gave up (dropped `Responder`, `RecvBody`, or `Tunnel`; credit reclaim; credit stall) | Retry `REFUSED_STREAM` elsewhere; otherwise 502 |
| `GoAway { last_stream_id, code }` | yes | The peer is shutting down and did not process this stream | Retry on another connection |
| `Closed { retryable }` | if `retryable` | The connection ended. `retryable: true` means the head was never written | Retry if retryable; reconnect |
| `HeadTooLarge` | no | Headers or trailers over the peer's limit | 431, or raise limits on the receiver |
| `InvalidMessage(why)` | no | The message cannot be sent as is (invalid header, 1xx through `send_response`, `accept_tunnel` on a non-tunnel), or the `Config` given to `handshake` is invalid | Fix the code |
| `Unsupported(why)` | no | Tunnel through `send_request`, or the peer does not accept tunnels | Use `open_tunnel`; enable tunnels on the peer |
| `Timeout(kind)` | no | `Handshake`, `Ping` (peer silent), `Write` (transport stalled), `Open` (reported as `Overloaded`), or `Drain` | Reconnect; for `Handshake`, check the peer |
| `Overloaded` | yes | No stream slot within `open_timeout`, or `max_pending_opens` full | 503, or retry on another connection |
| `Body(e)` | no | Your outgoing body failed, or its length differs from `Content-Length` | Fix the body |

`Error::code()` returns the `ErrorCode` for `Protocol`, `Reset`, and `GoAway`. `weftmux_hyper::edge::error_status(&err)` maps an error to the status an edge should answer.

Cluster errors: `ForwardError` (`NoRoute`, `Refused`, `Overloaded`, `Deadline`, `NotReplayable`, `Upstream(Error)`; `.status()` gives 502/503/504), `ServeError` (`Connection`, `Refused(code)`, `PeerRefused`), `PoolError` (`Displaced`, `Refused`, `Shutdown`), `BuildError` (`Missing`, `Invalid`).

## Testing code that uses weftmux

- Use `tokio::io::duplex(64 * 1024)` as the transport, and `tokio::join!` both handshakes ([recipes.md §2](recipes.md#2-two-peers-in-one-process)).
- `#[tokio::test]` works. With `#[tokio::test(start_paused = true)]` (tokio feature `test-util`), time auto-advances while every task is idle, so handshake, keepalive, and drain timeouts can be tested without waiting.
- To test retries, make the receiving side `reset(ErrorCode::REFUSED_STREAM)` and check that the sender retries with the replayed body.
- To test shutdown, call `graceful_shutdown()` on one side and await `draining()` and `closed()` on the other.
- Cluster: `MemoryNetwork` for gossip, and a `dial` closure that creates a duplex pipe and spawns `node.serve_client` on the other end ([recipes.md §10](recipes.md#10-a-cluster-in-one-process)). The repository's `crates/weftmux-cluster/tests/support/mod.rs` has a fuller harness with partitions.

## Checking your work against this repository

```sh
cargo test --workspace --all-features
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo doc --workspace --all-features --no-deps --open    # the authoritative API
```

When unsure about a behavior, the tests are the most precise statement of it: `crates/weftmux-core/tests/` (`basic.rs`, `streams.rs`, `lifecycle.rs`, `tunnels.rs`, `admission.rs`), `crates/weftmux-hyper/tests/interop.rs`, and `crates/weftmux-cluster/tests/`. Test names such as `w_flow_03_...` cite rules in `spec/WEFT-1.md`.
