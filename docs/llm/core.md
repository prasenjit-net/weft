# weftmux-core API reference

Every public item of `weftmux-core`, with the behavior that matters when you call it. Signatures are copied from the source; trait bounds shortened as `B: Body` mean:

```rust,ignore
B: http_body::Body + Send + 'static,
B::Data: Send,
B::Error: Into<BoxError>,          // BoxError = Box<dyn std::error::Error + Send + Sync>
```

For runnable code see [recipes.md](recipes.md). For the model behind it see [concepts.md](concepts.md).

## Crate root

```rust,ignore
pub use body::RecvBody;
pub use budget::MemoryBudget;
pub use config::{Config, ConfigBuilder, ConfigError};
pub use driver::{Connection, Role, handshake};
pub use error::{BoxError, Error, SendError, TimeoutKind};
pub use handle::{Handle, Inbound, Incoming, Responder};
pub use replay::{ReplayBody, Rewind};
pub use tunnel::{Tunnel, TunnelOutcome};
pub use weftmux_proto::ErrorCode;
pub use weftmux_proto::settings::Settings as PeerSettings;
pub mod admission;   // cluster admission frames (low level; use weftmux-cluster)
pub mod config;      // Config, ConfigBuilder, ConfigError, ShouldCompress
pub mod ext;         // OnInformational, Protocol
pub mod metrics;     // Observer, StreamOutcome, NoopObserver
```

## `handshake`, `Role`, `Connection`

```rust,ignore
pub async fn handshake<T>(io: T, role: Role, config: Config)
    -> Result<(Handle, Incoming, Connection<T>), Error>
where T: AsyncRead + AsyncWrite + Unpin + Send + 'static;

pub enum Role { Server /* accepted the transport; odd stream IDs */, Client /* dialed; even IDs */ }

pub struct Connection<T>;  // impl Future<Output = Result<(), Error>>
```

- Validates `config` first: an invalid one fails with `Error::InvalidMessage(reason)`.
- Writes the preface (`WEFT/1\r\n`) and SETTINGS, then waits for the peer's, within `config.handshake_timeout` (10 s). Otherwise it fails with `Error::Timeout(TimeoutKind::Handshake)`, or `Error::Io` / `Error::Protocol` if the peer is not speaking Weft.
- When it returns, streams may be opened at once, and the peer's settings are final.
- `Connection` must be polled for anything to happen: `tokio::spawn(connection)`. It resolves `Ok(())` after a clean close, `Err` otherwise. **Dropping it closes the transport and fails every stream.**
- `T` can be `TcpStream`, a TLS stream, `UnixStream`, or `tokio::io::DuplexStream` in tests.

## `Handle`

`#[derive(Clone)]`. Cheap to clone: an `Arc` plus a channel to the driver. Every method works from any task.

```rust,ignore
impl Handle {
    pub async fn send_request<B: Body>(&self, req: http::Request<B>)
        -> Result<http::Response<RecvBody>, SendError>;
    pub async fn open_tunnel(&self, req: http::Request<()>) -> Result<TunnelOutcome, Error>;
    pub fn peer_settings(&self) -> PeerSettings;
    pub fn graceful_shutdown(&self);
    pub fn graceful_shutdown_with(&self, code: ErrorCode);
    pub fn close(&self, code: ErrorCode);
    pub fn peer_goaway_code(&self) -> Option<ErrorCode>;
    pub fn in_flight(&self) -> usize;
    pub async fn draining(&self);
    pub async fn closed(&self);
    pub fn is_draining(&self) -> bool;
    pub fn is_closed(&self) -> bool;
    pub fn send_placement(&self, update: admission::PlacementUpdate) -> Result<(), Error>; // cluster node only
    pub fn placements(&self) -> Option<watch::Receiver<Option<admission::PlacementUpdate>>>; // cluster client only
}
```

**`send_request`**

- Resolves when the **response head** arrives; the body then streams through `RecvBody`.
- Waits for a stream slot when the peer's `MAX_CONCURRENT_STREAMS` is reached. Fails with `Error::Overloaded` (retryable) when `max_pending_opens` (1,024) are already waiting or `open_timeout` (10 s) passes.
- Refuses `CONNECT` and any request with an `Upgrade` header: `Error::Unsupported("tunnels need open_tunnel")`.
- Fails locally with `Error::InvalidMessage` for a head that cannot be encoded, and `Error::HeadTooLarge` past the peer's head limit.
- The request body is pulled by a pump task as flow control allows. If it errors, or yields a different length than its `Content-Length`, the stream is reset and the call (or the response body) fails with `Error::Body`.
- **Cancellation:** dropping the future before the head is written leaves no trace. After that, the stream is reset with `CANCEL`.
- The error is a `SendError`. When `is_retryable()`, `into_head()` gives back the `http::request::Parts`, so you can resend without cloning; get the body from a `Rewind` (see `ReplayBody`).
- A 1xx response (other than 101) goes to the `ext::OnInformational` in the request's extensions, if any. Otherwise it is dropped.
- Responses to `HEAD`, and 204 and 304, have an empty body.

**`open_tunnel`**

- `req` is either `CONNECT` with the target authority as the URI (`"host:port"`), or a request with an `Upgrade` header (or an `ext::Protocol` extension). Anything else: `Error::InvalidMessage`.
- Fails with `Error::Unsupported` if the peer did not advertise tunnels (`Config::enable_tunnels = false` on its side).
- Resolves when the peer accepts (`TunnelOutcome::Accepted { response, tunnel }`, status 101 or 2xx) or answers with anything else (`TunnelOutcome::Rejected(Response<RecvBody>)`).
- The accepting `response` has no `upgrade` or `connection` header; an HTTP/1.1 edge must add `Upgrade: <token>` and `Connection: upgrade` back.

**Shutdown and state**

| Method | Effect |
| --- | --- |
| `graceful_shutdown()` | Two-phase GOAWAY with `NO_ERROR`: no new streams either way; in-flight streams finish within `drain_timeout` (30 s); then the transport closes |
| `graceful_shutdown_with(code)` | The same, telling the peer why (for example `SESSION_DISPLACED`) |
| `close(code)` | GOAWAY with `code`, a short flush, then close. Every stream fails at once |
| `draining().await` | Resolves when either side starts a graceful shutdown, or the connection ends. Dial a replacement now |
| `closed().await` | Resolves when the connection has ended |
| `is_draining()` | True once draining or closed. A router should skip such handles |
| `is_closed()` | True once ended |
| `peer_goaway_code()` | The code of the last GOAWAY the peer sent |
| `in_flight()` | Streams this side opened that are still open, plus requests waiting for a slot. May lag by one driver turn |
| `peer_settings()` | The peer's SETTINGS: `max_frame_size`, `initial_stream_window`, `max_concurrent_streams`, `max_head_size`, `header_table_size`, `body_codecs`, `max_body_window_log`, `features`, `max_compressed_streams` |

The library starts a graceful shutdown on its own when its stream IDs come within 2^24 of running out, so long-lived connections retire. `draining()` covers that case too.

## `Incoming`, `Inbound`, `Responder`

```rust,ignore
pub struct Inbound {
    pub request: http::Request<RecvBody>,
    pub responder: Responder,
}

impl Incoming {
    pub async fn next(&mut self) -> Option<Result<Inbound, Error>>;
}
impl futures_core::Stream for Incoming { type Item = Result<Inbound, Error>; }

impl Responder {
    pub fn stream_id(&self) -> weftmux_proto::StreamId;   // implements Display
    pub fn is_tunnel(&self) -> bool;
    pub async fn send_informational(&mut self, res: http::Response<()>) -> Result<(), Error>;
    pub async fn send_response<B: Body>(self, res: http::Response<B>) -> Result<(), Error>;
    pub async fn accept_tunnel(self, res: http::Response<()>) -> Result<Tunnel, Error>;
    pub fn reset(self, code: ErrorCode);
}
```

- `Incoming::next()` yields requests in arrival order. When the connection ends it yields `Some(Err(e))` once if it failed, then `None`.
- **Take requests promptly.** At most `accept_queue` (256) requests wait unaccepted; beyond that the peer's new streams are refused with `REFUSED_STREAM`. Handle each request on its own task.
- **Dropping `Incoming`** refuses every later request from the peer with `REFUSED_STREAM` (retryable for the peer). That is correct for a side that only sends.
- The request URI is absolute when the sender supplied an authority: `http://app.example/path?q`. The `Host` header is never present; use `request.uri().authority()`.
- Tunnel requests (`responder.is_tunnel()`): CONNECT has method `CONNECT` and the target in `uri().authority()`. An Upgrade carries `ext::Protocol` in `request.extensions()` (for example `websocket`), and its `upgrade`/`connection` headers are gone.

`Responder`:

- **Answer exactly once**, with `send_response`, `accept_tunnel`, or `reset`. **Dropping it unanswered resets the stream with `CANCEL`.**
- `send_informational`: a 1xx other than 101 (100, 102, 103). Call it before `send_response`. At most 16 per stream.
- `send_response`: a final status (2xx to 5xx, or 101 only through `accept_tunnel`). Resolves when the whole body has been queued for writing, or the stream was reset. Dropping that future does **not** cancel the response. `send_response` with a 1xx fails with `Error::InvalidMessage`.
- `accept_tunnel`: only when `is_tunnel()`. Status 101 for an Upgrade or 2xx for CONNECT. Its `upgrade` and `connection` headers are stripped. To refuse a tunnel, call `send_response` with any other status.
- `reset(code)`: abort instead of answering; `REFUSED_STREAM` tells the peer it is safe to retry elsewhere.
- The responder may answer before reading the request body (an early response). The rest of the request body is then discarded.

## `RecvBody`

The body of every received request or response. It implements `http_body::Body<Data = Bytes, Error = Error>`: DATA frames, then optional trailers.

```rust,ignore
impl RecvBody { pub fn empty() -> Self; }
```

- **Reading returns flow-control credit to the peer**, so a slow reader slows the sender. Read with `http_body_util::BodyExt` (`collect()`, `frame()`), or hand it to hyper, which reads it for you.
- Compressed bodies are decompressed lazily on the reading task, at most `decode_chunk` (64 KiB) per poll.
- **Dropping it before the end** discards what is buffered and tells the peer to stop: a dropped response body resets the stream with `CANCEL`.
- **An unread body is a cost.** Under credit pressure, a body not polled for `reclaim_after` (30 s) is reset (`CANCEL`) and yields `Error::Reset`.
- Errors: `Error::Reset { code, by_peer }` (the stream was aborted), `Error::Protocol` (a `Content-Length` mismatch or a bad frame), `Error::Closed`.
- Trailers: `body.collect().await?.trailers()`.

## `ReplayBody` and `Rewind`

```rust,ignore
impl<B: Body> ReplayBody<B> { pub fn new(body: B, limit: usize) -> (Self, Rewind<B>); }
impl<B> Rewind<B> {
    pub fn rewind(&self) -> Option<ReplayBody<B>>;
    pub fn can_rewind(&self) -> bool;
}
```

- Wrap a request body before `send_request` when you may retry. It keeps up to `limit` bytes of what was polled. A refused stream can come back after part of its body was sent, which is why a retry needs this.
- `rewind()` returns a body that replays the kept bytes and then continues the original. It returns `None` once more than `limit` bytes were polled. Earlier `ReplayBody`s from the same pair stop yielding.
- Drop the `Rewind` once the response head arrives to free the bytes. Buffered bytes are not counted against the `MemoryBudget`.
- `weftmux_hyper::Forwarder` uses this with a 64 KiB limit. Recipe: [recipes.md §6](recipes.md#6-sending-requests-yourself-with-retry).

## `Tunnel` and `TunnelOutcome`

```rust,ignore
pub enum TunnelOutcome {
    Accepted { response: http::Response<()>, tunnel: Tunnel },
    Rejected(http::Response<RecvBody>),
}
pub struct Tunnel;   // AsyncRead + AsyncWrite + Unpin + Send
impl Tunnel { pub fn stream_id(&self) -> StreamId; }
```

- Raw bytes both ways, under flow control. No compression, no `Content-Length`, no trailers.
- `poll_shutdown` (`AsyncWriteExt::shutdown`) sends `END_STREAM`, a half-close like TCP FIN. Reading returns EOF when the peer half-closes.
- Dropping a `Tunnel` before both directions ended resets the stream with `CANCEL`.
- Join it to another stream with `tokio::io::copy_bidirectional(&mut a, &mut tunnel)`.
- Each tunnel holds one stream for its whole life and counts toward `max_concurrent_streams`. It is cut at `drain_timeout` when the connection drains. `stream_idle_timeout` is off by default, so idle tunnels are not reset.

## `ext`: request extensions

```rust,ignore
pub struct OnInformational;  // Clone
impl OnInformational { pub fn new(f: impl Fn(http::Response<()>) + Send + Sync + 'static) -> Self; }

pub struct Protocol;  // the Upgrade token, re-exported from weftmux_proto::head
impl Protocol {
    pub fn new(token: &str) -> Option<Protocol>;  // None if not a valid token
    pub fn as_str(&self) -> &str;
}
```

- Put `OnInformational` in a request's extensions before `send_request` to receive 100/102/103 responses. It runs on the connection's driver task: no blocking, no heavy work.
- `Protocol` is in the extensions of inbound Upgrade requests. Set one on an outgoing tunnel request to choose the token instead of using the first one in its `Upgrade` header.

## `Config`

`#[derive(Clone)] #[non_exhaustive]`, with public fields. Build with `Config::builder()....build()?` (validated; every field has a setter with the same name, except that `memory_budget` takes a `MemoryBudget` and `should_compress` takes a closure), or mutate `Config::default()`. `Config::validate()` checks a config, and `Config::local_settings()` shows the SETTINGS it advertises. Both peers' settings matter: each side's settings limit what it **receives**.

| Field | Default | Meaning |
| --- | --- | --- |
| `handshake_timeout` | 10 s | Preface and SETTINGS (and cluster admission) must complete within this |
| `ping_interval` | 30 s | Send a keepalive PING after this long without receiving anything |
| `ping_timeout` | 10 s | Close if nothing arrives this long after a keepalive PING |
| `write_timeout` | 30 s | Close if the transport accepts no bytes for this long while data waits |
| `goaway_notice_timeout` | 5 s | Longest wait between the two GOAWAYs of a graceful shutdown |
| `drain_timeout` | 30 s | Streams still open this long after the final GOAWAY are cut |
| `credit_stall_timeout` | 5 min | Reset a stream that has data to send but no credit for this long |
| `reclaim_after` | 30 s | An unread body becomes a credit-reclaim candidate after this |
| `stream_idle_timeout` | `None` | Reset a stream with no frames either way for this long |
| `open_timeout` | 10 s | Longest wait for a stream slot before `Error::Overloaded` |
| `max_frame_size` | 16,384 | Largest frame payload accepted (16,384 to 16,777,215) |
| `initial_stream_window` | 512 KiB | Receive window per stream. Per-stream throughput is at most window ÷ RTT |
| `initial_connection_window` | 16 MiB | Receive window for the whole connection. Must be ≥ the stream window |
| `max_concurrent_streams` | 1,000 | Peer-opened streams open at once. Tunnels count |
| `max_head_size` | 16,384 | Largest decoded head or trailers accepted (≥ 1,024) |
| `header_table_size` | 4,096 | HPACK table size used when decoding |
| `max_encoder_table_size` | 4,096 | Largest HPACK table this side encodes with |
| `compression` | on with feature `zstd` | Compress bodies with zstd when the policy allows |
| `body_level` | 3 | zstd level |
| `min_compress_size` | 256 | Bodies of known length below this are not compressed |
| `body_window_log` | 17 | Encoder window log (10 to 27), capped by the peer |
| `max_body_window_log` | 17 | Largest window log this side decodes |
| `max_compressed_streams` | 16 | Message halves compressed at once toward the peer |
| `max_decoding_streams` | 16 | Halves this side decodes at once |
| `decode_chunk` | 64 KiB | Decoded bytes per body read |
| `max_decompression_ratio` | 200 | Decompression ratio limit (after `decompression_grace`) |
| `decompression_grace` | 1 MiB | Decoded bytes allowed before the ratio applies |
| `compressible_types` | `text/*`, `application/json`, `application/xml`, `application/javascript`, `image/svg+xml`, `application/wasm` | Media types worth compressing (`type/*` matches a top-level type) |
| `should_compress` | `None` | `Fn(&HeaderMap) -> bool` veto per message |
| `enable_tunnels` | `true` | Accept Upgrade and CONNECT (advertised to the peer) |
| `split_cookies` | `false` | Split `cookie` into crumbs for better HPACK reuse |
| `sensitive_headers` | empty | Extra header names always sent never-indexed (`authorization`, `cookie`, and similar are already) |
| `default_scheme` | `http` | `:scheme` for request URIs without one |
| `accept_queue` | 256 | Peer streams opened but not yet taken from `Incoming` |
| `max_pending_opens` | 1,024 | Local requests waiting for a stream slot |
| `stream_send_buffer` | 64 KiB | Outgoing body bytes buffered per stream |
| `send_buffer_limit` | 16 MiB | Outgoing body bytes buffered per connection |
| `write_buffer_limit` | 64 KiB | Transport write-buffer high-water mark |
| `max_unaccepted_resets` | 200 | Peer resets of unaccepted streams per 10 s (rapid-reset defense) |
| `max_accepted_reset_percent` | 50 | Largest share of peer streams reset after acceptance, over the last 1,000 |
| `max_junk_frames` | 10,000 | Junk frames per 10 s (when they also outnumber useful ones) |
| `max_control_queue` | 1,000 | Queued control-frame replies |
| `memory_budget` | `None` | A shared `MemoryBudget` (see below) |
| `observer` | no-op | `Arc<dyn metrics::Observer>` |

Compression applies to a message only if both peers enabled it, the body may be non-empty, there is no `Content-Encoding`, the `Content-Type` is in `compressible_types`, the known length is at least `min_compress_size`, a codec slot is free, and `should_compress` (if set) returns true.

`ConfigError(pub &'static str)` is returned by `build()` and `validate()`. Rejected combinations include a window of 0, a connection window smaller than the stream window, `body_window_log` outside 10 to 27, `send_buffer_limit` < `stream_send_buffer`, and `accept_queue` of 0.

**Memory.** At the defaults, one connection's worst case is about 80 MiB (16 MiB receive window, 16 MiB send buffers, about 38 MiB of zstd contexts, heads, and stream state). For a server with many connections, lower `initial_connection_window`, `send_buffer_limit`, and `max_compressed_streams`/`max_decoding_streams`, and share a `MemoryBudget`.

## `MemoryBudget`

```rust,ignore
impl MemoryBudget {        // Clone shares it
    pub fn new(bytes: usize) -> Self;
    pub fn total(&self) -> usize;
    pub fn in_use(&self) -> usize;
    pub fn available(&self) -> usize;
}
```

Caps the bytes buffered across every connection whose `Config` carries a clone of it. Connection receive credit beyond 64 KiB, outgoing body bytes, and zstd encoder contexts draw from it. When it runs out, peers and application bodies slow down; **nothing fails**. Each connection keeps a 64 KiB floor so none can deadlock, and one connection reserves at most a quarter of the budget for receiving. Without a budget (the default), each connection is bounded only by its own `Config`.

## `metrics`

```rust,ignore
pub trait Observer: Send + Sync + 'static {   // every method has a no-op default
    fn frame_sent(&self, frame_type: u8, payload_len: usize) {}
    fn frame_received(&self, frame_type: u8, payload_len: usize) {}
    fn stream_opened(&self, local: bool) {}
    fn stream_closed(&self, outcome: StreamOutcome) {}
    fn goaway(&self, code: ErrorCode, by_peer: bool) {}
    fn ping_rtt(&self, rtt: Duration) {}
    fn credit_reclaimed(&self, bytes: u32) {}
    fn data_discarded(&self, bytes: u32) {}
    fn credit_blocked(&self, waited: Duration) {}
    fn overloaded(&self) {}
    fn draining(&self) {}
}
pub enum StreamOutcome { Complete, ResetLocally(ErrorCode), ResetByPeer(ErrorCode), Refused, ConnectionClosed }
pub struct NoopObserver;
```

Callbacks run on the connection's driver task. Keep them to atomic increments or non-blocking sends. Tracing: one span per connection and per stream, frame events at `debug`, and header values and payloads never logged.

## Errors

```rust,ignore
#[non_exhaustive]
pub enum Error {
    Io(std::io::Error),
    Protocol(ErrorCode),
    Reset { code: ErrorCode, by_peer: bool },
    GoAway { last_stream_id: u32, code: ErrorCode },
    Closed { retryable: bool },
    HeadTooLarge,
    InvalidMessage(&'static str),
    Unsupported(&'static str),
    Timeout(TimeoutKind),       // Handshake | Ping | Write | Open | Drain
    Overloaded,
    Body(BoxError),
}
impl Error {
    pub fn is_retryable(&self) -> bool;
    pub fn code(&self) -> Option<ErrorCode>;
}

pub struct SendError;  // from send_request
impl SendError {
    pub fn error(&self) -> &Error;
    pub fn is_retryable(&self) -> bool;
    pub fn into_head(self) -> Option<http::request::Parts>;  // Some only when retryable
    pub fn into_error(self) -> Error;
}
impl From<SendError> for Error;
```

`Error` is `#[non_exhaustive]`: a `match` needs a `_` arm. What each variant means and what to do about it is in [pitfalls.md](pitfalls.md#errors-what-they-mean-and-what-to-do).

`ErrorCode(pub u32)` constants: `NO_ERROR` 0, `PROTOCOL_ERROR` 1, `INTERNAL_ERROR` 2, `FLOW_CONTROL_ERROR` 3, `STREAM_CLOSED` 4, `FRAME_SIZE_ERROR` 5, `REFUSED_STREAM` 6, `CANCEL` 7, `COMPRESSION_ERROR` 8, `HEAD_TOO_LARGE` 9, `ENHANCE_YOUR_CALM` 10, `TUNNEL_ERROR` 11, `UNSUPPORTED` 12, `ADMISSION_FAILED` 13, `SESSION_DISPLACED` 14.

## `admission` (low level)

The cluster admission exchange inside the handshake: `connect(io, config, hello) -> Admitted<T>` for a client, and `accept(io, config) -> Arrival<T>` then `PendingAdmission::{admit, refuse}` for a node. `weftmux-cluster` drives these; use them directly only to build your own cluster layer. Types: `Hello`, `Placement`, `PlacementEntry`, `PlacementUpdate { placement, release }`, `Admitted { handle, incoming, connection, placement }`, `Arrival::{Hello(..), Plain { .. }}`.
