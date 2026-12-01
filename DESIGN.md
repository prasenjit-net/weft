# Weft design spec

Nov 28, 2026 · @PP

Weft carries HTTP messages over one persistent, multiplexed, compressed TCP connection, so a reverse proxy can hand requests to a client that dialed out to it. This is draft v0.4 of the protocol (`WEFT/1`) and its Rust library. v0.2 revised v0.1 after a design review, v0.3 added clustering across several server instances (section 11), and v0.4 closes gaps found in a second review: retries with request bodies, request deadlines, placement while cluster membership is changing, peer-link capacity, a node-wide memory budget, load balancing, revocation, and duplicate client IDs. Section 15 lists what changed in each draft and why. The Rust crates are named `weftmux-*`; the protocol is `WEFT/1`, and this document calls it Weft.

[![Weft design overview: cluster topology and request path, library layers, connection setup, frames, and flow control](design-overview.svg)](design-overview.svg)

*The diagram summarizes this draft (v0.4). Where they differ, the text below is authoritative.*

## 1. Overview

Weft lets a public-facing proxy forward HTTP requests to a client that connected to it first. The client dials out, so it can sit behind NAT or a firewall. After that, both sides exchange HTTP messages as binary frames over that single TCP connection.

**Goals**

- Carry many concurrent HTTP exchanges over one persistent TCP connection (multiplexing).
- Preserve HTTP semantics: method, target, status, headers, body, trailers, 1xx responses, and Upgrade/CONNECT tunnels.
- Compress heads and bodies separately and cheaply: HPACK for heads, streaming zstd for bodies.
- Bound memory at every layer with flow control, size limits, and decompression limits, and publish the resulting per-connection budget (section 10).
- Fail safe: every limit has a defined reaction, and no peer behaviour or stuck application stream can stall unrelated streams indefinitely.
- Stay symmetric: either peer can open streams, so one library serves both sides.
- Scale out: several server instances can form a cluster, and each client stays connected to several of them, so one instance failing or restarting never cuts a client off (section 11).
- Ship as a Rust library that works on `http` crate types and any `AsyncRead + AsyncWrite` transport.

**Non-goals (v1)**

- Parsing or writing HTTP/1.1 text on the wire. Edge code (for example hyper) does that and hands Weft `http::Request` and `http::Response` values.
- TLS, authentication, and authorization. The caller owns these; the cluster layer calls a caller-supplied hook to admit clients.
- Routing, reconnect logic, retries, and load balancing inside `weftmux-core`. The core reports when a connection is retiring and which failures are safe to retry. The optional `weftmux-cluster` crate builds client pools, placement, and forwarding on top of it (section 11); without that crate, the caller does this.
- Server push, stream priorities, datagrams, and HTTP/3 semantics.
- Wire compatibility with HTTP/2. Weft borrows ideas from h2 but is a different protocol.

**Conventions.** MUST, MUST NOT, SHOULD, and MAY are used as in RFC 2119 and RFC 8174. Sentences that use them are normative. At M0 the normative rules move into `spec/WEFT-1.md`, each with a rule ID such as `W-FRAME-01`; rationale, the Rust API, and the plan stay in this document.

**Terminology**

| Term | Meaning |
| --- | --- |
| Server | The peer that accepted the TCP connection. Usually the public reverse proxy. |
| Client | The peer that dialed the connection. Usually sits next to the origin service. |
| Peer | The other end of the connection, from either side's point of view. |
| Edge | HTTP-speaking code outside the library: the browser-facing listener, or the upstream HTTP client. |
| Initiator | The peer that opened a stream by sending a request head. |
| Responder | The peer that answers the request on that stream. |
| Head | The start-line fields plus headers of one message. |
| Stream | One HTTP exchange, identified by a 31-bit stream ID. |
| Half | One direction of a stream: the initiator's half carries the request, the responder's half the response. |
| Credit | Flow-control allowance, in bytes, granted by a receiver. |
| Node | One server instance in a cluster. |
| Peer link | A Weft connection between two nodes, used to forward requests. |
| Bootstrap address | The address a client dials first, usually the public load balancer in front of the nodes. |
| Placement | The set of nodes a client instance should keep connections to, and the PLACEMENT frame that announces it. |

**Assumed defaults.** These are proposals, listed with reasons in section 14: HPACK for heads, zstd for bodies, flow control on wire bytes, tokio-only, symmetric roles, no authentication inside the library, and settings fixed for the life of a connection.

## 2. Architecture and workspace layout

The library has three layers, plus an optional cluster layer (section 11). The lowest has no async code and no sockets, so it can be tested and fuzzed in isolation.

```text
 Browser --HTTP--> Edge listener (hyper, axum, ...)              [server host]
                        |  http::Request<Body>
                        v
                   Handle::send_request / open_tunnel
 +----------------------+-----------------------------------+
 | weftmux-core   driver task, stream table, flow control,      |
 |             scheduler, keepalive, body pumps              |
 | weftmux-proto  frame codec, HPACK, body codec, state types   |
 +----------------------+-----------------------------------+
                        |  one TCP/TLS connection, dialed by the client
 +----------------------+-----------------------------------+
 | weftmux-core + weftmux-proto  (same crates, Role::Client)       |
 +----------------------+-----------------------------------+
                        v
                   Incoming -> (Request, Responder)
                        |
          serve in-process, or proxy to an upstream service
```

| Layer | Crate | Responsibility | Async? |
| --- | --- | --- | --- |
| L1 codec | `weftmux-proto` | Frame encode/decode, SETTINGS, error codes, HPACK head codec, header validation, body compressor and decompressor, stream state machine, window accounting, abuse counters | No |
| L2 mux | `weftmux-core` | Handshake, driver task, stream table, scheduler, body pumps, keepalive, shutdown, public `Handle`/`Incoming` API, body and tunnel types | Yes (tokio) |
| L3 adapters | `weftmux-hyper` | Optional: `tower::Service` for `Handle`, a helper to serve `Incoming` with a `Service`, tunnel proxy helpers, runnable examples | Yes |
| L4 cluster | `weftmux-cluster` | Optional: admission, placement, client pools, join tokens, gossip directory, peer links, forwarding between nodes | Yes |

**Where the work happens.** The driver task does only what must be serialized: framing, HPACK, stream-ID assignment, flow-control accounting, and scheduling. Body compression runs in a small per-stream *pump* task that polls the application's body. Body decompression runs inside `RecvBody::poll_frame`, on whichever task reads the body. A slow or CPU-heavy body therefore never stalls the driver, and compression work spreads across cores.

**Request path, step by step**

1. The edge parses the browser's request and calls `Handle::send_request` with an `http::Request` whose body is a stream.
2. The handle validates the head, applies the mapping rules in section 6, and queues it with the driver. If the peer's `MAX_CONCURRENT_STREAMS` is already reached, the call waits for a free slot.
3. When the driver's writer writes the HEADERS frame, it assigns the stream ID and HPACK-encodes the head at that moment. Assigning IDs and encoding at write time keeps IDs increasing and HPACK state in wire order, whatever order the scheduler picks.
4. A pump task polls the request body, compresses it if the stream uses zstd, and fills a bounded per-stream send buffer. The writer sends DATA frames from that buffer as flow-control credit allows.
5. The peer's reader decodes frames in arrival order, creates the stream, and yields an `Inbound { request, responder }` from `Incoming`.
6. The application either answers itself or proxies the request to an upstream service.
7. The response travels back on the same stream: optional 1xx heads, one response head, DATA, optional trailers.
8. The first side's `send_request` future resolves with an `http::Response` whose body streams in. Reading that body decompresses it and returns credit to the peer.

**Cargo workspace**

```text
weft/
  Cargo.toml                 # workspace
  DESIGN.md                  # this document: rationale, API, plan
  spec/
    WEFT-1.md                # normative rules extracted from DESIGN.md, with rule IDs
    vectors/                 # hex test vectors shared by every test
  crates/
    weftmux-proto/              # sans-IO: no tokio, no sockets
      src/ frame.rs settings.rs error.rs head.rs validate.rs hpack.rs
           body_codec.rs stream_state.rs flow.rs limits.rs abuse.rs
    weftmux-core/               # tokio driver
      src/ config.rs conn.rs driver.rs handle.rs incoming.rs
           pump.rs body.rs tunnel.rs shutdown.rs error.rs metrics.rs
    weftmux-hyper/              # optional glue and examples
    weftmux-cluster/            # optional: admission, placement, pools, forwarding
      src/ admit.rs placement.rs token.rs directory.rs peer.rs
           forward.rs pool.rs node.rs
  fuzz/                      # cargo-fuzz targets
  benches/                   # criterion benchmarks
  examples/
    reverse_server.rs        # hyper listener -> Handle
    tunnel_client.rs         # dial, then proxy to a local upstream
    cluster_node.rs          # a node: gossip, peer links, client listener
    cluster_client.rs        # a client pool following its placement
```

**Suggested dependencies**

| Crate | Used for | Notes |
| --- | --- | --- |
| `bytes` | Zero-copy buffers | Frame payloads are `Bytes` |
| `http`, `http-body`, `http-body-util` | Message and body types | The public API speaks these types |
| `tokio` (io-util, sync, time, macros, rt) | Driver, pumps, channels, timers | `weftmux-core` only |
| `zstd` | Body compression | Needs a streaming encoder with flush, and a streaming decoder with a window-log cap |
| An HPACK implementation | Head compression | Evaluate existing crates, or write one and fuzz it; it is a few hundred lines. It must expose never-indexed literals and a running decoded-size count |
| `thiserror`, `tracing` | Errors, diagnostics |  |
| `chitchat` or `foca` | Cluster membership and directory (gossip) | `weftmux-cluster` only; behind a trait; evaluate both |
| `hmac`, `sha2` | Join tokens | `weftmux-cluster` only |
| `proptest`, `criterion`, `libfuzzer-sys`, `hyper`, `tokio-test` | Dev only | Tests, benches, interop |

Rule for contributors: `weftmux-proto` must never depend on tokio or touch I/O.

## 3. Connection lifecycle

Weft needs a reliable, ordered byte stream: TCP, TLS over TCP, a Unix socket, or an in-memory duplex in tests. TLS and any authentication happen before the library sees the connection.

**Setup sequence**

1. **Preface.** Each peer MUST immediately write the 8 ASCII bytes `WEFT/1\r\n` (hex `57 45 46 54 2F 31 0D 0A`), without waiting for the other side. A peer that reads anything else MUST close the transport without sending a frame, since the other side may not speak Weft. The major version lives here; optional capabilities live in SETTINGS.
2. **SETTINGS.** Right after its preface, each peer MUST send exactly one SETTINGS frame on stream 0, stating what it will accept. A first frame of any other type is a connection error (`PROTOCOL_ERROR`).
3. **Before the peer's SETTINGS arrive.** A peer MAY send WINDOW\_UPDATE on stream 0 and PING. It MUST NOT open a stream until it has received the peer's SETTINGS. Every stream is therefore opened under the limits the receiver actually advertised, with nothing assumed in between. Both sides send their SETTINGS immediately, so this costs at most one one-way delay, once per connection. On a client connection where both sides set `FEATURES.ADMISSION`, streams also wait until admission completes (section 11).
4. **Connection window.** The initial connection-level window is 65,535 bytes. A peer that wants more sends WINDOW\_UPDATE on stream 0 right after SETTINGS.
5. **Handshake timeout.** If the peer's preface and SETTINGS have not both arrived within the handshake timeout (default 10 s), the connection is closed.
6. **Read while writing.** A peer keeps reading while it writes its preface and SETTINGS, and until its own bytes are out. Two peers that each wrote everything before reading could block each other on a transport with small buffers.

**SETTINGS payload and parameters**

The payload is a list of 6-byte entries: `id: u16`, `value: u32`, big-endian. Unknown IDs are ignored. The Default column is the value assumed when an ID is absent from the frame.

| ID | Name | Default | Valid range | Meaning |
| --- | --- | --- | --- | --- |
| 1 | `MAX_FRAME_SIZE` | 16,384 | 16,384 to 16,777,215 | Largest frame payload the sender will accept |
| 2 | `INITIAL_STREAM_WINDOW` | 65,535 | 1 to 2,147,483,647 | Initial receive window for each stream |
| 3 | `MAX_CONCURRENT_STREAMS` | 100 | 0 to 2,147,483,647 | Peer-initiated streams the sender will keep open at once; 0 means none |
| 4 | `MAX_HEAD_SIZE` | 16,384 | 1,024 to 16,777,215 | Largest decoded header list accepted, for heads and trailers (see section 7 for how size is counted) |
| 5 | `HEADER_TABLE_SIZE` | 4,096 | 0 to 1,048,576 | HPACK dynamic table size the sender will use when decoding |
| 6 | `BODY_CODECS` | 0 | bitmask | Bit n set means body codec n is accepted; codec 1 is zstd; 0 means no compression |
| 7 | `MAX_BODY_WINDOW_LOG` | 17 | 10 to 27 | Largest zstd window log the sender will decode |
| 8 | `FEATURES` | 0 | bitmask | Bit 0 `TUNNEL`: Upgrade and CONNECT streams are accepted. Bit 1 `ADMISSION`: this side takes part in cluster admission (section 11) |
| 9 | `MAX_COMPRESSED_STREAMS` | 16 | 0 to 65,535 | Compressed halves the sender will decode at once (section 7) |

Rules:

- Settings are fixed for the life of the connection. A second SETTINGS frame is a connection error (`PROTOCOL_ERROR`).
- An out-of-range value, or an ID that appears twice in the frame, is a connection error (`PROTOCOL_ERROR`). A payload whose length is not a multiple of 6 is a connection error (`FRAME_SIZE_ERROR`).
- Each peer applies the other's settings to what it sends. Its own settings limit what it receives.

**Keepalive.** Either peer may send PING (8 opaque bytes). The receiver MUST echo it with the ACK flag set. Any received frame counts as proof of life. Defaults: send a PING after 30 s without receiving anything; close the connection if no frame arrives within 10 s after that. Separately, if the transport accepts no bytes for the write-stall timeout (default 30 s) while the writer has data to send, the connection is closed. This catches a dead peer whose TCP buffers are full, when a PING could not get out anyway.

**Graceful shutdown (two-phase GOAWAY)**

A peer that wants to stop:

1. Sends GOAWAY with `last_stream_id` = 2,147,483,647 and `NO_ERROR`. This is a notice: from now on, neither side opens new streams. The sender of GOAWAY stops opening streams too.
2. Sends a PING. When its ACK arrives, or after the notice timeout (default 5 s), it sends a second GOAWAY with `last_stream_id` set to the highest peer-initiated stream it received, or 0. Frames arrive in order, so every stream the peer opened before it saw the notice has already arrived by then and is processed.
3. Streams at or below the final `last_stream_id` run to completion. Streams above it were not processed and are safe to retry elsewhere.
4. The sender of GOAWAY closes the transport when no streams remain, or after the drain timeout (default 30 s). The receiver MAY close once its own streams are done. Long-lived tunnels are cut at the drain timeout.

Rules: `last_stream_id` is 0, 2,147,483,647, or an ID of the receiver's parity. It MUST NOT increase from one GOAWAY to the next; an increase is a connection error (`PROTOCOL_ERROR`). Debug text is opaque bytes. It is logged only after escaping and truncation to 256 bytes.

**Errors.** A connection error means: send a single GOAWAY with the error code and the real `last_stream_id`, flush for at most 1 s, then close. A stream error means: send RST\_STREAM for that stream only. Error codes are in section 5.

**Abrupt close.** If the transport drops, every in-flight stream fails with a connection-closed error. A request whose head was never written is marked retryable; one that was partly sent is not, because the library cannot know whether the peer acted on it. A retryable error hands the request head back to the caller, and a body wrapped in `ReplayBody` can be sent again (section 9).

**Retirement and reconnection.** `weftmux-core` does not reconnect: the caller dials again and runs the handshake on the new transport, or uses the `weftmux-cluster` client pool, which does this (section 11). To allow make-before-break, `Handle::draining()` resolves as soon as either side starts a graceful shutdown. The library also starts a graceful shutdown on its own when its next stream ID passes 2,147,483,647 − 2^24, well before IDs run out (section 5). A `Handle` from a dead connection returns an error from then on.

| Timer | Default | Config field |
| --- | --- | --- |
| Handshake (preface and SETTINGS) | 10 s | `handshake_timeout` |
| Idle ping | 30 s | `ping_interval` |
| Ping timeout | 10 s | `ping_timeout` |
| Write stall | 30 s | `write_timeout` |
| GOAWAY notice (normally one PING round trip) | 5 s at most | `goaway_notice_timeout` |
| Graceful drain | 30 s | `drain_timeout` |
| Waiting for a stream slot | 10 s | `open_timeout` |
| Stream blocked on credit | 5 minutes | `credit_stall_timeout` |
| Unread body before credit reclaim | 30 s | `reclaim_after` |
| Stream idle (no frames either way) | Off | `stream_idle_timeout` |

## 4. Wire format

All integers are big-endian. After the preface, the connection is a sequence of frames. Every frame starts with a 9-byte header.

| Field | Size | Notes |
| --- | --- | --- |
| Length | 24 bits | Payload size in bytes, not counting this header |
| Type | 8 bits | See the frame table below |
| Flags | 8 bits | Meaning depends on the type; unknown flags are ignored |
| R | 1 bit | Reserved: send 0, ignore on receive |
| Stream ID | 31 bits | 0 means the connection itself |

General rules:

- A frame whose length exceeds the receiver's `MAX_FRAME_SIZE` is a connection error (`FRAME_SIZE_ERROR`).
- A frame whose length is wrong for its type is a connection error (`FRAME_SIZE_ERROR`): PING must be 8 bytes, RST\_STREAM and WINDOW\_UPDATE 4 bytes, GOAWAY at least 8 bytes, HEADERS at least 4 bytes, SETTINGS a multiple of 6.
- Frames of an unknown type are read and discarded without buffering, which leaves room for extensions. They count toward the junk-frame budget (section 10).
- SETTINGS, PING, GOAWAY, HELLO, and PLACEMENT use stream 0 only. DATA, HEADERS, TRAILERS, and RST\_STREAM use a stream ID above 0 only. WINDOW\_UPDATE may use either. A violation is a connection error (`PROTOCOL_ERROR`).

**Frame types**

| Type | Name | Flags | Payload |
| --- | --- | --- | --- |
| 0x0 | DATA | `END_STREAM` 0x1 | A slice of the half's body byte stream (section 7) |
| 0x1 | HEADERS | `END_STREAM` 0x1, `TUNNEL` 0x2 | 4-byte prefix, then an HPACK block |
| 0x2 | TRAILERS | `END_STREAM` 0x1, which must be set | HPACK block |
| 0x3 | RST\_STREAM | none | `error: u32` |
| 0x4 | SETTINGS | none | List of 6-byte entries (section 3) |
| 0x5 | PING | `ACK` 0x1 | 8 opaque bytes |
| 0x6 | GOAWAY | none | `R + last_stream_id: 31 bits`, `error: u32`, optional debug text |
| 0x7 | WINDOW\_UPDATE | none | `R + increment: 31 bits`, from 1 to 2,147,483,647 |
| 0x8 | HELLO | none | Client identity for cluster admission (section 11) |
| 0x9 | PLACEMENT | `RELEASE` 0x1 | Nodes the client should connect to, with a join token (section 11) |

DATA flag 0x2 was `RAW` in v0.1. It is reserved in v0.2: senders MUST NOT set it, and receivers ignore it.

**HEADERS payload**

| Offset | Size | Field | Values |
| --- | --- | --- | --- |
| 0 | 1 byte | `kind` | 0 request, 1 informational (1xx other than 101), 2 response (final, including 101 and 2xx to CONNECT) |
| 1 | 1 byte | `http_version` | 0 unknown, 1 HTTP/1.0, 2 HTTP/1.1, 3 HTTP/2, 4 HTTP/3. Informational only; the receiving edge decides how to serialize. Unknown maps to HTTP/1.1 in `http::Version`. |
| 2 | 1 byte | `body_codec` | 0 none, 1 zstd. Applies to this half's DATA frames. MUST be 0 for `kind` 1, on a head that carries `END_STREAM`, on any head with the `TUNNEL` flag, and on a response that cannot have a body (to HEAD, or status 204 or 304). A violation is a stream error (`PROTOCOL_ERROR`). |
| 3 | 1 byte | reserved | Send 0, ignore on receive |
| 4 | rest | HPACK block | Pseudo-headers and headers, see sections 6 and 7 |

**Hex examples**

```text
Preface (both directions)
57 45 46 54 2F 31 0D 0A                         "WEFT/1\r\n"

SETTINGS: MAX_FRAME_SIZE = 65536, BODY_CODECS = 0b10 (zstd)
00 00 0C 04 00 00 00 00 00   00 01 00 01 00 00   00 06 00 00 00 02

WINDOW_UPDATE: connection window +1 MiB
00 00 04 07 00 00 00 00 00   00 10 00 00

PING
00 00 08 05 00 00 00 00 00   01 02 03 04 05 06 07 08

HEADERS: stream 2, request, HTTP/1.1, no body (END_STREAM), first head on a fresh connection
00 00 18 01 01 00 00 00 02   00 02 00 00   82 86 84 41 0F 77 77 77 2E 65 78 61 6D 70 6C 65 2E 63 6F 6D
(HPACK block = :method GET, :scheme http, :path /, :authority www.example.com;
 see RFC 7541 appendix C.3.1)

DATA: stream 4, END_STREAM, body "hi" (body_codec 0)
00 00 02 00 01 00 00 00 04   68 69

RST_STREAM: stream 3, error 7 (CANCEL)
00 00 04 03 00 00 00 00 03   00 00 00 07

GOAWAY: shutdown notice (last_stream_id = 2^31-1, NO_ERROR)
00 00 08 06 00 00 00 00 00   7F FF FF FF   00 00 00 00

HELLO: version 1, max_connections 8, session ID 00..0F, client "orders-svc/7", no join token
00 00 22 08 00 00 00 00 00   01   00 08   00 01 02 03 04 05 06 07 08 09 0A 0B 0C 0D 0E 0F
                             0C 6F 72 64 65 72 73 2D 73 76 63 2F 37   00 00
```

These bytes go into `spec/vectors/` and are asserted in tests for both encoding and decoding.

## 5. Streams and errors

**Stream IDs.** A stream is one HTTP exchange. IDs are 31 bits. Server-initiated streams use odd IDs (1, 3, 5, ...) and client-initiated streams use even IDs (2, 4, 6, ...). ID 0 is the connection. Each peer's IDs MUST strictly increase in wire order; the writer assigns an ID when it writes the stream's first HEADERS frame, never earlier. A request HEADERS with a reused or lower ID, or with the receiver's own parity, is a connection error (`PROTOCOL_ERROR`). IDs that a peer skips are implicitly closed.

Each side has about 2^30 IDs. At 10,000 requests per second that lasts about 30 hours, so long-lived connections do run out. The library retires a connection early (section 3), and `draining()` gives the caller time to dial a replacement first.

**Typical exchange**

```text
Initiator                                      Responder
  | HEADERS kind=0 (request) ----------------->  |
  | DATA ... --------------------------------->  |
  | DATA END_STREAM -------------------------->  |
  | <----------- HEADERS kind=1 (100, 103)       |  optional, repeatable
  | <----------- HEADERS kind=2 (response)       |
  | <----------- DATA ...                        |
  | <----------- TRAILERS END_STREAM             |  optional
```

**Frame sequence in each half.** Each half has its own grammar. A frame out of sequence is a stream error (`PROTOCOL_ERROR`).

| Half | Sequence | Notes |
| --- | --- | --- |
| Initiator | `HEADERS(kind 0)` `DATA*` `TRAILERS?` | |
| Responder | `HEADERS(kind 1)*` `HEADERS(kind 2)` `DATA*` `TRAILERS?` | At most 16 `kind` 1 heads per stream; more is a stream error (`ENHANCE_YOUR_CALM`). `kind` 1 MUST NOT carry `END_STREAM`. |
| Either, after a tunnel is accepted | `DATA*` | No TRAILERS. `END_STREAM` is a half-close. |

`END_STREAM` sits on the last frame of a half: HEADERS (no body), the last DATA, or TRAILERS. DATA on a response that cannot have a body (to HEAD, or 204 or 304) is a stream error (`PROTOCOL_ERROR`). The responder may answer before the initiator has finished sending.

**Stream states.** These track which halves have ended. The sequence rules above apply on top of them.

| State | Entered when | We may send | We may receive |
| --- | --- | --- | --- |
| idle | Stream ID not yet used | Request HEADERS, if we are the initiator | Request HEADERS, if the peer is the initiator; anything else is a connection error |
| open | Request HEADERS sent or received | All stream frames allowed by our half's sequence | All stream frames allowed by the peer's half's sequence |
| half-closed (local) | We sent `END_STREAM` | WINDOW\_UPDATE, RST\_STREAM | HEADERS (if we are the initiator), DATA, TRAILERS, WINDOW\_UPDATE, RST\_STREAM |
| half-closed (remote) | We received `END_STREAM` | Response HEADERS (if we are the responder), DATA, TRAILERS, RST\_STREAM | WINDOW\_UPDATE, RST\_STREAM |
| closed | Both halves ended, or RST\_STREAM sent or received | Nothing | See below |

**Frames on closed streams.** Frames cross on the wire, so frames for a stream that has just closed are normal and must not cause new errors. A receiver handles a frame on a closed stream, or on a skipped ID, as follows:

- WINDOW\_UPDATE and RST\_STREAM: ignore. A peer MUST NOT send RST\_STREAM in reply to RST\_STREAM.
- HEADERS and TRAILERS: HPACK-decode the block, because the shared table depends on it, then discard it.
- DATA: charge it to the connection window, then refund that credit at once (section 8), then discard it.
- A receiver MAY treat DATA, HEADERS, or TRAILERS that arrive after the peer itself ended that half as a stream error (`STREAM_CLOSED`); that can only be a peer bug. It MUST NOT do so for a stream it reset itself, since those frames were legitimately in flight.
- Every discarded frame counts toward the junk-frame budget (section 10).

**Refusing streams.** Opening a stream beyond `MAX_CONCURRENT_STREAMS`, or when the accept queue is full, is refused with RST\_STREAM (`REFUSED_STREAM`). The refused request was never processed, so it is safe to retry. The receiver must still decode the refused stream's HPACK block. A sender MUST NOT exceed the peer's `MAX_CONCURRENT_STREAMS`; the library queues requests locally until a slot is free. The queue is bounded: at most `max_pending_opens` (default 1,024) requests wait, each for at most `open_timeout` (default 10 s). A request that finds the queue full, or waits too long, fails with `Error::Overloaded`. Nothing was sent, so it is retryable on another connection; an edge with no other connection answers 503.

**Early responses.** A responder may send a complete response before it has read the whole request body, for example a 413 or 401. If the application drops the request body unread, the library does not reset the stream at once, because RST\_STREAM would also abort the response. Instead:

1. It stops returning stream-level credit for the request half, so the upload stalls after at most one stream window. It keeps refunding connection-level credit for anything that arrives, so other streams are not starved.
2. When the response half has ended, it sends RST\_STREAM (`NO_ERROR`).
3. An initiator that receives RST\_STREAM (`NO_ERROR`) after the complete response stops sending its body and treats the exchange as successful. Received before the complete response, the same frame is an ordinary reset.

**Error codes**

| Code | Name | Meaning |
| --- | --- | --- |
| 0 | `NO_ERROR` | Graceful close; on RST\_STREAM after a complete response, "stop sending, the response is done" |
| 1 | `PROTOCOL_ERROR` | The peer broke a rule of this specification |
| 2 | `INTERNAL_ERROR` | Local failure, not the peer's fault |
| 3 | `FLOW_CONTROL_ERROR` | The peer sent more than its window allowed |
| 4 | `STREAM_CLOSED` | Frame received on a half the peer had already ended |
| 5 | `FRAME_SIZE_ERROR` | Frame too large, or wrong size for its type |
| 6 | `REFUSED_STREAM` | Stream was not processed; safe to retry |
| 7 | `CANCEL` | The result is no longer wanted, or the application dropped it |
| 8 | `COMPRESSION_ERROR` | HPACK or body-codec failure |
| 9 | `HEAD_TOO_LARGE` | Decoded header list or trailers exceed the limit |
| 10 | `ENHANCE_YOUR_CALM` | The peer hit a rate or abuse limit |
| 11 | `TUNNEL_ERROR` | An Upgrade or CONNECT tunnel failed |
| 12 | `UNSUPPORTED` | Feature not negotiated, such as a tunnel when `TUNNEL` is off |
| 13 | `ADMISSION_FAILED` | A node refused a client: identity mismatch, invalid or expired join token, revoked client, too many connections, or admission required but not offered (section 11) |
| 14 | `SESSION_DISPLACED` | A newer session with the same client ID replaced this one; the client must not reconnect with this session (section 11) |

**Which errors end the connection**

| Connection error (GOAWAY, then close) | Stream error (RST\_STREAM) |
| --- | --- |
| Bad preface (close without GOAWAY); SETTINGS violations; first frame not SETTINGS | Head or trailers too large (after decoding them) |
| HPACK decode failure, since shared state is lost | Body-codec failure or decompression-limit hit |
| Frame size violation | `Content-Length` does not match the bytes received |
| Connection-window overrun | Stream-window overrun |
| Stream 0 or non-zero stream misuse; stream ID order or parity violation | Frame out of sequence for its half; invalid head (section 6) |
| GOAWAY `last_stream_id` increased | Too many informational heads |
| Abuse limits: reset rate, junk-frame budget, control-reply queue (section 10) | `body_codec` or `MAX_COMPRESSED_STREAMS` violation |
| Admission refused, client revoked, or session displaced; HELLO or PLACEMENT misused (section 11) | |

## 6. HTTP mapping

The library converts `http::Request` and `http::Response` values to and from heads and bodies. Edge code parses and writes the real HTTP on the wire, and always serializes from the structured form, never by splicing raw bytes. Together with the validation rules below, that is what keeps request smuggling out.

**Request head**

The HPACK block starts with pseudo-headers, then regular headers.

| Pseudo-header | Value | Notes |
| --- | --- | --- |
| `:method` | The HTTP method | Required |
| `:scheme` | `http` or `https` | Required, except for CONNECT where it MUST be absent. Taken from the URI; if the URI has none, the edge supplies the scheme the client used to reach it |
| `:authority` | `host[:port]` | Required for CONNECT; otherwise present when the original request had a URI authority or a `Host` header. The `Host` header is folded into it and never sent; the edge re-adds `Host` for HTTP/1.1 |
| `:path` | Path and query starting with `/`, or `*` for `OPTIONS *` | Required, except for CONNECT where it MUST be absent. Absolute-form targets are split into `:scheme`, `:authority`, and `:path` by the edge |
| `:protocol` | The Upgrade token, such as `websocket` | Upgrade tunnel requests only (`TUNNEL` flag set, method not CONNECT) |

A response head has exactly one pseudo-header, `:status`: three digits from 100 to 599. `kind` 1 carries a 1xx other than 101. `kind` 2 carries 200 to 599, or 101 only together with the `TUNNEL` flag.

**Validation.** The encoder refuses to send, and the decoder treats as a stream error (`PROTOCOL_ERROR`), any head that breaks these rules:

- Every required pseudo-header is present, appears exactly once, and is allowed for the message type. Unknown pseudo-headers are not allowed.
- All pseudo-headers come before all regular headers. Trailers contain no pseudo-headers.
- Header names are non-empty, lowercase, and made only of token characters (`tchar`, RFC 9110).
- Header values contain no NUL, CR, or LF, and have no leading or trailing space or tab.
- No `host` header, and none of the connection-specific headers listed below.
- `content-length` appears at most once and is only digits. The encoder collapses repeated identical values into one field; repeated different values are rejected at the edge.

**Connection-specific headers.** The encoder removes `connection`, `keep-alive`, `proxy-connection`, `transfer-encoding`, `upgrade` (on tunnel requests it becomes `:protocol`), `te` unless its value is exactly `trailers`, and any header named in `connection`. The edge rebuilds framing headers when it writes HTTP/1.1: `Content-Length` when the length is known, `Transfer-Encoding: chunked` when it is not.

**Bodies**

- Body bytes travel in DATA frames. A body of unknown length simply ends with `END_STREAM`.
- If the head has `Content-Length`, the receiver counts decoded body bytes. A mismatch is a stream error, and the body stream the application is reading ends in an error so the edge can abort the connection to its client.
- The sender checks the same thing: if the application's body yields more or fewer bytes than its `Content-Length`, the library resets the stream (`INTERNAL_ERROR`) and reports `Error::Body`, rather than sending a malformed message.
- The check is skipped for responses to HEAD, for statuses 204, 304, and 1xx, and on accepted tunnels.
- Weft compression is transport-level and lossless. It never changes `Content-Encoding`, and a message that already has a `Content-Encoding` passes through untouched.

**Informational responses.** 100, 102, 103, and other 1xx codes (except 101) go out as HEADERS with `kind` 1 before the final response. The requester receives them through an `ext::OnInformational` callback placed in the request's extensions. `Expect: 100-continue` passes through as an ordinary header. The responder may send the 100 itself, or the edge may answer it locally. A 101 is never `kind` 1: it is a final response (`kind` 2) with the `TUNNEL` flag.

**Trailers.** A TRAILERS frame carries regular headers only and must set `END_STREAM`. The encoder drops fields that govern framing, routing, or authentication, such as `content-length`, `host`, `transfer-encoding`, and `authorization`. Trailers obey the same size limit as heads (section 7).

**Cookie splitting (optional).** With `split_cookies` on, the encoder splits `cookie` at `"; "` into one field per crumb, which improves HPACK reuse, and the decoder joins them with `"; "`. It defaults to off, because a cookie written with a different separator would not round-trip byte for byte.

**Upgrade and CONNECT tunnels**

- The receiving peer must have advertised `FEATURES.TUNNEL`. Otherwise `open_tunnel` returns `Error::Unsupported`, and the edge usually answers 501 or 426. `send_request` never carries a tunnel: given a CONNECT, or a request with an `Upgrade` header, it returns `Error::Unsupported` and points to `open_tunnel`.
- **Upgrade request** (for example WebSocket): HEADERS has the `TUNNEL` flag, `:method` is the original method, `:protocol` is the Upgrade token, and other fields such as `sec-websocket-key` pass as regular headers. HTTP/1.1 allows several tokens in `Upgrade`; the edge picks one.
- **CONNECT request:** `:method` is `CONNECT`, `:authority` is the target, there is no `:scheme`, `:path`, or `:protocol`, and the `TUNNEL` flag is set.
- A tunnel request MUST NOT carry `END_STREAM` and has no body. The initiator MUST NOT send DATA before it sees the accepting response; DATA before acceptance is a stream error (`PROTOCOL_ERROR`).
- **Accepting:** the responder sends HEADERS `kind` 2 with the `TUNNEL` flag and status 101 (Upgrade) or 2xx (CONNECT). The 101 head carries no `upgrade` or `connection` field, since those are stripped. The browser-facing edge rebuilds `Upgrade: <token>` and `Connection: upgrade` from the request's `:protocol`. Fields such as `sec-websocket-accept` pass through.
- **Rejecting:** any other response, without the `TUNNEL` flag, is an ordinary response with an ordinary body. The initiator then ends its own half, which never carried a body, with an empty DATA frame with `END_STREAM`; the responder discards that half, as with an early response.
- **After acceptance:** DATA frames in both directions carry raw bytes. There is no body codec and `Content-Length` is ignored. `END_STREAM` in one direction is a half-close, like a TCP FIN. RST\_STREAM aborts both directions. DATA stays subject to flow control.

**Fidelity policy**

| Aspect | Preserved? | Notes |
| --- | --- | --- |
| Method, request target, status code | Yes |  |
| Header values | Yes | Byte for byte, for values that pass validation |
| Order of repeated fields with the same name | Yes |  |
| Relative order of different field names | No | `http::HeaderMap` does not guarantee it |
| Header name case | No | Lowercased; the HTTP/1.1 edge chooses its own casing |
| HTTP version | Informational | Carried in the HEADERS prefix, but the edge decides how to serialize |
| Reason phrase | No | The edge writes the canonical one |
| `http::Extensions` | No | Not part of the message, except the `Protocol` extension on tunnel requests |
| Hop-by-hop headers | Removed | The edge rebuilds them |
| Body bytes | Yes | Exactly; compression is lossless |
| Trailers | Yes | Except the fields listed above. Over HTTP/1.1 the request needs `TE: trailers`, and servers such as hyper send only trailers named in the response's `Trailer` header |

## 7. Compression

Heads and bodies are compressed with different tools and never share a compression context.

**Heads: HPACK (RFC 7541)**

- There is one HPACK encoder and one decoder per direction, shared by every stream on the connection. The decoder's initial and maximum dynamic table size is its advertised `HEADER_TABLE_SIZE`. The encoder MAY use less (`max_encoder_table_size`, default 4,096), signalled by a dynamic table size update at the start of its first block.
- **Ordering invariant.** Every block changes HPACK state, so blocks must be decoded in the exact order they were encoded. The writer therefore encodes a head only at the moment it writes the frame, and the reader decodes HEADERS and TRAILERS blocks inline in arrival order, before handing anything to a stream. Never encode ahead of time and queue the result. A head that is cancelled before it is written must not have been encoded.
- The decoder decodes every block, even for a stream that is refused, reset, closed, or above a GOAWAY's `last_stream_id`. A decode failure is a connection error (`COMPRESSION_ERROR`).
- Strings use Huffman coding only when it is strictly shorter. The encoder MUST NOT emit a Huffman string longer than the raw one; the frame-fit guarantee below depends on it.
- **Sensitive fields.** These are always sent as never-indexed literals: `authorization`, `proxy-authorization`, `set-cookie`, `x-api-key`, `x-auth-token`, `x-csrf-token`, and `x-xsrf-token`. A `cookie` field, or each crumb when splitting is on, is never-indexed when its value is shorter than 20 bytes, because short values have little entropy and could be guessed. Longer cookie values are indexed, since an attacker would have to guess the whole value. The `sensitive_headers` config adds names to the always-never-indexed list.

**Header list size.** The size of a decoded head or trailer block is the sum of `name length + value length + 32` over every field, pseudo-headers included. The sender's effective limit is `min(peer MAX_HEAD_SIZE, peer MAX_FRAME_SIZE - 16)`.

This guarantees the block fits in one frame. Without longer-than-raw Huffman strings, each field encodes in at most `name length + value length + 11` bytes (one representation byte plus two length prefixes of up to 5 bytes each). A table size update adds at most 5 bytes to the block. So an encoded block is never larger than its counted size, and the block plus the 4-byte HEADERS prefix stays within `MAX_FRAME_SIZE`.

Over the limit, the sender does not encode at all:

- For a head, the call fails locally with a head-too-large error. The edge should answer 431 for a request or 502 for a response.
- For trailers, which come from the body after the head is already on the wire, the library resets the stream with `HEAD_TOO_LARGE` and reports the error to whoever is driving the body. Trailers are never silently dropped, because they can carry meaning (gRPC status, for example).

On the receiving side, the decoder tracks the running size while it decodes. Once the limit is crossed it stops building fields but keeps applying table updates, so a tiny block that expands through table references cannot exhaust memory. It then resets the stream with `HEAD_TOO_LARGE`.

**Bodies: zstd**

- **Choosing the codec.** The sender sets `body_codec` in the HEADERS prefix, from head fields only. It uses zstd when all of these hold:
  - the peer's `BODY_CODECS` has the zstd bit set;
  - compression is enabled in config;
  - the half is allowed to have a body (section 4), and the stream is not a tunnel;
  - the message has no `Content-Encoding`;
  - the content type is compressible (default list: `text/*`, `application/json`, `application/xml`, `application/javascript`, `image/svg+xml`, `application/wasm`; configurable);
  - the length is unknown or at least `min_compress_size`;
  - fewer than `min(local max_compressed_streams, peer MAX_COMPRESSED_STREAMS)` of its halves toward this peer are currently compressed;
  - the `should_compress` hook, if set, agrees.
- **One zstd frame per half.** When `body_codec` is 1, the DATA payloads of the half, concatenated in order, MUST form exactly one complete zstd frame (RFC 8878), or zero bytes for an empty body. The frame MUST NOT reference a dictionary. It MUST NOT need a window larger than `2^MAX_BODY_WINDOW_LOG` of the receiver. No skippable frames and no bytes after the frame are allowed. A content checksum is optional; when present, the receiver checks it.
- **DATA boundaries carry no meaning.** A DATA frame holds any slice of the compressed byte stream, of any size up to the limits in section 8. Compressed output is never too big for a frame, because the writer simply cuts it into frame-sized pieces.
- **Flushing.** The pump compresses chunks while the application body keeps yielding data without waiting. It flushes (`ZSTD_e_flush`) when the body returns `Pending` or the stream's send buffer fills, so streaming responses such as server-sent events are not held back. It ends the zstd frame (`ZSTD_e_end`) when the body ends. If the body ends with trailers, the zstd frame is ended in DATA first, then TRAILERS carries `END_STREAM`.
- **Lazy decoding.** The receiver buffers compressed bytes as they arrive and decompresses inside `RecvBody::poll_frame`, on the reader's task. Each poll yields at most `decode_chunk` decoded bytes (default 64 KiB). A decoder context is taken from a pool on the first compressed byte and returned at the end of the frame, or when the body is dropped.
- **Receiver errors.** Each of these is a stream error (`COMPRESSION_ERROR`), and the `RecvBody` yields an error: invalid data, a window above the advertised maximum, a dictionary ID, bytes after the end of the frame, or a frame still incomplete when the half ends (at `END_STREAM` or TRAILERS). A truncated body is therefore always detected.
- **`MAX_COMPRESSED_STREAMS`.** A compressed half counts from its HEADERS until `END_STREAM` or RST\_STREAM for that stream, in either direction. Frames are ordered, so the receiver's count never runs ahead of the sender's. A HEADERS frame that would exceed the receiver's limit is a stream error (`PROTOCOL_ERROR`).
- **Incompressible data.** zstd stores incompressible data in raw blocks, so it costs only a few bytes of overhead. There is no mid-stream codec switch in v1.

**Defaults**

| Setting | Default | Field |
| --- | --- | --- |
| zstd level | 3 | `body_level` |
| Minimum body size to compress | 256 bytes | `min_compress_size` |
| Encoder window log | 17 (128 KiB), capped by the peer's `MAX_BODY_WINDOW_LOG` | `body_window_log` |
| Largest window log we decode (advertised as `MAX_BODY_WINDOW_LOG`) | 17 | `max_body_window_log` |
| Max halves we compress at once | 16, also capped by the peer's `MAX_COMPRESSED_STREAMS`; beyond that, new streams go uncompressed | `max_compressed_streams` |
| Max halves we decode at once (advertised as `MAX_COMPRESSED_STREAMS`) | 16 | `max_decoding_streams` |
| Decoded bytes per read | 64 KiB | `decode_chunk` |
| Decompression ratio limit | 200, after a 1 MiB grace allowance | `max_decompression_ratio` |

**Decoder safety.** Memory is bounded by construction: compressed input is limited by the stream window, and decoded output exists only one `decode_chunk` at a time, as the application reads. The ratio limit is extra protection against amplification, where a few kilobytes on the wire cost the application gigabytes of reading: decoded bytes may not exceed `max_decompression_ratio` times the compressed bytes consumed, plus the grace allowance. It is set high enough that real text rarely trips it. Applications that need a hard cap on body size should enforce it themselves.

**Security note.** Body compression contexts belong to one stream and direction and are never shared, so one stream's body cannot be used to probe another's through compressed size. BREACH-style leakage inside a single body (a page that reflects attacker input next to a secret) is still possible; the `should_compress` hook lets an application switch compression off for such responses.

The HPACK dynamic table *is* shared by every stream in a direction. In a reverse proxy, that means requests from different end users share one table. HPACK only matches whole fields, so the most an attacker can do is confirm a guess of an entire field value, and only if they can inject headers and also observe the encrypted size of traffic on the Weft link. The never-indexed defaults and the short-cookie rule above close the practical cases. Run Weft over TLS, and add any application-specific secret header names to `sensitive_headers`.

## 8. Flow control and scheduling

Many streams share one TCP connection. Without credit, one fast stream starves the others and a slow reader makes the sender's memory grow. Weft uses credit-based flow control like HTTP/2.

**Rules**

- Only DATA is flow-controlled, and it is counted by **payload length on the wire**, compressed or not. HEADERS, TRAILERS, and control frames are not; their cost is bounded by `MAX_CONCURRENT_STREAMS`, the accept queue, and the head size limit.
- There are two windows: one per stream, and one for the whole connection (stream 0). A sender MUST NOT send a DATA frame larger than either window. The sender knows the size exactly, because it is the length of the payload it is about to write.
- A stream's initial window is the peer's `INITIAL_STREAM_WINDOW`. The connection window starts at 65,535 and grows through WINDOW\_UPDATE on stream 0.
- WINDOW\_UPDATE adds credit. An increment of 0, or one that pushes a window above 2,147,483,647, is a `FLOW_CONTROL_ERROR`: a stream error for a stream window, a connection error for the connection window.
- A receiver that gets more DATA than a window allows raises `FLOW_CONTROL_ERROR` the same way.
- **Discarded DATA.** DATA the receiver throws away still counts: frames on closed, refused, or reset streams, streams above a GOAWAY's `last_stream_id`, and request halves being discarded after an early response (section 5). Its connection-level credit is refunded at once, in the next coalesced WINDOW\_UPDATE on stream 0. Wire-byte accounting is what makes this possible: the receiver never has to decompress data it is throwing away to learn how much credit it used.

**Backpressure to the application**

- The receiver returns credit when the application **consumes** the bytes, not when they arrive. For an uncompressed body that is when the application reads them. For a compressed body it is when the decoder takes in compressed bytes while producing output for a read. A slow upstream therefore slows the remote sender.
- Consumed bytes accumulate, and a WINDOW\_UPDATE goes out once at least half of a window has been consumed, or sooner when the peer holds less than a quarter of the window. Without the second rule, credit reclaim could refund exactly a quarter and leave the peer waiting on credit the receiver already has. Updates are coalesced into at most one frame per stream per write-loop pass.
- If the application drops a body before its end:
  - The library discards the buffered bytes and refunds their connection credit at once.
  - On the initiator side (a dropped response body), it sends RST\_STREAM (`CANCEL`) unless `END_STREAM` was already received.
  - On the responder side (a dropped request body), it follows the early-response rules in section 5.
- **Credit reclaim.** One application stream that stops reading must not freeze the whole connection. If available connection credit falls below a quarter of the connection window, the library finds the stream holding the most unread bytes that the application has not polled for `reclaim_after` (default 30 s). It resets that stream with `CANCEL`, refunds its credit, and the application's `RecvBody` yields `Error::Reset`. It repeats this until available credit is back above a quarter.

**Send side**

- A pump task per outgoing body polls the application's body, compresses if needed, and appends to the stream's send buffer. The pump polls the body only while the buffer is below `stream_send_buffer` (default 64 KiB) and the connection-wide total is below `send_buffer_limit` (default 16 MiB). A body with no data, such as a head with `END_STREAM`, gets no pump.
- A single writer task owns the transport. Each pass it sends control frames first (SETTINGS, PING acknowledgements, GOAWAY, WINDOW\_UPDATE, RST\_STREAM), then queued request heads in FIFO order (assigning IDs as it goes), then serves ready streams round-robin.
- A stream is ready when it has a response head, informational head, or trailers to send, or has buffered body bytes and credit in both windows.
- Each turn, a stream sends at most `min(MAX_FRAME_SIZE, stream credit, connection credit)` bytes from its send buffer, so no stream monopolizes the connection.
- The transport write buffer has a high-water mark (`write_buffer_limit`, default 64 KiB). When it is full, the writer stops building frames. Send buffers then fill and pumps stop polling application bodies, which gives backpressure in the other direction.
- **Credit stall.** A stream that has had buffered data but no credit to send it, at the stream or the connection level, for `credit_stall_timeout` (default 5 minutes) is reset with `CANCEL`. This releases a concurrency slot that a peer that never grants credit would otherwise hold forever.
- The reader task never waits on the writer or on the application. Inbound data is bounded by the windows, inbound heads by the accept queue, and control replies by a bounded queue (section 10).
- v1 has no priorities or weights. The scheduler sits behind an internal trait so weights can be added later without a wire change.

**Window sizing.** A stream's throughput cannot exceed `window / round-trip time`. With a 512 KiB stream window and a 100 ms RTT, that is about 5.2 MB/s, or roughly 42 Mbit/s per stream. The 16 MiB connection window allows about 1.3 Gbit/s in total at the same RTT. Raise the windows for high-latency or high-bandwidth links. The defaults trade per-stream speed for resilience: about 32 streams with full windows unread, rather than 8, are needed before the connection runs out of credit, and credit reclaim handles the rest. A later version could size windows from PING round-trip measurements.

| Config field | Library default | Protocol default (SETTINGS ID absent) |
| --- | --- | --- |
| `max_frame_size` | 16,384 | 16,384 |
| `initial_stream_window` | 524,288 | 65,535 |
| `initial_connection_window` | 16,777,216 | 65,535 |
| `max_concurrent_streams` | 1,000 | 100 |
| `max_head_size` | 16,384 | 16,384 |
| `header_table_size` | 4,096 | 4,096 |
| `max_decoding_streams` | 16 | 16 |

For high-throughput deployments, 65,536 for `max_frame_size` and `max_head_size` is a reasonable starting point. Every stream, including WebSocket and other tunnels, counts toward `max_concurrent_streams`, so size it for the number of long-lived streams you expect.

## 9. Rust API

The API mirrors hyper and h2: a driver future you spawn, a clonable handle for sending, and a stream of inbound requests. This is a sketch of the public surface in `weftmux-core`, to be refined while implementing.

```rust
// ---- setup ----------------------------------------------------------
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Role { Server, Client }

/// Writes the preface and SETTINGS, then waits for the peer's preface and
/// SETTINGS (bounded by `handshake_timeout`). When it returns, streams may be
/// opened immediately and `Handle::peer_settings` is final.
pub async fn handshake<T>(io: T, role: Role, config: Config)
    -> Result<(Handle, Incoming, Connection<T>), Error>
where
    T: AsyncRead + AsyncWrite + Unpin + Send + 'static;

/// The driver. Nothing happens until it is polled; normally you spawn it.
/// Dropping it closes the transport at once and fails every stream.
pub struct Connection<T> { /* .. */ }
impl<T> Future for Connection<T> { type Output = Result<(), Error>; }

// ---- sending requests ----------------------------------------------
#[derive(Clone)]
pub struct Handle { /* Arc + channel to the driver */ }
impl Handle {
    /// Waits for a stream slot if the peer's MAX_CONCURRENT_STREAMS is reached,
    /// within `max_pending_opens` and `open_timeout` (otherwise `Error::Overloaded`).
    /// Refuses CONNECT and requests with an `Upgrade` header: use `open_tunnel`.
    pub async fn send_request<B>(&self, req: http::Request<B>)
        -> Result<http::Response<RecvBody>, SendError>
    where
        B: http_body::Body + Send + 'static,
        B::Data: Send,
        B::Error: Into<BoxError>;

    /// Upgrade or CONNECT. Fails with `Unsupported` if the peer lacks FEATURES.TUNNEL.
    pub async fn open_tunnel(&self, req: http::Request<()>) -> Result<TunnelOutcome, Error>;

    pub fn peer_settings(&self) -> PeerSettings;   // fixed for the connection's life
    pub fn graceful_shutdown(&self);               // two-phase GOAWAY, drain, then close
    pub async fn draining(&self);                  // either side began shutdown: dial a replacement now
    pub async fn closed(&self);                    // resolves when the connection ends
    pub fn is_closed(&self) -> bool;
}

pub enum TunnelOutcome {
    Accepted { response: http::Response<()>, tunnel: Tunnel },
    Rejected(http::Response<RecvBody>),
}

// ---- receiving requests --------------------------------------------
pub struct Incoming { /* .. */ }
impl Incoming {
    pub async fn next(&mut self) -> Option<Result<Inbound, Error>>;
}
// (also implements futures_core::Stream)

pub struct Inbound {
    /// Tunnel requests carry `weftmux_core::ext::Protocol` in their extensions
    /// (the Upgrade token), and CONNECT requests have method CONNECT.
    pub request: http::Request<RecvBody>,
    pub responder: Responder,
}

pub struct Responder { /* .. */ }
impl Responder {
    pub async fn send_informational(&mut self, res: http::Response<()>) -> Result<(), Error>;
    /// Sends the head and hands the body to a pump task. Resolves when the whole
    /// body is queued, or the stream is reset. Dropping this future does not
    /// cancel the response.
    pub async fn send_response<B>(self, res: http::Response<B>) -> Result<(), Error>
    where B: http_body::Body + Send + 'static, B::Data: Send, B::Error: Into<BoxError>;
    /// Tunnel requests only. Status must be 101 (Upgrade) or 2xx (CONNECT).
    pub async fn accept_tunnel(self, res: http::Response<()>) -> Result<Tunnel, Error>;
    pub fn reset(self, code: ErrorCode);
    pub fn is_tunnel(&self) -> bool;
}
// Dropping a Responder without answering resets the stream with CANCEL.

// ---- bodies ----------------------------------------------------------
pub struct RecvBody { /* .. */ }
impl http_body::Body for RecvBody {
    type Data = bytes::Bytes;   // frames also carry trailers
    type Error = Error;
}
// Polling RecvBody decompresses (at most `decode_chunk` bytes per poll) and is
// what returns flow-control credit to the peer.

/// Wraps an outgoing body so it can be sent again after a retryable error.
/// Keeps up to `limit` bytes of what has been polled; past that it keeps
/// nothing and the body can no longer be replayed. Buffered bytes count
/// toward the memory budget (section 10).
pub struct ReplayBody<B> { /* shares state with its Rewind */ }
pub struct Rewind<B> { /* .. */ }
impl<B: http_body::Body> ReplayBody<B> {
    pub fn new(body: B, limit: usize) -> (Self, Rewind<B>);
}
impl<B: http_body::Body> Rewind<B> {
    /// A body that yields the kept bytes, then the rest of the original body.
    /// None if more than `limit` bytes were polled. Drop the Rewind once the
    /// response head arrives, to free the kept bytes.
    pub fn rewind(&self) -> Option<ReplayBody<B>>;
}

// ---- tunnels ---------------------------------------------------------
pub struct Tunnel { /* .. */ }   // AsyncRead + AsyncWrite
// poll_shutdown sends END_STREAM (a half-close). Dropping a Tunnel before
// both directions have ended resets the stream with CANCEL.
```

**Errors**

```rust
#[non_exhaustive]
#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("io: {0}")]                             Io(#[from] std::io::Error),
    #[error("peer violated the protocol: {0:?}")]   Protocol(ErrorCode),
    #[error("stream reset: {code:?} (by peer: {by_peer})")]
                                                    Reset { code: ErrorCode, by_peer: bool },
    #[error("peer sent GOAWAY {code:?}, last stream {last_stream_id}")]
                                                    GoAway { last_stream_id: u32, code: ErrorCode },
    #[error("connection closed")]                   Closed { retryable: bool },
    #[error("head or trailers too large")]          HeadTooLarge,
    #[error("unsupported: {0}")]                    Unsupported(&'static str),
    #[error("timeout: {0:?}")]                      Timeout(TimeoutKind),
    #[error("no stream slot: pending queue full or open_timeout")]
                                                    Overloaded,
    #[error("body error: {0}")]                     Body(BoxError),   // the application's own body failed
}
impl Error {
    /// True only if the peer cannot have acted on the request: refused streams,
    /// streams above a GOAWAY's last_stream_id, `Overloaded`, and requests whose
    /// head was never written.
    pub fn is_retryable(&self) -> bool;
    pub fn code(&self) -> Option<ErrorCode>;
}

/// The error from `send_request`. When the error is retryable, it also hands
/// back the request head, so the caller can send the request again without
/// having cloned it. The body comes from `Rewind::rewind`.
#[derive(Debug, thiserror::Error)]
#[error("{error}")]
pub struct SendError { error: Error, head: Option<http::request::Parts> }
impl SendError {
    pub fn error(&self) -> &Error;
    pub fn is_retryable(&self) -> bool;                       // same as error().is_retryable()
    pub fn into_head(self) -> Option<http::request::Parts>;   // Some only when retryable
}
```

A refused stream can arrive after the pump has already sent part of the body, because the sender does not wait for the peer to accept a stream before streaming its body. That is why a retry needs `ReplayBody`: without it, only requests whose body was never polled can be retried. A limit of 64 KiB covers most API calls and form posts; a larger upload that is refused fails with 502 instead of being buffered without bound.

**Usage: server side (public reverse proxy)**

```rust
let (handle, _incoming, conn) = weftmux_core::handshake(tcp, Role::Server, cfg).await?;
tokio::spawn(conn);
registry.insert(route_key, handle.clone());   // routing is the caller's job
// When handle.draining() resolves, stop routing new work here once a replacement registers.

// inside the hyper service that faces browsers:
async fn edge(req: Request<hyper::body::Incoming>) -> Result<Response<BoxBody>, Infallible> {
    let handles = registry.lookup_all(&req);          // connections for this route, best first
    let (parts, body) = req.into_parts();
    let (body, rewind) = ReplayBody::new(body, 64 * 1024);
    let mut req = Request::from_parts(parts, body);
    let mut status = StatusCode::BAD_GATEWAY;         // also the answer when no connection exists

    for handle in handles.iter().take(2) {            // at most two attempts
        let err = match handle.send_request(req).await {
            Ok(resp) => return Ok(resp.map(|body| body.map_err(BoxError::from).boxed())),
            Err(err) => err,
        };
        status = match err.error() {
            Error::HeadTooLarge => return Ok(status_response(StatusCode::REQUEST_HEADER_FIELDS_TOO_LARGE)),
            Error::Overloaded => StatusCode::SERVICE_UNAVAILABLE,
            _ => StatusCode::BAD_GATEWAY,
        };
        // Retry only if the peer did not act on the request and the body can be replayed.
        match (err.into_head(), rewind.rewind()) {
            (Some(parts), Some(body)) => req = Request::from_parts(parts, body),
            _ => break,
        }
    }
    Ok(status_response(status))
}
```

**Usage: client side (next to the origin)**

```rust
let tcp = TcpStream::connect(addr).await?;
let (_handle, mut incoming, conn) = weftmux_core::handshake(tcp, Role::Client, cfg).await?;
tokio::spawn(conn);

while let Some(inbound) = incoming.next().await {
    let Inbound { request, responder } = match inbound {
        Ok(inbound) => inbound,
        Err(e) => { tracing::warn!(error = %e, "connection ended"); break; }
    };
    let upstream = upstream.clone();
    let proxy = proxy.clone();   // weftmux_hyper::UpstreamProxy
    tokio::spawn(async move {
        if responder.is_tunnel() {
            // UpstreamProxy::handle sends the upgrade upstream, accepts the tunnel
            // with its 101, then copies bytes both ways between the Tunnel and
            // hyper's Upgraded.
            return proxy.handle(Inbound { request, responder }).await;
        }
        let response = match upstream.call(request).await {
            Ok(response) => response.map(|body| body.map_err(BoxError::from).boxed()),
            Err(_) => status_response(StatusCode::BAD_GATEWAY),
        };
        let _ = responder.send_response(response).await;
    });
}
```

**Implementation notes**

- `Handle` is cheap to clone. The driver owns the transport, the stream table, and both HPACK contexts, so there are no locks on the hot path. Each stream talks to the application through bounded channels and buffers.
- Outgoing bodies are pulled by pump tasks that poll only when their send buffer has room. A slow body producer cannot stall the driver, and a CPU-heavy one does not run on it.
- Cancellation: dropping the `send_request` future before the head is written leaves no trace: no stream ID is used and nothing is HPACK-encoded. After that, it sends RST\_STREAM (`CANCEL`). Dropping a `RecvBody` follows the rules in section 8.
- If the `Connection` is dropped, the transport closes and every handle returns an error.
- `weftmux-proto` and `weftmux-core` use `#![forbid(unsafe_code)]`. `weftmux-proto` also denies `unwrap`, `expect`, and unchecked indexing in the decode path through clippy lints, since all input there is untrusted. The `zstd` crate wraps C code; the body-decoder fuzz target covers it.
- `weftmux-core` has one feature, `zstd` (default on). Tunnels are always built in, and a connection turns them off with `Config::enable_tunnels`; tracing through the `tracing` crate is always on.
- `weftmux-hyper` adds `Forwarder`, which implements both `tower::Service` and `hyper::service::Service`, forwards requests over one or more `Handle`s with the retry loop above, and turns Upgrade and CONNECT requests into tunnels joined to hyper's upgraded connection. It also adds `serve`, which answers an `Incoming` with any `tower::Service`, and `UpstreamProxy`, which proxies inbound requests, tunnels included, to an HTTP/1.1 upstream. (A newtype is needed because Rust's orphan rule forbids implementing `tower::Service` for `Handle` outside `weftmux-core`.)

**Config.** `Config::builder()` exposes every field in the tables in sections 3, 7, 8, and 10, plus `enable_tunnels`, `split_cookies`, `sensitive_headers`, `compressible_types`, `should_compress`, `max_pending_opens`, and `memory_budget` (a shared `MemoryBudget` handle, section 10). `build()` validates ranges and rejects combinations that would break the protocol or the memory budget. Examples: a window of 0, or a connection window smaller than the stream window. `max_head_size` may exceed `max_frame_size - 16`: the defaults are 16,384 for both, and a sender caps heads at `min(MAX_HEAD_SIZE, MAX_FRAME_SIZE - 16)` anyway (section 7).

## 10. Limits, security, and observability

Every input from the peer is untrusted. Each limit below has a default, a place where it is enforced, and a defined reaction.

**Limits**

| Limit | Default | On violation |
| --- | --- | --- |
| Concurrent peer-initiated streams | 1,000 | RST\_STREAM `REFUSED_STREAM` |
| Streams opened but not yet taken by the application (accept queue) | 256; size it for request bursts, since a burst of heads can arrive in one read | RST\_STREAM `REFUSED_STREAM` |
| Local requests waiting for a stream slot | 1,024, each for at most 10 s | `Error::Overloaded`, retryable; the edge answers 503 |
| Bytes buffered across every connection in the process | `memory_budget`; off in `weftmux-core`, set by `weftmux-cluster` (below) | Credit and body polling slow down; a cluster node stops admitting clients |
| Decoded head or trailer size | 16,384 bytes | RST\_STREAM `HEAD_TOO_LARGE` |
| Informational heads per stream | 16 | RST\_STREAM `ENHANCE_YOUR_CALM` |
| Frame size | 16,384 bytes | GOAWAY `FRAME_SIZE_ERROR` |
| Stream window | 512 KiB | RST\_STREAM `FLOW_CONTROL_ERROR` |
| Connection window | 16 MiB | GOAWAY `FLOW_CONTROL_ERROR` |
| Compressed halves decoded at once | 16 | RST\_STREAM `PROTOCOL_ERROR` |
| Decompression ratio | 200, after a 1 MiB grace | RST\_STREAM `COMPRESSION_ERROR` |
| Peer resets of streams the application has not yet accepted | 200 per 10 s | GOAWAY `ENHANCE_YOUR_CALM` |
| Peer resets of accepted streams | More than 50% of peer-opened streams, measured over the last 1,000 counted when they open, so long-lived streams still running count as healthy | GOAWAY `ENHANCE_YOUR_CALM` |
| Junk frames: unknown types, empty DATA without `END_STREAM`, any frame absorbed on a closed stream (RST\_STREAM and WINDOW\_UPDATE included), PING acknowledgements of nothing sent | More than 10,000 per 10 s *and* more than useful frames in the same period | GOAWAY `ENHANCE_YOUR_CALM` |
| Queued control-frame replies (PING acknowledgements, RST\_STREAM refusals, and so on) | 1,000 | GOAWAY `ENHANCE_YOUR_CALM` |
| Client admissions per node (cluster) | 200 per second, bursts up to 1,000 | GOAWAY `ENHANCE_YOUR_CALM`; the client backs off |
| Connections per client session per node (cluster) | The `connections` value in its placement entry, plus one during reconciliation | GOAWAY `ADMISSION_FAILED` |
| Stream blocked on stream or connection credit | 5 minutes | RST\_STREAM `CANCEL` |
| Unread body holding scarce connection credit | 30 s | RST\_STREAM `CANCEL` (credit reclaim, section 8) |
| Stream idle (no frames either way) | Off; tunnels and long-polls are legitimately idle | RST\_STREAM `CANCEL` when enabled |

The reset limits are separate on purpose. Browsers cancel requests all the time (navigation, aborted fetches), and a proxy forwards those cancellations as `CANCEL`, so a flat cap on resets would shut down healthy, busy connections. Resets of streams the application never accepted cost almost nothing to handle and are the signature of a rapid-reset attack, so they get a tight rate limit. Resets of accepted streams are judged by their share of all traffic instead. Both thresholds are configurable.

**Memory budget per connection** (defaults, worst case). Measured in phase 4 by the security and memory tests (`weftmux-core` `tests/security.rs` and `tests/memory.rs`, which count the Rust heap) and by asking zstd for its context sizes (`weftmux-proto` `tests/zstd_contexts.rs`, zstd 1.6.0), since zstd allocates outside the Rust heap.

| Item | Bound | Measured |
| --- | --- | --- |
| Buffered inbound body bytes | Connection window: 16 MiB | 16.4 MiB of heap for 15.5 MiB of unread uploads |
| zstd decoder contexts | 16 × 0.6 MiB ≈ 9.5 MiB, plus bodies that have ended but are not yet read, which credit reclaim bounds | 0.59 MiB per context at window log 17 |
| Heads waiting in the accept queue | 256 × 16 KiB × 1.3 ≈ 5.2 MiB | 4.6 MiB for 256 heads of 14.6 KiB counted size: decoded heads take about 1.3 times their counted size |
| Outgoing body send buffers | `send_buffer_limit`: 16 MiB | 400 stalled responses stay under the cap (24.3 MiB in total, of which about 8.5 MiB is the applications' own chunks and stream state) |
| zstd encoder contexts | 16 × 1.75 MiB ≈ 28 MiB | 1.62 MiB per context at level 3, window log 17 (1.20 MiB at window log 16, 0.93 MiB at level 1) |
| HPACK tables, buffers, task, per-stream state | 113 KiB + 1,000 × 5.3 KiB ≈ 5.3 MiB | 113 KiB per idle connection; 5.2 KiB per open stream, including its request head and body channel |
| **Total** | **about 80 MiB** | |

The v0.4 estimates (about 58 MiB in total) were low on three lines: zstd contexts are larger than estimated (1.62 MiB, not 1 MiB, per encoder; 0.59 MiB, not 0.3 MiB, per decoder), and an open stream costs about 5 KiB, not 1 KiB. Lowering `body_window_log` and `max_body_window_log` to 16 brings the contexts to 1.20 MiB and 0.34 MiB, which saves about 10 MiB per connection at a small cost in compression ratio.

A server holding many client connections should size `initial_connection_window`, `send_buffer_limit`, and the compression limits from this table.

**Memory budget per process**

A server cannot afford every connection's worst case at once: 1,000 client connections at the defaults above could pin about 80 GiB. A `MemoryBudget` handle, passed through `Config` and shared by every connection in the process, caps the total. It turns overload into backpressure instead of failures:

- **Receive side.** Connection-level credit is granted out of the budget. Every connection may always hold 64 KiB of credit, so none can deadlock; beyond that, a WINDOW\_UPDATE on stream 0 goes out only while the budget has room. Under pressure, peers slow down instead of connections failing.
- **Send side.** Send buffers and zstd encoder contexts draw from the same budget. When it is exhausted, pumps stop polling application bodies, and a half that would have been compressed is sent uncompressed instead of waiting for an encoder. Like the 64 KiB receive floor, each connection may always buffer `stream_send_buffer` (64 KiB) of outgoing data outside the budget, so no connection deadlocks waiting for memory that others hold. `ReplayBody` buffers are not counted yet.
- **Fairness.** One connection reserves at most a quarter of the budget for its receive window, so a single busy connection cannot take the memory every other connection needs to send.
- **Decoder contexts** stay bounded per connection by `MAX_COMPRESSED_STREAMS`.
- **Admission.** When usage stays above 90% for 10 s, a cluster node marks itself in gossip as not accepting clients, so placement moves new clients elsewhere, and it refuses new client connections with `ENHANCE_YOUR_CALM`. Clients already connected keep working. The node accepts clients again once usage falls below 80%.

`weftmux-core` has no budget by default, so a single connection behaves as before. `weftmux-cluster` sets one by default: half the memory limit detected from the container (cgroup), or 4 GiB if none is found. It also uses smaller defaults on client connections: a 4 MiB connection window, a 4 MiB send buffer limit, and 8 compressed streams. That lowers the worst case per client connection from about 80 MiB to about 36 MiB.

**Threats and mitigations**

| Threat | Mitigation |
| --- | --- |
| Rapid reset (open and reset streams in a loop) | Rate limit on resets of unaccepted streams, the accept-queue cap, and the concurrent-stream cap; HPACK decoding is the only work done for such streams |
| Ping, control-frame, or junk-frame flood | Bounded reply queue and the junk-frame budget; both trigger `ENHANCE_YOUR_CALM` |
| Peer that never grants credit | Credit-stall timeout frees the slot; send buffers are bounded per stream and per connection |
| Local application that stops reading | Credit reclaim resets the worst stream before the connection window runs dry |
| Dead peer with full TCP buffers | Write-stall timeout |
| HPACK expansion bomb | Size is tracked during decoding; fields stop being built once the limit is crossed (section 7) |
| Decompression bomb | Compressed input bounded by the window, output produced one chunk at a time, plus the ratio limit (section 7) |
| Decoder memory exhaustion | `MAX_COMPRESSED_STREAMS` and `MAX_BODY_WINDOW_LOG`, both advertised by the receiver and enforced on receipt |
| Request smuggling | Edge serializes from structured values; strict head validation; hop-by-hop headers stripped; `host` forbidden on the wire; `Content-Length` checked on both sides (section 6) |
| Stream ID reuse or exhaustion | Strictly increasing IDs assigned at write time; connections retire early and announce it through `draining()` |
| Memory amplification through many tiny streams | `MAX_CONCURRENT_STREAMS`, the accept queue, and the budget above |
| Compression side channels | Never-indexed sensitive headers and short cookies, per-stream body contexts, the `should_compress` hook, and TLS (section 7) |
| Settings races | No streams before the peer's SETTINGS arrive; settings never change (section 3) |
| Reconnect storm after a node fails | Per-node admission rate limit, cheap join-token checks, jittered client backoff (section 11) |
| Forged join tokens or forwarding headers | HMAC join tokens with expiry; `weft-hop` and `weft-deadline` stripped at the edge and accepted only on mTLS peer links (section 11) |
| Stolen join token | Bound to one client session and, when the client used a certificate, to that certificate; 10-minute lifetime; revocable (section 11) |
| A revoked client that keeps serving traffic | A revocation list in gossip, checked at admission and on every join token; matching connections are closed within seconds (section 11) |
| Two processes using one client ID | The newer session displaces the older one with `SESSION_DISPLACED`, and the older one stops (section 11) |
| A client opening connections to every node | A node outside the client's placement admits it only as a temporary landing connection (`RELEASE`); a session's connections across the cluster are capped at its `max_connections`, beyond which nodes refuse with `ADMISSION_FAILED` |
| Many connections each within limits, together exhausting memory | The process-wide memory budget (above) |
| Direct node addresses bypassing the load balancer's protection | Publish per-node addresses behind the same DDoS protection, for example per-node hostnames on the same load balancer, routed by SNI |

**What the library does not do.** It does not authenticate the peer. Anyone who can complete the handshake on the server can register as an origin for whatever routes your registry gives them. Run Weft over TLS with client certificates, or authenticate before calling `handshake`, and never expose the listening port without one of those. The library also does not add or strip forwarding headers such as `x-forwarded-for`; the edge does that.

**Observability**

- **Tracing.** One span per connection (role) and one per stream (ID). Frame events at `debug` log the type, flags, length, and stream ID, never payloads or header values. Names on the sensitive-header list are never logged. GOAWAY debug text is escaped and truncated.
- **Metrics hook.** `weftmux-core::metrics::Observer` is a trait with no-op defaults, so users can bridge to Prometheus or similar without a dependency. Callbacks cover:
  - frames sent and received, by type;
  - body bytes before and after compression, per direction;
  - streams opened and closed, with outcome;
  - resets and GOAWAYs, by error code;
  - time a stream spent blocked on flow control, and credit reclaims;
  - discarded DATA bytes and junk-frame budget use;
  - ping round-trip time;
  - active-stream gauge, encoder and decoder contexts in use, send-buffer bytes, and HPACK table size;
  - stream IDs remaining, and the start of draining;
  - requests waiting for a stream slot, `Overloaded` errors, and memory budget use, with time spent waiting on it.
- **Trace context across hops.** Weft passes `traceparent` and `tracestate` through like any other header. `weftmux-cluster` opens a span for each forward hop and, when a tracer is configured, injects that span's context into the forwarded request, so the hop between nodes shows up in the trace.
- **Cluster metrics** (`weftmux-cluster`):
  - forwards by outcome, retries after `REFUSED_STREAM`, and retries skipped because the body could not be replayed;
  - requests that ran out of deadline, by hop;
  - placement changes, and disagreements between the views clients receive;
  - landing connections not yet released, by age;
  - sessions displaced and revocations enforced;
  - peer links per node pair and their share of the stream limit in use;
  - the time since the directory last saw a change from each node, as a measure of directory staleness.

## 11. Clustering and client placement

Several server instances, called nodes, can form a cluster. Each client instance keeps connections to several nodes, so losing one node never cuts it off. A node that receives a request for a client it has no connection to forwards the request to a node that has one. All of this is optional and lives in the `weftmux-cluster` crate. On the wire it adds one exchange, admission (HELLO, then PLACEMENT), on connections from clients. Connections between nodes skip it.

```text
 First connection, through the load balancer:
   Client instance ──> bootstrap address (LB) ──> Node X
       HELLO {client ID, session ID}  ──>
                                     <──  PLACEMENT {B, C} + join token   (never lists X itself)

 Further connections, to direct node addresses:
   Client instance ──> Node B   HELLO {join token} ──>  <── PLACEMENT {C}
   Client instance ──> Node C   HELLO {join token} ──>  <── PLACEMENT {B}

 Requests:
   Browser ──> LB ──> Node A (no connection to this client)
                        ══ peer link (Weft, no admission) ══> Node B ──> Client instance
```

**Two kinds of connection**

| | Client connection | Peer link |
| --- | --- | --- |
| Between | A client instance and a node | Two nodes |
| Who dials | The client | The node with the lower node ID |
| Listener | Public client port | Internal peer port, never reachable from outside |
| Authentication | The caller's TLS or mTLS, checked again by the `Admit` hook against HELLO | mTLS under a cluster certificate authority; client certificates are not accepted |
| Admission (HELLO and PLACEMENT) | Required | Skipped: neither side sets `FEATURES.ADMISSION` |
| Carries | Requests to and from the client's origin | Forwarded requests, in both directions |
| Body compression | As configured | Off by default (fast internal network), with larger windows |

**Admission**

Admission runs inside the Weft connection, right after SETTINGS and before any stream. A separate handshake before Weft would need its own framing, parser, versioning, and fuzzing, and TLS has already authenticated the transport by then anyway.

1. In SETTINGS, the client sets `FEATURES` bit 1 (`ADMISSION`) when it will send HELLO, and the node sets it when it will answer. Admission runs only when both set it. A node configured with `require_admission` closes a connection from a client without the bit, using GOAWAY `ADMISSION_FAILED`.
2. The client's first frame after its SETTINGS MUST be HELLO. The client does not wait for the node's SETTINGS before sending it.
3. The node checks HELLO through the caller's `Admit` hook. Either the client ID must match the transport identity (for example the mTLS certificate), or the join token must be valid; whether a token alone is enough is the hook's decision. The hook also returns the routes this client may serve.
4. The node replies with PLACEMENT. The connection is then admitted: the node publishes it in the cluster directory and may open streams on it.
5. Neither side opens a stream before admission completes, and admission MUST finish within `handshake_timeout`.
6. Failure handling:
   - If the hook refuses, or the client ID or session is on the revocation list, the node sends GOAWAY `ADMISSION_FAILED` and closes. The client goes back to the bootstrap address and full authentication.
   - If the node's admission rate limit is hit, or it is over its memory budget, it sends GOAWAY `ENHANCE_YOUR_CALM`, and the client backs off.
   - A node does not refuse a client only because its own view of the client's placement leaves it out; see "Placement" below.
7. A second HELLO, a HELLO sent by a node, or a PLACEMENT sent by a client is a connection error (`PROTOCOL_ERROR`). A node that did not set `ADMISSION` ignores HELLO, and the client runs that connection without placement.

**HELLO payload** (type 0x8, stream 0, client to node)

| Field | Size | Notes |
| --- | --- | --- |
| `version` | 1 byte | 1. An unknown version is refused with `ADMISSION_FAILED` |
| `max_connections` | 2 bytes | The most connections this client instance will hold to the cluster; at least 1 |
| `session_id` | 16 bytes | Random, new each time the client process starts. It keeps a restarted instance's connections separate from stale ones, which keepalive then removes |
| `client_id_len`, `client_id` | 1 byte, then 1 to 255 bytes | Stable instance identity, UTF-8, for example `orders-svc/7` |
| `token_len`, `join_token` | 2 bytes, then 0 to 512 bytes | Empty on a client's first connection |

**PLACEMENT payload** (type 0x9, stream 0, node to client)

| Field | Size | Notes |
| --- | --- | --- |
| `view_id` | 8 bytes | Digest of the membership view the placement was computed from: the first 8 bytes of SHA-256 over the placement algorithm version and the sorted candidate list (node ID, zone, capacity). Equal views give equal IDs. It is not a time and has no order |
| `token_ttl` | 4 bytes | Seconds until `join_token` expires |
| `token_len`, `join_token` | 2 bytes, then 1 to 512 bytes | Fresh token for this client session |
| `count` | 1 byte | Number of entries, 0 to 32 |
| entries | rest | Each entry: `node_id`, `zone`, `address` (`host:port`), and `tls_name`, each as a 1-byte length followed by bytes; then `connections` (1 byte, 1 to 8) |

The `RELEASE` flag (0x1) marks the connection that carries the frame as temporary (see below). In both frames, fields must fill the payload exactly; anything else is a connection error (`FRAME_SIZE_ERROR`). A PLACEMENT must fit in one frame. If it would not, the sender drops the lowest-ranked entries.

**Placement**

A client instance's placement is the set P of `pool_size` nodes (default 3) it should be connected to. Every node computes P the same way, so whichever node a client lands on gives the same answer:

1. Candidates are the nodes that gossip reports as alive, not draining, and accepting clients.
2. Each candidate gets a weighted rendezvous-hash score for the client ID, weighted by the node's configured capacity.
3. P takes the best-scoring node from each zone in turn until every zone is used, then continues in score order, until it has `pool_size` nodes or runs out of candidates. Connections therefore spread across zones first.
4. `pool_size` is capped by the client's `max_connections`.
5. Every node advertises in gossip the placement algorithm versions it supports, and all nodes compute with the lowest version that any live node advertises. A rolling upgrade therefore never mixes algorithms. A release that changes the algorithm must still support the previous version.

Membership views differ for a few seconds after every change, until gossip converges. Two rules keep that harmless:

- **Clients do not move on one node's word** (see "Client pool behaviour").
- **Nodes admit instead of refusing.** A client may dial node B because node A's newer view put B in its placement, while B's own view does not. B admits it anyway, as a landing connection with `RELEASE`, exactly as if the load balancer had sent it there. Refusing would send the client back to full authentication on every membership change. A node refuses with `ADMISSION_FAILED` only when the session would exceed its `max_connections` across the cluster, as the directory shows it, or the per-node limit in section 10.

A PLACEMENT frame lists the nodes in P with their direct addresses and TLS names. **It never lists the node that sends it**, because the client is already connected there.

- If the sending node is in P, the list has `pool_size − 1` entries.
- If the client landed on a node outside P (the load balancer picks at random), the list has all of P, and the frame carries `RELEASE`. The node gracefully closes that connection (two-phase GOAWAY) once the directory shows the client admitted on at least `min(2, |P|)` nodes of P. It never releases on a timer alone, so a client that can reach only the bootstrap address keeps working, with less redundancy.
- If there are fewer candidates than `pool_size`, the list is shorter, possibly empty.
- `connections` is how many connections a node wants from this client (default 1). A node raises it when one connection to this client is its bottleneck: its write buffer stays full, or streams wait on connection credit while the client keeps returning credit. It never raises it when streams are blocked on stream credit, since that means the client's origin is the slow part.

Nodes send a fresh PLACEMENT on stream 0 whenever P changes (a node joins, leaves, or starts draining) and before the join token expires.

**Client pool behaviour**

- The client is configured with a bootstrap address, usually the load balancer, and keeps it for good.
- After its first PLACEMENT, it dials every listed node in parallel, each after a small random delay, and presents the join token. Each of those connections also goes through admission and returns the same P, minus that node.
- The pool is usable as soon as one connection is admitted.
- PLACEMENT carries no clock time, because node clocks differ. The client applies its first PLACEMENT at once. After that, it adopts a new `view_id` when two of its connections have reported it, or when one connection has reported it unchanged for `placement_dwell` (default 30 s). One node with a stale or early view therefore cannot move the client on its own.
- It changes its set of nodes at most once per `placement_dwell`, except to replace a connection that failed, or when no connection reports the adopted view any more: a dead view is replaced at once by the one the connections agree on.
- Changes are make-before-break: the client dials new nodes first, and each node that its own view no longer places releases its connection by the landing rule above, once the client is admitted on `min(2, |P|)` nodes of P. The client closes a connection itself only to stay within `max_connections`, and never its last one. A node whose view still places it, because that view is stale or across a partition, keeps serving the client until views agree.
- A node that admits the client and releases it at once is not dialed again until a backoff passes, so a client with a stale view does not loop.
- The pool learns which node each connection reaches: a direct address names its node, and a connection through the bootstrap address reaches the one placed node its PLACEMENT leaves out. It closes extra connections to one node beyond the `connections` asked for.
- A failed node is redialed with exponential backoff and full jitter (1 s to 60 s) until a newer PLACEMENT drops it.
- If every connection is lost, the client dials its cached direct addresses and the bootstrap address in parallel, and the first admitted connection wins.
- The total never exceeds the client's `max_connections` (default 8).

**Join tokens**

A join token lets a node admit a client's further connections with a cheap check instead of repeating full authentication. That matters most when a node fails and all of its clients reconnect at once.

- The token is an expiry time and the time the session was first admitted anywhere, plus an HMAC-SHA256 over both and the client ID and session ID, under a key shared by all nodes. Any node can verify it without shared state.
- Lifetime is 10 minutes by default, and each PLACEMENT carries a fresh token. Nodes accept a token up to `token_skew` (default 30 s) past its expiry, to allow for clock differences between nodes.
- Nodes accept tokens under the current and the previous key, so the key can be rotated without disruption.
- A token is bound to one client session. If the client connected with a certificate, the HMAC also covers a SHA-256 hash of that certificate, and the token is accepted only over a connection that presents the same certificate. A stolen token is then useless without the client's private key. TLS is still required on every connection.
- A valid token does not override the revocation list.

**Revocation**

Join tokens are stateless and admitted connections live for hours, so revoking a client's credentials in the identity system alone is not enough. The cluster keeps its own revocation list:

- `node.revoke(...)` publishes an entry through gossip, naming a client ID or a single session, with a reason. It takes effect cluster-wide within the gossip convergence time, typically seconds.
- Every node checks the list at admission and whenever it validates a join token, and closes matching connections with GOAWAY `ADMISSION_FAILED`.
- Session entries expire after `join_token_ttl` plus `token_skew`, when the session's tokens are dead anyway. Client ID entries stay until lifted. The lasting record belongs wherever the `Admit` hook checks credentials, so a revoked client also fails full authentication.
- Optionally, `revalidate_interval` (off by default) re-runs the `Admit` hook for every open connection, for credentials that expire on their own.

**Duplicate client IDs**

A client ID names one client instance. A misconfigured deployment, or an old process that is still alive, can produce two live sessions with the same client ID. Without a rule, they would silently split traffic and look like one instance.

- When the directory shows two live sessions for one client ID, the session first admitted most recently wins. Ties are broken by the larger session ID. The first-admission time is stamped once, by the node that admits the session first, and travels in its join tokens, so every node that admits the session publishes the same value. Any two nodes that see both sessions therefore pick the same winner, even before gossip converges.
- Nodes holding the other session's connections close them with two-phase GOAWAY `SESSION_DISPLACED`, so in-flight streams finish. The displaced session goes on the revocation list, so it cannot come back and displace the winner in turn.
- A client pool that is displaced does not reconnect. It reports `PoolError::Displaced` to the application. If it was a stale process, nothing is lost; if two live processes share an ID, the operator sees it.
- `duplicate_client_ids: Allow` turns this off, for deployments that share a client ID on purpose.

**Directory and forwarding**

- Each node publishes through gossip the client sessions it holds, counting only connections that can still take requests, the routes they serve, the route's `request_timeout`, and a load summary. A session with no usable connection left is withdrawn. Membership is `chitchat` (D33) behind a trait, so Kubernetes endpoints or etcd can replace gossip.
- Placement is deterministic, so a node can work out which nodes should hold a client even before gossip catches up.
- **Choosing a holder.** A request for route R goes to one of the client sessions serving R, chosen by "power of two choices": pick two holders at random and use the one with fewer streams in flight. Local connections are counted exactly. For a holder on another node, the node uses the in-flight count from that node's gossip load summary, plus what it has forwarded there since. A local holder wins ties, and keeps winning unless it has more than `local_slack` (default 25%) more streams in flight than the other choice. Most requests therefore still avoid a hop, but a client instance that holds more connections than its peers does not get more traffic for it.
- If a local connection cannot take the request (its peer's stream limit is reached and the request fails with `Overloaded`), the node forwards the request instead. That counts as one attempt.
- Forwarded requests carry an internal `weft-hop` header naming the first node, and `weft-route` naming the route it chose the holder for. A node never forwards a request that already has `weft-hop`. If it no longer holds R, it refuses the stream with `REFUSED_STREAM`, which is retryable, and the first node tries the next holder, skipping that node's other holders of R. Holders on a draining node are chosen only when no other holder serves R. After `forward_attempts` (default 2) the first node answers 502, or 503 if every attempt was `Overloaded`.
- **Replay.** Before forwarding, the first node wraps the body in a `ReplayBody` that keeps up to `replay_buffer` (default 64 KiB). A refused forward is retried only if its body can be replayed; otherwise the first node answers 502. No request is ever sent twice to a peer that may have acted on it.
- **Deadlines.** The first node gives each request a deadline: `request_timeout` (default 60 s, which a route can override through the `Admit` hook's `Admission`, published in the directory so a first node without a local holder knows it), or a shorter one the edge supplies. A failure seen once the deadline has passed counts as the deadline.
  - The deadline covers the time until the response head arrives. After that, the body streams under the normal flow-control and stall rules, so long downloads and server-sent events are not cut.
  - Forwarded requests carry the remaining time in an internal `weft-deadline` header, in milliseconds. It is a duration, not a clock time, so node clocks do not matter. Each hop subtracts the time it spent.
  - No hop queues, forwards, or retries a request whose deadline has passed. When the deadline passes while waiting for a response head, the node resets the stream toward the client with `CANCEL` and answers 504.
  - For tunnels, the deadline covers only the wait for the tunnel to be accepted.
- The edge strips `weft-hop`, `weft-deadline`, and `weft-route` from every browser request, and nodes accept them only on peer links. The holder removes them before it sends the request to the client.
- Tunnels are forwarded the same way: the first node opens a tunnel to the holder, which opens one to the client, and bytes are relayed.
- Requests are never forwarded through a message queue. Bodies must stream, tunnels need a live byte stream, backpressure must reach the sender, and a queue's redelivery could run a non-idempotent request twice. A message bus is fine for control-plane events, if you already run one.

**Peer links**

- Every pair of nodes keeps at least one Weft connection, first dialed by the node with the lower node ID. Weft is symmetric, so one connection carries forwarded requests both ways.
- A full mesh of N nodes needs N(N−1)/2 links: 45 for 10 nodes, about 5,000 for 100.
- Peer links skip admission and placement, and nodes are never listed in a client's placement through them.
- **Own settings profile.** One peer link carries forwarded traffic for many clients, including long-lived WebSockets and server-sent events, so peer links use larger limits than client connections: `max_concurrent_streams` 10,000, a 1 MiB stream window, a 64 MiB connection window, and body compression off.
- **More than one link per pair.** Either node may open further links to a peer, up to `max_peer_links` (default 4) per pair. It does so when a link is its bottleneck, by the same signals a node uses to raise `connections` for a client, or when the link's open streams stay above 80% of its stream limit. The listening node identifies the peer from its mTLS certificate and refuses links beyond the cap. Forwarded requests go to the link with the fewest open streams.
- **Make-before-break.** When a link starts draining, because its stream IDs are running out or the peer sent GOAWAY, a replacement is dialed at once, without backoff. Backoff applies only after a dial fails.

**What happens when**

| Event | Behaviour |
| --- | --- |
| A node with client connections crashes | Its clients keep their other connections. Gossip marks the node dead within seconds, other nodes send updated PLACEMENT frames, and clients dial the replacement node. In-flight requests through the dead node fail; only retryable ones are retried. |
| A node is deployed (drained) | The node marks itself draining in gossip, so it drops out of every placement. Clients connect to the replacement first, then the draining node sends two-phase GOAWAY. Tunnels through it are cut at the drain timeout. |
| A node joins | It enters the candidate set. About 1/N of clients get a new placement and move one connection to it. |
| The directory is stale | A forward to a node that no longer holds the route is refused with `REFUSED_STREAM` and retried at the next holder. |
| A peer link is down | Nodes forward through other holders and redial the link with backoff. |
| Network partition between zones | Each side forwards only to nodes it can reach. Clients with connections on both sides keep serving both. |
| A client can reach only the bootstrap address | Direct dials fail, so its landing connection is never released. It keeps working with less redundancy, and a metric reports it. |
| The whole cluster restarts | Clients fall back to the bootstrap address with jittered backoff, and nodes rate-limit admissions. |
| Nodes' membership views differ while gossip converges | Clients may receive different placements. They move only once two connections agree or after `placement_dwell`, and a node left out of its own view of a client's placement admits the client as a landing connection instead of refusing it. |
| Node clocks drift apart | Nothing depends on comparing clocks between nodes, except join-token expiry, which allows `token_skew`. |
| A node runs short of memory | Credit and body polling slow down on its connections; it stops admitting new clients until usage falls. |
| A client is revoked | Within seconds, every node closes its connections and refuses its join tokens. |
| Two processes use the same client ID | The session admitted most recently wins; the other is closed with `SESSION_DISPLACED` and reports an error to its application. |
| A request's deadline passes | No hop queues, forwards, or retries it any more; the first node answers 504. |

**Defaults**

| Setting | Default | Field |
| --- | --- | --- |
| Nodes per client instance | 3 | `pool_size` (node) |
| Client's connection cap | 8 | `max_connections` (client) |
| Join token lifetime | 10 minutes | `join_token_ttl` |
| Minimum time between placement changes | 30 s | `placement_dwell` |
| Redial backoff | 1 s to 60 s, full jitter | `redial_backoff` |
| Forward attempts | 2 | `forward_attempts` |
| Body kept for replaying a refused forward | 64 KiB | `replay_buffer` |
| Time until the response head | 60 s | `request_timeout` |
| Local connection preference | 25% | `local_slack` |
| Peer links per node pair | 1 to 4 | `max_peer_links` |
| Admissions per node | 200 per second, bursts up to 1,000 | `admission_rate` |
| Admission required on the client listener | Off | `require_admission` |
| Join token clock allowance | 30 s | `token_skew` |
| Re-checking open connections with `Admit` | Off | `revalidate_interval` |
| Two live sessions with one client ID | Displace the older | `duplicate_client_ids` |
| Memory budget per node | Half the container's memory limit, or 4 GiB | `memory_budget` |

**API sketch (`weftmux-cluster`)**

```rust
// ---- node (server side) ----------------------------------------------
let mut gossip = GossipConfig::new("edge-3", "10.0.1.13:7946".parse()?);
gossip.seeds = vec!["10.0.1.11:7946".into(), "10.0.2.12:7946".into()];
let node = weftmux_cluster::Node::builder("edge-3")
    .zone("eu-west-1b")
    .client_address("edge-3.example.net:7443", "edge-3.example.net") // sent in PLACEMENT
    .peer_address("10.0.1.13:7444")                  // internal port, cluster mTLS
    .membership(ChitchatMembership::start(gossip).await?)
    .peer_dialer(|node_id, address| dial_mtls(node_id, address))
    .cluster_key(key)                                // signs join tokens
    .admit(MyAdmit)                                  // checks identity, returns routes
    .start()?;

loop {                                               // public client listener
    let (tcp, _) = client_listener.accept().await?;
    let node = node.clone();
    let tls = client_tls.clone();
    tokio::spawn(async move {
        let io = tls.accept(tcp).await?;
        let identity = TransportIdentity::verified(cert_name(&io), Some(cert_der(&io)));
        node.serve_client(io, identity).await        // handshake, admission, registration
    });
}
// The peer listener is the same, with node.serve_peer(io, identity), where
// identity names the dialing node as the cluster CA verified it.

// In the browser-facing service: use a local connection, or forward to a node that has one.
let response = node.send_request(&route_key, req).await?;

pub trait Admit: Send + Sync + 'static {
    fn admit(&self, hello: &Hello, transport: &TransportIdentity)
        -> impl Future<Output = Result<Admission, Reject>> + Send;
}
pub struct Admission {
    pub routes: Vec<RouteKey>,
    pub request_timeout: Option<Duration>,           // overrides the node default for these routes
}

// Cluster-wide, within seconds: closes this client's connections and refuses its tokens.
node.revoke(Revocation::client("orders-svc/7"), "credentials rotated").await?;

// ---- client side -------------------------------------------------------
let pool = weftmux_cluster::ClientPool::builder()
    .client_id("orders-svc/7")
    .bootstrap("edge.example.net:7443")
    .dial(|addr, tls_name| async move { /* TCP + TLS with your credentials */ })
    .max_connections(8)
    .connect().await?;                               // resolves when one connection is admitted

let mut incoming = pool.incoming();                  // every connection's Incoming, merged
while let Some(inbound) = incoming.next().await { /* same handling as section 9 */ }

// Resolves only on a fatal error, such as PoolError::Displaced when another
// process took over this client ID. The pool does not reconnect after that.
let err = pool.closed().await;
```

## 12. Testing and quality

The plan has one test technique for each layer, so a failure points at the layer that caused it. Every normative statement in `spec/WEFT-1.md` gets a rule ID (for example `W-FRAME-01`) so tests can cite the rule they check.

| Layer | Technique | What it proves |
| --- | --- | --- |
| Frame codec | Unit tests on the hex vectors; property tests that round-trip any frame; a decoder fed partial input returns "incomplete" and never panics; wrong-length frames of each type are rejected | Wire format is exact and total |
| Head codec | HPACK vectors from RFC 7541 appendix C; property tests: random legal `http::Request` and `Response` values, encode then decode, compare with the original after the fidelity policy is applied; random illegal heads are rejected on both sides; encoded size never exceeds counted size | Mapping is lossless where promised, validation is strict, heads always fit one frame |
| Body codec | Round-trip with random chunk sizes and random DATA slicing; truncated frames, trailing bytes, dictionary IDs, oversize windows, ratio bombs; trailers after a compressed body | Compression is transparent, bounded, and truncation is always caught |
| Stream state machine | Model-based test: random legal and illegal frame sequences against a reference model, including frames crossing on the wire (reset against completion, late WINDOW\_UPDATE, DATA after our reset) | States and error codes match section 5; races cause no spurious errors |
| Flow control | Property tests: no window goes negative or above 2,147,483,647; credit is conserved exactly, including discarded and refunded DATA; the sender never exceeds a window under random WINDOW\_UPDATE timing; credit reclaim restores progress when one reader stops | No overrun, no leak, no deadlock |
| Driver | tokio `duplex` loopback with many concurrent streams, large bodies, cancellation at every step, early responses with unread uploads, two-phase GOAWAY with streams opened during the notice, a full pending-open queue and `open_timeout`, `ReplayBody` refused below and above its limit, and many connections sharing one exhausted `MemoryBudget` without deadlock; a `ChaosIo` wrapper that splits reads and writes down to one byte, injects short writes and delays, stalls writes, and closes abruptly; stream IDs started near 2^31 (a test-only config) to exercise retirement; seeded and run under `tokio::time::pause` | Behaviour is correct under hostile I/O and repeatable |
| Interop | hyper on both ends: browser-like client, hyper server, Weft, Weft, hyper upstream. Compare responses including trailers, 1xx, HEAD, 204, early 413, a WebSocket upgrade through a tunnel, and CONNECT | The edge sees the same HTTP the origin sent |
| Fuzzing | `cargo-fuzz` targets for the frame decoder, HPACK decoder, head validator, body decoder, and a whole `Connection` fed arbitrary bytes. Assert no panic and bounded memory and time. Corpus is checked in | Untrusted input cannot crash or exhaust the process |
| Security | Rapid reset, ping flood, junk-frame flood, zero-window stall, HPACK bomb, decompression bomb, and decoder-context exhaustion tests assert that each limit fires with the right code while memory stays under the section 10 budget; a burst of legitimate browser cancellations does not trip the reset limits | Section 10 holds, without false positives |
| Cluster | Multi-node harness in one process, with in-memory transports and simulated gossip: HELLO and PLACEMENT vectors; placement determinism and zone spread; release of landing connections; make-before-break when a node drains; forwarding with a stale directory; node kills, partitions, and reconnect storms; skewed node clocks; nodes with diverging membership views; a rolling upgrade that changes the placement algorithm; duplicate client IDs; revocation; refused forwards with bodies below and above the replay limit; deadlines expiring at each hop; saturated and retiring peer links; load spread across instances of one route | Clients stay connected through any single node failure, no request runs twice, and no client re-authenticates because views briefly differ |
| Performance | `criterion` benchmarks for frames per second, codec throughput, HPACK ratio on a corpus of real header sets, body throughput with and without zstd, encoder and decoder memory per context, fairness across N streams, and p99 latency under load | No regressions, and numbers to tune against |

**CI gates**

- `cargo fmt --check` and `cargo clippy -- -D warnings`.
- `cargo test --all-features`, plus a build on the minimum supported Rust version.
- `cargo deny` for licenses and advisories.
- Fuzz smoke test of 60 seconds per target on every pull request, and a longer nightly run.
- `cargo semver-checks` before each release.

**Release bar for 0.1.** All spec vectors pass; the interop suite is green; the fuzz targets have run for at least 24 CPU-hours in total with no findings open; the security tests pass; measured memory stays within the section 10 budget; and benchmarks are recorded as the baseline.

## 13. Milestones

The order below is the build order. M2 and M3 are independent and can run in parallel. M10 depends on M5 and M8 and does not block the core 0.1.0 release. Everything else depends on the milestone before it. No dates are given, since they depend on who builds it and how much time they have.

| # | Milestone | Scope | Done when |
| --- | --- | --- | --- |
| M0 | Foundations | Workspace, CI, lint config, normative rules extracted into `spec/WEFT-1.md` with rule IDs, `spec/vectors/` created | CI is green on empty crates |
| M1 | Frame codec (`weftmux-proto`) | Frame header, all frame types, per-type length checks, SETTINGS, error codes, incremental decoder | Every hex vector in section 4 passes; round-trip property tests pass; frame fuzz target runs 10 minutes clean |
| M2 | Head codec and HTTP mapping | HPACK with sensitive-field rules, pseudo-headers, validation, hop-by-hop rules, head-size accounting | RFC 7541 vectors pass; head round-trip and rejection properties pass; oversize heads and trailers behave as section 7 says |
| M3 | Body codec | One zstd frame per half, arbitrary slicing, lazy chunked decoding, window, ratio, and truncation checks, compression policy | Round-trip with random chunk sizes and slicing passes; bomb and truncation tests hit their limits; per-context memory measured |
| M4 | Pure state machine and flow control | Half grammars, stream states, closed-stream rules, early-response logic, wire-byte windows with refunds, credit reclaim, scheduler logic, abuse counters, all in `weftmux-proto` | Model-based tests (including crossing frames) and flow-control conservation tests pass |
| M5 | Driver (`weftmux-core`) | Handshake with SETTINGS wait, reader and writer, body pumps, `Handle`, `Incoming`, `Responder`, `RecvBody`, keepalive, write-stall timeout, two-phase GOAWAY, retirement, cancellation, bounded pending-open queue, `SendError` and `ReplayBody`, `MemoryBudget` | 1,000 concurrent streams on loopback; `ChaosIo` tests pass; the stream table and buffers are empty after every test |
| M6 | Full HTTP surface | Trailers, informational responses, early responses, `Content-Length` checks on both sides, error mapping | Interop cases pass for trailers, 100 and 103, HEAD, 204, and early 413 |
| M7 | Tunnels | `open_tunnel`, `accept_tunnel`, Upgrade and CONNECT, half-close | WebSocket echo works through a tunnel; half-close tests pass |
| M8 | Adapters and examples (`weftmux-hyper`) | `tower::Service` glue, tunnel proxy helpers, `reverse_server` and `tunnel_client` examples | Examples run end to end with `curl` and a browser |
| M9 | Hardening and 0.1.0 | Long fuzz runs, security tests, memory-budget check, benchmark baseline, docs | The release bar in section 12 is met |
| M10 | Cluster (`weftmux-cluster`) | Admission frames, placement with view digests and versioned algorithms, client pool, join tokens, revocation, duplicate-ID handling, gossip directory, peer links with their own profile, forwarding with replay, deadlines, and two-choice routing, `cluster_node` and `cluster_client` examples | A 5-node test cluster survives killing or draining any node with no client losing connectivity; forwarding retries pass; a reconnect storm stays within admission limits; clients do not re-authenticate during membership changes |

**Suggested first steps.** Create the workspace and CI (M0). Then write the frame codec against the hex vectors in section 4 (M1), because every later layer depends on it and its tests are the cheapest to get right.

## 14. Decision log and open questions

Each decision below is a proposal. Change any of them before implementation starts; later changes cost more.

| # | Decision | Reason | Alternative and when to revisit |
| --- | --- | --- | --- |
| D1 | HPACK for heads | Built for headers, supports never-indexed fields, widely implemented | Stateless zstd with a trained dictionary decodes each head independently and simplifies concurrency, but is weaker against size side channels inside one head. Revisit if the in-order decode rule limits throughput. |
| D2 | zstd only for bodies in v1 | Good ratio and speed, and it supports flushing | Codec IDs leave room for deflate and brotli. Add them if a peer needs them. |
| D3 | Symmetric roles, odd and even stream IDs | One library serves both sides, and either side can send requests | If only server-to-client requests are ever needed, the client half of `Handle` can be dropped from the public API. |
| D4 | tokio only in `weftmux-core`; `weftmux-proto` is runtime-free | Keeps v1 small while leaving room for other runtimes | Add a runtime abstraction only if users ask. |
| D5 | No authentication inside the library | Deployments differ: mTLS, tokens, private network | Add an optional in-band AUTH frame if users need it. |
| D6 | SETTINGS fixed for the life of a connection, and no streams until the peer's SETTINGS arrive | No acknowledgement handshake, no table-resize or window races; costs at most one one-way delay per connection | Revisit if long-lived connections need retuning; that would need a SETTINGS ACK. |
| D7 | Heads always fit in one frame; no CONTINUATION | Removes a frame type and a class of interleaving bugs; the size accounting and the no-longer-Huffman rule guarantee the fit | None planned. |
| D8 | No stream priorities in v1 | Round-robin is enough for a first release | The scheduler is behind a trait so weights can be added without a wire change. |
| D9 | Header names are lowercased | Follows the `http` crate | Add a case-preserving extension if an origin needs exact casing. |
| D10 | Cookie splitting is opt-in | Keeps byte-for-byte fidelity by default; with the short-cookie rule, splitting does pay off when enabled | Turn it on if cookie-heavy traffic dominates. |
| D11 | A tunnel initiator waits for the accepting response before sending bytes | Simple, and matches WebSocket behaviour | Allow early data for CONNECT if latency matters. |
| D12 | Flow control counts DATA bytes on the wire | The receiver can account for and refund discarded frames without decompressing them, so the connection window cannot leak; compressed output never needs to fit an exact budget | Count decoded bytes with a length prefix on compressed DATA. Rejected: more wire format and more checks, for no gain once decoding is lazy. |
| D13 | Each compressed half is one zstd frame, sliced freely across DATA frames; decompression is lazy on the reader's task, compression runs in per-stream pumps | Frames never overflow `MAX_FRAME_SIZE`, truncation is always detectable, memory is bounded by credit, and codec CPU spreads across cores instead of serializing on the driver | Independent zstd frames per DATA frame. Rejected: worse ratio, and still needs a size margin. |
| D14 | Two-phase GOAWAY for graceful shutdown | Streams the peer opened just before shutdown are processed instead of refused | Single GOAWAY. Simpler, but needlessly fails in-flight requests on every deploy. |
| D15 | Early responses end with RST\_STREAM `NO_ERROR`, after the response | Handlers that reject an upload without reading it still deliver their response, as in HTTP/2 | None planned. |
| D16 | 31-bit stream IDs, with early retirement announced through `draining()` | Keeps the 9-byte frame header; make-before-break hides the reconnect | A 63-bit ID in a later version's frame header, if connections must outlive about 2^30 streams. |
| D17 | Credit reclaim resets the worst unread stream when connection credit runs low | One stuck consumer cannot freeze every other stream on the connection | Rely only on large connection windows. Rejected: the failure is silent and connection-wide. |
| D18 | Tunnels have their own API (`open_tunnel`, `accept_tunnel`) | Tunnel setup is explicit and type-checked, and works when the request has already been forwarded upstream | Hyper-style `OnUpgrade` in extensions. Rejected: the extension is lost when the request is moved. |
| D19 | Cluster admission (HELLO, PLACEMENT) runs inside Weft, right after SETTINGS; peer links skip it | One framing layer and one parser to fuzz; TLS has already authenticated the transport | A separate handshake before Weft. Rejected: a second protocol to specify, parse, and version. |
| D20 | Deterministic placement by weighted rendezvous hashing, spread across zones | Every node gives a client the same list; a membership change moves only about 1/N of clients; nodes can find a client's holders before gossip catches up | Pick the least-loaded nodes. Rejected: each node would give a different list, so pools would grow or churn. |
| D21 | PLACEMENT never lists the sending node; a landing node outside the placement releases its connection only once the client is connected elsewhere | No duplicate connection; load doesn't depend on which node the load balancer picked; a client that can reach only the bootstrap address is never stranded | Keep the landing connection for good. Simpler, but load follows the load balancer's random choice. |
| D22 | Requests between nodes are forwarded over Weft peer links, not a shared queue | Streaming bodies, tunnels, end-to-end backpressure, and at-most-once execution | A message bus for the request path. Rejected; it remains an option for control-plane events. |
| D23 | Gossip for membership and the directory, behind a trait | No extra infrastructure; stale entries are harmless because a refused forward is retried | etcd or Redis with leases, if the number of routes outgrows gossip. |
| D24 | Stateless HMAC join tokens | Any node can admit a client's further connections cheaply, even during a reconnect storm | Full authentication on every connection. |
| D25 | Retryable errors hand back the request head; bodies are replayed from a caller-held `ReplayBody` up to a limit | Retries become possible without buffering every body, and large uploads are never buffered without bound | Buffer whole bodies. Rejected: memory. Retry only requests whose body was never polled. Rejected: almost every POST would then fail on a refused forward. |
| D26 | Deadlines travel between nodes as remaining milliseconds and cover the time until the response head | Independent of node clocks; retries stop once the browser has given up; long downloads and event streams are not cut | Absolute deadline timestamps. Rejected: clock skew. |
| D27 | Placement views are identified by a digest, and a client moves only when two connections agree or after `placement_dwell` | No dependence on node clocks; one stale node cannot move clients | Newest `generated_at` wins (v0.3). Rejected: with clock skew, a stale view could win. |
| D28 | A node left out of its own view of a client's placement admits the client as a landing connection instead of refusing | No re-authentication storm while gossip converges after a membership change | Refuse with `ADMISSION_FAILED` (v0.3). |
| D29 | Holders are chosen by power of two choices on in-flight streams, with a bias toward local connections | Even load across instances of a route while most requests still avoid a hop | Always local first (v0.3). Rejected: load followed how many connections an instance happened to hold. |
| D30 | A process-wide memory budget from which connection credit is granted | Overload becomes backpressure, not failure, and a node's memory is bounded no matter how many clients connect | Per-connection limits only. Rejected: 1,000 connections × 58 MiB. |
| D31 | Peer links have their own settings profile, up to 4 links per node pair, replaced make-before-break | One link no longer caps forwarding at 1,000 streams between two nodes | A separate transport for forwarding. Rejected: a second protocol. |
| D32 | Revocation list in gossip; the newer of two sessions with one client ID displaces the older | Revocation takes effect in seconds without a shared store; duplicate IDs surface as an error instead of silent traffic splitting | Short token lifetimes alone. Rejected: admitted connections outlive tokens. |
| D33 | Membership with `chitchat`, behind the `Membership` trait, with an in-process simulated network for tests | `chitchat` replicates each node's key-value state by anti-entropy and detects failures, which is the directory's whole need; it is MIT-licensed, ships an in-memory transport, and already uses our zstd. `foca` is MPL-2.0, outside the license policy, and only tracks membership, so the directory would need its own dissemination | `foca` with its own broadcasts, or etcd, if gossip's convergence time or state size becomes the limit (D23) |
| D34 | Nodes release client connections; a client closes one only to stay within `max_connections` | Only a node's own view decides whether it is in a client's placement, so a client never hangs up on the far side of a partition or on a node its stale view left out; the landing rule already makes releases make-before-break | The client closes connections its adopted view leaves out (v0.4). Rejected after the partition and drain tests: one side's view cut clients off from the other side |

**Open questions for you**

1. Will the client ever need to send requests to the server in v1, or is server-to-client enough? This decides whether D3 stays.
2. Does any origin need exact header casing or header order? If so, a raw-head extension is needed (D9).
3. How many concurrent streams (including long-lived WebSockets and server-sent events) and how much throughput do you expect on one connection? That decides `max_concurrent_streams`, the window defaults, and the memory budget in section 10.
4. What request rate do you expect per connection? At 10,000 requests per second, stream IDs last about 30 hours (D16).
5. Will Weft run directly over TLS, or behind an existing TLS terminator? This affects keepalive defaults and where authentication lives.
6. Which license? MIT OR Apache-2.0 until decided. Crate names are settled (1 December 2026): `weft-core` and `weft` belonged to unrelated crates, so the family is `weftmux-proto`, `weftmux-core`, `weftmux-hyper`, and `weftmux-cluster`, all free on crates.io then, as was `weftmux` itself. The protocol keeps the name `WEFT/1`.
7. How many nodes, zones, and routes (tenants) do you expect? This decides between gossip and a store for the directory (D23), and whether a full mesh of peer links is acceptable.
8. Can clients reach each node's direct address, or only the load balancer? If only the load balancer, each node needs its own hostname on it, for example routed by SNI.
9. Is a `pool_size` of 3, one node per zone in a three-zone region, the right default?
10. What time to the response head should routes allow by default (`request_timeout`, 60 s here), and do any routes need much longer, such as slow report generation?
11. Do any deployments share one client ID across processes on purpose? If so, `duplicate_client_ids: Allow` must be their default.
12. Is 64 KiB enough body to replay a refused forward, or do common requests (for example file uploads) need retries too?

**Future work (not in v1)**

- Stream priorities and weighted scheduling.
- An in-band AUTH frame.
- Window auto-tuning from PING round-trip times.
- Session resumption after a reconnect.
- Additional body codecs (brotli, deflate).
- A QUIC transport, which would remove TCP head-of-line blocking.

## 15. Changes

**v0.4.7: found while writing the agent guides**

| Area | Before | Now | Why |
| --- | --- | --- | --- |
| Section 9 sketch | The client-side example called `weftmux_hyper::proxy_tunnel`, and `weftmux-core` listed `tunnel` and `tracing` features | The example uses `UpstreamProxy::handle`, and `zstd` is listed as the only feature | Neither the function nor the two features exist; the sketch had not followed the implementation |

**v0.4.6: found by CI**

| Area | Before | Now | Why |
| --- | --- | --- | --- |
| Duplicate client IDs | Each node published the time it admitted a session, and the winner was the session with the latest earliest time | The first-admission time is stamped once and carried in the join token, so every node publishes the same value (section 11, W-CLU-05, W-CLU-08) | Two sessions admitted in the same millisecond, seen through different partial views, made nodes pick different winners, and both sessions were displaced |

**v0.4.5: crate names**

| Area | Before | Now | Why |
| --- | --- | --- | --- |
| Crate names | `weft-proto`, `weft-core`, `weft-hyper`, `weft-cluster` | `weftmux-proto`, `weftmux-core`, `weftmux-hyper`, `weftmux-cluster`; the protocol stays `WEFT/1`, and so do its preface, header names, and token and placement domains (open question 6) | `weft-core` and `weft` are other projects' crates, and packaging the adapter resolved `weft-core` to one of them |

**v0.4.4: findings from implementing the cluster (phase 5)**

| Area | Before | Now | Why |
| --- | --- | --- | --- |
| Admission API | Unspecified | `weftmux_core::admission`: `connect` sends HELLO with the SETTINGS and resolves on PLACEMENT; `accept` reads HELLO inside the handshake and returns a pending admission that the node admits or refuses (section 11, W-ADM-03 to 06) | The node's driver must not start, and nothing may be read after HELLO, until the `Admit` hook decides |
| Forwarding headers | `weft-hop`, `weft-deadline` | Also `weft-route`, stripped and accepted like the others (section 11, W-CLU-09) | The holder must know which route the first node chose it for |
| Route timeouts | The `Admission` override was known only to the holder | Published with the session in the directory (section 11) | A first node without a local holder used the 60 s default; found by the deadline test |
| Releasing connections | The client closed connections its adopted view left out | Nodes release them; the client closes one only for `max_connections` (D34) | In the partition test the client hung up on one side; in the drain test a client fell to one connection |
| Agreement rule | The rate limit always applied | A view no connection reports any more is replaced at once (section 11, W-CLU-12) | After a node restarted, the rate limit held a dead view, and the client looped on a node that kept releasing it |
| Bootstrap connection | Its node was unknown | The pool works it out from placements and remembers it, and closes duplicate connections to one node (section 11) | A view change made the pool dial the bootstrap node directly a second time |
| Directory entries | All connections counted while a node released them | Only usable ones; a refusing node is skipped for the rest of the request; draining nodes are used last (section 11) | Requests failed while a node drained |
| Peer-link API | `peer_listener(listener, tls)` on the builder | `Node::serve_peer(io, identity)`, with the identity the TLS layer verified, and a `peer_dialer` (section 11 API sketch) | TLS stays the caller's, as on the client port |
| Membership | `chitchat` or `foca`, to evaluate | `chitchat` (D33) | `foca`'s license is outside the policy, and it does not replicate state |
| Staleness metric | Age of the newest gossip update | Time since the directory last saw a change from each node (section 10) | Gossip libraries do not expose heartbeat ages uniformly |

**v0.4.3: findings from hardening (phase 4)**

| Area | Before | Now | Why |
| --- | --- | --- | --- |
| Junk frames | RST\_STREAM and WINDOW\_UPDATE on closed streams were ignored without counting; any PING acknowledgement counted as useful | Both count as junk, and so does an acknowledgement of a PING this side never sent (section 10, W-ABUSE-03) | A flood of them tripped no limit |
| Control replies | Only PING acknowledgements were capped | RST\_STREAM replies the peer provokes, such as refusals, share the 1,000-reply cap (section 10, W-ABUSE-04) | A peer could open refused streams without reading and grow the reply queue until the write-stall timeout |
| Credit stall | Only streams without stream credit were timed | Streams waiting for connection credit are timed too (sections 8 and 10, W-FLOW-07) | A peer that granted stream credit but never connection credit held its streams forever |
| Accepted-reset share | Each stream counted when it finished | Each stream counts when it opens, and is marked if the peer resets it after acceptance (section 10, W-ABUSE-02) | Cancellations were counted before the completions that offset them, so normal navigation away from long-lived streams (event streams, long polls) looked like an attack |
| Received DATA | Payloads were slices of the read buffer | A payload handed to the application is copied out | An unread slice pinned a whole read-buffer block: 15.5 MiB of unread uploads held 30 MiB of heap |
| HPACK strings | Huffman-decoded values kept the decoder's spare capacity | Trimmed to size | Queued heads held about 1.6 times their size; now about 1.3 |
| Memory budget | Estimated: 58 MiB per connection, 1 MiB per zstd encoder | Measured: about 80 MiB, 1.62 MiB per encoder, 0.59 MiB per decoder, 5.2 KiB per stream; the budget charges 1.75 MiB per encoder (section 10) | The estimates were never measured before |
| Crate names | Assumed free | `weft-core` and `weft` are taken on crates.io (open question 6) | Checked before the first release |

**v0.4.2: findings from implementing phase 3**

| Area | Before | Now | Why |
| --- | --- | --- | --- |
| Adapter API | `impl tower::Service for Handle` in `weftmux-hyper` | `Forwarder`, a newtype implementing `tower::Service` and `hyper::service::Service` (section 9) | Rust's orphan rule forbids the original |
| Rejected tunnels | How the initiator's half ends was unspecified | The initiator sends an empty DATA with `END_STREAM`; the responder discards the half (section 6) | Tunnel requests never carry `END_STREAM`, so without a rule the stream could never close |
| Informational responses | Sent, but no way to receive them | `ext::OnInformational` callback in request extensions (section 6) | The requester had no API for 1xx |
| HTTP/1.1 trailers | Assumed to pass through | Need `TE: trailers` on the request and a `Trailer` header on the response (fidelity policy, section 6) | Found by the interop suite: hyper sends only declared trailers |

**v0.4.1: findings from implementing phase 2**

| Area | Before | Now | Why |
| --- | --- | --- | --- |
| Handshake | Unspecified whether a peer reads while writing its preface and SETTINGS | It keeps reading until its own bytes are out (section 3) | Two peers that wrote first could block each other on small transport buffers; found by the 1-byte-pipe chaos tests |
| WINDOW\_UPDATE timing | Once half a window is pending | Also when the peer holds less than a quarter (section 8) | Credit reclaim refunded exactly a quarter, below the half-window threshold, and the connection stalled |
| Memory budget, send side | Pumps waited on the budget | 64 KiB per connection outside the budget, and a quarter-of-budget cap on any one connection's receive reservation (section 10) | One connection's receive reservation could take the whole budget and stop every pump |
| Config validation | `max_head_size` above `max_frame_size - 16` rejected | Allowed (section 9) | The defaults (16,384 for both) failed their own check; senders cap heads anyway |

**v0.4: second review**

| Area | v0.3 | v0.4 | Why |
| --- | --- | --- | --- |
| Retries | Errors marked retryable, but `send_request` consumed the request and the error did not return it | `SendError::into_head` returns the head; `ReplayBody` replays up to a limit (sections 3, 9, D25) | Retries were impossible in practice, and a refusal can arrive after part of the body was sent |
| Waiting for a stream slot | Unbounded local queue, no timeout | `max_pending_opens` 1,024, `open_timeout` 10 s, `Error::Overloaded` (sections 3, 5, 10) | Requests could pile up without limit when a client was saturated |
| Deadlines | None | `request_timeout`, carried between nodes as remaining milliseconds in `weft-deadline` (section 11, D26) | Retries could outlast the browser's own timeout |
| Placement views | Newest `generated_at` (wall clock) wins | `view_id` digest; the client moves when two connections agree or after the dwell time; versioned algorithm (section 11, D27) | Clock skew between nodes could make a stale view win; a rolling upgrade could mix algorithms |
| Admission during membership changes | A node outside its own view of a client's placement refused it | It admits the client as a landing connection with `RELEASE` (section 11, D28) | Every membership change sent clients back to full authentication |
| Routing | Local connection always first | Power of two choices with a local bias; fall back to forwarding when the local connection is overloaded (section 11, D29) | Load followed how many connections each instance held |
| Peer links | One link per pair with client-connection limits, redialed with backoff | Own profile (10,000 streams, larger windows), up to 4 per pair, replaced make-before-break (section 11, D31) | About 1,000 forwarded WebSockets between two nodes blocked every other forward |
| Memory | Budget per connection only | Process-wide `MemoryBudget`; credit granted from it; smaller client-connection defaults in `weftmux-cluster` (section 10, D30) | 1,000 client connections could pin about 58 GiB |
| Revocation | None; tokens and connections outlived revoked credentials | Gossiped revocation list; tokens bound to the client certificate; optional re-validation (sections 10, 11, D32) | A revoked client kept serving for hours |
| Duplicate client IDs | Undefined | The newer session displaces the older with new error code 14, `SESSION_DISPLACED` (sections 5, 11, D32) | Two processes with one ID silently split traffic |
| Join token expiry | Exact | Allows `token_skew` of 30 s (section 11) | Node clocks differ |
| Observability | Per-connection metrics | Trace context across hops, cluster metrics (section 10) | Forwarding, placement, and overload were invisible |

**v0.3: clustering**

| Area | Addition | Section |
| --- | --- | --- |
| Clustering | Server instances form a cluster with gossip membership and Weft peer links between nodes | 11 |
| Admission | HELLO and PLACEMENT frames, `FEATURES.ADMISSION`, error code `ADMISSION_FAILED`; skipped on peer links | 3, 4, 5, 11 |
| Placement | Each client gets the direct addresses of other nodes, chosen deterministically and spread across zones; the list never includes the node sending it | 11 |
| Client pool | Follows its placement, changes connections make-before-break, and falls back to the bootstrap address | 11 |
| Forwarding | Requests for clients held elsewhere go over peer links, with a `weft-hop` header and retry on `REFUSED_STREAM` | 11 |
| Scope | Routing and reconnect stay outside `weftmux-core`, but the optional `weftmux-cluster` crate provides them | 1, 2 |

**v0.2: review fixes**

| Area | v0.1 | v0.2 | Why |
| --- | --- | --- | --- |
| Flow control | Counted DATA after decompression | Counts wire bytes; discarded DATA is refunded at once (section 8, D12) | Receivers could not account for discarded compressed frames, so the connection window leaked until every stream stalled |
| Handshake | Streams could open under assumed defaults before the peer's SETTINGS | No streams until the peer's SETTINGS arrive; first frame must be SETTINGS (section 3, D6) | A peer advertising values below the defaults (for example `HEADER_TABLE_SIZE` 0) caused HPACK or flow-control failures on early streams |
| Stream IDs | Allocated by the handle at queue time | Assigned by the writer when it writes HEADERS (sections 2 and 5) | The round-robin scheduler could write IDs out of order, which is a connection error |
| Body framing | One flushed zstd chunk per DATA frame, up to `MAX_FRAME_SIZE` of input | One zstd frame per half, sliced freely across DATA frames (section 7, D13) | zstd overhead made frames exceed `MAX_FRAME_SIZE`; the end of the frame was undefined when trailers ended the body |
| Decompression | Eager, on the driver task | Lazy, chunked, on the reader's task (section 7) | Memory bounded by credit, and codec CPU no longer serialized on one task |
| `RAW` DATA flag | Implied or an error | Removed; bit reserved (section 4) | It had no valid use |
| Closed streams | Any frame was a `STREAM_CLOSED` error | Crossing frames are ignored or discarded; no reset in reply to a reset (section 5) | Normal races produced spurious resets that counted toward abuse limits |
| Early responses | Dropping an unread request body sent `CANCEL`, aborting the response | Wait for the response, then RST\_STREAM `NO_ERROR` (section 5, D15) | Handlers that reject uploads lost their own response |
| Graceful shutdown | Single GOAWAY; only the receiver stopped opening streams | Two-phase GOAWAY; both sides stop; `last_stream_id` may only decrease (section 3, D14) | In-flight streams were refused needlessly, and the sender's own new streams were unspecified |
| Header security | Note claimed no context was shared across streams; `cookie` always never-indexed | Note corrected for the shared HPACK table; never-index list extended; only short cookies never-indexed (section 7) | The note was inaccurate, and never-indexing every cookie made cookie splitting pointless |
| Head validation | Partial | Full pseudo-header, name, and value rules; `host` forbidden; `Content-Length` checked by the sender too (section 6) | These rules are what actually prevent smuggling |
| Trailers | No size rule | Same limit as heads; oversize trailers reset the stream (section 7) | They cannot fail locally once the head is sent |
| Decoder memory | Peer could force about 1 MiB per stream × 100 streams | `MAX_COMPRESSED_STREAMS` setting, window log 17 by default, published memory budget (sections 3, 7, 10) | Memory per connection was unbounded in practice |
| Abuse limits | Flat 100 resets per 10 s; 5-minute stream idle timeout | Separate limits for unaccepted and accepted resets; junk-frame budget; idle timeout off, replaced by credit-stall and credit reclaim (section 10, D17) | Normal browser cancellations and idle WebSockets would have tripped the old limits |
| Defaults | 100 streams; 1 MiB stream and 8 MiB connection windows | 1,000 streams; 512 KiB and 16 MiB windows (section 8) | Room for long-lived streams, and resilience to stalled readers |
| Liveness | PING only | Adds a write-stall timeout and early retirement before ID exhaustion (sections 3 and 5, D16) | A dead peer with full buffers went undetected; IDs run out in about 30 hours at 10,000 requests per second |
| API | `Connection::graceful_shutdown` unreachable once spawned; tunnels via request extensions; `send_response` future held the body | `Handle::graceful_shutdown` and `draining()`; `open_tunnel` and `accept_tunnel`; body pumps own outgoing bodies (section 9, D18) | Each old form failed in the documented usage pattern |
| Examples | `unwrap()`, and a connection error used to mean "no route" | Errors mapped to 431 or 502 responses | Readers copy examples |
