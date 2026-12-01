# weftmux concepts

Read this first. It explains what the library does, which crate to use, and how a connection behaves. That is enough to read the [recipes](recipes.md) and the API references without guessing.

## What it is

weftmux implements `WEFT/1`, a protocol that carries HTTP requests and responses over **one persistent, multiplexed, compressed connection** (TCP, TLS, or any byte stream). The main use is a **reverse tunnel**: a service behind NAT or a firewall dials *out* to a public server, and the public server sends browser requests back *down* that connection.

```text
 browser ──HTTP/1.1──▶ EDGE (public)                      ORIGIN AGENT (private)  ──HTTP/1.1──▶ local service
                        hyper server + Forwarder  ◀══ WEFT/1 over TCP/TLS ══  UpstreamProxy        127.0.0.1:3000
                        Role::Server (accepted)        dialed by the agent    Role::Client (dialed)
```

- Many requests share the connection as independent **streams**, with per-stream and per-connection flow control (like HTTP/2).
- Bodies are optionally zstd-compressed per message. This is transport-level: `Content-Encoding` is never touched, and the receiver gets the exact bytes.
- WebSocket and other Upgrades, and CONNECT, become **tunnels**: raw byte streams on one stream.
- **Either side can send requests.** Which side dialed doesn't limit who sends.

Use it when you control both ends and need HTTP to reach something that can only dial out. It is not an HTTP/2 or HTTP/3 implementation, does not speak to browsers itself (hyper does that), and is not a general RPC framework.

## Crates and features

| Crate | Use it for | Through the umbrella `weftmux` crate |
| --- | --- | --- |
| `weftmux-core` | Running a connection: `handshake`, `Handle`, `Incoming`, `Responder`, `RecvBody`, `Tunnel`, `Config`, errors | top level: `weftmux::handshake`, `weftmux::Config`, ... |
| `weftmux-hyper` | Connecting to hyper: `Forwarder` (edge), `UpstreamProxy` and `serve` (origin) | `weftmux::hyper::...`, feature `hyper` |
| `weftmux-cluster` | Several edge nodes, clients connected to several of them, forwarding between nodes | `weftmux::cluster::...`, feature `cluster` (`gossip` adds chitchat membership) |
| `weftmux-proto` | Sans-IO codecs. Only for writing another driver or testing against the vectors | `weftmux::proto::...` |

Most programs need `weftmux-core` plus `weftmux-hyper`. Default feature: `zstd` (compression). Without it, compression is never offered or accepted.

Version: `0.1.0-alpha.1`, a pre-release. Cargo needs the exact version string (`"0.1.0-alpha.1"`). Rust 1.88+, edition 2024, tokio only.

## The three things `handshake` returns

```rust,ignore
let (handle, incoming, connection) = weftmux_core::handshake(io, role, config).await?;
tokio::spawn(connection);   // always
```

| Value | Type | What it is |
| --- | --- | --- |
| `handle` | `Handle` (cheap `Clone`) | Sends requests (`send_request`), opens tunnels (`open_tunnel`), shuts down, and reports state (`draining`, `closed`) |
| `incoming` | `Incoming` | Requests the **peer** opens, each as an `Inbound { request, responder }`. Drop it if this side never serves; the peer's requests are then refused with `REFUSED_STREAM` |
| `connection` | `Connection<T>`, a `Future<Output = Result<(), Error>>` | The driver. It owns the transport and does all I/O. Nothing happens until it is polled. Spawn it. Dropping it kills the connection |

`handshake` writes the preface and SETTINGS, then waits for the peer's (at most `handshake_timeout`, 10 s). Both ends must be running `handshake` at the same time.

## Roles

`Role` says only **which side accepted the transport**. It decides stream-ID parity and nothing else.

| Role | Who | Opens stream IDs |
| --- | --- | --- |
| `Role::Server` | The side that accepted the TCP/TLS connection (usually the public edge) | odd |
| `Role::Client` | The side that dialed (usually the origin agent behind NAT) | even |

The two ends must take opposite roles. In the reverse-tunnel setup, the **`Role::Client` side answers requests** and the **`Role::Server` side sends them**. That is the reverse of the usual HTTP client/server roles, and it is intended.

## Lifecycle

```text
handshake ──▶ running ──(graceful_shutdown by either side, or stream IDs near exhaustion)──▶ draining ──▶ closed
                 │                                                                                          ▲
                 └──────────────(transport error, close(code), protocol error, Connection dropped)──────────┘
```

- **Draining** (two-phase GOAWAY): no new streams in either direction; in-flight streams finish, for at most `drain_timeout` (30 s). `Handle::draining()` resolves as soon as draining starts. Dial the replacement then (**make-before-break**).
- **Closed**: every handle returns errors from now on. `Handle::closed()` resolves, and `Incoming::next()` yields `Some(Err(_))` once if it failed, then `None`.
- **`weftmux-core` never reconnects.** Your code dials again and runs a new `handshake`. `weftmux-cluster`'s `ClientPool` reconnects for you.
- **Keepalive** is built in: a PING after 30 s of silence, then a close if nothing arrives within 10 s. A write stall of 30 s also closes.

## Request flow on one stream

1. The sender calls `handle.send_request(req)`. If the peer's `MAX_CONCURRENT_STREAMS` is reached, it waits for a slot (at most `open_timeout`, 10 s, and `max_pending_opens`, 1,024, then `Error::Overloaded`).
2. The receiver gets `Inbound { request: Request<RecvBody>, responder }` from `incoming.next()`.
3. The receiver may send 1xx with `responder.send_informational(..)`, then answers once with `responder.send_response(res)`, or `accept_tunnel` / `reset`. **Dropping the responder without answering resets the stream with `CANCEL`.**
4. The sender's future resolves with `Response<RecvBody>` when the response head arrives. The body streams after.
5. Reading a `RecvBody` is what returns flow-control credit to the sender. Read it or drop it; a body left unread holds credit until it is reclaimed (reset) after 30 s under pressure.

## HTTP mapping that affects your code

- `Host` is folded into the URI authority (`:authority`) and is never sent as a header. The receiver sees it as `request.uri().authority()`. `UpstreamProxy` puts it back as `Host`.
- Hop-by-hop headers are removed: `connection`, `keep-alive`, `proxy-connection`, `transfer-encoding`, `upgrade`, `te` (unless `trailers`), and anything named in `connection`. HTTP/1.1 framing is rebuilt by the HTTP side (hyper).
- Header names arrive lowercased. Values are byte-exact. The order of repeated fields with the same name is kept.
- `Content-Length` is enforced both ways: a body that yields more or fewer bytes fails (`Error::Body` on the sender, a stream error for the receiver).
- A request URI without a scheme gets `Config::default_scheme` (`http`).
- Trailers work both ways. 1xx responses other than 101 reach the sender only through an `ext::OnInformational` callback.
- `http::Extensions` are not carried, except `ext::Protocol` on Upgrade tunnel requests.
- Heads and trailers are limited to `min(peer MAX_HEAD_SIZE, peer MAX_FRAME_SIZE - 16)`, 16,368 by default, counted as the sum of `name + value + 32` over all fields, pseudo-headers included. Larger ones fail locally with `Error::HeadTooLarge` (the edge answers 431).

## What the library does not do

- **Authenticate anyone.** Anyone who completes the handshake can serve or send. Run over TLS with client certificates, or authenticate before calling `handshake`. Never expose the port without one of those.
- **Reconnect** (core). See above.
- **Route.** Which connection serves which host or path is your registry (`Forwarder::with_router`), or the cluster's routes.
- **Add forwarding headers** such as `x-forwarded-for`. The edge does that.
- **Speak HTTP/1.1 or HTTP/2 to browsers.** hyper (or another server) does; `weftmux-hyper` connects the two.

## Glossary

| Term | Meaning |
| --- | --- |
| Edge | The public, browser-facing side. Usually `Role::Server`, and usually the side that sends requests over Weft |
| Origin, origin agent | The private side next to the real service. Usually `Role::Client`; it answers requests |
| Stream | One HTTP exchange or one tunnel on the connection |
| Inbound | A request the peer opened, with its `Responder` |
| Tunnel | A stream carrying raw bytes after a 101 (Upgrade) or 2xx (CONNECT) |
| GOAWAY | The shutdown signal. Streams above its `last_stream_id` were not processed and are safe to retry |
| Refused | A stream the peer rejected before processing (`REFUSED_STREAM`). Safe to retry |
| Retryable | An error where the peer cannot have acted on the request: `Error::is_retryable()` |
| Draining | Graceful shutdown in progress. Send new work elsewhere |
| Route (cluster) | A `RouteKey` such as a service name. Clients serve routes; nodes send requests to routes |
| Node (cluster) | One edge server instance in a cluster |
| Client pool (cluster) | One client instance's set of connections to several nodes |
| Placement (cluster) | Which nodes a client should connect to, computed identically by every node |
| Join token (cluster) | An HMAC token that lets a client reconnect to other nodes without full authentication |
| Landing connection (cluster) | A temporary connection to a node outside the client's placement, released once the client is placed |
| Peer link (cluster) | A Weft connection between two nodes, used for forwarding |

## Where the truth lives

1. The source and its rustdoc (`crates/*/src`). Public items are documented, and `cargo doc --open --all-features` renders them.
2. These guides, whose code is compiled against the source.
3. `spec/WEFT-1.md`: the normative protocol rules.
4. `DESIGN.md`: the rationale. Its section 9 Rust API is an early sketch: where it differs from the source, the source wins.
