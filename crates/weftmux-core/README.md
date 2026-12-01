# weftmux-core

The tokio driver for WEFT/1: HTTP messages over one persistent, multiplexed, compressed connection.

`handshake` runs over any `AsyncRead + AsyncWrite` transport (TCP, TLS, or an in-memory pipe) and returns:

- a `Handle` for sending requests and opening Upgrade or CONNECT tunnels;
- `Incoming`, the requests the peer opens, each with a `Responder`;
- the `Connection` future that drives everything.

Either side can send requests, so an origin that dialed out to an edge can serve the edge's traffic over that one connection.

What it handles for you:

- **Bodies.** Streamed both ways under flow control, with optional zstd compression chosen per message.
- **Trailers and informational responses.** Including 103 Early Hints.
- **Shutdown and liveness.** Two-phase graceful shutdown, keepalive, and write-stall detection.
- **Retries.** Refused requests come back with their head, and `ReplayBody` lets them be sent again.
- **Abuse limits.** Rapid-reset, flood, and bomb limits.
- **Memory.** A process-wide `MemoryBudget` that turns overload into backpressure.

```rust,no_run
use bytes::Bytes;
use http_body_util::{BodyExt, Empty};
use weftmux_core::{Config, Role, handshake};

async fn fetch(tcp: tokio::net::TcpStream) -> Result<Bytes, Box<dyn std::error::Error>> {
    let (handle, _incoming, conn) = handshake(tcp, Role::Server, Config::default()).await?;
    tokio::spawn(conn);
    let req = http::Request::get("http://app.example/").body(Empty::<Bytes>::new())?;
    let res = handle.send_request(req).await?;
    Ok(res.into_body().collect().await?.to_bytes())
}
```

The library does not authenticate the peer. Run it over TLS with client certificates, or authenticate before calling `handshake`.

For hyper servers and clients, see [`weftmux-hyper`](../weftmux-hyper). [DESIGN.md](https://github.com/prasenjit-net/weftmux/blob/main/DESIGN.md) describes the protocol, its limits, and the measured memory budget.

AI coding agents: see [llms.txt](https://github.com/prasenjit-net/weftmux/blob/main/llms.txt) for guides, recipes, and an API reference.

Licensed under either of Apache License 2.0 or MIT, at your option.
