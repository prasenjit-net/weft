# weftmux

HTTP messages over one persistent, multiplexed, compressed connection, using the `WEFT/1` protocol, so a reverse proxy can hand requests to a client that dialed out to it from behind NAT or a firewall.

This is the umbrella crate. It re-exports the family:

| Crate | Through `weftmux` | What it is |
| --- | --- | --- |
| `weftmux-core` | the top level | The tokio driver: `handshake`, `Handle`, `Incoming`, `Responder`, tunnels, `MemoryBudget` |
| `weftmux-proto` | `weftmux::proto` | Sans-IO wire codecs |
| `weftmux-hyper` | `weftmux::hyper`, feature `hyper` | hyper and tower adapters |
| `weftmux-cluster` | `weftmux::cluster`, feature `cluster` (`gossip` for chitchat membership) | Nodes, client pools, forwarding between nodes |

```rust,no_run
use bytes::Bytes;
use http_body_util::{BodyExt, Empty};
use weftmux::{Config, Role, handshake};

async fn fetch(tcp: tokio::net::TcpStream) -> Result<Bytes, Box<dyn std::error::Error>> {
    let (handle, _incoming, conn) = handshake(tcp, Role::Server, Config::default()).await?;
    tokio::spawn(conn);
    let req = http::Request::get("http://app.example/").body(Empty::<Bytes>::new())?;
    let res = handle.send_request(req).await?;
    Ok(res.into_body().collect().await?.to_bytes())
}
```

**Status.** `0.1.0`, the first release. Before 1.0, a minor version may break the API. The protocol, the design, and the test suites are in the repository.

AI coding agents: see [llms.txt](https://github.com/prasenjit-net/weftmux/blob/main/llms.txt) for guides, recipes, and an API reference.

## License

Licensed under either of Apache License, Version 2.0 or MIT license, at your option.
