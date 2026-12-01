# weftmux-hyper

hyper glue for [Weft](https://github.com/prasenjit-net/weftmux): put a Weft connection between browsers and a service.

- **Edge side:** `Forwarder` is a hyper and tower service that forwards each browser request over a Weft connection. It retries refused requests on another connection with the body replayed, and turns failures into 502, 503, or 504. Upgrade and CONNECT requests become tunnels.
- **Origin side:** `UpstreamProxy` answers the requests arriving over Weft by proxying them to a local HTTP/1.1 server, WebSockets included. `serve` answers them with any tower service instead.

```rust,no_run
use hyper_util::rt::TokioIo;
use tokio::net::{TcpListener, TcpStream};
use weftmux_core::{Config, Role, handshake};
use weftmux_hyper::Forwarder;

/// An origin dialed in: forward browser traffic to it.
async fn edge(origin: TcpStream, browsers: TcpListener) -> Result<(), Box<dyn std::error::Error>> {
    let (handle, _incoming, conn) = handshake(origin, Role::Server, Config::default()).await?;
    tokio::spawn(conn);
    let forwarder = Forwarder::new(handle);
    loop {
        let (browser, _) = browsers.accept().await?;
        let forwarder = forwarder.clone();
        tokio::spawn(async move {
            let _ = hyper::server::conn::http1::Builder::new()
                .serve_connection(TokioIo::new(browser), forwarder)
                .with_upgrades()
                .await;
        });
    }
}
```

The repository's `examples/` directory has a runnable edge (`reverse_server`), origin (`tunnel_client`), and demo upstream.

AI coding agents: see [llms.txt](https://github.com/prasenjit-net/weftmux/blob/main/llms.txt) for guides, recipes, and an API reference.

Licensed under either of Apache License 2.0 or MIT, at your option.
