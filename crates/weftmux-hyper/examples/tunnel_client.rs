//! The private side: dials the reverse server, then proxies every request it
//! receives to a local upstream, including WebSocket upgrades. Reconnects
//! with backoff when the connection ends, dialing a replacement as soon as
//! the old one starts draining (make-before-break).
//!
//! ```sh
//! cargo run -p weftmux-hyper --example tunnel_client
//! # SERVER (default 127.0.0.1:7000), UPSTREAM (default 127.0.0.1:3000).
//! ```
//!
//! Prints one access-log line per request once it is done, with the Weft
//! stream it arrived on: many requests, one connection, one stream each.
//! A WebSocket is a tunnel, logged when it closes, so its time is how long
//! the socket was open. The status is in the reverse server's line.
#![allow(clippy::print_stdout)]

use std::time::{Duration, Instant};

use tokio::net::TcpStream;
use weftmux_core::{Config, Incoming, Role, handshake};
use weftmux_hyper::UpstreamProxy;

fn env(name: &str, default: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| default.to_owned())
}

/// Like [`UpstreamProxy::serve`], printing
/// `access stream <id> "<method> <path>" <done in|tunnel closed after> <time> id=<id>`.
async fn serve_logged(proxy: UpstreamProxy, mut incoming: Incoming) {
    while let Some(Ok(inbound)) = incoming.next().await {
        let proxy = proxy.clone();
        tokio::spawn(async move {
            let start = Instant::now();
            let stream = inbound.responder.stream_id();
            let outcome = if inbound.responder.is_tunnel() {
                "tunnel closed after"
            } else {
                "done in"
            };
            let req = &inbound.request;
            let line = format!(
                "\"{} {}\"",
                req.method(),
                req.uri().path_and_query().map_or("/", |p| p.as_str())
            );
            let id = req
                .headers()
                .get("x-request-id")
                .and_then(|v| v.to_str().ok())
                .unwrap_or("-")
                .to_owned();
            proxy.handle(inbound).await;
            println!(
                "access stream {stream} {line} {outcome} {:.1?} id={id}",
                start.elapsed()
            );
        });
    }
}

#[tokio::main]
async fn main() {
    let server = env("SERVER", "127.0.0.1:7000");
    let upstream = env("UPSTREAM", "127.0.0.1:3000");
    let proxy = UpstreamProxy::new(upstream.clone());
    let mut backoff = Duration::from_millis(250);
    loop {
        let connected = async {
            let tcp = TcpStream::connect(&server)
                .await
                .map_err(weftmux_core::Error::from)?;
            handshake(tcp, Role::Client, Config::default()).await
        };
        let (handle, incoming, conn) = match connected.await {
            Ok(parts) => parts,
            Err(e) => {
                println!("connecting to {server} failed: {e}; retrying in {backoff:?}");
                tokio::time::sleep(backoff).await;
                backoff = (backoff * 2).min(Duration::from_secs(30));
                continue;
            }
        };
        backoff = Duration::from_millis(250);
        println!("connected to {server}; proxying to http://{upstream}");
        let conn = tokio::spawn(conn);
        tokio::spawn(serve_logged(proxy.clone(), incoming));
        // Dial the replacement as soon as this connection starts draining;
        // in-flight requests finish on the old one.
        handle.draining().await;
        println!("connection draining; reconnecting");
        drop(conn);
    }
}
