//! The private side: dials the reverse server, then proxies every request it
//! receives to a local upstream, including WebSocket upgrades. Reconnects
//! with backoff when the connection ends, dialing a replacement as soon as
//! the old one starts draining (make-before-break).
//!
//! ```sh
//! cargo run -p weftmux-hyper --example tunnel_client
//! # SERVER (default 127.0.0.1:7000), UPSTREAM (default 127.0.0.1:3000).
//! ```
#![allow(clippy::print_stdout)]

use std::time::Duration;

use tokio::net::TcpStream;
use weftmux_core::{Config, Role, handshake};
use weftmux_hyper::UpstreamProxy;

fn env(name: &str, default: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| default.to_owned())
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
        tokio::spawn(proxy.clone().serve(incoming));
        // Dial the replacement as soon as this connection starts draining;
        // in-flight requests finish on the old one.
        handle.draining().await;
        println!("connection draining; reconnecting");
        drop(conn);
    }
}
