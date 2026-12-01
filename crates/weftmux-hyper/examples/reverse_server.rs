//! The public side: accepts Weft connections from tunnel clients and serves
//! browsers over HTTP/1.1, forwarding every request over Weft.
//!
//! ```sh
//! cargo run -p weftmux-hyper --example reverse_server
//! # WEFT_LISTEN (default 127.0.0.1:7000) for tunnel clients,
//! # HTTP_LISTEN (default 127.0.0.1:8080) for browsers.
//! ```
//!
//! Requests go to the most recently connected client that is not draining.
//! A real deployment would use TLS with client certificates on the Weft port
//! (DESIGN.md section 10).
#![allow(clippy::print_stdout)]

use std::sync::{Arc, Mutex};

use hyper_util::rt::TokioIo;
use tokio::net::TcpListener;
use weftmux_core::{Config, Handle, Role, handshake};
use weftmux_hyper::Forwarder;

fn env(name: &str, default: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| default.to_owned())
}

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let weft_addr = env("WEFT_LISTEN", "127.0.0.1:7000");
    let http_addr = env("HTTP_LISTEN", "127.0.0.1:8080");
    let clients: Arc<Mutex<Vec<Handle>>> = Arc::default();

    let weft = TcpListener::bind(&weft_addr).await?;
    println!("waiting for tunnel clients on {weft_addr}");
    let registry = clients.clone();
    tokio::spawn(async move {
        while let Ok((tcp, peer)) = weft.accept().await {
            let registry = registry.clone();
            tokio::spawn(async move {
                let (handle, _incoming, conn) =
                    match handshake(tcp, Role::Server, Config::default()).await {
                        Ok(parts) => parts,
                        Err(e) => return println!("handshake with {peer} failed: {e}"),
                    };
                println!("tunnel client {peer} connected");
                registry.lock().unwrap().push(handle.clone());
                let result = conn.await;
                registry.lock().unwrap().retain(|h| !h.is_closed());
                println!("tunnel client {peer} disconnected: {result:?}");
            });
        }
    });

    let forwarder = Forwarder::with_router(move |_| {
        let clients = clients.lock().unwrap();
        // Newest first, skipping connections that are shutting down.
        clients
            .iter()
            .rev()
            .filter(|h| !h.is_closed())
            .cloned()
            .collect()
    });
    let http = TcpListener::bind(&http_addr).await?;
    println!("serving browsers on http://{http_addr}");
    loop {
        let (tcp, _) = http.accept().await?;
        let forwarder = forwarder.clone();
        tokio::spawn(async move {
            let _ = hyper::server::conn::http1::Builder::new()
                .serve_connection(TokioIo::new(tcp), forwarder)
                .with_upgrades()
                .await;
        });
    }
}
