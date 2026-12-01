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
//!
//! Prints one access-log line per browser request, timed to the response
//! head. Each request gets an `x-request-id` (kept if the browser sent one)
//! that the tunnel client and the demo upstream print too, so one request
//! can be followed across all three terminals. A WebSocket shows up as 101.
#![allow(clippy::print_stdout)]

use std::convert::Infallible;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use http::{HeaderValue, Request};
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use tokio::net::TcpListener;
use weftmux_core::{Config, Handle, Role, handshake};
use weftmux_hyper::Forwarder;

fn env(name: &str, default: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| default.to_owned())
}

static NEXT_ID: AtomicU64 = AtomicU64::new(1);

/// The request's `x-request-id`, set to the next number if it has none.
fn request_id<B>(req: &mut Request<B>) -> String {
    if let Some(id) = req
        .headers()
        .get("x-request-id")
        .and_then(|v| v.to_str().ok())
    {
        return id.to_owned();
    }
    let id = NEXT_ID.fetch_add(1, Ordering::Relaxed).to_string();
    let value = HeaderValue::from_str(&id).expect("digits are a valid header value");
    req.headers_mut().insert("x-request-id", value);
    id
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
            .filter(|h| !h.is_draining())
            .cloned()
            .collect()
    });
    let http = TcpListener::bind(&http_addr).await?;
    println!("serving browsers on http://{http_addr}");
    loop {
        let (tcp, peer) = http.accept().await?;
        let forwarder = forwarder.clone();
        // Forwards over Weft and prints
        // `access <browser> "<method> <path> <version>" <status> <time> id=<id>`.
        let service = service_fn(move |mut req: Request<Incoming>| {
            let forwarder = forwarder.clone();
            async move {
                let start = Instant::now();
                let id = request_id(&mut req);
                let line = format!(
                    "\"{} {} {:?}\"",
                    req.method(),
                    req.uri().path_and_query().map_or("/", |p| p.as_str()),
                    req.version()
                );
                let res = forwarder.forward(req).await;
                println!(
                    "access {peer} {line} {} {:.1?} id={id}",
                    res.status().as_u16(),
                    start.elapsed()
                );
                Ok::<_, Infallible>(res)
            }
        });
        tokio::spawn(async move {
            let _ = hyper::server::conn::http1::Builder::new()
                .serve_connection(TokioIo::new(tcp), service)
                .with_upgrades()
                .await;
        });
    }
}
