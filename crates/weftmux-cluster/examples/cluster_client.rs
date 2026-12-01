//! A client instance of the demo cluster (see `cluster_node`): connects
//! through node 1 as its bootstrap address, then to its placement, and
//! answers requests with its ID.
//!
//! ```sh
//! cargo run -p weftmux-cluster --example cluster_client -- demo/1
//! ```
//!
//! Stop a node and the client stays reachable through the others; start
//! it again and the client moves back. A real client dials with TLS and its
//! credentials (DESIGN.md section 11).
//!
//! Prints one access-log line per request it answers, with the Weft stream
//! it arrived on and the `x-request-id` the receiving node gave it. The
//! request may have been taken by any node and forwarded to the one this
//! client is connected to; the ID ties the line to that node's.
#![allow(clippy::print_stdout, missing_docs)]

use std::time::Instant;

use bytes::Bytes;
use http_body_util::Full;
use tokio::net::TcpStream;
use weftmux_cluster::ClientPool;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let client_id = std::env::args().nth(1).unwrap_or_else(|| "demo/1".into());
    let pool = ClientPool::builder()
        .client_id(client_id.clone())
        .bootstrap("127.0.0.1:7001", "localhost")
        .dial(|address, _tls_name| TcpStream::connect(address))
        .connect()
        .await?;
    println!("{client_id} connected");

    let reporter = pool.clone();
    tokio::spawn(async move {
        let mut last = Vec::new();
        loop {
            let now: Vec<String> = reporter
                .connections()
                .into_iter()
                .map(|c| c.address)
                .collect();
            if now != last {
                println!("connected to {now:?}");
                last = now;
            }
            tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        }
    });

    let mut incoming = pool.incoming();
    let id = client_id.clone();
    tokio::spawn(async move {
        // Prints `access stream <id> "<method> <path>" <status> <time> id=<id>`.
        while let Some(inbound) = incoming.next().await {
            let start = Instant::now();
            let req = &inbound.request;
            let line = format!(
                "\"{} {}\"",
                req.method(),
                req.uri().path_and_query().map_or("/", |p| p.as_str())
            );
            let request_id = req
                .headers()
                .get("x-request-id")
                .and_then(|v| v.to_str().ok())
                .unwrap_or("-")
                .to_owned();
            let stream = inbound.responder.stream_id();
            let text = format!("hello from {id}: {}\n", req.uri().path());
            let res = http::Response::new(Full::new(Bytes::from(text)));
            let status = res.status().as_u16();
            tokio::spawn(async move {
                let _ = inbound.responder.send_response(res).await;
                println!(
                    "access stream {stream} {line} {status} {:.1?} id={request_id}",
                    start.elapsed()
                );
            });
        }
    });
    let err = pool.closed().await;
    println!("pool stopped: {err}");
    Ok(())
}
