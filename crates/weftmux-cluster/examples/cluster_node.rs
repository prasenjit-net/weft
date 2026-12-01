//! One node of a demo cluster on localhost: Weft for clients, peer links
//! to other nodes, UDP gossip, and an HTTP port for browsers.
//!
//! ```sh
//! cargo run -p weftmux-cluster --example cluster_node -- 1    # in three terminals:
//! cargo run -p weftmux-cluster --example cluster_node -- 2    # nodes 1, 2, and 3
//! cargo run -p weftmux-cluster --example cluster_node -- 3
//! cargo run -p weftmux-cluster --example cluster_client -- demo/1
//! curl http://127.0.0.1:8002/demo/hello                  # any node's HTTP port
//! ```
//!
//! Node `i` listens on 127.0.0.1: clients on 7000 + i, peers on 7100 + i,
//! gossip (UDP) on 7200 + i, and browsers on 8000 + i. Node 1 is the gossip
//! seed. The first path segment of a browser request names the route: the
//! clients whose ID starts with `demo/` serve route `demo`.
//!
//! This demo uses plain TCP and admits every client. A real deployment runs
//! TLS on the client port, mTLS under a cluster certificate authority on the
//! peer port, and an `Admit` hook that checks credentials (DESIGN.md
//! sections 10 and 11). Here the dialing node sends its ID in one line
//! before Weft starts, standing in for the identity mTLS would verify.
#![allow(clippy::print_stdout, missing_docs)]

use std::convert::Infallible;
use std::net::SocketAddr;
use std::time::Duration;

use bytes::Bytes;
use http_body_util::{Either, Full};
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use weftmux_cluster::gossip::{ChitchatMembership, GossipConfig};
use weftmux_cluster::{
    Admission, Admit, ClusterKey, Hello, Node, Reject, RouteKey, TransportIdentity,
};

/// Admits every client; its routes are its ID up to the first `/`.
struct DemoAdmit;

impl Admit for DemoAdmit {
    async fn admit(&self, hello: &Hello, _t: &TransportIdentity) -> Result<Admission, Reject> {
        let route = hello.client_id.split('/').next().unwrap_or_default();
        println!(
            "admitting {} ({:?}) for route {route}",
            hello.client_id, hello.token
        );
        Ok(Admission {
            routes: vec![RouteKey::from(route)],
            request_timeout: None,
        })
    }
}

fn local(port: u16) -> SocketAddr {
    ([127, 0, 0, 1], port).into()
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let i: u16 = std::env::args()
        .nth(1)
        .and_then(|a| a.parse().ok())
        .unwrap_or(1);
    let id = format!("node-{i}");
    let mut gossip = GossipConfig::new(id.clone(), local(7200 + i));
    gossip.seeds = vec![local(7201).to_string()];
    let membership = ChitchatMembership::start(gossip).await?;

    let me = id.clone();
    let node = Node::builder(id.clone())
        .zone(format!("zone-{}", i % 2))
        .client_address(local(7000 + i).to_string(), "localhost")
        .peer_address(local(7100 + i).to_string())
        .membership(membership)
        // Every node shares this key; a real one is random and secret.
        .cluster_key(ClusterKey::new(b"demo cluster key, not a secret!!")?)
        .admit(DemoAdmit)
        .peer_dialer(move |_peer, address| {
            let me = me.clone();
            async move {
                let mut tcp = TcpStream::connect(address).await?;
                tcp.write_all(format!("{me}\n").as_bytes()).await?;
                Ok(tcp)
            }
        })
        .start()?;
    println!("{id}: clients on {}, browsers on {}", 7000 + i, 8000 + i);

    let clients = TcpListener::bind(local(7000 + i)).await?;
    let n = node.clone();
    tokio::spawn(async move {
        while let Ok((tcp, _)) = clients.accept().await {
            let n = n.clone();
            tokio::spawn(async move {
                if let Err(e) = n.serve_client(tcp, TransportIdentity::none()).await {
                    println!("client connection ended: {e}");
                }
            });
        }
    });

    let peers = TcpListener::bind(local(7100 + i)).await?;
    let n = node.clone();
    tokio::spawn(async move {
        while let Ok((tcp, _)) = peers.accept().await {
            let n = n.clone();
            tokio::spawn(async move {
                let mut reader = BufReader::new(tcp);
                let mut name = String::new();
                if reader.read_line(&mut name).await.is_err() {
                    return;
                }
                let identity = TransportIdentity::verified(name.trim(), None);
                let _ = n.serve_peer(reader.into_inner(), identity).await;
            });
        }
    });

    let browsers = TcpListener::bind(local(8000 + i)).await?;
    loop {
        let (tcp, _) = browsers.accept().await?;
        let node = node.clone();
        tokio::spawn(async move {
            let service = service_fn(move |req: hyper::Request<hyper::body::Incoming>| {
                let node = node.clone();
                async move {
                    let route = req
                        .uri()
                        .path()
                        .split('/')
                        .nth(1)
                        .unwrap_or_default()
                        .to_owned();
                    let res = match node.send_request(&RouteKey::from(route), req).await {
                        Ok(res) => res.map(Either::Left),
                        Err(e) => {
                            let mut res = hyper::Response::new(Either::Right(Full::new(
                                Bytes::from(format!("{e}\n")),
                            )));
                            *res.status_mut() = e.status();
                            res
                        }
                    };
                    Ok::<_, Infallible>(res)
                }
            });
            let _ = hyper::server::conn::http1::Builder::new()
                .serve_connection(TokioIo::new(tcp), service)
                .await;
        });
        tokio::time::sleep(Duration::ZERO).await;
    }
}
