//! Membership over chitchat gossip, on chitchat's in-memory transport
//! (DESIGN.md section 11, "Directory and forwarding"; decision D11).
#![allow(missing_docs, clippy::unwrap_used)]
#![cfg(feature = "gossip")]

mod support;

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use chitchat::transport::ChannelTransport;
use http_body_util::{BodyExt, Empty};
use support::{Fabric, TestAdmit, echo, eventually};
use weftmux_cluster::gossip::{ChitchatMembership, GossipConfig};
use weftmux_cluster::{ClientPool, ClusterKey, Membership, Node, RouteKey, TransportIdentity};

fn addr(i: u16) -> SocketAddr {
    ([127, 0, 0, 1], 10_000 + i).into()
}

async fn node(
    i: u16,
    transport: &ChannelTransport,
    fabric: &Fabric,
    admit: &Arc<TestAdmit>,
) -> Node {
    let id = format!("n{i}");
    let mut cfg = GossipConfig::new(id.clone(), addr(i));
    cfg.gossip_interval = Duration::from_millis(50);
    cfg.seeds = vec![addr(0).to_string()];
    let membership = ChitchatMembership::start_with(cfg, transport)
        .await
        .unwrap();
    assert_eq!(membership.node_id(), id);
    let f = fabric.clone();
    let me = id.clone();
    let node = Node::builder(id.as_str())
        .client_address(format!("{id}:client"), id.clone())
        .peer_address(format!("{id}:peer"))
        .membership(membership)
        .cluster_key(ClusterKey::new([3u8; 32]).unwrap())
        .admit(admit.clone())
        .tick(Duration::from_millis(100))
        .peer_dialer(move |_n, a| {
            let r = f.dial(&me, &a);
            async move { r }
        })
        .start()
        .unwrap();
    for (suffix, peer) in [("client", false), ("peer", true)] {
        let mut rx = fabric.listen(&format!("{id}:{suffix}"));
        let n = node.clone();
        tokio::spawn(async move {
            while let Some((wire, from)) = rx.recv().await {
                let n = n.clone();
                tokio::spawn(async move {
                    if peer {
                        let _ = n
                            .serve_peer(wire, TransportIdentity::verified(from, None))
                            .await;
                    } else {
                        let _ = n.serve_client(wire, TransportIdentity::none()).await;
                    }
                });
            }
        });
    }
    node
}

#[tokio::test(start_paused = true)]
async fn nodes_converge_and_forward_over_chitchat() {
    let transport = ChannelTransport::default();
    let fabric = Fabric::default();
    let admit = Arc::new(TestAdmit::default());
    let mut nodes = Vec::new();
    for i in 0..3 {
        nodes.push(node(i, &transport, &fabric, &admit).await);
    }
    eventually(30, "every node sees every other, with peer links", || {
        nodes
            .iter()
            .all(|n| n.live_nodes().len() == 3 && n.metrics().peer_links.len() == 2)
    })
    .await;

    // A client pinned to n2 is reachable from n0 once gossip carries its
    // session.
    let f = fabric.clone();
    let pool = ClientPool::builder()
        .client_id("svc-g/1")
        .bootstrap("n2:client", "n2")
        .max_connections(1)
        .dial(move |a, _| {
            let r = f.dial("svc-g-1", &a);
            async move { r }
        })
        .connect()
        .await
        .unwrap();
    echo("svc-g/1".into(), pool.incoming());
    let n0 = nodes[0].clone();
    let mut answered = None;
    for _ in 0..100 {
        let req = http::Request::get("http://svc/gossip")
            .body(Empty::<Bytes>::new())
            .unwrap();
        if let Ok(res) = n0.send_request(&RouteKey::from("svc-g"), req).await {
            answered = Some(res.into_body().collect().await.unwrap().to_bytes());
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(answered.as_deref(), Some(&b"svc-g/1 /gossip"[..]));
    assert_eq!(nodes[0].metrics().forwarded, 1);
}
