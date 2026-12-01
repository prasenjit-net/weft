//! The phase 5 bar (DESIGN.md section 13, M10): a 5-node cluster survives
//! killing or draining any node with no client losing connectivity, and no
//! client re-authenticates during membership changes.
#![allow(missing_docs, clippy::unwrap_used, clippy::print_stderr)]

mod support;

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use bytes::Bytes;
use http_body_util::{BodyExt, Empty};
use support::{Cluster, Options, eventually, holders};
use tokio::sync::watch;
use weftmux_cluster::{ClientPool, Node, RouteKey};

const CLIENTS: usize = 20;
const ROUTES: usize = 4;

#[derive(Default)]
struct Traffic {
    ok: AtomicU64,
    failed: AtomicU64,
}

/// Sends requests from every node in `nodes` to every route, forever.
fn traffic(nodes: watch::Receiver<Vec<Node>>, t: Arc<Traffic>) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        loop {
            let snapshot = nodes.borrow().clone();
            for node in snapshot {
                for r in 0..ROUTES {
                    let req = http::Request::get("http://svc/t")
                        .body(Empty::<Bytes>::new())
                        .unwrap();
                    let res = node
                        .send_request(&RouteKey::from(format!("svc-{r}")), req)
                        .await;
                    let ok = match res {
                        Ok(res) => res.into_body().collect().await.is_ok(),
                        Err(_) => false,
                    };
                    let c = if ok { &t.ok } else { &t.failed };
                    c.fetch_add(1, Ordering::Relaxed);
                }
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
}

fn monitor(pools: Vec<ClientPool>) -> (Arc<AtomicUsize>, tokio::task::JoinHandle<()>) {
    let min = Arc::new(AtomicUsize::new(usize::MAX));
    let m = min.clone();
    let task = tokio::spawn(async move {
        loop {
            for p in &pools {
                m.fetch_min(p.connections().len(), Ordering::Relaxed);
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    });
    (min, task)
}

async fn converged(c: &Cluster, pools: &[ClientPool], without: Option<&str>) {
    // Three nodes each, none of them still releasing a connection.
    eventually(60, "every client on 3 live nodes", || {
        pools.iter().all(|p| {
            let h = holders(c, p);
            h.len() == 3
                && p.connections().len() == 3
                && p.connections().iter().all(|c| !c.landing)
                && without.is_none_or(|w| !h.iter().any(|n| n == w))
        })
    })
    .await;
    // Gossip carries the new holders everywhere.
    tokio::time::sleep(Duration::from_millis(500)).await;
}

async fn every_route_answers(c: &Cluster) {
    for (id, node) in &c.nodes {
        for r in 0..ROUTES {
            let req = http::Request::get("http://svc/check")
                .body(Empty::<Bytes>::new())
                .unwrap();
            let res = node
                .send_request(&RouteKey::from(format!("svc-{r}")), req)
                .await;
            assert!(res.is_ok(), "{id} -> svc-{r}: {res:?}");
        }
    }
}

#[tokio::test(start_paused = true)]
async fn m10_five_nodes_survive_losing_any_node() {
    let mut c = Cluster::new(5, Options::default()).await;
    let mut pools = Vec::new();
    for i in 0..CLIENTS {
        pools.push(c.client(&format!("svc-{}/{i}", i % ROUTES)).await);
    }
    converged(&c, &pools, None).await;
    let (min, mon) = monitor(pools.clone());
    let (nodes_tx, nodes_rx) = watch::channel(c.nodes.values().cloned().collect::<Vec<_>>());
    let t = Arc::new(Traffic::default());
    let tr = traffic(nodes_rx, t.clone());

    for (i, victim) in ["n0", "n1", "n2", "n3", "n4"].into_iter().enumerate() {
        // The victim stops originating traffic first.
        nodes_tx.send_replace(
            c.nodes
                .iter()
                .filter(|(id, _)| *id != victim)
                .map(|(_, n)| n.clone())
                .collect(),
        );
        let failed_before = t.failed.load(Ordering::Relaxed);
        let drained = i % 2 == 1;
        if drained {
            c.drain(victim, Duration::from_secs(60)).await;
        } else {
            c.kill(victim);
        }
        converged(&c, &pools, Some(victim)).await;
        let failed = t.failed.load(Ordering::Relaxed) - failed_before;
        if drained {
            // A drain is graceful: nothing fails.
            assert_eq!(failed, 0, "requests failed while draining {victim}");
        } else {
            // Only requests in flight through the dead node may fail.
            assert!(
                failed <= 8,
                "{failed} requests failed after killing {victim}"
            );
        }
        every_route_answers(&c).await;

        // A replacement process takes the node's place.
        c.start(victim);
        c.settle().await;
        nodes_tx.send_replace(c.nodes.values().cloned().collect());
        converged(&c, &pools, None).await;
        every_route_answers(&c).await;
        eprintln!(
            "after {victim} ({}): ok {}, failed {}, fewest connections {}",
            if drained { "drained" } else { "killed" },
            t.ok.load(Ordering::Relaxed),
            t.failed.load(Ordering::Relaxed),
            min.load(Ordering::Relaxed)
        );
    }
    tr.abort();
    mon.abort();

    // No client ever lost connectivity; in fact, losing one node never
    // took a client below two connections.
    assert!(
        min.load(Ordering::Relaxed) >= 2,
        "fewest {}",
        min.load(Ordering::Relaxed)
    );
    // No client re-authenticated: one full authentication each, ever.
    for p in &pools {
        assert_eq!(p.metrics().full_authentications, 1);
    }
    assert_eq!(c.admit.full.load(Ordering::Relaxed), CLIENTS as u64);
    assert!(t.ok.load(Ordering::Relaxed) > 1000);
}
