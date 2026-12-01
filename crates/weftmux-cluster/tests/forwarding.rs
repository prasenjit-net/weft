//! Forwarding between nodes (DESIGN.md section 11, "Directory and
//! forwarding" and "Peer links"; W-CLU-09 to W-CLU-11).
#![allow(missing_docs, clippy::unwrap_used)]

mod support;

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use http_body_util::{BodyExt, Empty};
use support::{Cluster, Options, eventually, holders, placed};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::time::Instant;
use weftmux_cluster::{Deadline, ForwardError, RouteKey};
use weftmux_core::{Config, TunnelOutcome};

/// A client connected to `node` only.
async fn pinned(c: &Cluster, client: &str, node: &str) -> weftmux_cluster::ClientPool {
    let n = node.to_owned();
    let pool = c
        .client_with(client, move |b| {
            b.bootstrap(format!("{n}:client"), n.clone())
                .max_connections(1)
        })
        .await;
    eventually(5, "pinned client published", || {
        holders(c, &pool) == [node.to_owned()]
    })
    .await;
    // Let gossip carry it to every node.
    tokio::time::sleep(Duration::from_millis(500)).await;
    pool
}

#[tokio::test(start_paused = true)]
async fn w_clu_09_internal_headers_are_stripped_and_trace_context_passes() {
    let opts = Options {
        configure: Arc::new(|id, b| {
            if id == "n0" {
                b.inject_trace_context(|h| {
                    h.insert(
                        "traceparent",
                        "00-0af7651916cd43dd8448eb211c80319c-00f067aa0ba902b7-01"
                            .parse()
                            .unwrap(),
                    );
                })
            } else {
                b
            }
        }),
        ..Options::default()
    };
    let c = Cluster::new(2, opts).await;
    let _pool = pinned(&c, "svc-a/1", "n1").await;
    for from in ["n0", "n1"] {
        let req = http::Request::get("http://svc/forged")
            .header("weft-hop", "evil")
            .header("weft-deadline", "1")
            .header("weft-route", "other")
            .header(
                "traceparent",
                "00-11111111111111111111111111111111-2222222222222222-01",
            )
            .body(Empty::<Bytes>::new())
            .unwrap();
        let res = c.nodes[from]
            .send_request(&RouteKey::from("svc-a"), req)
            .await
            .unwrap();
        let body = res.into_body().collect().await.unwrap().to_bytes();
        let text = String::from_utf8(body.to_vec()).unwrap();
        assert!(!text.contains("LEAKED"), "{text}");
        // n0 forwards and injects its hop's context; n1 serves locally.
        let trace = if from == "n0" {
            "0af7651916cd43dd8448eb211c80319c"
        } else {
            "11111111111111111111111111111111"
        };
        assert!(text.contains(trace), "{from}: {text}");
    }
    assert_eq!(c.node("n0").metrics().forwarded, 1);
    assert_eq!(c.node("n1").metrics().relayed, 1);
    assert_eq!(c.node("n1").metrics().served_locally, 1);
}

#[tokio::test(start_paused = true)]
async fn w_clu_11_load_spreads_across_instances_of_a_route() {
    let c = Arc::new(Cluster::new(3, Options::default()).await);
    let mut pools = Vec::new();
    for i in 1..=3 {
        pools.push(c.client(&format!("svc-a/{i}")).await);
    }
    eventually(10, "clients placed", || {
        pools.iter().all(|p| placed(&c, p, 3))
    })
    .await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    let mut tasks = Vec::new();
    for i in 0..300 {
        let c = c.clone();
        let from = format!("n{}", i % 3);
        tasks.push(tokio::spawn(async move {
            c.get(&from, "svc-a", "/slow/200").await
        }));
    }
    let mut per: HashMap<String, usize> = HashMap::new();
    for t in tasks {
        let body = t.await.unwrap().unwrap();
        *per.entry(body.split(' ').next().unwrap().to_owned())
            .or_default() += 1;
    }
    for (client, n) in &per {
        assert!((60..=140).contains(n), "{client} got {n} of 300: {per:?}");
    }
    let m: Vec<_> = c.nodes.values().map(|n| n.metrics()).collect();
    let local: u64 = m.iter().map(|m| m.served_locally).sum();
    let forwarded: u64 = m.iter().map(|m| m.forwarded).sum();
    assert_eq!(local + forwarded, 300);
    // Every node holds every client, so most requests avoid a hop.
    assert!(local > forwarded, "local {local}, forwarded {forwarded}");
}

/// Two clients of route `svc-s`, one per node, and n0 left with a stale
/// directory that still lists the first after it has gone.
async fn stale_directory() -> (Cluster, weftmux_cluster::ClientPool) {
    let opts = Options {
        failure_timeout: Duration::from_secs(600),
        ..Options::default()
    };
    let c = Cluster::new(3, opts).await;
    let gone = pinned(&c, "svc-s/1", "n1").await;
    let stays = pinned(&c, "svc-s/2", "n2").await;
    c.net.cut_one_way("n1", "n0");
    gone.shutdown();
    eventually(5, "n1 no longer holds svc-s/1", || {
        holders(&c, &gone).is_empty()
    })
    .await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    (c, stays)
}

#[tokio::test(start_paused = true)]
async fn w_clu_09_stale_directory_is_refused_and_retried() {
    let (c, _stays) = stale_directory().await;
    for _ in 0..20 {
        assert_eq!(c.get("n0", "svc-s", "/x").await.unwrap(), "svc-s/2 /x");
    }
    assert!(c.node("n0").metrics().retries_after_refused >= 1);
    assert!(c.node("n1").metrics().holder_refused >= 1);
}

#[tokio::test(start_paused = true)]
async fn w_clu_09_refused_bodies_replay_below_the_limit_only() {
    let (c, _stays) = stale_directory().await;
    for _ in 0..20 {
        let body = Bytes::from(vec![b'x'; 1024]);
        assert_eq!(
            c.post("n0", "svc-s", body).await.unwrap(),
            "svc-s/2 /upload 1024"
        );
    }
    let mut skipped = 0;
    for _ in 0..20 {
        let body = Bytes::from(vec![b'x'; 256 * 1024]);
        match c.post("n0", "svc-s", body).await {
            Ok(text) => assert_eq!(text, "svc-s/2 /upload 262144"),
            Err(ForwardError::NotReplayable) => skipped += 1,
            Err(e) => panic!("unexpected {e:?}"),
        }
    }
    assert!(skipped >= 1);
    let m = c.node("n0").metrics();
    assert_eq!(m.retries_skipped_not_replayable, skipped);
    assert_eq!(m.failed[0], skipped);
}

#[tokio::test(start_paused = true)]
async fn w_clu_10_deadlines() {
    let c = Cluster::new(2, Options::default()).await;
    c.admit
        .timeouts
        .lock()
        .unwrap()
        .insert("svc-t/1".into(), Duration::from_secs(1));
    let _pool = pinned(&c, "svc-t/1", "n1").await;
    // The route's request_timeout, served locally and forwarded.
    for from in ["n1", "n0"] {
        let start = Instant::now();
        let err = c.get(from, "svc-t", "/slow/5000").await.unwrap_err();
        assert!(matches!(err, ForwardError::Deadline), "{from}: {err:?}");
        assert_eq!(err.status(), http::StatusCode::GATEWAY_TIMEOUT);
        let took = start.elapsed();
        assert!(
            took >= Duration::from_secs(1) && took < Duration::from_millis(1100),
            "{took:?}"
        );
    }
    // A sooner deadline from the edge.
    let mut req = http::Request::get("http://svc/slow/5000")
        .body(Empty::<Bytes>::new())
        .unwrap();
    req.extensions_mut()
        .insert(Deadline(Instant::now() + Duration::from_millis(200)));
    let start = Instant::now();
    let err = c.nodes["n0"]
        .send_request(&RouteKey::from("svc-t"), req)
        .await
        .unwrap_err();
    assert!(matches!(err, ForwardError::Deadline));
    assert!(start.elapsed() < Duration::from_millis(300));
    // A deadline already past: nothing is sent at all.
    let mut req = http::Request::get("http://svc/x")
        .body(Empty::<Bytes>::new())
        .unwrap();
    req.extensions_mut().insert(Deadline(Instant::now()));
    let err = c.nodes["n0"]
        .send_request(&RouteKey::from("svc-t"), req)
        .await
        .unwrap_err();
    assert!(matches!(err, ForwardError::Deadline));
    let m0 = c.node("n0").metrics();
    assert_eq!(m0.deadline_expired[0], 3);
    assert_eq!(m0.forwarded, 0);
    // A fast request is unaffected.
    assert_eq!(
        c.get("n0", "svc-t", "/fast").await.unwrap(),
        "svc-t/1 /fast"
    );
}

#[tokio::test(start_paused = true)]
async fn w_clu_11_no_route_and_overload() {
    let c = Cluster::new(2, Options::default()).await;
    let err = c.get("n0", "nobody", "/").await.unwrap_err();
    assert!(matches!(err, ForwardError::NoRoute(_)));
    assert_eq!(err.status(), http::StatusCode::BAD_GATEWAY);
    assert_eq!(
        ForwardError::Overloaded.status(),
        http::StatusCode::SERVICE_UNAVAILABLE
    );
}

#[tokio::test(start_paused = true)]
async fn peer_links_grow_when_busy() {
    let opts = Options {
        configure: Arc::new(|_, b| {
            b.peer_config(
                Config::builder()
                    .max_concurrent_streams(10)
                    .compression(false)
                    .build()
                    .unwrap(),
            )
        }),
        ..Options::default()
    };
    let c = Arc::new(Cluster::new(2, opts).await);
    let _pool = pinned(&c, "svc-a/1", "n1").await;
    let mut tasks = Vec::new();
    for _ in 0..30 {
        let c = c.clone();
        tasks.push(tokio::spawn(async move {
            c.get("n0", "svc-a", "/slow/3000").await
        }));
    }
    tokio::time::sleep(Duration::from_millis(1500)).await;
    let links = c.node("n0").metrics().peer_links;
    assert!(
        links.iter().any(|(id, n, _)| id == "n1" && *n >= 2),
        "{links:?}"
    );
    for t in tasks {
        t.await.unwrap().unwrap();
    }
    assert!(c.node("n0").metrics().peer_links_dialed >= 2);
}

#[tokio::test(start_paused = true)]
async fn retiring_peer_link_is_replaced_before_it_closes() {
    let opts = Options {
        configure: Arc::new(|_, b| {
            b.peer_config(
                Config::builder()
                    .compression(false)
                    .first_stream_id(weftmux_proto::stream::RETIRE_AFTER - 20)
                    .build()
                    .unwrap(),
            )
        }),
        ..Options::default()
    };
    let c = Cluster::new(2, opts).await;
    let _pool = pinned(&c, "svc-a/1", "n1").await;
    for i in 0..60 {
        assert_eq!(
            c.get("n0", "svc-a", &format!("/{i}")).await.unwrap(),
            format!("svc-a/1 /{i}")
        );
    }
    // Each link retires after about 10 forwarded requests.
    assert!(c.node("n0").metrics().peer_links_dialed >= 4);
}

#[tokio::test(start_paused = true)]
async fn w_clu_09_tunnels_are_relayed_hop_by_hop() {
    let c = Cluster::new(2, Options::default()).await;
    let _pool = pinned(&c, "svc-a/1", "n1").await;
    for from in ["n0", "n1"] {
        let req = http::Request::connect("db.internal:5432").body(()).unwrap();
        let outcome = c.nodes[from]
            .open_tunnel(&RouteKey::from("svc-a"), req)
            .await
            .unwrap();
        let TunnelOutcome::Accepted {
            mut tunnel,
            response,
        } = outcome
        else {
            panic!("tunnel rejected");
        };
        assert_eq!(response.status(), 200);
        tunnel.write_all(b"ping through the cluster").await.unwrap();
        tunnel.shutdown().await.unwrap();
        let mut back = Vec::new();
        tunnel.read_to_end(&mut back).await.unwrap();
        assert_eq!(back, b"ping through the cluster");
    }
    assert_eq!(c.node("n1").metrics().relayed, 1);
}
