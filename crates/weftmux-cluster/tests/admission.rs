//! Cluster admission end to end (DESIGN.md section 11, "Admission";
//! W-ADM-06, W-CLU-05, W-CLU-06).
#![allow(missing_docs, clippy::unwrap_used)]

mod support;

use std::time::Duration;

use bytes::Bytes;
use support::{Cluster, Options, eventually, holders, placed};

use weftmux_cluster::placement::{self, Candidate};
use weftmux_cluster::{PoolError, TokenError, TokenStatus, TransportIdentity};
use weftmux_core::admission::{self, Hello};
use weftmux_core::{Config, Error, ErrorCode, Role};

fn hello(client: &str, session: u8, max: u16, token: Bytes) -> Hello {
    Hello {
        version: 1,
        max_connections: max,
        session_id: [session; 16],
        client_id: client.into(),
        join_token: token,
    }
}

/// The placement every node computes for `client` in a cluster of `ids`.
fn placement_of(c: &Cluster, client: &str) -> Vec<String> {
    let cands: Vec<Candidate> = c
        .nodes
        .keys()
        .map(|id| {
            let idx: usize = id.trim_start_matches('n').parse().unwrap();
            Candidate {
                node_id: id.clone(),
                zone: c.opts.zones[idx % c.opts.zones.len()].to_owned(),
                capacity: 1,
                address: format!("{id}:client"),
                tls_name: id.clone(),
            }
        })
        .collect();
    placement::place(1, client, &cands, 3)
        .into_iter()
        .map(|c| c.node_id.clone())
        .collect()
}

#[tokio::test(start_paused = true)]
async fn w_clu_06_placement_never_lists_the_sender() {
    let c = Cluster::new(5, Options::default()).await;
    let p = placement_of(&c, "svc-a/1");
    let inside = &p[0];
    let outside = c.nodes.keys().find(|id| !p.contains(id)).unwrap().clone();
    for (node, release) in [(inside.clone(), false), (outside, true)] {
        let io = c.fabric.dial("raw", &format!("{node}:client")).unwrap();
        let a = admission::connect(io, Config::default(), hello("svc-a/1", 1, 8, Bytes::new()))
            .await
            .unwrap();
        let update = a.placement.unwrap();
        assert_eq!(update.release, release, "on {node}");
        let listed: Vec<&str> = update
            .placement
            .entries
            .iter()
            .map(|e| e.node_id.as_str())
            .collect();
        assert!(!listed.contains(&node.as_str()));
        assert_eq!(listed.len(), if release { 3 } else { 2 });
        for id in &listed {
            assert!(p.contains(&id.to_string()));
        }
        assert_eq!(update.placement.token_ttl, 600);
        assert_eq!(
            update.placement.join_token.len(),
            weftmux_cluster::token::TOKEN_LEN
        );
        a.handle.graceful_shutdown();
    }
}

#[tokio::test(start_paused = true)]
async fn w_clu_06_landing_connection_is_released_once_the_client_is_placed() {
    let c = Cluster::new(5, Options::default()).await;
    let p = placement_of(&c, "svc-a/1");
    let outside = c.nodes.keys().find(|id| !p.contains(id)).unwrap().clone();
    let landing = outside.clone();
    let pool = c
        .client_with("svc-a/1", |b| {
            b.bootstrap(format!("{landing}:client"), landing.clone())
        })
        .await;
    let mut want = p.clone();
    want.sort();
    eventually(20, "client on exactly its placement", || {
        holders(&c, &pool) == want
    })
    .await;
    let m = c.node(&outside).metrics();
    assert_eq!(m.landing_released, 1);
    assert_eq!(m.landing_open.0, 0);
    assert_eq!(pool.metrics().full_authentications, 1);
}

#[tokio::test(start_paused = true)]
async fn w_clu_06_landing_connection_kept_when_the_placement_is_unreachable() {
    let c = Cluster::new(5, Options::default()).await;
    let p = placement_of(&c, "svc-b/1");
    let outside = c.nodes.keys().find(|id| !p.contains(id)).unwrap().clone();
    let refs: Vec<&str> = p.iter().map(String::as_str).collect();
    c.fabric.partition(&["svc-b-1"], &refs);
    let landing = outside.clone();
    let pool = c
        .client_with("svc-b/1", |b| {
            b.bootstrap(format!("{landing}:client"), landing.clone())
        })
        .await;
    tokio::time::sleep(Duration::from_secs(30)).await;
    // Never released on a timer: the client still works, with less
    // redundancy, and the metric reports it.
    assert_eq!(holders(&c, &pool), std::slice::from_ref(&outside));
    let m = c.node(&outside).metrics();
    assert_eq!(m.landing_open.0, 1);
    assert!(m.landing_open.1 >= Duration::from_secs(29));
    assert_eq!(c.get("n0", "svc-b", "/x").await.unwrap(), "svc-b/1 /x");
}

#[tokio::test(start_paused = true)]
async fn w_adm_06_refusals() {
    let c = Cluster::new(3, Options::default()).await;
    let raw = |hello: Hello| {
        let io = c.fabric.dial("raw", "n0:client").unwrap();
        admission::connect(io, Config::default(), hello)
    };
    let code = |r: Result<admission::Admitted<_>, Error>| r.err().and_then(|e| e.code());

    // An unknown HELLO version.
    let mut h = hello("svc-a/1", 1, 8, Bytes::new());
    h.version = 2;
    assert_eq!(code(raw(h).await), Some(ErrorCode::ADMISSION_FAILED));

    // The Admit hook refuses.
    c.admit.refused.lock().unwrap().insert("svc-x/1".into());
    assert_eq!(
        code(raw(hello("svc-x/1", 2, 8, Bytes::new())).await),
        Some(ErrorCode::ADMISSION_FAILED)
    );
    let fabric = c.fabric.clone();
    let pool = weftmux_cluster::ClientPool::builder()
        .client_id("svc-x/1")
        .bootstrap("lb", "lb")
        .dial(move |a, _| {
            let r = fabric.dial("svc-x-1", &a);
            async move { r }
        })
        .connect()
        .await;
    assert_eq!(pool.err(), Some(PoolError::Refused));

    // A session over its max_connections across the cluster.
    let first = raw(hello("svc-a/1", 3, 1, Bytes::new())).await.unwrap();
    tokio::spawn(first.connection);
    // Long enough for gossip to carry the first connection to n1.
    tokio::time::sleep(Duration::from_secs(1)).await;
    let io = c.fabric.dial("raw", "n1:client").unwrap();
    let second =
        admission::connect(io, Config::default(), hello("svc-a/1", 3, 1, Bytes::new())).await;
    assert_eq!(code(second), Some(ErrorCode::ADMISSION_FAILED));
}

#[tokio::test(start_paused = true)]
async fn w_adm_06_require_admission_closes_plain_clients() {
    let opts = Options {
        configure: std::sync::Arc::new(|_, b| b.require_admission(true)),
        ..Options::default()
    };
    let c = Cluster::new(1, opts).await;
    let io = c.fabric.dial("raw", "n0:client").unwrap();
    let (h, _inc, conn) = weftmux_core::handshake(io, Role::Client, Config::default())
        .await
        .unwrap();
    tokio::spawn(conn);
    h.closed().await;
    assert_eq!(h.peer_goaway_code(), Some(ErrorCode::ADMISSION_FAILED));
}

#[tokio::test(start_paused = true)]
async fn w_adm_06_admission_rate_limit() {
    let opts = Options {
        configure: std::sync::Arc::new(|_, b| b.admission_rate((1, 2))),
        ..Options::default()
    };
    let c = Cluster::new(1, opts).await;
    let mut codes = Vec::new();
    for i in 0..4u8 {
        let io = c.fabric.dial("raw", "n0:client").unwrap();
        let r = admission::connect(
            io,
            Config::default(),
            hello(&format!("svc-r/{i}"), i, 8, Bytes::new()),
        )
        .await;
        codes.push(r.err().and_then(|e| e.code()));
    }
    // A burst of 2, then refusals that tell the client to back off.
    assert_eq!(
        codes,
        [
            None,
            None,
            Some(ErrorCode::ENHANCE_YOUR_CALM),
            Some(ErrorCode::ENHANCE_YOUR_CALM)
        ]
    );
    tokio::time::sleep(Duration::from_secs(1)).await;
    let io = c.fabric.dial("raw", "n0:client").unwrap();
    assert!(
        admission::connect(io, Config::default(), hello("svc-r/9", 9, 8, Bytes::new()))
            .await
            .is_ok()
    );
    assert_eq!(c.node("n0").metrics().refused_enhance_your_calm, 2);
}

#[tokio::test(start_paused = true)]
async fn w_clu_05_join_token_is_bound_to_the_certificate() {
    let c = Cluster::new(2, Options::default()).await;
    let cert_a = Bytes::from_static(b"certificate A");
    let cert_b = Bytes::from_static(b"certificate B");
    // Serves one connection on `node` with `cert` as the client's identity.
    let connect = |node: &str, cert: &Bytes, token: Bytes| {
        let (a, b) = tokio::io::duplex(64 * 1024);
        let n = c.node(node).clone();
        let identity = TransportIdentity::verified("svc-a/1", Some(cert.clone()));
        tokio::spawn(async move { n.serve_client(a, identity).await });
        admission::connect(b, Config::default(), hello("svc-a/1", 1, 8, token))
    };
    let first = connect("n0", &cert_a, Bytes::new()).await.unwrap();
    let token = first.placement.unwrap().placement.join_token;
    tokio::spawn(first.connection);
    connect("n1", &cert_b, token.clone()).await.unwrap();
    connect("n1", &cert_a, token).await.unwrap();
    let seen = c.admit.tokens.lock().unwrap().clone();
    assert_eq!(
        seen,
        [
            TokenStatus::Absent,
            TokenStatus::Invalid(TokenError::WrongCertificate),
            TokenStatus::Valid
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn client_pool_holds_its_placement() {
    let c = Cluster::new(3, Options::default()).await;
    let pool = c.client("svc-a/1").await;
    eventually(10, "client on 3 nodes", || placed(&c, &pool, 3)).await;
    for from in ["n0", "n1", "n2"] {
        assert_eq!(
            c.get(from, "svc-a", "/hello").await.unwrap(),
            "svc-a/1 /hello"
        );
    }
    // No duplicate connection to the node reached through the bootstrap.
    assert_eq!(pool.connections().len(), 3);
    assert_eq!(pool.metrics().full_authentications, 1);
    assert_eq!(c.admit.full.load(std::sync::atomic::Ordering::Relaxed), 1);
}
