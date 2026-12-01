//! Placement: shared vectors, versioned algorithms, and the client's view
//! agreement rule (DESIGN.md section 11; W-CLU-00 to W-CLU-04, W-CLU-12).
#![allow(missing_docs, clippy::unwrap_used)]

mod support;

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use support::{Cluster, Options, eventually, holders, placed};
use weftmux_cluster::placement::{self, Candidate, TEST_VERSION_2};

/// Parses `spec/vectors/placement.txt`: `[id]` then `key value` lines.
fn vectors() -> Vec<(String, Vec<(String, String)>)> {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../spec/vectors/placement.txt");
    let text = std::fs::read_to_string(path).unwrap();
    let mut out: Vec<(String, Vec<(String, String)>)> = Vec::new();
    for line in text.lines().map(str::trim) {
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        if let Some(id) = line.strip_prefix('[').and_then(|l| l.strip_suffix(']')) {
            out.push((id.to_owned(), Vec::new()));
            continue;
        }
        let (k, v) = line.split_once(' ').unwrap();
        out.last_mut().unwrap().1.push((k.to_owned(), v.to_owned()));
    }
    out
}

#[test]
fn w_clu_00_placement_vectors() {
    let all = vectors();
    assert_eq!(all.len(), 6);
    for (id, lines) in all {
        let get = |k: &str| {
            lines
                .iter()
                .find(|(key, _)| key == k)
                .map(|(_, v)| v.as_str())
                .unwrap()
        };
        let cands: Vec<Candidate> = lines
            .iter()
            .filter(|(k, _)| k == "node")
            .map(|(_, v)| {
                let f: Vec<&str> = v.split(' ').collect();
                Candidate {
                    node_id: f[0].into(),
                    zone: f[1].into(),
                    capacity: f[2].parse().unwrap(),
                    address: String::new(),
                    tls_name: String::new(),
                }
            })
            .collect();
        let version: u8 = get("version").parse().unwrap();
        let pool: usize = get("pool").parse().unwrap();
        let placed: Vec<&str> = placement::place(version, get("client"), &cands, pool)
            .iter()
            .map(|c| c.node_id.as_str())
            .collect();
        assert_eq!(placed.join(" "), get("placement"), "{id}");
        let view: String = placement::view_id(version, &cands)
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect();
        assert_eq!(view, get("view"), "{id}");
        // The candidate order does not matter.
        let mut reversed = cands.clone();
        reversed.reverse();
        assert_eq!(
            placement::view_id(version, &reversed),
            placement::view_id(version, &cands)
        );
    }
}

/// The candidates the test cluster's nodes publish.
fn candidates(ids: &[&str], zones: &[&str]) -> Vec<Candidate> {
    ids.iter()
        .map(|id| {
            let idx: usize = id.trim_start_matches('n').parse().unwrap();
            Candidate {
                node_id: (*id).into(),
                zone: zones[idx % zones.len()].into(),
                capacity: 1,
                address: format!("{id}:client"),
                tls_name: (*id).into(),
            }
        })
        .collect()
}

#[tokio::test(start_paused = true)]
async fn w_clu_04_rolling_upgrade_of_the_placement_algorithm() {
    let versions: Arc<Mutex<HashMap<String, Vec<u8>>>> = Arc::new(Mutex::new(
        [("n0", vec![1, 2]), ("n1", vec![1, 2]), ("n2", vec![1])]
            .into_iter()
            .map(|(k, v)| (k.to_owned(), v))
            .collect(),
    ));
    let v2 = versions.clone();
    let opts = Options {
        configure: Arc::new(move |id, b| b.placement_versions(v2.lock().unwrap()[id].clone())),
        ..Options::default()
    };
    let mut c = Cluster::new(3, opts).await;
    let pool = c.client("svc-a/1").await;
    eventually(10, "client on 3 nodes", || placed(&c, &pool, 3)).await;
    let cands = candidates(&["n0", "n1", "n2"], &c.opts.zones);
    let v1 = placement::view_id(1, &cands);
    // n2 only knows version 1, so every node computes with it.
    assert!(pool.connections().iter().all(|p| p.view_id == Some(v1)));

    // Upgrade n2: once every node supports 2, all switch together.
    versions.lock().unwrap().insert("n2".into(), vec![1, 2]);
    c.kill("n2");
    c.start("n2");
    c.settle().await;
    let v2 = placement::view_id(TEST_VERSION_2, &cands);
    eventually(20, "every connection on version 2", || {
        let conns = pool.connections();
        conns.len() == 3 && conns.iter().all(|p| p.view_id == Some(v2))
    })
    .await;
    assert_eq!(pool.metrics().full_authentications, 1);
}

#[tokio::test(start_paused = true)]
async fn w_clu_12_one_node_alone_does_not_move_the_client() {
    let opts = Options {
        dwell: Duration::from_secs(5),
        ..Options::default()
    };
    let c = Cluster::new(4, opts).await;
    let pool = c.client("svc-a/1").await;
    eventually(10, "client on 3 nodes", || placed(&c, &pool, 3)).await;
    let before = holders(&c, &pool);
    let (x, y) = (before[0].clone(), before[1].clone());

    // x stops hearing y, so x alone computes a placement without y.
    c.net.cut_one_way(&y, &x);
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert!(pool.metrics().view_disagreements >= 1);
    assert_eq!(pool.metrics().placement_changes, 0);
    assert_eq!(holders(&c, &pool), before);
    c.net.heal();
    tokio::time::sleep(Duration::from_secs(5)).await;
    assert_eq!(pool.metrics().placement_changes, 0);
    assert_eq!(holders(&c, &pool), before);

    // A report that stands unchanged for placement_dwell is adopted alone:
    // the client dials the node x placed instead of y. y still places
    // itself, so it keeps serving the client until views agree again; a
    // node releases a client only by its own view.
    let w = c
        .nodes
        .keys()
        .find(|n| !before.contains(n))
        .unwrap()
        .clone();
    c.net.cut_one_way(&y, &x);
    eventually(20, "client follows x after the dwell", || {
        pool.metrics().placement_changes >= 1 && holders(&c, &pool).contains(&w)
    })
    .await;
    assert!(holders(&c, &pool).contains(&y));
    c.net.heal();
    eventually(30, "client back on its placement", || {
        holders(&c, &pool) == before
    })
    .await;
    assert_eq!(pool.metrics().full_authentications, 1);
}

#[tokio::test(start_paused = true)]
async fn w_clu_12_a_joining_node_moves_one_connection_of_some_clients() {
    let mut c = Cluster::new(3, Options::default()).await;
    let mut pools = Vec::new();
    for i in 0..12 {
        pools.push(c.client(&format!("svc-{i}/1")).await);
    }
    eventually(20, "every client on 3 nodes", || {
        pools.iter().all(|p| placed(&c, p, 3))
    })
    .await;
    let before: Vec<Vec<String>> = pools.iter().map(|p| holders(&c, p)).collect();
    c.start("n3");
    c.settle().await;
    let all = ["n0", "n1", "n2", "n3"];
    let cands = candidates(&all, &c.opts.zones);
    let expected: Vec<Vec<String>> = (0..12)
        .map(|i| {
            let mut v: Vec<String> = placement::place(1, &format!("svc-{i}/1"), &cands, 3)
                .iter()
                .map(|c| c.node_id.clone())
                .collect();
            v.sort();
            v
        })
        .collect();
    eventually(30, "every client on its new placement", || {
        pools
            .iter()
            .zip(&expected)
            .all(|(p, e)| holders(&c, p) == *e)
    })
    .await;
    let mut moved = 0;
    for (b, e) in before.iter().zip(&expected) {
        let changed = b.iter().filter(|n| !e.contains(n)).count();
        assert!(changed <= 1, "{b:?} -> {e:?}");
        moved += changed;
    }
    assert!(moved >= 1, "no client moved to the new node");
    for p in &pools {
        assert_eq!(p.metrics().full_authentications, 1);
    }
}
