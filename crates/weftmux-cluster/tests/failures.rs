//! Membership changes, failures, and identity (DESIGN.md section 11, "What
//! happens when"; W-CLU-05, W-CLU-07, W-CLU-08).
#![allow(missing_docs, clippy::unwrap_used)]

mod support;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use support::{Cluster, Options, eventually, holders, placed};
use weftmux_cluster::{ClientPool, PoolError, Revocation, TokenError, TokenStatus};

/// Samples every pool's open connections every 10 ms; `min()` is the
/// fewest any pool ever had.
struct Monitor {
    min: Arc<AtomicUsize>,
    task: tokio::task::JoinHandle<()>,
}

impl Monitor {
    fn start(pools: &[ClientPool]) -> Self {
        let pools = pools.to_vec();
        let min = Arc::new(AtomicUsize::new(usize::MAX));
        let m = min.clone();
        let task = tokio::spawn(async move {
            loop {
                for p in &pools {
                    m.fetch_min(p.connections().len(), Ordering::Relaxed);
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        });
        Self { min, task }
    }

    fn min(&self) -> usize {
        self.min.load(Ordering::Relaxed)
    }
}

impl Drop for Monitor {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn clients(c: &Cluster, n: usize) -> Vec<ClientPool> {
    let mut pools = Vec::new();
    for i in 0..n {
        pools.push(c.client(&format!("svc-{}/{}", i % 4, i)).await);
    }
    eventually(30, "every client on 3 nodes", || {
        pools.iter().all(|p| placed(c, p, 3))
    })
    .await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    pools
}

async fn every_route_answers(c: &Cluster) {
    for from in c.nodes.keys() {
        for r in 0..4 {
            let body = c.get(from, &format!("svc-{r}"), "/ok").await;
            assert!(body.is_ok(), "{from} -> svc-{r}: {body:?}");
        }
    }
}

#[tokio::test(start_paused = true)]
async fn draining_a_node_is_make_before_break() {
    let mut c = Cluster::new(5, Options::default()).await;
    let pools = clients(&c, 16).await;
    let monitor = Monitor::start(&pools);
    let victim = holders(&c, &pools[0])[0].clone();
    let held: Vec<bool> = pools
        .iter()
        .map(|p| holders(&c, p).contains(&victim))
        .collect();
    c.drain(&victim, Duration::from_secs(60)).await;
    eventually(30, "every client back on 3 nodes", || {
        pools.iter().all(|p| {
            let h = holders(&c, p);
            h.len() == 3 && !h.contains(&victim)
        })
    })
    .await;
    // Every client the drained node held kept at least two connections:
    // its replacement was dialed before the drained one closed.
    assert!(
        monitor.min() >= 2,
        "a client fell to {} connections",
        monitor.min()
    );
    assert!(held.iter().any(|h| *h));
    every_route_answers(&c).await;
    for p in &pools {
        assert_eq!(p.metrics().full_authentications, 1);
    }
}

#[tokio::test(start_paused = true)]
async fn killing_a_node_never_disconnects_a_client() {
    let mut c = Cluster::new(5, Options::default()).await;
    let pools = clients(&c, 16).await;
    let monitor = Monitor::start(&pools);
    let victim = holders(&c, &pools[0])[0].clone();
    c.kill(&victim);
    assert!(monitor.min() >= 1);
    // Requests keep working while the cluster notices.
    every_route_answers(&c).await;
    eventually(30, "every client back on 3 nodes", || {
        pools.iter().all(|p| {
            let h = holders(&c, p);
            h.len() == 3 && !h.contains(&victim)
        })
    })
    .await;
    assert!(monitor.min() >= 1);
    every_route_answers(&c).await;
    for p in &pools {
        assert_eq!(p.metrics().full_authentications, 1);
    }
    // The node comes back as a new process and takes clients again.
    c.start(&victim);
    c.settle().await;
    eventually(30, "the restarted node holds clients", || {
        pools.iter().any(|p| holders(&c, p).contains(&victim))
    })
    .await;
    assert!(monitor.min() >= 1);
}

#[tokio::test(start_paused = true)]
async fn partition_between_zones() {
    let opts = Options {
        zones: vec!["east", "west"],
        ..Options::default()
    };
    let c = Cluster::new(4, opts).await;
    // Zone spread puts every client on both sides.
    let pools = clients(&c, 8).await;
    let east = ["n0", "n2"];
    let west = ["n1", "n3"];
    c.net.partition(&east, &west);
    c.fabric.partition(&east, &west);
    tokio::time::sleep(Duration::from_secs(5)).await;
    // Each side forwards only to nodes it can reach, and still reaches
    // every client.
    every_route_answers(&c).await;
    for p in &pools {
        assert!(!p.connections().is_empty());
    }
    c.net.heal();
    c.fabric.heal();
    c.settle().await;
    every_route_answers(&c).await;
}

#[tokio::test(start_paused = true)]
async fn reconnect_storm_stays_within_admission_limits() {
    let opts = Options {
        configure: Arc::new(|_, b| b.admission_rate((10, 10))),
        ..Options::default()
    };
    let mut c = Cluster::new(3, opts).await;
    // 3 nodes and pool size 3: every client is on every node, admitted
    // slowly enough to stay under the limit.
    let mut pools = Vec::new();
    for i in 0..24 {
        pools.push(c.client(&format!("svc-{}/{}", i % 4, i)).await);
        tokio::time::sleep(Duration::from_millis(400)).await;
    }
    eventually(30, "every client on 3 nodes", || {
        pools.iter().all(|p| placed(&c, p, 3))
    })
    .await;
    let monitor = Monitor::start(&pools);
    // A restart of one node: 24 clients reconnect at once.
    let start = tokio::time::Instant::now();
    c.kill("n1");
    c.start("n1");
    eventually(60, "every client reconnected", || {
        pools.iter().all(|p| placed(&c, p, 3))
    })
    .await;
    let m = c.node("n1").metrics();
    // The burst of 10, then 10 per second.
    let secs = start.elapsed().as_secs_f64();
    assert!(
        m.admitted as f64 <= 10.0 + 10.0 * secs + 1.0,
        "{} admitted in {secs} s",
        m.admitted
    );
    assert!(
        m.refused_enhance_your_calm >= 1,
        "the storm never hit the limit"
    );
    assert!(monitor.min() >= 1);
    for p in &pools {
        assert_eq!(p.metrics().full_authentications, 1);
    }
}

#[tokio::test(start_paused = true)]
async fn w_clu_05_skewed_node_clocks() {
    let mut c = Cluster::new(3, Options::default()).await;
    let pool = c.client("svc-a/1").await;
    eventually(10, "client on 3 nodes", || placed(&c, &pool, 3)).await;
    // n2 restarts with its clock 2 minutes ahead: tokens from the others
    // are still valid there. Waiting for the cluster to notice n2 is gone
    // means the client's freshest token comes from n0 or n1.
    c.kill("n2");
    tokio::time::sleep(Duration::from_secs(3)).await;
    c.skew.insert("n2".into(), 120);
    c.start("n2");
    c.settle().await;
    eventually(20, "client back on n2", || placed(&c, &pool, 3)).await;
    assert_eq!(pool.metrics().full_authentications, 1);

    // n2 again, 11 minutes ahead: past the 10-minute lifetime plus 30 s of
    // skew, the token is expired there. The client authenticates in full
    // on that one node and keeps working.
    c.kill("n2");
    tokio::time::sleep(Duration::from_secs(3)).await;
    c.skew.insert("n2".into(), 660);
    c.start("n2");
    c.settle().await;
    eventually(20, "client back on n2", || placed(&c, &pool, 3)).await;
    let seen = c.admit.tokens.lock().unwrap().clone();
    assert!(
        seen.contains(&TokenStatus::Invalid(TokenError::Expired)),
        "{seen:?}"
    );
    assert_eq!(c.get("n2", "svc-a", "/x").await.unwrap(), "svc-a/1 /x");
}

#[tokio::test(start_paused = true)]
async fn w_clu_08_duplicate_client_ids_displace_the_older_session() {
    let c = Cluster::new(3, Options::default()).await;
    let old = c.client("svc-d/1").await;
    eventually(10, "old on 3 nodes", || holders(&c, &old).len() == 3).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    let new = c.client("svc-d/1").await;
    let err = tokio::time::timeout(Duration::from_secs(10), old.closed())
        .await
        .unwrap();
    assert_eq!(err, PoolError::Displaced);
    eventually(10, "new on 3 nodes, old gone", || {
        holders(&c, &new).len() == 3 && holders(&c, &old).is_empty()
    })
    .await;
    // The displaced pool does not come back.
    tokio::time::sleep(Duration::from_secs(5)).await;
    assert!(holders(&c, &old).is_empty());
    assert!(old.connections().is_empty());
    for from in ["n0", "n1", "n2"] {
        assert_eq!(c.get(from, "svc-d", "/who").await.unwrap(), "svc-d/1 /who");
    }
    let displaced: u64 = c
        .nodes
        .values()
        .map(|n| n.metrics().sessions_displaced)
        .sum();
    assert!(displaced >= 1);
}

/// Two processes with one client ID starting at the same instant: their
/// sessions tie on first admission, and every node must still pick the same
/// winner, so exactly one survives (found by CI: both were displaced).
#[tokio::test(start_paused = true)]
async fn w_clu_08_simultaneous_sessions_leave_exactly_one() {
    for _ in 0..5 {
        let c = Cluster::new(3, Options::default()).await;
        let (a, b) = tokio::join!(c.client("svc-d/1"), c.client("svc-d/1"));
        tokio::time::sleep(Duration::from_secs(5)).await;
        let alive: Vec<&ClientPool> = [&a, &b]
            .into_iter()
            .filter(|p| !holders(&c, p).is_empty())
            .collect();
        assert_eq!(
            alive.len(),
            1,
            "a {:?}, b {:?}",
            holders(&c, &a),
            holders(&c, &b)
        );
        eventually(10, "winner on 3 nodes", || placed(&c, alive[0], 3)).await;
        let winner = alive[0].session_id();
        let loser = if a.session_id() == winner { &b } else { &a };
        // Ties break on the larger session ID.
        assert!(winner > loser.session_id());
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(1), loser.closed())
                .await
                .unwrap(),
            PoolError::Displaced
        );
    }
}

#[tokio::test(start_paused = true)]
async fn w_clu_08_shared_ids_allowed_when_configured() {
    let opts = Options {
        configure: Arc::new(|_, b| {
            b.duplicate_client_ids(weftmux_cluster::DuplicateClientIds::Allow)
        }),
        ..Options::default()
    };
    let c = Cluster::new(3, opts).await;
    let a = c.client("svc-d/1").await;
    let b = c.client("svc-d/1").await;
    eventually(10, "both on 3 nodes", || {
        holders(&c, &a).len() == 3 && holders(&c, &b).len() == 3
    })
    .await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(holders(&c, &a).len(), 3);
}

#[tokio::test(start_paused = true)]
async fn w_clu_07_revocation_closes_everywhere_within_seconds() {
    let c = Cluster::new(3, Options::default()).await;
    let revoked = c.client("svc-r/1").await;
    let other = c.client("svc-r/2").await;
    eventually(10, "both on 3 nodes", || {
        holders(&c, &revoked).len() == 3 && holders(&c, &other).len() == 3
    })
    .await;
    tokio::time::sleep(Duration::from_millis(500)).await;

    c.node("n0")
        .revoke(Revocation::client("svc-r/1"), "credentials rotated");
    eventually(3, "revoked client gone from every node", || {
        holders(&c, &revoked).is_empty()
    })
    .await;
    // It keeps trying, but its token is refused everywhere.
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert!(holders(&c, &revoked).is_empty());
    assert_eq!(holders(&c, &other).len(), 3);
    for from in ["n0", "n1", "n2"] {
        assert_eq!(c.get(from, "svc-r", "/x").await.unwrap(), "svc-r/2 /x");
    }
    let enforced: u64 = c
        .nodes
        .values()
        .map(|n| n.metrics().revocations_enforced)
        .sum();
    assert_eq!(enforced, 3);
    // The entry outlives the node that issued it.
    let mut c = c;
    c.kill("n0");
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert!(holders(&c, &revoked).is_empty());

    // Lifted: the client comes back.
    c.node("n1").lift(Revocation::client("svc-r/1"));
    eventually(20, "revoked client back", || {
        !holders(&c, &revoked).is_empty()
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn w_clu_07_revoking_one_session() {
    let c = Cluster::new(3, Options::default()).await;
    let pool = c.client("svc-r/1").await;
    eventually(10, "on 3 nodes", || placed(&c, &pool, 3)).await;
    c.node("n2")
        .revoke(Revocation::session(pool.session_id()), "stolen token");
    eventually(3, "session gone", || holders(&c, &pool).is_empty()).await;
    // A new process with the same client ID is a new session.
    let fresh = c.client("svc-r/1").await;
    eventually(10, "fresh session on 3 nodes", || {
        holders(&c, &fresh).len() == 3
    })
    .await;
}
