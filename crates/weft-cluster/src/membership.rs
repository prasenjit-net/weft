//! Cluster membership behind a trait (DESIGN.md section 11, "Directory and
//! forwarding").
//!
//! Every node owns a small key-value state that membership replicates to
//! every other node, and membership reports which nodes are alive. That is
//! all the directory needs, so gossip ([`ChitchatMembership`], feature
//! `gossip`) can be replaced by Kubernetes endpoints, etcd, or the in-process
//! [`MemoryNetwork`] used by tests.
//!
//! [`ChitchatMembership`]: crate::gossip::ChitchatMembership

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use tokio::sync::watch;
use tokio::time::Instant;

/// One live node's replicated state.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NodeState {
    /// The node's ID.
    pub node_id: String,
    /// Increases every time the node process starts.
    pub generation: u64,
    /// The node's published keys.
    pub values: BTreeMap<String, String>,
}

/// Replicates each node's key-value state and reports live nodes.
pub trait Membership: Send + Sync + 'static {
    /// This node's ID.
    fn node_id(&self) -> &str;
    /// Sets a key in this node's state.
    fn set(&self, key: &str, value: &str);
    /// Removes a key from this node's state.
    fn delete(&self, key: &str);
    /// The live nodes' latest known states, this node's included.
    fn live(&self) -> Vec<NodeState>;
    /// A counter that changes whenever [`Membership::live`] may have.
    fn subscribe(&self) -> watch::Receiver<u64>;
    /// Stops taking part, best effort.
    fn leave(&self) {}
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

// ===================================================================== sim

/// An in-process gossip network for tests (DESIGN.md section 12,
/// "Cluster"): nodes exchange state every `interval`, a node not heard
/// from for `failure_timeout` is dead to its viewer, and links can be cut
/// to make views diverge.
#[derive(Clone)]
pub struct MemoryNetwork {
    inner: Arc<Mutex<Net>>,
}

impl std::fmt::Debug for MemoryNetwork {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MemoryNetwork").finish_non_exhaustive()
    }
}

struct Net {
    interval: Duration,
    failure_timeout: Duration,
    nodes: BTreeMap<String, SimNode>,
    /// Ordered pairs (from, to) whose gossip is dropped.
    cut: HashSet<(String, String)>,
    ticking: bool,
}

struct SimNode {
    generation: u64,
    alive: bool,
    own: BTreeMap<String, String>,
    version: u64,
    heard: HashMap<String, Heard>,
    notify: watch::Sender<u64>,
    last_live: Vec<(String, u64, u64)>,
}

struct Heard {
    generation: u64,
    version: u64,
    values: BTreeMap<String, String>,
    at: Instant,
}

impl MemoryNetwork {
    /// A network that gossips every `interval` and declares a node dead
    /// after `failure_timeout` without news.
    pub fn new(interval: Duration, failure_timeout: Duration) -> Self {
        Self {
            inner: Arc::new(Mutex::new(Net {
                interval,
                failure_timeout,
                nodes: BTreeMap::new(),
                cut: HashSet::new(),
                ticking: false,
            })),
        }
    }

    /// Joins (or rejoins, with a new generation) as `node_id`. Must be
    /// called inside a tokio runtime.
    pub fn join(&self, node_id: &str) -> MemoryMembership {
        let mut net = lock(&self.inner);
        let generation = net.nodes.get(node_id).map_or(1, |n| n.generation + 1);
        let (notify, _) = watch::channel(0);
        net.nodes.insert(
            node_id.to_owned(),
            SimNode {
                generation,
                alive: true,
                own: BTreeMap::new(),
                version: 0,
                heard: HashMap::new(),
                notify,
                last_live: Vec::new(),
            },
        );
        if !net.ticking {
            net.ticking = true;
            let weak = Arc::downgrade(&self.inner);
            let interval = net.interval;
            tokio::spawn(tick_loop(weak, interval));
        }
        MemoryMembership {
            net: self.clone(),
            node_id: node_id.to_owned(),
            generation,
        }
    }

    /// Stops `node_id` gossiping, as if its process died. Other nodes
    /// declare it dead after `failure_timeout`.
    pub fn kill(&self, node_id: &str) {
        if let Some(n) = lock(&self.inner).nodes.get_mut(node_id) {
            n.alive = false;
        }
    }

    /// Drops gossip in both directions between every node of `a` and every
    /// node of `b`.
    pub fn partition(&self, a: &[&str], b: &[&str]) {
        let mut net = lock(&self.inner);
        for x in a {
            for y in b {
                net.cut.insert(((*x).to_owned(), (*y).to_owned()));
                net.cut.insert(((*y).to_owned(), (*x).to_owned()));
            }
        }
    }

    /// Drops gossip from `from` to `to` only, so `to` sees a stale view.
    pub fn cut_one_way(&self, from: &str, to: &str) {
        lock(&self.inner)
            .cut
            .insert((from.to_owned(), to.to_owned()));
    }

    /// Restores every link.
    pub fn heal(&self) {
        lock(&self.inner).cut.clear();
    }

    /// Runs one gossip round now.
    pub fn round(&self) {
        tick(&mut lock(&self.inner), Instant::now());
    }
}

async fn tick_loop(net: Weak<Mutex<Net>>, interval: Duration) {
    loop {
        tokio::time::sleep(interval).await;
        let Some(net) = net.upgrade() else { return };
        tick(&mut lock(&net), Instant::now());
    }
}

/// One node's state as a gossip round copies it.
type Published = (String, u64, u64, bool, BTreeMap<String, String>);

fn tick(net: &mut Net, now: Instant) {
    let snapshot: Vec<Published> = net
        .nodes
        .iter()
        .map(|(id, n)| (id.clone(), n.generation, n.version, n.alive, n.own.clone()))
        .collect();
    let timeout = net.failure_timeout;
    let ids: Vec<String> = net.nodes.keys().cloned().collect();
    for viewer in ids {
        let cut = &net.cut;
        let Some(v) = net.nodes.get_mut(&viewer) else {
            continue;
        };
        if !v.alive {
            continue;
        }
        for (id, generation, version, alive, own) in &snapshot {
            if *id == viewer || !alive || cut.contains(&(id.clone(), viewer.clone())) {
                continue;
            }
            let h = v.heard.entry(id.clone()).or_insert_with(|| Heard {
                generation: 0,
                version: u64::MAX,
                values: BTreeMap::new(),
                at: now,
            });
            if h.generation != *generation || h.version != *version {
                h.generation = *generation;
                h.version = *version;
                h.values = own.clone();
            }
            h.at = now;
        }
        let live = live_signature(v, &viewer, now, timeout);
        if live != v.last_live {
            v.last_live = live;
            v.notify.send_modify(|c| *c += 1);
        }
    }
}

fn live_signature(
    v: &SimNode,
    viewer: &str,
    now: Instant,
    timeout: Duration,
) -> Vec<(String, u64, u64)> {
    let mut out: Vec<(String, u64, u64)> = v
        .heard
        .iter()
        .filter(|(_, h)| now.duration_since(h.at) < timeout)
        .map(|(id, h)| (id.clone(), h.generation, h.version))
        .collect();
    out.push((viewer.to_owned(), v.generation, v.version));
    out.sort();
    out
}

/// One node's view of a [`MemoryNetwork`].
#[derive(Debug)]
pub struct MemoryMembership {
    net: MemoryNetwork,
    node_id: String,
    generation: u64,
}

impl MemoryMembership {
    fn with_self<R>(&self, f: impl FnOnce(&mut SimNode) -> R) -> Option<R> {
        let mut net = lock(&self.net.inner);
        net.nodes
            .get_mut(&self.node_id)
            .filter(|n| n.generation == self.generation)
            .map(f)
    }

    fn changed(n: &mut SimNode) {
        n.version += 1;
        n.notify.send_modify(|c| *c += 1);
    }
}

impl Membership for MemoryMembership {
    fn node_id(&self) -> &str {
        &self.node_id
    }

    fn set(&self, key: &str, value: &str) {
        self.with_self(|n| {
            if n.own.get(key).map(String::as_str) != Some(value) {
                n.own.insert(key.to_owned(), value.to_owned());
                Self::changed(n);
            }
        });
    }

    fn delete(&self, key: &str) {
        self.with_self(|n| {
            if n.own.remove(key).is_some() {
                Self::changed(n);
            }
        });
    }

    fn live(&self) -> Vec<NodeState> {
        let net = lock(&self.net.inner);
        let Some(me) = net.nodes.get(&self.node_id) else {
            return Vec::new();
        };
        let now = Instant::now();
        let mut out = vec![NodeState {
            node_id: self.node_id.clone(),
            generation: me.generation,
            values: me.own.clone(),
        }];
        for (id, h) in &me.heard {
            if now.duration_since(h.at) < net.failure_timeout {
                out.push(NodeState {
                    node_id: id.clone(),
                    generation: h.generation,
                    values: h.values.clone(),
                });
            }
        }
        out
    }

    fn subscribe(&self) -> watch::Receiver<u64> {
        self.with_self(|n| n.notify.subscribe())
            .unwrap_or_else(|| watch::channel(0).1)
    }

    fn leave(&self) {
        self.with_self(|n| n.alive = false);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ids(m: &MemoryMembership) -> Vec<String> {
        let mut v: Vec<String> = m.live().into_iter().map(|s| s.node_id).collect();
        v.sort();
        v
    }

    #[tokio::test(start_paused = true)]
    async fn state_spreads_and_dead_nodes_drop_out() {
        let net = MemoryNetwork::new(Duration::from_millis(100), Duration::from_secs(1));
        let a = net.join("a");
        let b = net.join("b");
        let c = net.join("c");
        a.set("k", "v1");
        tokio::time::sleep(Duration::from_millis(150)).await;
        assert_eq!(ids(&b), ["a", "b", "c"]);
        let seen = b.live().into_iter().find(|s| s.node_id == "a").unwrap();
        assert_eq!(seen.values.get("k").map(String::as_str), Some("v1"));

        let mut changes = b.subscribe();
        changes.borrow_and_update();
        net.kill("c");
        tokio::time::sleep(Duration::from_millis(1200)).await;
        assert!(changes.has_changed().unwrap());
        assert_eq!(ids(&b), ["a", "b"]);

        net.partition(&["a"], &["b"]);
        tokio::time::sleep(Duration::from_millis(1200)).await;
        assert_eq!(ids(&a), ["a"]);
        assert_eq!(ids(&b), ["b"]);
        net.heal();
        tokio::time::sleep(Duration::from_millis(150)).await;
        assert_eq!(ids(&a), ["a", "b"]);

        // A restarted node has a new generation and fresh state.
        let c2 = net.join("c");
        tokio::time::sleep(Duration::from_millis(150)).await;
        let seen = a.live().into_iter().find(|s| s.node_id == "c").unwrap();
        assert_eq!(seen.generation, 2);
        drop((c, c2));
    }
}
