//! Membership over UDP gossip with [`chitchat`] (feature `gossip`).
//!
//! chitchat replicates each node's key-value state with Scuttlebutt
//! anti-entropy and detects failures with a phi-accrual detector, which is
//! the model [`Membership`] needs. See DESIGN.md decision D-CLU-1 for the
//! comparison with `foca`.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use chitchat::transport::{Transport, UdpTransport};
use chitchat::{ChitchatConfig, ChitchatHandle, ChitchatId, FailureDetectorConfig};
use tokio::sync::{mpsc, watch};

use crate::membership::{Membership, NodeState};

/// Settings for [`ChitchatMembership`].
#[derive(Clone, Debug)]
pub struct GossipConfig {
    /// This node's ID.
    pub node_id: String,
    /// Nodes gossip only with nodes of the same cluster ID.
    pub cluster_id: String,
    /// UDP address to bind.
    pub listen_addr: SocketAddr,
    /// UDP address other nodes reach this one at.
    pub advertise_addr: SocketAddr,
    /// `host:port` of nodes to contact first.
    pub seeds: Vec<String>,
    /// Time between gossip rounds. Default 500 ms.
    pub gossip_interval: Duration,
    /// How long a dead node's state is kept. Default 1 hour.
    pub dead_node_grace_period: Duration,
}

impl GossipConfig {
    /// Defaults for a node at `addr` (listening and advertised).
    pub fn new(node_id: impl Into<String>, addr: SocketAddr) -> Self {
        Self {
            node_id: node_id.into(),
            cluster_id: "weft".into(),
            listen_addr: addr,
            advertise_addr: addr,
            seeds: Vec::new(),
            gossip_interval: Duration::from_millis(500),
            dead_node_grace_period: Duration::from_secs(3600),
        }
    }
}

/// Why gossip did not start.
#[derive(Debug, thiserror::Error)]
#[error("gossip failed to start: {0}")]
pub struct GossipError(String);

enum Op {
    Set(String, String),
    Delete(String),
}

/// [`Membership`] backed by a running chitchat instance.
pub struct ChitchatMembership {
    node_id: String,
    generation: u64,
    handle: Arc<ChitchatHandle>,
    ops: mpsc::UnboundedSender<Op>,
    /// This node's own keys, applied locally at once so the node's directory
    /// does not wait for a gossip round to see its own sessions.
    own: Arc<Mutex<BTreeMap<String, String>>>,
    live: watch::Receiver<BTreeMap<ChitchatId, chitchat::NodeState>>,
    changes: watch::Sender<u64>,
}

impl std::fmt::Debug for ChitchatMembership {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ChitchatMembership")
            .field("node_id", &self.node_id)
            .finish_non_exhaustive()
    }
}

impl ChitchatMembership {
    /// Starts gossip over UDP.
    pub async fn start(config: GossipConfig) -> Result<Self, GossipError> {
        Self::start_with(config, &UdpTransport).await
    }

    /// Starts gossip over `transport`; tests use chitchat's in-memory
    /// `ChannelTransport`.
    pub async fn start_with(
        config: GossipConfig,
        transport: &dyn Transport,
    ) -> Result<Self, GossipError> {
        let generation = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_millis() as u64);
        let id = ChitchatId::new(config.node_id.clone(), generation, config.advertise_addr);
        let cc = ChitchatConfig {
            chitchat_id: id,
            cluster_id: config.cluster_id,
            extra_cluster_ids: Default::default(),
            gossip_interval: config.gossip_interval,
            listen_addr: config.listen_addr,
            seed_nodes: config.seeds,
            failure_detector_config: FailureDetectorConfig {
                dead_node_grace_period: config.dead_node_grace_period,
                initial_interval: config.gossip_interval,
                ..FailureDetectorConfig::default()
            },
            marked_for_deletion_grace_period: config.dead_node_grace_period,
            catchup_callback: None,
            extra_liveness_predicate: None,
            protocol_version: chitchat::ProtocolVersion::V0,
        };
        let handle = chitchat::spawn_chitchat(cc, Vec::new(), transport)
            .await
            .map_err(|e| GossipError(e.to_string()))?;
        let handle = Arc::new(handle);
        let live = handle.chitchat().lock().await.live_nodes_watcher();
        let (changes, _) = watch::channel(0u64);
        let (ops, mut ops_rx) = mpsc::unbounded_channel::<Op>();

        // Applies own-state changes to chitchat, in order.
        let h = handle.clone();
        tokio::spawn(async move {
            while let Some(op) = ops_rx.recv().await {
                let cc = h.chitchat();
                let mut cc = cc.lock().await;
                let me = cc.self_node_state();
                match op {
                    Op::Set(k, v) => me.set(k, v),
                    Op::Delete(k) => me.delete(&k),
                }
            }
        });
        // Turns live-node updates into change notifications.
        let mut watcher = live.clone();
        let tx = changes.clone();
        tokio::spawn(async move {
            while watcher.changed().await.is_ok() {
                tx.send_modify(|c| *c += 1);
            }
        });
        Ok(Self {
            node_id: config.node_id,
            generation,
            handle,
            ops,
            own: Arc::new(Mutex::new(BTreeMap::new())),
            live,
            changes,
        })
    }

    fn own(&self) -> std::sync::MutexGuard<'_, BTreeMap<String, String>> {
        self.own
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

impl Membership for ChitchatMembership {
    fn node_id(&self) -> &str {
        &self.node_id
    }

    fn set(&self, key: &str, value: &str) {
        let changed = self
            .own()
            .insert(key.to_owned(), value.to_owned())
            .as_deref()
            != Some(value);
        if changed {
            let _ = self.ops.send(Op::Set(key.to_owned(), value.to_owned()));
            self.changes.send_modify(|c| *c += 1);
        }
    }

    fn delete(&self, key: &str) {
        if self.own().remove(key).is_some() {
            let _ = self.ops.send(Op::Delete(key.to_owned()));
            self.changes.send_modify(|c| *c += 1);
        }
    }

    fn live(&self) -> Vec<NodeState> {
        let mut out = vec![NodeState {
            node_id: self.node_id.clone(),
            generation: self.generation,
            values: self.own().clone(),
        }];
        // A node restarted under the same ID may briefly appear twice; keep
        // the newest generation.
        let mut newest: BTreeMap<&str, (u64, &chitchat::NodeState)> = BTreeMap::new();
        let live = self.live.borrow();
        for (id, state) in live.iter() {
            if *id.node_id == *self.node_id {
                continue;
            }
            let e = newest
                .entry(&id.node_id)
                .or_insert((id.generation_id, state));
            if id.generation_id > e.0 {
                *e = (id.generation_id, state);
            }
        }
        for (id, (generation, state)) in newest {
            out.push(NodeState {
                node_id: id.to_owned(),
                generation,
                values: state
                    .key_values()
                    .map(|(k, v)| (k.to_owned(), v.to_owned()))
                    .collect(),
            });
        }
        out
    }

    fn subscribe(&self) -> watch::Receiver<u64> {
        self.changes.subscribe()
    }

    fn leave(&self) {
        let _ = self.handle.initiate_shutdown();
    }
}
