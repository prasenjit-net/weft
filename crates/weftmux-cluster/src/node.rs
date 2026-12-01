//! A cluster node (DESIGN.md section 11): admits clients, publishes them in
//! the directory, keeps their placements current, and forwards requests to
//! whichever node holds a route's clients.

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::io;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use tokio::sync::watch;
use tokio::task::AbortHandle;
use tokio::time::Instant;
use weftmux_core::admission::{self, Arrival, PlacementEntry, PlacementUpdate};
use weftmux_core::{Config, ErrorCode, Handle, MemoryBudget};
use weftmux_proto::admission::{MAX_PLACEMENT_ENTRIES, Placement};

use crate::admit::{Admission, Admit, DynAdmit, Hello, RouteKey, TokenStatus, TransportIdentity};
use crate::directory::{Directory, Hold, NodeInfo, NodeStatus};
use crate::membership::Membership;
use crate::metrics::{Counters, NodeMetrics};
use crate::placement::{self, Candidate, SUPPORTED_VERSIONS};
use crate::revoke::{Entry, LIFT_KEEP, Revocation};
use crate::token::{Clock, ClusterKey, JoinTokens, SystemClock, TokenSubject, unix_ms};
use crate::util::{Backoff, DialFn, Io, TokenBucket, dial_fn};

/// The HELLO version this node speaks.
const HELLO_VERSION: u8 = 1;
/// Pause after a membership change before rebuilding the directory, so a
/// burst of updates costs one rebuild.
const DEBOUNCE: Duration = Duration::from_millis(20);
/// Memory use above which a node stops admitting clients (after `FULL_FOR`),
/// and below which it starts again (DESIGN.md section 10, "Admission").
const FULL_ABOVE: f64 = 0.9;
const FULL_FOR: Duration = Duration::from_secs(10);
const ACCEPT_BELOW: f64 = 0.8;

/// What to do when two live sessions share a client ID.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum DuplicateClientIds {
    /// The session first admitted most recently wins; the other is closed
    /// with `SESSION_DISPLACED` (the default).
    #[default]
    Displace,
    /// Allow it, for deployments that share a client ID on purpose.
    Allow,
}

/// Every setting of a node. Build one with [`Node::builder`].
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct NodeConfig {
    /// This node's ID; peer links compare IDs to decide who dials.
    pub node_id: String,
    /// Failure zone; placements spread across zones first.
    pub zone: String,
    /// Relative weight in placement. 0 takes no clients. Default 1.
    pub capacity: u32,
    /// Direct client address (`host:port`) sent in PLACEMENT.
    pub client_address: String,
    /// TLS server name for the direct address.
    pub tls_name: String,
    /// Internal address peers dial for peer links.
    pub peer_address: String,
    /// Nodes per client instance. Default 3.
    pub pool_size: usize,
    /// Join-token lifetime. Default 10 minutes.
    pub join_token_ttl: Duration,
    /// Clock allowance on join-token expiry. Default 30 s.
    pub token_skew: Duration,
    /// Attempts per request before 502 or 503. Default 2.
    pub forward_attempts: u32,
    /// Body bytes kept to replay a refused forward. Default 64 KiB.
    pub replay_buffer: usize,
    /// Time until a response head. Default 60 s.
    pub request_timeout: Duration,
    /// How much busier a local holder may be before a remote one wins.
    /// Default 0.25.
    pub local_slack: f64,
    /// Peer links per node pair. Default 4.
    pub max_peer_links: usize,
    /// Client admissions per second, and the burst. Default 200 and 1,000.
    pub admission_rate: (u32, u32),
    /// Close clients that do not set `FEATURES.ADMISSION`. Default off.
    pub require_admission: bool,
    /// Re-run `Admit` for every open connection this often. Default off.
    pub revalidate_interval: Option<Duration>,
    /// Two live sessions with one client ID. Default displace the older.
    pub duplicate_client_ids: DuplicateClientIds,
    /// How often the node checks timers, publishes load, and refreshes
    /// tokens. Default 1 s.
    pub tick: Duration,
    /// Placement versions advertised. Test-only override.
    #[doc(hidden)]
    pub placement_versions: Vec<u8>,
}

impl NodeConfig {
    fn new(node_id: String) -> Self {
        Self {
            client_address: node_id.clone(),
            tls_name: node_id.clone(),
            peer_address: node_id.clone(),
            node_id,
            zone: "default".into(),
            capacity: 1,
            pool_size: 3,
            join_token_ttl: Duration::from_secs(600),
            token_skew: Duration::from_secs(30),
            forward_attempts: 2,
            replay_buffer: 64 * 1024,
            request_timeout: Duration::from_secs(60),
            local_slack: 0.25,
            max_peer_links: 4,
            admission_rate: (200, 1000),
            require_admission: false,
            revalidate_interval: None,
            duplicate_client_ids: DuplicateClientIds::Displace,
            tick: Duration::from_secs(1),
            placement_versions: SUPPORTED_VERSIONS.to_vec(),
        }
    }
}

/// The default memory budget: half the container's memory limit (cgroup v2
/// or v1), or 4 GiB if none is found (DESIGN.md section 10).
pub fn default_memory_budget() -> usize {
    const FALLBACK: usize = 4 << 30;
    let limit = [
        "/sys/fs/cgroup/memory.max",
        "/sys/fs/cgroup/memory/memory.limit_in_bytes",
    ]
    .iter()
    .filter_map(|p| std::fs::read_to_string(p).ok())
    .filter_map(|s| s.trim().parse::<u64>().ok())
    // cgroup v1 reports "no limit" as a huge number.
    .find(|&n| n > 0 && n < (1 << 50));
    limit.map_or(FALLBACK, |n| (n / 2).min(usize::MAX as u64) as usize)
}

/// Client-connection defaults on a node (DESIGN.md section 10): a 4 MiB
/// connection window, a 4 MiB send buffer, and 8 compressed streams.
pub fn client_config(budget: &MemoryBudget) -> Config {
    #[allow(clippy::expect_used)]
    Config::builder()
        .initial_connection_window(4 << 20)
        .send_buffer_limit(4 << 20)
        .max_compressed_streams(8)
        .max_decoding_streams(8)
        .memory_budget(budget.clone())
        .build()
        .expect("valid client defaults")
}

/// Peer-link defaults (DESIGN.md section 11, "Peer links"): 10,000 streams,
/// a 1 MiB stream window, a 64 MiB connection window, compression off.
pub fn peer_config(budget: &MemoryBudget) -> Config {
    #[allow(clippy::expect_used)]
    Config::builder()
        .max_concurrent_streams(10_000)
        .initial_stream_window(1 << 20)
        .initial_connection_window(64 << 20)
        .compression(false)
        .accept_queue(4096)
        .max_pending_opens(10_000)
        .memory_budget(budget.clone())
        .build()
        .expect("valid peer defaults")
}

/// Builds a [`Node`].
pub struct NodeBuilder {
    cfg: NodeConfig,
    membership: Option<Arc<dyn Membership>>,
    key: Option<ClusterKey>,
    admit: Option<Arc<dyn DynAdmit>>,
    clock: Arc<dyn Clock>,
    dialer: Option<DialFn>,
    budget: Option<MemoryBudget>,
    client_config: Option<Config>,
    peer_config: Option<Config>,
    inject: Option<Inject>,
}

/// Adds trace context to forwarded request headers.
pub(crate) type Inject = Arc<dyn Fn(&mut http::HeaderMap) + Send + Sync>;

impl std::fmt::Debug for NodeBuilder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NodeBuilder")
            .field("cfg", &self.cfg)
            .finish_non_exhaustive()
    }
}

/// Why a node could not start.
#[derive(Debug, thiserror::Error)]
pub enum BuildError {
    /// A required setting is missing.
    #[error("missing {0}")]
    Missing(&'static str),
    /// A setting is out of range.
    #[error("invalid {0}")]
    Invalid(&'static str),
}

macro_rules! cfg_setters {
    ($($(#[$doc:meta])* $name:ident: $ty:ty),* $(,)?) => {
        impl NodeBuilder {
            $(
                $(#[$doc])*
                #[must_use]
                pub fn $name(mut self, value: $ty) -> Self {
                    self.cfg.$name = value;
                    self
                }
            )*
        }
    };
}

cfg_setters! {
    /// See [`NodeConfig::capacity`].
    capacity: u32,
    /// See [`NodeConfig::pool_size`].
    pool_size: usize,
    /// See [`NodeConfig::join_token_ttl`].
    join_token_ttl: Duration,
    /// See [`NodeConfig::token_skew`].
    token_skew: Duration,
    /// See [`NodeConfig::forward_attempts`].
    forward_attempts: u32,
    /// See [`NodeConfig::replay_buffer`].
    replay_buffer: usize,
    /// See [`NodeConfig::request_timeout`].
    request_timeout: Duration,
    /// See [`NodeConfig::local_slack`].
    local_slack: f64,
    /// See [`NodeConfig::max_peer_links`].
    max_peer_links: usize,
    /// See [`NodeConfig::admission_rate`].
    admission_rate: (u32, u32),
    /// See [`NodeConfig::require_admission`].
    require_admission: bool,
    /// See [`NodeConfig::revalidate_interval`].
    revalidate_interval: Option<Duration>,
    /// See [`NodeConfig::duplicate_client_ids`].
    duplicate_client_ids: DuplicateClientIds,
    /// See [`NodeConfig::tick`].
    tick: Duration,
    /// Test-only: placement versions advertised.
    #[doc(hidden)]
    placement_versions: Vec<u8>,
}

impl NodeBuilder {
    /// See [`NodeConfig::zone`].
    #[must_use]
    pub fn zone(mut self, zone: impl Into<String>) -> Self {
        self.cfg.zone = zone.into();
        self
    }

    /// See [`NodeConfig::peer_address`].
    #[must_use]
    pub fn peer_address(mut self, address: impl Into<String>) -> Self {
        self.cfg.peer_address = address.into();
        self
    }

    /// Direct client address and its TLS name, sent in PLACEMENT.
    #[must_use]
    pub fn client_address(
        mut self,
        address: impl Into<String>,
        tls_name: impl Into<String>,
    ) -> Self {
        self.cfg.client_address = address.into();
        self.cfg.tls_name = tls_name.into();
        self
    }

    /// The membership implementation; required.
    #[must_use]
    pub fn membership(mut self, m: impl Membership) -> Self {
        self.membership = Some(Arc::new(m));
        self
    }

    /// The key that signs join tokens, shared by every node; required.
    #[must_use]
    pub fn cluster_key(mut self, key: ClusterKey) -> Self {
        self.key = Some(key);
        self
    }

    /// The admission hook; required.
    #[must_use]
    pub fn admit(mut self, admit: impl Admit) -> Self {
        self.admit = Some(Arc::new(admit));
        self
    }

    /// Where the node reads the time (join tokens, session times).
    #[must_use]
    pub fn clock(mut self, clock: impl Clock) -> Self {
        self.clock = Arc::new(clock);
        self
    }

    /// Dials a peer link: `(node ID, peer address)` to a transport with
    /// the cluster's mTLS identity. Without it, this node only accepts
    /// peer links.
    #[must_use]
    pub fn peer_dialer<F, Fut, I>(mut self, f: F) -> Self
    where
        F: Fn(String, String) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = io::Result<I>> + Send + 'static,
        I: Io,
    {
        self.dialer = Some(dial_fn(f));
        self
    }

    /// The memory budget shared by every connection of this node. Default
    /// [`default_memory_budget`].
    #[must_use]
    pub fn memory_budget(mut self, budget: MemoryBudget) -> Self {
        self.budget = Some(budget);
        self
    }

    /// Settings for client connections. Default [`client_config`].
    #[must_use]
    pub fn client_config(mut self, config: Config) -> Self {
        self.client_config = Some(config);
        self
    }

    /// Settings for peer links. Default [`peer_config`].
    #[must_use]
    pub fn peer_config(mut self, config: Config) -> Self {
        self.peer_config = Some(config);
        self
    }

    /// Called on every forwarded request's headers, to inject the forward
    /// span's trace context (for example with an OpenTelemetry propagator).
    #[must_use]
    pub fn inject_trace_context(
        mut self,
        f: impl Fn(&mut http::HeaderMap) + Send + Sync + 'static,
    ) -> Self {
        self.inject = Some(Arc::new(f));
        self
    }

    /// Starts the node's background tasks. Call inside a tokio runtime.
    pub fn start(self) -> Result<Node, BuildError> {
        let membership = self.membership.ok_or(BuildError::Missing("membership"))?;
        let key = self.key.ok_or(BuildError::Missing("cluster_key"))?;
        let admit = self.admit.ok_or(BuildError::Missing("admit"))?;
        let cfg = self.cfg;
        if membership.node_id() != cfg.node_id {
            return Err(BuildError::Invalid(
                "membership node ID differs from node_id",
            ));
        }
        if cfg.pool_size == 0 || cfg.forward_attempts == 0 || cfg.max_peer_links == 0 {
            return Err(BuildError::Invalid(
                "pool_size, forward_attempts, max_peer_links must be above 0",
            ));
        }
        let budget = self
            .budget
            .unwrap_or_else(|| MemoryBudget::new(default_memory_budget()));
        let client_config = self.client_config.unwrap_or_else(|| client_config(&budget));
        let peer_config = self.peer_config.unwrap_or_else(|| peer_config(&budget));
        let tokens = JoinTokens::new(key, cfg.join_token_ttl, cfg.token_skew);
        let (dir, _) = watch::channel(Arc::new(Directory::default()));
        let inner = Arc::new(Inner {
            limiter: Mutex::new(TokenBucket::new(cfg.admission_rate.0, cfg.admission_rate.1)),
            cfg,
            membership,
            admit,
            tokens,
            clock: self.clock,
            dialer: self.dialer,
            budget,
            client_config,
            peer_config,
            inject: self.inject,
            dir,
            state: Mutex::new(State::default()),
            metrics: Counters::default(),
            tasks: Mutex::new(Vec::new()),
        });
        let node = Node { inner };
        node.publish_info();
        node.spawn(directory_loop(Arc::downgrade(&node.inner)));
        node.spawn(tick_loop(Arc::downgrade(&node.inner)));
        node.refresh_directory();
        Ok(node)
    }
}

/// A cluster node. Cheap to clone.
#[derive(Clone)]
pub struct Node {
    pub(crate) inner: Arc<Inner>,
}

impl std::fmt::Debug for Node {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Node")
            .field("node_id", &self.inner.cfg.node_id)
            .finish_non_exhaustive()
    }
}

pub(crate) struct Inner {
    pub(crate) cfg: NodeConfig,
    pub(crate) membership: Arc<dyn Membership>,
    admit: Arc<dyn DynAdmit>,
    tokens: JoinTokens,
    clock: Arc<dyn Clock>,
    pub(crate) dialer: Option<DialFn>,
    budget: MemoryBudget,
    client_config: Config,
    pub(crate) peer_config: Config,
    pub(crate) inject: Option<Inject>,
    pub(crate) dir: watch::Sender<Arc<Directory>>,
    pub(crate) state: Mutex<State>,
    limiter: Mutex<TokenBucket>,
    pub(crate) metrics: Counters,
    tasks: Mutex<Vec<AbortHandle>>,
}

#[derive(Default)]
pub(crate) struct State {
    pub(crate) sessions: HashMap<[u8; 16], LocalSession>,
    pub(crate) peers: HashMap<String, PeerSlot>,
    /// Forwards to (node, session) since its load summary last changed:
    /// `(summary seen, forwarded since)`.
    pub(crate) forwarded: HashMap<(String, [u8; 16]), (u32, u32)>,
    next_id: u64,
    status: NodeStatus,
    over_since: Option<Instant>,
    /// What this node has published, to skip redundant updates.
    published: HashMap<String, String>,
    /// Revocations issued here, or learned and published again.
    revocations: HashMap<String, Entry>,
    last_view: Option<[u8; 8]>,
    last_revalidate: Option<Instant>,
    /// When each node's published state last changed, for staleness.
    node_seen: HashMap<String, (String, Instant)>,
}

pub(crate) struct LocalSession {
    pub(crate) client_id: String,
    pub(crate) max_connections: u16,
    pub(crate) routes: Vec<RouteKey>,
    pub(crate) request_timeout: Option<Duration>,
    admitted_ms: u64,
    pub(crate) conns: Vec<ClientConn>,
    displaced: bool,
    revoked: bool,
    last_load: Option<u32>,
}

pub(crate) struct ClientConn {
    pub(crate) id: u64,
    pub(crate) handle: Handle,
    hello: Hello,
    identity: TransportIdentity,
    sent: PlacementUpdate,
    token_refresh_at: Instant,
    opened: Instant,
    releasing: bool,
}

pub(crate) struct PeerSlot {
    pub(crate) links: Vec<PeerLink>,
    pub(crate) dialing: usize,
    pub(crate) backoff: Backoff,
    pub(crate) next_dial: Instant,
}

impl Default for PeerSlot {
    fn default() -> Self {
        Self {
            links: Vec::new(),
            dialing: 0,
            backoff: Backoff::new(Duration::from_millis(500), Duration::from_secs(30)),
            next_dial: Instant::now(),
        }
    }
}

pub(crate) struct PeerLink {
    pub(crate) id: u64,
    pub(crate) handle: Handle,
}

/// Why serving a connection ended early.
#[derive(Debug, thiserror::Error)]
pub enum ServeError {
    /// The handshake or the connection failed.
    #[error(transparent)]
    Connection(#[from] weftmux_core::Error),
    /// Admission was refused with this code.
    #[error("admission refused: {0:?}")]
    Refused(ErrorCode),
    /// A peer link without a valid peer identity, or beyond `max_peer_links`.
    #[error("peer link refused: {0}")]
    PeerRefused(&'static str),
}

pub(crate) fn lock(m: &Mutex<State>) -> MutexGuard<'_, State> {
    m.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

impl Node {
    /// A builder for a node with ID `node_id`.
    pub fn builder(node_id: impl Into<String>) -> NodeBuilder {
        NodeBuilder {
            cfg: NodeConfig::new(node_id.into()),
            membership: None,
            key: None,
            admit: None,
            clock: Arc::new(SystemClock),
            dialer: None,
            budget: None,
            client_config: None,
            peer_config: None,
            inject: None,
        }
    }

    /// This node's ID.
    pub fn node_id(&self) -> &str {
        &self.inner.cfg.node_id
    }

    /// The node's settings.
    pub fn config(&self) -> &NodeConfig {
        &self.inner.cfg
    }

    pub(crate) fn spawn<F>(&self, fut: F)
    where
        F: Future<Output = ()> + Send + 'static,
    {
        let h = tokio::spawn(fut);
        let mut tasks = self
            .inner
            .tasks
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        // Prune finished tasks when the list doubles, so a busy node does
        // not scan it on every request.
        if tasks.len() >= 64 && tasks.len().is_power_of_two() {
            tasks.retain(|t| !t.is_finished());
        }
        tasks.push(h.abort_handle());
    }

    pub(crate) fn state(&self) -> MutexGuard<'_, State> {
        lock(&self.inner.state)
    }

    pub(crate) fn directory(&self) -> Arc<Directory> {
        self.inner.dir.borrow().clone()
    }

    pub(crate) fn next_id(&self) -> u64 {
        let mut st = self.state();
        st.next_id += 1;
        st.next_id
    }

    // ============================================================ publishing

    fn publish(&self, st: &mut State, key: String, value: Option<String>) {
        match value {
            Some(v) => {
                if st.published.get(&key) != Some(&v) {
                    self.inner.membership.set(&key, &v);
                    st.published.insert(key, v);
                }
            }
            None => {
                if st.published.remove(&key).is_some() {
                    self.inner.membership.delete(&key);
                }
            }
        }
    }

    fn publish_info(&self) {
        let c = &self.inner.cfg;
        let info = NodeInfo {
            node_id: c.node_id.clone(),
            generation: 0,
            zone: c.zone.clone(),
            capacity: c.capacity,
            client_address: c.client_address.clone(),
            tls_name: c.tls_name.clone(),
            peer_address: c.peer_address.clone(),
            versions: c.placement_versions.clone(),
            status: NodeStatus::Accepting,
        };
        let mut st = self.state();
        self.publish(&mut st, "n".into(), Some(info.value()));
        let status = st.status.code().to_owned();
        self.publish(&mut st, "st".into(), Some(status));
    }

    /// Publishes this node's hold on a session: its connections that can
    /// still take requests, or nothing once none can (all released or
    /// closing), so other nodes stop forwarding here.
    fn publish_session(&self, st: &mut State, sid: &[u8; 16]) {
        let value = st.sessions.get(sid).and_then(|s| {
            let usable = s
                .conns
                .iter()
                .filter(|c| !c.releasing && !c.handle.is_draining())
                .count();
            (usable > 0 && !s.displaced && !s.revoked).then(|| {
                Hold {
                    node_id: self.inner.cfg.node_id.clone(),
                    session_id: *sid,
                    client_id: s.client_id.clone(),
                    admitted_ms: s.admitted_ms,
                    connections: usable as u32,
                    max_connections: s.max_connections,
                    routes: s.routes.clone(),
                    request_timeout: s.request_timeout,
                    in_flight: 0,
                }
                .value()
            })
        });
        if value.is_none() {
            self.publish(st, Hold::load_key(sid), None);
        }
        self.publish(st, Hold::key(sid), value);
    }

    /// Rebuilds the directory from membership now.
    pub(crate) fn refresh_directory(&self) {
        let states = self.inner.membership.live();
        let dir = Directory::build(&states);
        {
            let mut st = self.state();
            let now = Instant::now();
            for s in &states {
                let sig = format!("{}:{:?}", s.generation, s.values);
                match st.node_seen.get(&s.node_id) {
                    Some((old, _)) if *old == sig => {}
                    _ => {
                        st.node_seen.insert(s.node_id.clone(), (sig, now));
                    }
                }
            }
            st.node_seen.retain(|id, _| dir.nodes.contains_key(id));
        }
        self.inner.dir.send_replace(Arc::new(dir));
    }

    // ============================================================ admission

    /// Serves one client connection: handshake, admission, registration in
    /// the directory, then the connection until it ends. Run it on its own
    /// task for every accepted transport.
    pub async fn serve_client<T: Io>(
        &self,
        io: T,
        identity: TransportIdentity,
    ) -> Result<(), ServeError> {
        let pending = match admission::accept(io, self.inner.client_config.clone()).await? {
            Arrival::Plain {
                handle,
                incoming,
                connection,
            } => {
                drop(incoming);
                if self.inner.cfg.require_admission {
                    handle.close(ErrorCode::ADMISSION_FAILED);
                    Counters::inc(&self.inner.metrics.refused_admission_failed);
                    let _ = connection.await;
                    return Err(ServeError::Refused(ErrorCode::ADMISSION_FAILED));
                }
                // Not a cluster client: served as a plain connection, never
                // published in the directory.
                return Ok(connection.await?);
            }
            Arrival::Hello(p) => p,
        };
        let deadline = pending.deadline();
        let wire = pending.hello().clone();
        let result = self.check_admission(&wire, &identity, deadline).await;
        let (hello, admission, token_first) = match result {
            Ok(v) => v,
            Err(code) => {
                self.count_refusal(code);
                let _ = pending.refuse(code).await;
                return Err(ServeError::Refused(code));
            }
        };
        // Caps, placement, and registration happen under one lock, so two
        // connections of one session cannot both pass the caps.
        let registered = {
            let dir = self.directory();
            let mut st = self.state();
            match self.reserve(&st, &dir, &hello) {
                Err(code) => Err((code, pending)),
                Ok(()) => {
                    // When the session was first admitted anywhere: from its
                    // join token, else from this node, else now (W-CLU-08).
                    let first_admitted = token_first
                        .or_else(|| st.sessions.get(&hello.session_id).map(|s| s.admitted_ms))
                        .unwrap_or_else(|| unix_ms(self.inner.clock.now()));
                    let update = self.placement_for(
                        &dir,
                        &hello.client_id,
                        &hello.session_id,
                        &identity,
                        hello.max_connections,
                        st.status,
                        first_admitted,
                    );
                    let (handle, incoming, connection) = pending.admit(update.clone())?;
                    drop(incoming);
                    st.next_id += 1;
                    let id = st.next_id;
                    self.register(
                        &mut st,
                        id,
                        handle,
                        hello,
                        identity,
                        admission,
                        update,
                        first_admitted,
                    );
                    Ok((id, connection))
                }
            }
        };
        let (id, connection) = match registered {
            Ok(v) => v,
            Err((code, pending)) => {
                self.count_refusal(code);
                let _ = pending.refuse(code).await;
                return Err(ServeError::Refused(code));
            }
        };
        Counters::inc(&self.inner.metrics.admitted);
        let result = run_tracked(self, connection).await;
        self.unregister(id, &wire.session_id);
        Ok(result?)
    }

    fn count_refusal(&self, code: ErrorCode) {
        let m = &self.inner.metrics;
        if code == ErrorCode::ENHANCE_YOUR_CALM {
            Counters::inc(&m.refused_enhance_your_calm);
        } else {
            Counters::inc(&m.refused_admission_failed);
        }
    }

    /// Checks a HELLO: rate, memory, version, revocation, token, and the
    /// `Admit` hook (DESIGN.md section 11, "Admission", W-ADM-06).
    async fn check_admission(
        &self,
        wire: &weftmux_core::admission::Hello,
        identity: &TransportIdentity,
        deadline: Instant,
    ) -> Result<(Hello, Admission, Option<u64>), ErrorCode> {
        let inner = &self.inner;
        let now = Instant::now();
        let limited = !inner
            .limiter
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .try_take(now);
        if limited || self.state().status == NodeStatus::Full {
            return Err(ErrorCode::ENHANCE_YOUR_CALM);
        }
        if wire.version != HELLO_VERSION {
            return Err(ErrorCode::ADMISSION_FAILED);
        }
        let now_sys = inner.clock.now();
        let dir = self.directory();
        if self.is_revoked(&dir, &wire.client_id, &wire.session_id, unix_ms(now_sys)) {
            return Err(ErrorCode::ADMISSION_FAILED);
        }
        let cert = identity.certificate_hash();
        let mut first_admitted = None;
        let token = if wire.join_token.is_empty() {
            TokenStatus::Absent
        } else {
            let subject = TokenSubject {
                client_id: &wire.client_id,
                session_id: &wire.session_id,
                certificate: cert.as_ref(),
            };
            match inner.tokens.verify(&wire.join_token, subject, now_sys) {
                Ok(first) => {
                    first_admitted = Some(first);
                    TokenStatus::Valid
                }
                Err(e) => TokenStatus::Invalid(e),
            }
        };
        let hello = Hello {
            client_id: wire.client_id.clone(),
            session_id: wire.session_id,
            max_connections: wire.max_connections,
            token,
        };
        if token == TokenStatus::Valid {
            Counters::inc(&inner.metrics.admitted_with_token);
        } else {
            Counters::inc(&inner.metrics.full_authentications);
        }
        let admission = tokio::time::timeout_at(deadline, inner.admit.admit(&hello, identity))
            .await
            .map_err(|_| ErrorCode::ADMISSION_FAILED)?
            .map_err(|reject| {
                tracing::debug!(client = %hello.client_id, reason = %reject.reason, "admission refused");
                ErrorCode::ADMISSION_FAILED
            })?;
        Ok((hello, admission, first_admitted))
    }

    fn is_revoked(
        &self,
        dir: &Directory,
        client_id: &str,
        session: &[u8; 16],
        now_ms: u64,
    ) -> bool {
        if dir
            .revocations
            .revoked(client_id, session, now_ms)
            .is_some()
        {
            return true;
        }
        // Entries issued here count before the directory catches up.
        let st = self.state();
        [Revocation::client(client_id), Revocation::session(*session)]
            .iter()
            .filter_map(|t| st.revocations.get(&t.key()))
            .any(|e| !e.lifted && (e.expires_ms == 0 || now_ms < e.expires_ms))
    }

    /// The connection caps: a session's connections across the cluster
    /// stay within its `max_connections`, and on one node within its
    /// placement's `connections` plus one during reconciliation (DESIGN.md
    /// section 10).
    fn reserve(&self, st: &State, dir: &Directory, hello: &Hello) -> Result<(), ErrorCode> {
        let me = &self.inner.cfg.node_id;
        let local = st
            .sessions
            .get(&hello.session_id)
            .map_or(0, |s| s.conns.len() as u32);
        let remote: u32 = dir.holds.get(&hello.session_id).map_or(0, |h| {
            h.iter()
                .filter(|x| x.node_id != *me)
                .map(|x| x.connections)
                .sum()
        });
        if local + remote >= u32::from(hello.max_connections) || local >= 2 {
            return Err(ErrorCode::ADMISSION_FAILED);
        }
        Ok(())
    }

    /// The PLACEMENT for a client: its placement minus this node, with a
    /// fresh token, and `RELEASE` if this node is not in it.
    #[allow(clippy::too_many_arguments)]
    fn placement_for(
        &self,
        dir: &Directory,
        client_id: &str,
        session: &[u8; 16],
        identity: &TransportIdentity,
        max_connections: u16,
        status: NodeStatus,
        first_admitted: u64,
    ) -> PlacementUpdate {
        let me = &self.inner.cfg.node_id;
        let version = dir.version(&self.inner.cfg.placement_versions);
        let cands = self.candidates(dir, status);
        let size = self
            .inner
            .cfg
            .pool_size
            .min(usize::from(max_connections.max(1)));
        let placed = placement::place(version, client_id, &cands, size);
        let release = !placed.iter().any(|c| c.node_id == *me);
        let entries: Vec<PlacementEntry> = placed
            .iter()
            .filter(|c| c.node_id != *me)
            .take(MAX_PLACEMENT_ENTRIES)
            .map(|c| PlacementEntry {
                node_id: c.node_id.clone(),
                zone: c.zone.clone(),
                address: c.address.clone(),
                tls_name: c.tls_name.clone(),
                connections: 1,
            })
            .collect();
        let cert = identity.certificate_hash();
        let (join_token, token_ttl) = self.inner.tokens.issue(
            TokenSubject {
                client_id,
                session_id: session,
                certificate: cert.as_ref(),
            },
            first_admitted,
            self.inner.clock.now(),
        );
        PlacementUpdate {
            placement: Placement {
                view_id: placement::view_id(version, &cands),
                token_ttl,
                join_token,
                entries,
            },
            release,
        }
    }

    /// Placement candidates: the directory's, with this node's own status
    /// applied at once. Takes the status because callers may hold the
    /// state lock.
    fn candidates(&self, dir: &Directory, status: NodeStatus) -> Vec<Candidate> {
        let me = &self.inner.cfg.node_id;
        let accepting = status == NodeStatus::Accepting;
        let mut cands = dir.candidates();
        cands.retain(|c| c.node_id != *me || accepting);
        cands
    }

    #[allow(clippy::too_many_arguments)]
    fn register(
        &self,
        st: &mut State,
        id: u64,
        handle: Handle,
        hello: Hello,
        identity: TransportIdentity,
        admission: Admission,
        sent: PlacementUpdate,
        admitted_ms: u64,
    ) {
        let now = Instant::now();
        let sid = hello.session_id;
        let session = st.sessions.entry(sid).or_insert_with(|| LocalSession {
            client_id: hello.client_id.clone(),
            max_connections: hello.max_connections,
            routes: Vec::new(),
            request_timeout: None,
            admitted_ms,
            conns: Vec::new(),
            displaced: false,
            revoked: false,
            last_load: None,
        });
        session.admitted_ms = session.admitted_ms.min(admitted_ms);
        session.routes = admission.routes;
        session.request_timeout = admission.request_timeout;
        session.max_connections = hello.max_connections;
        let refresh = self.inner.tokens.ttl() / 2;
        session.conns.push(ClientConn {
            id,
            handle,
            hello,
            identity,
            sent,
            token_refresh_at: now + refresh,
            opened: now,
            releasing: false,
        });
        Counters::inc(&self.inner.metrics.placements_sent);
        self.publish_session(st, &sid);
    }

    fn unregister(&self, id: u64, sid: &[u8; 16]) {
        let mut st = self.state();
        if let Some(s) = st.sessions.get_mut(sid) {
            s.conns.retain(|c| c.id != id);
            if s.conns.is_empty() {
                st.sessions.remove(sid);
            }
        }
        self.publish_session(&mut st, sid);
    }

    // ============================================================ reconcile

    /// Brings every local client connection in line with the directory:
    /// revocations, displacement, fresh placements, and landing release.
    pub(crate) fn reconcile(&self) {
        let dir = self.directory();
        let cfg = &self.inner.cfg;
        let now = Instant::now();
        let now_ms = unix_ms(self.inner.clock.now());
        let version = dir.version(&cfg.placement_versions);
        let status = self.state().status;
        let cands = self.candidates(&dir, status);
        let view = placement::view_id(version, &cands);
        let mut st = self.state();
        if st.last_view != Some(view) {
            if st.last_view.is_some() {
                Counters::inc(&self.inner.metrics.view_changes);
            }
            st.last_view = Some(view);
        }
        let mut displaced_sessions = Vec::new();
        let mut touched = Vec::new();
        let sids: Vec<[u8; 16]> = st.sessions.keys().copied().collect();
        for sid in sids {
            let Some(s) = st.sessions.get(&sid) else {
                continue;
            };
            let client_id = s.client_id.clone();
            // Revocation (W-CLU-07).
            let revoked = dir.revocations.revoked(&client_id, &sid, now_ms).is_some()
                || [
                    Revocation::client(client_id.as_str()),
                    Revocation::session(sid),
                ]
                .iter()
                .filter_map(|t| st.revocations.get(&t.key()))
                .any(|e| !e.lifted && (e.expires_ms == 0 || now_ms < e.expires_ms));
            let Some(s) = st.sessions.get_mut(&sid) else {
                continue;
            };
            if revoked && !s.revoked {
                s.revoked = true;
                touched.push(sid);
                for c in &s.conns {
                    c.handle.close(ErrorCode::ADMISSION_FAILED);
                    Counters::inc(&self.inner.metrics.revocations_enforced);
                }
                continue;
            }
            if s.revoked {
                continue;
            }
            // Duplicate client IDs (W-CLU-08).
            if cfg.duplicate_client_ids == DuplicateClientIds::Displace
                && !s.displaced
                && let Some(winner) = dir.winner(&client_id)
                && winner != sid
                && dir.holds.contains_key(&sid)
            {
                s.displaced = true;
                touched.push(sid);
                for c in &s.conns {
                    c.handle
                        .graceful_shutdown_with(ErrorCode::SESSION_DISPLACED);
                }
                Counters::inc(&self.inner.metrics.sessions_displaced);
                displaced_sessions.push(sid);
                continue;
            }
            if s.displaced {
                continue;
            }
            // Placement (W-CLU-06).
            let size = cfg.pool_size.min(usize::from(s.max_connections.max(1)));
            let placed = placement::place(version, &client_id, &cands, size);
            let in_p = placed.iter().any(|c| c.node_id == cfg.node_id);
            let entries: Vec<PlacementEntry> = placed
                .iter()
                .filter(|c| c.node_id != cfg.node_id)
                .take(MAX_PLACEMENT_ENTRIES)
                .map(|c| PlacementEntry {
                    node_id: c.node_id.clone(),
                    zone: c.zone.clone(),
                    address: c.address.clone(),
                    tls_name: c.tls_name.clone(),
                    connections: 1,
                })
                .collect();
            // Landing release: once the client is admitted on min(2, |P|)
            // nodes of its placement, never on a timer alone.
            let need = placed.len().min(2);
            let held: HashSet<&str> = dir.session_nodes(&sid).into_iter().collect();
            let covered = placed
                .iter()
                .filter(|c| c.node_id != cfg.node_id && held.contains(c.node_id.as_str()))
                .count();
            let first_admitted = s.admitted_ms;
            for c in &mut s.conns {
                let stale = c.sent.placement.view_id != view
                    || c.sent.release == in_p
                    || c.sent.placement.entries != entries
                    || now >= c.token_refresh_at;
                if stale && !c.handle.is_draining() {
                    let cert = c.identity.certificate_hash();
                    let (join_token, token_ttl) = self.inner.tokens.issue(
                        TokenSubject {
                            client_id: &client_id,
                            session_id: &sid,
                            certificate: cert.as_ref(),
                        },
                        first_admitted,
                        self.inner.clock.now(),
                    );
                    let update = PlacementUpdate {
                        placement: Placement {
                            view_id: view,
                            token_ttl,
                            join_token,
                            entries: entries.clone(),
                        },
                        release: !in_p,
                    };
                    if c.handle.send_placement(update.clone()).is_ok() {
                        Counters::inc(&self.inner.metrics.placements_sent);
                    }
                    c.sent = update;
                    c.token_refresh_at = now + self.inner.tokens.ttl() / 2;
                }
                if !in_p && !c.releasing && need > 0 && covered >= need {
                    c.releasing = true;
                    touched.push(sid);
                    c.handle.graceful_shutdown();
                    Counters::inc(&self.inner.metrics.landing_released);
                }
            }
        }
        for sid in touched {
            self.publish_session(&mut st, &sid);
        }
        // A displaced session cannot come back and displace the winner.
        for sid in displaced_sessions {
            let ttl = self.inner.tokens.ttl() + cfg.token_skew;
            let entry = Entry {
                target: Revocation::session(sid),
                reason: "displaced by a newer session".into(),
                issued_ms: now_ms,
                expires_ms: now_ms + ttl.as_millis() as u64,
                lifted: false,
            };
            st.revocations.insert(entry.target.key(), entry);
        }
        self.publish_revocations(&mut st, &dir, now_ms);
        drop(st);
        self.maintain_peers(&dir);
    }

    /// Publishes every live revocation under this node's name too, so an
    /// entry outlives the node that issued it, and drops expired ones.
    fn publish_revocations(&self, st: &mut State, dir: &Directory, now_ms: u64) {
        for e in dir.revocations.live(now_ms) {
            let key = e.target.key();
            let newer = st
                .revocations
                .get(&key)
                .is_none_or(|known| known.issued_ms < e.issued_ms);
            if newer {
                st.revocations.insert(key, e.clone());
            }
        }
        let expired: Vec<String> = st
            .revocations
            .iter()
            .filter(|(_, e)| {
                let lift_done = e.lifted && now_ms >= e.issued_ms + LIFT_KEEP.as_millis() as u64;
                lift_done || (e.expires_ms != 0 && now_ms >= e.expires_ms)
            })
            .map(|(k, _)| k.clone())
            .collect();
        for k in expired {
            st.revocations.remove(&k);
            self.publish(st, k, None);
        }
        let entries: Vec<(String, String)> = st
            .revocations
            .iter()
            .map(|(k, e)| (k.clone(), e.value()))
            .collect();
        for (k, v) in entries {
            self.publish(st, k, Some(v));
        }
    }

    // ============================================================ timers

    fn on_tick(&self) {
        let now = Instant::now();
        let cfg = &self.inner.cfg;
        let mut st = self.state();
        // Load summaries.
        let loads: Vec<([u8; 16], u32)> = st
            .sessions
            .iter()
            .map(|(sid, s)| {
                (
                    *sid,
                    s.conns.iter().map(|c| c.handle.in_flight() as u32).sum(),
                )
            })
            .collect();
        for (sid, load) in loads {
            let changed = st
                .sessions
                .get(&sid)
                .is_some_and(|s| s.last_load != Some(load));
            if changed {
                if let Some(s) = st.sessions.get_mut(&sid) {
                    s.last_load = Some(load);
                }
                self.publish(&mut st, Hold::load_key(&sid), Some(load.to_string()));
            }
        }
        // Memory admission control, with hysteresis.
        if st.status != NodeStatus::Draining {
            let total = self.inner.budget.total().max(1) as f64;
            let used = self.inner.budget.in_use() as f64 / total;
            let next = match st.status {
                NodeStatus::Accepting if used > FULL_ABOVE => {
                    let since = *st.over_since.get_or_insert(now);
                    if now.duration_since(since) >= FULL_FOR {
                        NodeStatus::Full
                    } else {
                        NodeStatus::Accepting
                    }
                }
                NodeStatus::Accepting => {
                    st.over_since = None;
                    NodeStatus::Accepting
                }
                NodeStatus::Full if used < ACCEPT_BELOW => NodeStatus::Accepting,
                s => s,
            };
            if next != st.status {
                st.status = next;
                st.over_since = None;
                self.publish(&mut st, "st".into(), Some(next.code().into()));
            }
        }
        // Revalidation.
        let revalidate = cfg.revalidate_interval.is_some_and(|every| {
            st.last_revalidate
                .is_none_or(|last| now.duration_since(last) >= every)
        });
        let checks: Vec<(Handle, Hello, TransportIdentity)> = if revalidate {
            st.last_revalidate = Some(now);
            st.sessions
                .values()
                .flat_map(|s| s.conns.iter())
                .map(|c| (c.handle.clone(), c.hello.clone(), c.identity.clone()))
                .collect()
        } else {
            Vec::new()
        };
        drop(st);
        for (handle, hello, identity) in checks {
            let admit = self.inner.admit.clone();
            self.spawn(async move {
                if admit.admit(&hello, &identity).await.is_err() {
                    handle.close(ErrorCode::ADMISSION_FAILED);
                }
            });
        }
        self.reconcile();
    }

    // ============================================================ public API

    /// Revokes a client ID or one session cluster-wide (W-CLU-07): every
    /// node closes matching connections with GOAWAY `ADMISSION_FAILED` and
    /// refuses their join tokens, within the gossip convergence time.
    /// Session entries expire after `join_token_ttl + token_skew`; client
    /// ID entries stay until [`Node::lift`].
    pub fn revoke(&self, target: Revocation, reason: &str) {
        let now_ms = unix_ms(self.inner.clock.now());
        let expires_ms = match target {
            Revocation::Session(_) => {
                now_ms + (self.inner.tokens.ttl() + self.inner.cfg.token_skew).as_millis() as u64
            }
            Revocation::Client(_) => 0,
        };
        let entry = Entry {
            target,
            reason: reason.to_owned(),
            issued_ms: now_ms,
            expires_ms,
            lifted: false,
        };
        self.state().revocations.insert(entry.target.key(), entry);
        self.reconcile();
    }

    /// Lifts a client ID revocation.
    pub fn lift(&self, target: Revocation) {
        let entry = Entry {
            target,
            reason: "lifted".into(),
            issued_ms: unix_ms(self.inner.clock.now()),
            expires_ms: 0,
            lifted: true,
        };
        self.state().revocations.insert(entry.target.key(), entry);
        self.reconcile();
    }

    /// Drains the node: it marks itself draining in gossip, so it drops
    /// out of every placement; clients connect to their new nodes first,
    /// and then this node closes their connections with two-phase GOAWAY.
    /// Connections still open after `timeout` are closed gracefully then.
    /// Resolves when every client connection has closed.
    pub async fn drain(&self, timeout: Duration) {
        {
            let mut st = self.state();
            st.status = NodeStatus::Draining;
            self.publish(
                &mut st,
                "st".into(),
                Some(NodeStatus::Draining.code().into()),
            );
        }
        self.reconcile();
        let deadline = Instant::now() + timeout;
        loop {
            let open: Vec<Handle> = self
                .state()
                .sessions
                .values()
                .flat_map(|s| s.conns.iter().map(|c| c.handle.clone()))
                .collect();
            if open.is_empty() {
                return;
            }
            if Instant::now() >= deadline {
                for h in &open {
                    h.graceful_shutdown();
                }
                for h in open {
                    h.closed().await;
                }
                return;
            }
            tokio::time::sleep(Duration::from_millis(50).min(self.inner.cfg.tick)).await;
        }
    }

    /// Leaves the cluster: gracefully closes every connection and peer
    /// link, waits for them, then stops gossip and the node's tasks.
    pub async fn shutdown(&self) {
        let handles: Vec<Handle> = {
            let st = self.state();
            st.sessions
                .values()
                .flat_map(|s| s.conns.iter().map(|c| c.handle.clone()))
                .chain(
                    st.peers
                        .values()
                        .flat_map(|p| p.links.iter().map(|l| l.handle.clone())),
                )
                .collect()
        };
        for h in &handles {
            h.graceful_shutdown();
        }
        for h in handles {
            h.closed().await;
        }
        self.inner.membership.leave();
        self.abort();
    }

    /// Stops every task of this node at once, as if the process died:
    /// connections drop without GOAWAY. For tests.
    #[doc(hidden)]
    pub fn abort(&self) {
        let tasks = std::mem::take(
            &mut *self
                .inner
                .tasks
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        );
        for t in tasks {
            t.abort();
        }
    }

    /// A snapshot of the node's metrics.
    pub fn metrics(&self) -> NodeMetrics {
        let mut m = self.inner.metrics.snapshot();
        let now = Instant::now();
        let st = self.state();
        let mut landing = 0u64;
        let mut oldest = Duration::ZERO;
        let mut conns = 0u64;
        for c in st.sessions.values().flat_map(|s| s.conns.iter()) {
            conns += 1;
            if c.sent.release && !c.handle.is_closed() {
                landing += 1;
                oldest = oldest.max(now.duration_since(c.opened));
            }
        }
        m.landing_open = (landing, oldest);
        m.client_connections = conns;
        m.peer_links = st
            .peers
            .iter()
            .filter(|(_, p)| !p.links.is_empty())
            .map(|(id, p)| {
                let busiest = p
                    .links
                    .iter()
                    .map(|l| {
                        l.handle.in_flight() as f64
                            / f64::from(l.handle.peer_settings().max_concurrent_streams.max(1))
                    })
                    .fold(0.0, f64::max);
                (id.clone(), p.links.len(), busiest)
            })
            .collect();
        m.directory_age = st
            .node_seen
            .iter()
            .filter(|(id, _)| **id != self.inner.cfg.node_id)
            .map(|(id, (_, at))| (id.clone(), now.duration_since(*at)))
            .collect();
        m
    }

    /// Client sessions this node holds, with their connection counts.
    pub fn sessions(&self) -> Vec<(String, [u8; 16], usize)> {
        self.state()
            .sessions
            .iter()
            .map(|(sid, s)| {
                (
                    s.client_id.clone(),
                    *sid,
                    s.conns.iter().filter(|c| !c.handle.is_closed()).count(),
                )
            })
            .collect()
    }

    /// IDs of the live nodes in this node's directory.
    pub fn live_nodes(&self) -> Vec<String> {
        self.directory().nodes.keys().cloned().collect()
    }
}

/// Runs a connection driver on the node's task set, so [`Node::abort`]
/// stops it too, and waits for it.
async fn run_tracked<T: Io>(
    node: &Node,
    connection: weftmux_core::Connection<T>,
) -> Result<(), weftmux_core::Error> {
    let (tx, rx) = tokio::sync::oneshot::channel();
    node.spawn(async move {
        let _ = tx.send(connection.await);
    });
    rx.await
        .unwrap_or(Err(weftmux_core::Error::Closed { retryable: false }))
}

pub(crate) async fn run_tracked_pub<T: Io>(
    node: &Node,
    connection: weftmux_core::Connection<T>,
) -> Result<(), weftmux_core::Error> {
    run_tracked(node, connection).await
}

async fn directory_loop(inner: std::sync::Weak<Inner>) {
    let Some(mut changes) = inner.upgrade().map(|i| i.membership.subscribe()) else {
        return;
    };
    loop {
        if changes.changed().await.is_err() {
            return;
        }
        tokio::time::sleep(DEBOUNCE).await;
        changes.borrow_and_update();
        let Some(inner) = inner.upgrade() else { return };
        let node = Node { inner };
        node.refresh_directory();
        node.reconcile();
    }
}

async fn tick_loop(inner: std::sync::Weak<Inner>) {
    let Some(tick) = inner.upgrade().map(|i| i.cfg.tick) else {
        return;
    };
    loop {
        tokio::time::sleep(tick).await;
        let Some(inner) = inner.upgrade() else { return };
        Node { inner }.on_tick();
    }
}
