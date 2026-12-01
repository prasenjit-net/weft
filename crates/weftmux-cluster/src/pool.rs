//! The client pool (DESIGN.md section 11, "Client pool behaviour"): one
//! client instance's connections to its placement, kept current through
//! membership changes without re-authenticating.

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::io;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use tokio::sync::{mpsc, oneshot, watch};
use tokio::time::Instant;
use weftmux_core::admission::{self, Hello as WireHello, PlacementEntry, PlacementUpdate};
use weftmux_core::{Config, ErrorCode, Handle, Inbound, Incoming};

use crate::util::{Backoff, DialFn, Io, dial_fn, jitter};

/// Why a pool stopped, or could not start.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum PoolError {
    /// Another process took over this client ID; the pool does not
    /// reconnect (W-CLU-08).
    #[error("displaced by a newer session with the same client ID")]
    Displaced,
    /// The cluster refused full authentication (`ADMISSION_FAILED` without a
    /// join token), while connecting.
    #[error("admission refused")]
    Refused,
    /// [`ClientPool::shutdown`] was called.
    #[error("pool shut down")]
    Shutdown,
}

/// One connection of the pool, as [`ClientPool::connections`] reports it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PoolConnection {
    /// The address dialed: a node's direct address, or the bootstrap.
    pub address: String,
    /// The node marked this connection temporary (`RELEASE`).
    pub landing: bool,
    /// The view of the latest PLACEMENT on it.
    pub view_id: Option<[u8; 8]>,
}

/// Counters of a pool.
#[derive(Clone, Debug, Default)]
#[non_exhaustive]
pub struct PoolMetrics {
    /// Connections admitted.
    pub admitted: u64,
    /// ... of which without a join token: full authentication.
    pub full_authentications: u64,
    /// Dials or admissions that failed.
    pub dial_failures: u64,
    /// Placements adopted after the first.
    pub placement_changes: u64,
    /// PLACEMENT frames whose view differed from the adopted one.
    pub view_disagreements: u64,
}

#[derive(Default)]
struct Counters {
    admitted: AtomicU64,
    full_authentications: AtomicU64,
    dial_failures: AtomicU64,
    placement_changes: AtomicU64,
    view_disagreements: AtomicU64,
}

fn inc(c: &AtomicU64) {
    c.fetch_add(1, Ordering::Relaxed);
}

/// Builds a [`ClientPool`].
pub struct PoolBuilder {
    client_id: Option<String>,
    bootstrap: Option<(String, String)>,
    dial: Option<DialFn>,
    max_connections: u16,
    config: Option<Config>,
    placement_dwell: Duration,
    redial_backoff: (Duration, Duration),
    dial_jitter: Duration,
    session_id: Option<[u8; 16]>,
}

impl std::fmt::Debug for PoolBuilder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PoolBuilder")
            .field("client_id", &self.client_id)
            .field("bootstrap", &self.bootstrap)
            .finish_non_exhaustive()
    }
}

impl PoolBuilder {
    /// Stable instance identity, for example `orders-svc/7`; required.
    #[must_use]
    pub fn client_id(mut self, id: impl Into<String>) -> Self {
        self.client_id = Some(id.into());
        self
    }

    /// The bootstrap address, usually the load balancer, and its TLS
    /// name; required. Kept for good, as the fallback.
    #[must_use]
    pub fn bootstrap(mut self, address: impl Into<String>, tls_name: impl Into<String>) -> Self {
        self.bootstrap = Some((address.into(), tls_name.into()));
        self
    }

    /// Dials `(address, TLS name)` with this client's credentials;
    /// required.
    #[must_use]
    pub fn dial<F, Fut, I>(mut self, f: F) -> Self
    where
        F: Fn(String, String) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = io::Result<I>> + Send + 'static,
        I: Io,
    {
        self.dial = Some(dial_fn(f));
        self
    }

    /// The most connections held at once. Default 8.
    #[must_use]
    pub fn max_connections(mut self, n: u16) -> Self {
        self.max_connections = n.max(1);
        self
    }

    /// Connection settings. Default [`Config::default`].
    #[must_use]
    pub fn config(mut self, config: Config) -> Self {
        self.config = Some(config);
        self
    }

    /// Minimum time between placement changes, and how long one node's
    /// report must stand before it is adopted alone. Default 30 s.
    #[must_use]
    pub fn placement_dwell(mut self, d: Duration) -> Self {
        self.placement_dwell = d;
        self
    }

    /// Redial backoff bounds. Default 1 s to 60 s, with full jitter.
    #[must_use]
    pub fn redial_backoff(mut self, min: Duration, max: Duration) -> Self {
        self.redial_backoff = (min, max);
        self
    }

    /// Longest random delay before each parallel dial. Default 250 ms.
    #[must_use]
    pub fn dial_jitter(mut self, d: Duration) -> Self {
        self.dial_jitter = d;
        self
    }

    /// Test-only: a fixed session ID instead of a random one.
    #[doc(hidden)]
    #[must_use]
    pub fn session_id(mut self, id: [u8; 16]) -> Self {
        self.session_id = Some(id);
        self
    }

    /// Dials the bootstrap address and resolves once one connection is
    /// admitted. Retries failed dials with backoff; fails only if the
    /// cluster refuses full authentication or displaces the session.
    pub async fn connect(self) -> Result<ClientPool, PoolError> {
        let client_id = self.client_id.unwrap_or_default();
        let (bootstrap, bootstrap_tls) = self.bootstrap.unwrap_or_default();
        let dial = self.dial.unwrap_or_else(|| {
            dial_fn(|_: String, _: String| async {
                Err::<tokio::io::DuplexStream, _>(io::Error::other("no dial function"))
            })
        });
        let session_id = self.session_id.unwrap_or_else(rand::random);
        let (events_tx, events_rx) = mpsc::unbounded_channel();
        let (incoming_tx, incoming_rx) = mpsc::channel(1024);
        let (closed_tx, closed_rx) = watch::channel(None);
        let (status_tx, status_rx) = watch::channel(Vec::new());
        let (connect_tx, connect_rx) = oneshot::channel();
        let counters = Arc::new(Counters::default());
        let sup = Supervisor {
            hello: WireHello {
                version: 1,
                max_connections: self.max_connections,
                session_id,
                client_id: client_id.clone(),
                join_token: Bytes::new(),
            },
            bootstrap: (bootstrap, bootstrap_tls),
            dial,
            config: self.config.unwrap_or_default(),
            dwell: self.placement_dwell,
            backoff_bounds: self.redial_backoff,
            dial_jitter: self.dial_jitter,
            events_tx: events_tx.clone(),
            incoming_tx,
            conns: HashMap::new(),
            dialing: HashMap::new(),
            backoff: HashMap::new(),
            adopted: None,
            last_set_change: None,
            next_id: Arc::new(AtomicU64::new(0)),
            closed_tx,
            status_tx,
            connect_tx: Some(connect_tx),
            fatal: false,
            counters: counters.clone(),
        };
        let task = tokio::spawn(sup.run(events_rx));
        let pool = ClientPool {
            inner: Arc::new(Shared {
                client_id,
                session_id,
                events: events_tx,
                incoming: Mutex::new(Some(incoming_rx)),
                closed: closed_rx,
                status: status_rx,
                counters,
                task: task.abort_handle(),
            }),
        };
        match connect_rx.await {
            Ok(Ok(())) => Ok(pool),
            Ok(Err(e)) => Err(e),
            Err(_) => Err(PoolError::Shutdown),
        }
    }
}

/// A client instance's connections to the cluster. Cheap to clone.
#[derive(Clone)]
pub struct ClientPool {
    inner: Arc<Shared>,
}

struct Shared {
    client_id: String,
    session_id: [u8; 16],
    events: mpsc::UnboundedSender<Event>,
    incoming: Mutex<Option<mpsc::Receiver<Inbound>>>,
    closed: watch::Receiver<Option<PoolError>>,
    status: watch::Receiver<Vec<PoolConnection>>,
    counters: Arc<Counters>,
    task: tokio::task::AbortHandle,
}

impl Drop for Shared {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl std::fmt::Debug for ClientPool {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ClientPool")
            .field("client_id", &self.inner.client_id)
            .finish_non_exhaustive()
    }
}

/// Requests from every connection of a pool, merged.
#[derive(Debug)]
pub struct PoolIncoming {
    rx: Option<mpsc::Receiver<Inbound>>,
}

impl PoolIncoming {
    /// The next request, or `None` once the pool has stopped.
    pub async fn next(&mut self) -> Option<Inbound> {
        self.rx.as_mut()?.recv().await
    }
}

impl ClientPool {
    /// A builder.
    pub fn builder() -> PoolBuilder {
        PoolBuilder {
            client_id: None,
            bootstrap: None,
            dial: None,
            max_connections: 8,
            config: None,
            placement_dwell: Duration::from_secs(30),
            redial_backoff: (Duration::from_secs(1), Duration::from_secs(60)),
            dial_jitter: Duration::from_millis(250),
            session_id: None,
        }
    }

    /// Every connection's requests, merged. The first call takes them;
    /// later calls get an empty stream.
    pub fn incoming(&self) -> PoolIncoming {
        let rx = self
            .inner
            .incoming
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take();
        PoolIncoming { rx }
    }

    /// Resolves when the pool stops for good: [`PoolError::Displaced`] when
    /// another process took over this client ID, or after
    /// [`ClientPool::shutdown`].
    pub async fn closed(&self) -> PoolError {
        let mut rx = self.inner.closed.clone();
        match rx.wait_for(Option::is_some).await {
            Ok(v) => v.clone().unwrap_or(PoolError::Shutdown),
            Err(_) => PoolError::Shutdown,
        }
    }

    /// Gracefully closes every connection and stops reconnecting.
    pub fn shutdown(&self) {
        let _ = self.inner.events.send(Event::Shutdown);
    }

    /// The connections open now.
    pub fn connections(&self) -> Vec<PoolConnection> {
        self.inner.status.borrow().clone()
    }

    /// Waits until the open connections satisfy `f`.
    pub async fn wait_for(&self, f: impl Fn(&[PoolConnection]) -> bool) {
        let mut rx = self.inner.status.clone();
        let _ = rx.wait_for(|c| f(c)).await;
    }

    /// This process's session ID.
    pub fn session_id(&self) -> [u8; 16] {
        self.inner.session_id
    }

    /// The pool's counters.
    pub fn metrics(&self) -> PoolMetrics {
        let c = &self.inner.counters;
        let get = |a: &AtomicU64| a.load(Ordering::Relaxed);
        PoolMetrics {
            admitted: get(&c.admitted),
            full_authentications: get(&c.full_authentications),
            dial_failures: get(&c.dial_failures),
            placement_changes: get(&c.placement_changes),
            view_disagreements: get(&c.view_disagreements),
        }
    }
}

// ===================================================================== supervisor

enum Event {
    Admitted {
        id: u64,
        address: String,
        handle: Handle,
        incoming: Incoming,
        placement: Option<PlacementUpdate>,
        with_token: bool,
    },
    DialFailed {
        address: String,
        code: Option<ErrorCode>,
    },
    Placement {
        id: u64,
        update: PlacementUpdate,
    },
    Draining {
        id: u64,
        code: Option<ErrorCode>,
    },
    Closed {
        id: u64,
        code: Option<ErrorCode>,
    },
    Shutdown,
}

struct Conn {
    address: String,
    /// The node this connection reaches, once known. It never changes.
    node: Option<String>,
    handle: Handle,
    latest: Option<PlacementUpdate>,
    latest_at: Instant,
    closing: bool,
}

/// The node a connection reaches, if the adopted view tells.
fn identify(v: &View, c: &Conn) -> Option<String> {
    if let Some(e) = v.entries.iter().find(|e| e.address == c.address) {
        return Some(e.node_id.clone());
    }
    let p = c.latest.as_ref()?;
    if p.placement.view_id != v.view_id || p.release {
        return None;
    }
    let mut missing = v
        .entries
        .iter()
        .filter(|e| !p.placement.entries.iter().any(|x| x.node_id == e.node_id));
    match (missing.next(), missing.next()) {
        (Some(e), None) => Some(e.node_id.clone()),
        _ => None,
    }
}

/// The adopted placement.
struct View {
    view_id: [u8; 8],
    entries: Vec<PlacementEntry>,
}

struct Supervisor {
    hello: WireHello,
    bootstrap: (String, String),
    dial: DialFn,
    config: Config,
    dwell: Duration,
    backoff_bounds: (Duration, Duration),
    dial_jitter: Duration,
    events_tx: mpsc::UnboundedSender<Event>,
    incoming_tx: mpsc::Sender<Inbound>,
    conns: HashMap<u64, Conn>,
    dialing: HashMap<String, usize>,
    backoff: HashMap<String, (Backoff, Instant)>,
    adopted: Option<View>,
    last_set_change: Option<Instant>,
    next_id: Arc<AtomicU64>,
    closed_tx: watch::Sender<Option<PoolError>>,
    status_tx: watch::Sender<Vec<PoolConnection>>,
    connect_tx: Option<oneshot::Sender<Result<(), PoolError>>>,
    fatal: bool,
    counters: Arc<Counters>,
}

impl Supervisor {
    async fn run(mut self, mut events: mpsc::UnboundedReceiver<Event>) {
        let (addr, tls) = self.bootstrap.clone();
        self.start_dial(addr, tls, Duration::ZERO);
        let tick = (self.dwell / 4).clamp(Duration::from_millis(10), Duration::from_secs(1));
        loop {
            let ev = tokio::select! {
                ev = events.recv() => ev,
                () = tokio::time::sleep(tick) => None,
            };
            if let Some(ev) = ev {
                if matches!(ev, Event::Shutdown) {
                    self.stop(PoolError::Shutdown);
                    for c in self.conns.values() {
                        c.handle.graceful_shutdown();
                    }
                } else {
                    self.on_event(ev);
                }
            }
            if self.fatal && self.conns.is_empty() && self.dialing.is_empty() {
                self.publish_status();
                return;
            }
            self.reconcile();
            self.publish_status();
        }
    }

    fn stop(&mut self, e: PoolError) {
        if !self.fatal {
            self.fatal = true;
            self.closed_tx.send_replace(Some(e.clone()));
            if let Some(tx) = self.connect_tx.take() {
                let _ = tx.send(Err(e));
            }
        }
    }

    fn publish_status(&self) {
        let mut v: Vec<PoolConnection> = self
            .conns
            .values()
            .filter(|c| !c.closing)
            .map(|c| PoolConnection {
                address: c.address.clone(),
                landing: c.latest.as_ref().is_some_and(|p| p.release),
                view_id: c.latest.as_ref().map(|p| p.placement.view_id),
            })
            .collect();
        v.sort_by(|a, b| a.address.cmp(&b.address));
        self.status_tx.send_if_modified(|old| {
            if *old == v {
                false
            } else {
                *old = v;
                true
            }
        });
    }

    fn on_event(&mut self, ev: Event) {
        let now = Instant::now();
        match ev {
            Event::Admitted {
                id,
                address,
                handle,
                incoming,
                placement,
                with_token,
            } => {
                self.dial_done(&address);
                if let Some((b, _)) = self.backoff.get_mut(&address) {
                    b.reset();
                }
                inc(&self.counters.admitted);
                if !with_token {
                    inc(&self.counters.full_authentications);
                }
                if self.fatal {
                    handle.graceful_shutdown();
                }
                self.watch_conn(id, &handle, incoming);
                self.conns.insert(
                    id,
                    Conn {
                        address,
                        node: None,
                        handle,
                        latest: None,
                        latest_at: now,
                        closing: false,
                    },
                );
                if let Some(update) = placement {
                    self.on_placement(id, update, now);
                }
                if let Some(tx) = self.connect_tx.take() {
                    let _ = tx.send(Ok(()));
                }
            }
            Event::DialFailed { address, code } => {
                self.dial_done(&address);
                inc(&self.counters.dial_failures);
                if code == Some(ErrorCode::ADMISSION_FAILED) {
                    if self.hello.join_token.is_empty() && self.connect_tx.is_some() {
                        // Full authentication refused while connecting.
                        self.stop(PoolError::Refused);
                        return;
                    }
                    // The token is no longer accepted: authenticate in full.
                    self.hello.join_token = Bytes::new();
                }
                let (lo, hi) = self.backoff_bounds;
                let (b, next) = self
                    .backoff
                    .entry(address)
                    .or_insert_with(|| (Backoff::new(lo, hi), now));
                *next = now + b.fail();
            }
            Event::Placement { id, update } => self.on_placement(id, update, now),
            Event::Draining { id, code } => {
                let mut released = None;
                if let Some(c) = self.conns.get_mut(&id) {
                    c.closing = true;
                    if c.latest.as_ref().is_some_and(|p| p.release) {
                        released = Some(c.address.clone());
                    }
                }
                // A node that released this client is not in its placement
                // by that node's view; do not dial it again right away.
                if let Some(address) = released {
                    let (lo, hi) = self.backoff_bounds;
                    let (b, next) = self
                        .backoff
                        .entry(address)
                        .or_insert_with(|| (Backoff::new(lo, hi), now));
                    *next = now + b.fail().max(lo);
                }
                self.on_close_code(code);
            }
            Event::Closed { id, code } => {
                self.conns.remove(&id);
                self.on_close_code(code);
            }
            Event::Shutdown => {}
        }
    }

    fn on_close_code(&mut self, code: Option<ErrorCode>) {
        match code {
            Some(ErrorCode::SESSION_DISPLACED) => self.stop(PoolError::Displaced),
            Some(ErrorCode::ADMISSION_FAILED) => self.hello.join_token = Bytes::new(),
            _ => {}
        }
    }

    fn dial_done(&mut self, address: &str) {
        if let Some(n) = self.dialing.get_mut(address) {
            *n -= 1;
            if *n == 0 {
                self.dialing.remove(address);
            }
        }
    }

    fn on_placement(&mut self, id: u64, update: PlacementUpdate, now: Instant) {
        // The freshest token wins.
        if !update.placement.join_token.is_empty() {
            self.hello.join_token = update.placement.join_token.clone();
        }
        match &mut self.adopted {
            Some(v) if v.view_id != update.placement.view_id => {
                inc(&self.counters.view_disagreements);
            }
            // Every report of the adopted view adds the nodes it lists, so
            // the node a connection reached through the bootstrap address,
            // which never lists itself, is known once another node lists it.
            Some(v) => {
                for e in &update.placement.entries {
                    if !v.entries.iter().any(|x| x.node_id == e.node_id) {
                        v.entries.push(e.clone());
                    }
                }
            }
            None => {}
        }
        if let Some(c) = self.conns.get_mut(&id) {
            let same = c
                .latest
                .as_ref()
                .is_some_and(|p| p.placement.view_id == update.placement.view_id);
            if !same {
                c.latest_at = now;
            }
            c.latest = Some(update);
        }
        if self.adopted.is_none() {
            // The first placement applies at once.
            self.adopt_from(&[id], now);
        }
    }

    /// Adopts the view `reporters` report: the union of their entries is
    /// the whole placement, since each leaves out its own node.
    fn adopt_from(&mut self, reporters: &[u64], now: Instant) {
        let mut entries: Vec<PlacementEntry> = Vec::new();
        let mut view_id = None;
        for id in reporters {
            let Some(p) = self.conns.get(id).and_then(|c| c.latest.as_ref()) else {
                continue;
            };
            view_id = Some(p.placement.view_id);
            for e in &p.placement.entries {
                if !entries.iter().any(|x| x.node_id == e.node_id) {
                    entries.push(e.clone());
                }
            }
        }
        let Some(view_id) = view_id else { return };
        if self.adopted.is_some() {
            inc(&self.counters.placement_changes);
        }
        let changed = self.adopted.as_ref().is_none_or(|v| {
            let old: HashSet<&str> = v.entries.iter().map(|e| e.address.as_str()).collect();
            let new: HashSet<&str> = entries.iter().map(|e| e.address.as_str()).collect();
            old != new
        });
        if changed {
            self.last_set_change = Some(now);
        }
        self.adopted = Some(View { view_id, entries });
    }

    /// The agreement rule (W-CLU-12): a new view is adopted when two
    /// connections report it, or when one has reported it unchanged for
    /// `placement_dwell`, and the set of nodes changes at most once per
    /// `placement_dwell`. The rate limit protects a view that connections
    /// still report; once none does, the adopted view is dead, and the view
    /// the connections agree on is adopted at once (like replacing a
    /// failed connection).
    fn consider_views(&mut self, now: Instant) {
        let Some(current) = self.adopted.as_ref().map(|v| v.view_id) else {
            return;
        };
        let live: Vec<(&u64, &Conn)> = self.conns.iter().filter(|(_, c)| !c.closing).collect();
        let current_reported = live.iter().any(|(_, c)| {
            c.latest
                .as_ref()
                .is_some_and(|p| p.placement.view_id == current)
        });
        let rate_limited = self
            .last_set_change
            .is_some_and(|t| now.duration_since(t) < self.dwell);
        if rate_limited && current_reported {
            return;
        }
        let mut by_view: HashMap<[u8; 8], Vec<u64>> = HashMap::new();
        for (id, c) in &live {
            if let Some(p) = &c.latest
                && p.placement.view_id != current
            {
                by_view.entry(p.placement.view_id).or_default().push(**id);
            }
        }
        let agreed =
            |ids: &Vec<u64>| ids.len() >= 2 || (!current_reported && ids.len() == live.len());
        let stood = |ids: &Vec<u64>| {
            ids.iter().any(|id| {
                self.conns
                    .get(id)
                    .is_some_and(|c| now.duration_since(c.latest_at) >= self.dwell)
            })
        };
        // The most widely reported view wins.
        let pick = by_view
            .into_iter()
            .filter(|(_, ids)| agreed(ids) || stood(ids))
            .max_by_key(|(view, ids)| (ids.len(), *view));
        if let Some((_, ids)) = pick {
            self.adopt_from(&ids, now);
        }
    }

    fn backoff_ready(&self, address: &str, now: Instant) -> bool {
        self.backoff
            .get(address)
            .is_none_or(|(_, next)| now >= *next)
    }

    fn open_count(&self) -> usize {
        self.conns.values().filter(|c| !c.closing).count() + self.dialing.values().sum::<usize>()
    }

    /// The placed node a connection reaches: its remembered node, the
    /// entry with its address, or, for a connection through the bootstrap
    /// address that reports the adopted view without `RELEASE`, the one
    /// placed node its PLACEMENT leaves out (a node never lists itself).
    fn node_of(&self, c: &Conn) -> Option<String> {
        let v = self.adopted.as_ref()?;
        let known = c.node.clone().or_else(|| identify(v, c))?;
        v.entries
            .iter()
            .any(|e| e.node_id == known)
            .then_some(known)
    }

    /// Remembers every connection's node that can be worked out now.
    fn identify_all(&mut self) {
        let Some(v) = &self.adopted else { return };
        let found: Vec<(u64, String)> = self
            .conns
            .iter()
            .filter(|(_, c)| c.node.is_none())
            .filter_map(|(id, c)| identify(v, c).map(|n| (*id, n)))
            .collect();
        for (id, node) in found {
            if let Some(c) = self.conns.get_mut(&id) {
                c.node = Some(node);
            }
        }
    }

    /// True if a connection belongs to the adopted placement.
    fn is_wanted(&self, c: &Conn) -> bool {
        let Some(v) = &self.adopted else { return true };
        self.node_of(c).is_some()
            || c.latest
                .as_ref()
                .is_some_and(|p| p.placement.view_id == v.view_id && !p.release)
    }

    fn reconcile(&mut self) {
        if self.fatal {
            return;
        }
        let now = Instant::now();
        self.consider_views(now);
        self.identify_all();
        let max = usize::from(self.hello.max_connections);
        let live = self.conns.values().filter(|c| !c.closing).count();
        if live == 0 && self.dialing.is_empty() {
            // Every connection lost: cached direct addresses (below) and
            // the bootstrap in parallel; the first admitted wins.
            let (addr, tls) = self.bootstrap.clone();
            if self.backoff_ready(&addr, now) {
                self.start_dial(addr, tls, Duration::ZERO);
            }
        }
        let Some(view) = &self.adopted else { return };
        let wanted: Vec<(String, String, String, usize)> = view
            .entries
            .iter()
            .map(|e| {
                (
                    e.node_id.clone(),
                    e.address.clone(),
                    e.tls_name.clone(),
                    usize::from(e.connections.max(1)),
                )
            })
            .collect();
        let mut have: HashMap<String, usize> = HashMap::new();
        for c in self.conns.values().filter(|c| !c.closing) {
            if let Some(n) = self.node_of(c) {
                *have.entry(n).or_insert(0) += 1;
            }
        }
        for (node, address, tls, n) in &wanted {
            let mut count = have.get(node).copied().unwrap_or(0)
                + self.dialing.get(address).copied().unwrap_or(0);
            while count < *n && self.backoff_ready(address, now) {
                if self.open_count() >= max && !self.make_room() {
                    break;
                }
                self.start_dial(address.clone(), tls.clone(), self.dial_jitter);
                count += 1;
            }
        }
        // A connection through the bootstrap address is identified only once
        // it reports the adopted view, so its node may have been dialed
        // directly meanwhile. Close connections beyond what a node asked
        // for, the bootstrap one first.
        for (node, address, _, n) in &wanted {
            let mut ids: Vec<(bool, Instant, u64)> = self
                .conns
                .iter()
                .filter(|(_, c)| !c.closing && self.node_of(c).as_deref() == Some(node.as_str()))
                .map(|(id, c)| (c.address == *address, c.latest_at, *id))
                .collect();
            if ids.len() <= *n {
                continue;
            }
            // Direct connections sort last, so they are kept.
            ids.sort();
            for (_, _, id) in ids.iter().take(ids.len() - n) {
                if let Some(c) = self.conns.get_mut(id) {
                    c.closing = true;
                    c.handle.graceful_shutdown();
                }
            }
        }
    }

    /// Closes one connection outside the adopted placement to stay within
    /// `max_connections`, if a placed connection is up. Otherwise nodes
    /// release connections themselves: a node outside a client's placement
    /// sends `RELEASE` and closes once the client is placed elsewhere, and a
    /// node whose view still places it (stale, or across a partition) keeps
    /// serving the client.
    fn make_room(&mut self) -> bool {
        let wanted_up = self.conns.values().any(|c| !c.closing && self.is_wanted(c));
        if !wanted_up {
            return false;
        }
        let victim = self
            .conns
            .iter()
            .filter(|(_, c)| !c.closing && !self.is_wanted(c))
            .min_by_key(|(_, c)| c.latest_at)
            .map(|(id, _)| *id);
        match victim.and_then(|id| self.conns.get_mut(&id)) {
            Some(c) => {
                c.closing = true;
                c.handle.graceful_shutdown();
                true
            }
            None => false,
        }
    }

    fn start_dial(&mut self, address: String, tls_name: String, max_delay: Duration) {
        *self.dialing.entry(address.clone()).or_insert(0) += 1;
        let dial = self.dial.clone();
        let config = self.config.clone();
        let hello = self.hello.clone();
        let events = self.events_tx.clone();
        let next_id = self.next_id.clone();
        tokio::spawn(async move {
            if !max_delay.is_zero() {
                tokio::time::sleep(jitter(max_delay)).await;
            }
            let with_token = !hello.join_token.is_empty();
            let result = async {
                let io = dial(address.clone(), tls_name.clone())
                    .await
                    .map_err(weftmux_core::Error::Io)?;
                admission::connect(io, config, hello).await
            }
            .await;
            match result {
                Ok(admitted) => {
                    let id = next_id.fetch_add(1, Ordering::Relaxed);
                    let handle = admitted.handle.clone();
                    let _ = events.send(Event::Admitted {
                        id,
                        address,
                        handle: admitted.handle,
                        incoming: admitted.incoming,
                        placement: admitted.placement,
                        with_token,
                    });
                    let _ = admitted.connection.await;
                    let _ = events.send(Event::Closed {
                        id,
                        code: handle.peer_goaway_code(),
                    });
                }
                Err(e) => {
                    let _ = events.send(Event::DialFailed {
                        address,
                        code: e.code(),
                    });
                }
            }
        });
    }

    /// Forwards a connection's placements, draining, and requests.
    fn watch_conn(&self, id: u64, handle: &Handle, mut incoming: Incoming) {
        if let Some(mut rx) = handle.placements() {
            let events = self.events_tx.clone();
            tokio::spawn(async move {
                rx.borrow_and_update();
                while rx.changed().await.is_ok() {
                    let update = rx.borrow_and_update().clone();
                    if let Some(update) = update
                        && events.send(Event::Placement { id, update }).is_err()
                    {
                        return;
                    }
                }
            });
        }
        let events = self.events_tx.clone();
        let h = handle.clone();
        tokio::spawn(async move {
            h.draining().await;
            let _ = events.send(Event::Draining {
                id,
                code: h.peer_goaway_code(),
            });
        });
        let tx = self.incoming_tx.clone();
        tokio::spawn(async move {
            while let Some(next) = incoming.next().await {
                let Ok(inbound) = next else { break };
                if tx.send(inbound).await.is_err() {
                    break;
                }
            }
        });
    }
}
