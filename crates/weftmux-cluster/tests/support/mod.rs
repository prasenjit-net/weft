//! A multi-node cluster in one process (DESIGN.md section 12, "Cluster"):
//! in-memory transports, simulated gossip, and clients that echo.
#![allow(
    dead_code,
    unreachable_pub,
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::type_complexity
)]

use std::collections::{BTreeMap, HashMap, HashSet};
use std::io;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::{Duration, SystemTime};

use bytes::Bytes;
use http_body_util::{BodyExt, Empty, Full};
use tokio::io::{AsyncRead, AsyncWrite, DuplexStream, ReadBuf};
use tokio::sync::mpsc;
use tokio::task::JoinSet;
use weftmux_cluster::{
    Admission, Admit, ClientPool, ClusterKey, Hello, MemoryNetwork, Node, NodeBuilder, Reject,
    RouteKey, TokenStatus, TransportIdentity,
};

// ===================================================================== fabric

/// A switch on a link: while cut, reads and writes wait, as TCP stalls
/// during a partition; healing wakes them and nothing is lost.
#[derive(Default)]
pub struct Gate {
    cut: AtomicBool,
    waiters: Mutex<Vec<std::task::Waker>>,
}

impl Gate {
    fn blocked(&self, cx: &Context<'_>) -> bool {
        if !self.cut.load(Ordering::Acquire) {
            return false;
        }
        self.waiters.lock().unwrap().push(cx.waker().clone());
        // Re-check, in case the link healed in between.
        self.cut.load(Ordering::Acquire)
    }

    fn set(&self, cut: bool) {
        self.cut.store(cut, Ordering::Release);
        if !cut {
            for w in self.waiters.lock().unwrap().drain(..) {
                w.wake();
            }
        }
    }
}

/// A transport that a partition can stall.
pub struct Wire {
    io: DuplexStream,
    gate: Arc<Gate>,
}

impl AsyncRead for Wire {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if self.gate.blocked(cx) {
            return Poll::Pending;
        }
        Pin::new(&mut self.io).poll_read(cx, buf)
    }
}

impl AsyncWrite for Wire {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        data: &[u8],
    ) -> Poll<io::Result<usize>> {
        if self.gate.blocked(cx) {
            return Poll::Pending;
        }
        Pin::new(&mut self.io).poll_write(cx, data)
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_flush(cx)
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_shutdown(cx)
    }
}

/// Who connects to whom, by name: `nX:client`, `nX:peer`, and `lb`, which
/// picks a random live client listener (the load balancer).
#[derive(Clone, Default)]
pub struct Fabric {
    inner: Arc<Mutex<FabricInner>>,
}

#[derive(Default)]
struct FabricInner {
    listeners: BTreeMap<String, mpsc::UnboundedSender<(Wire, String)>>,
    /// Every wire, by the two endpoint owners, for partitions.
    wires: Vec<(String, String, Arc<Gate>)>,
    blocked: HashSet<(String, String)>,
}

fn owner(addr: &str) -> String {
    addr.split(':').next().unwrap_or(addr).to_owned()
}

impl Fabric {
    pub fn listen(&self, addr: &str) -> mpsc::UnboundedReceiver<(Wire, String)> {
        let (tx, rx) = mpsc::unbounded_channel();
        self.inner
            .lock()
            .unwrap()
            .listeners
            .insert(addr.to_owned(), tx);
        rx
    }

    pub fn unlisten(&self, owner_name: &str) {
        self.inner
            .lock()
            .unwrap()
            .listeners
            .retain(|a, _| owner(a) != owner_name);
    }

    /// Dials `to` on behalf of `from`.
    pub fn dial(&self, from: &str, to: &str) -> io::Result<Wire> {
        let mut f = self.inner.lock().unwrap();
        let to = if to == "lb" {
            let live: Vec<String> = f
                .listeners
                .keys()
                .filter(|a| a.ends_with(":client") && !f.blocked.contains(&(owner(from), owner(a))))
                .cloned()
                .collect();
            if live.is_empty() {
                return Err(io::ErrorKind::ConnectionRefused.into());
            }
            live[rand::random_range(0..live.len())].clone()
        } else {
            to.to_owned()
        };
        if f.blocked.contains(&(owner(from), owner(&to))) {
            return Err(io::ErrorKind::TimedOut.into());
        }
        let Some(listener) = f.listeners.get(&to) else {
            return Err(io::ErrorKind::ConnectionRefused.into());
        };
        let (a, b) = tokio::io::duplex(256 * 1024);
        let gate = Arc::new(Gate::default());
        listener
            .send((
                Wire {
                    io: a,
                    gate: gate.clone(),
                },
                owner(from),
            ))
            .map_err(|_| io::Error::from(io::ErrorKind::ConnectionRefused))?;
        f.wires.retain(|(_, _, g)| Arc::strong_count(g) > 1);
        f.wires.push((owner(from), owner(&to), gate.clone()));
        Ok(Wire { io: b, gate })
    }

    /// Cuts every wire between the two groups, and blocks new dials.
    pub fn partition(&self, a: &[&str], b: &[&str]) {
        let mut f = self.inner.lock().unwrap();
        for x in a {
            for y in b {
                f.blocked.insert(((*x).to_owned(), (*y).to_owned()));
                f.blocked.insert(((*y).to_owned(), (*x).to_owned()));
            }
        }
        let blocked = f.blocked.clone();
        for (x, y, gate) in &f.wires {
            if blocked.contains(&(x.clone(), y.clone())) {
                gate.set(true);
            }
        }
    }

    pub fn heal(&self) {
        let mut f = self.inner.lock().unwrap();
        f.blocked.clear();
        for (_, _, gate) in &f.wires {
            gate.set(false);
        }
    }
}

// ===================================================================== admit

/// Admits everyone not refused, and counts full authentications.
#[derive(Default)]
pub struct TestAdmit {
    pub calls: AtomicU64,
    pub full: AtomicU64,
    pub refused: Mutex<HashSet<String>>,
    pub timeouts: Mutex<HashMap<String, Duration>>,
    pub tokens: Mutex<Vec<TokenStatus>>,
}

impl Admit for TestAdmit {
    async fn admit(&self, hello: &Hello, _t: &TransportIdentity) -> Result<Admission, Reject> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        self.tokens.lock().unwrap().push(hello.token);
        if hello.token != TokenStatus::Valid {
            self.full.fetch_add(1, Ordering::Relaxed);
        }
        if self.refused.lock().unwrap().contains(&hello.client_id) {
            return Err(Reject::new("refused by test"));
        }
        Ok(Admission {
            routes: vec![route_of(&hello.client_id)],
            request_timeout: self.timeouts.lock().unwrap().get(&hello.client_id).copied(),
        })
    }
}

/// Clients `svc-a/1`, `svc-a/2` serve route `svc-a`.
pub fn route_of(client_id: &str) -> RouteKey {
    RouteKey::from(client_id.split('/').next().unwrap_or(client_id))
}

// ===================================================================== cluster

pub struct Options {
    pub gossip_interval: Duration,
    pub failure_timeout: Duration,
    pub tick: Duration,
    pub dwell: Duration,
    pub zones: Vec<&'static str>,
    pub configure: Arc<dyn Fn(&str, NodeBuilder) -> NodeBuilder + Send + Sync>,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            gossip_interval: Duration::from_millis(100),
            failure_timeout: Duration::from_secs(1),
            tick: Duration::from_millis(100),
            dwell: Duration::from_secs(2),
            zones: vec!["z1", "z2", "z3"],
            configure: Arc::new(|_, b| b),
        }
    }
}

pub struct Cluster {
    pub net: MemoryNetwork,
    pub fabric: Fabric,
    pub admit: Arc<TestAdmit>,
    pub key: ClusterKey,
    pub nodes: BTreeMap<String, Node>,
    tasks: HashMap<String, Arc<Mutex<JoinSet<()>>>>,
    pub opts: Options,
    /// Clock offsets per node, for skew tests.
    pub skew: HashMap<String, i64>,
    /// Wall-clock time at the start, and the tokio instant it maps to:
    /// node clocks follow tokio's (paused) time from here.
    epoch: (SystemTime, tokio::time::Instant),
}

impl Cluster {
    pub async fn new(n: usize, opts: Options) -> Self {
        let mut c = Self {
            net: MemoryNetwork::new(opts.gossip_interval, opts.failure_timeout),
            fabric: Fabric::default(),
            admit: Arc::new(TestAdmit::default()),
            key: ClusterKey::new([7u8; 32]).unwrap(),
            nodes: BTreeMap::new(),
            tasks: HashMap::new(),
            opts,
            skew: HashMap::new(),
            epoch: (SystemTime::now(), tokio::time::Instant::now()),
        };
        for i in 0..n {
            c.start(&format!("n{i}"));
        }
        c.settle().await;
        c
    }

    /// Starts (or restarts) node `id`.
    pub fn start(&mut self, id: &str) {
        let zones = &self.opts.zones;
        let idx: usize = id.trim_start_matches('n').parse().unwrap_or(0);
        let zone = zones[idx % zones.len()].to_owned();
        let fabric = self.fabric.clone();
        let me = id.to_owned();
        let offset = self.skew.get(id).copied().unwrap_or(0);
        let epoch = self.epoch;
        let builder = Node::builder(id)
            .zone(zone)
            .client_address(format!("{id}:client"), id)
            .peer_address(format!("{id}:peer"))
            .membership(self.net.join(id))
            .cluster_key(self.key.clone())
            .admit(self.admit.clone())
            .tick(self.opts.tick)
            .clock(move || {
                let now = epoch.0 + epoch.1.elapsed();
                if offset >= 0 {
                    now + Duration::from_secs(offset as u64)
                } else {
                    now - Duration::from_secs((-offset) as u64)
                }
            })
            .peer_dialer(move |_node, addr| {
                let r = fabric.dial(&me, &addr);
                async move { r }
            });
        let node = (self.opts.configure)(id, builder).start().unwrap();
        let set = Arc::new(Mutex::new(JoinSet::new()));
        for (suffix, peer) in [("client", false), ("peer", true)] {
            let mut rx = self.fabric.listen(&format!("{id}:{suffix}"));
            let node = node.clone();
            let set2 = set.clone();
            set.lock().unwrap().spawn(async move {
                while let Some((wire, from)) = rx.recv().await {
                    let node = node.clone();
                    set2.lock().unwrap().spawn(async move {
                        if peer {
                            let _ = node
                                .serve_peer(wire, TransportIdentity::verified(from, None))
                                .await;
                        } else {
                            let _ = node.serve_client(wire, TransportIdentity::none()).await;
                        }
                    });
                }
            });
        }
        self.tasks.insert(id.to_owned(), set);
        self.nodes.insert(id.to_owned(), node);
    }

    /// Kills node `id` at once: every connection drops, gossip stops.
    pub fn kill(&mut self, id: &str) {
        self.fabric.unlisten(id);
        self.net.kill(id);
        if let Some(n) = self.nodes.remove(id) {
            n.abort();
        }
        if let Some(t) = self.tasks.remove(id) {
            t.lock().unwrap().abort_all();
        }
    }

    /// Drains node `id`, then stops it.
    pub async fn drain(&mut self, id: &str, timeout: Duration) {
        let node = self.nodes[id].clone();
        node.drain(timeout).await;
        self.kill(id);
    }

    pub fn node(&self, id: &str) -> &Node {
        &self.nodes[id]
    }

    /// Waits until every node sees every other and all peer links are up.
    pub async fn settle(&self) {
        let ids: Vec<String> = self.nodes.keys().cloned().collect();
        for _ in 0..500 {
            let ok = self.nodes.values().all(|n| {
                let mut live = n.live_nodes();
                live.sort();
                live == ids && n.metrics().peer_links.len() == ids.len() - 1
            });
            if ok {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        panic!("cluster did not settle");
    }

    /// A client pool for `client_id` that echoes `client_id path` and the
    /// request body.
    pub async fn client(&self, client_id: &str) -> ClientPool {
        self.client_with(client_id, |b| b).await
    }

    pub async fn client_with(
        &self,
        client_id: &str,
        f: impl FnOnce(weftmux_cluster::PoolBuilder) -> weftmux_cluster::PoolBuilder,
    ) -> ClientPool {
        let fabric = self.fabric.clone();
        let me = client_id.replace('/', "-");
        let builder = ClientPool::builder()
            .client_id(client_id)
            .bootstrap("lb", "lb")
            .dial(move |addr, _tls| {
                let r = fabric.dial(&me, &addr);
                async move { r }
            })
            .placement_dwell(self.opts.dwell)
            .redial_backoff(Duration::from_millis(50), Duration::from_secs(1))
            .dial_jitter(Duration::from_millis(20));
        let pool = f(builder).connect().await.unwrap();
        echo(client_id.to_owned(), pool.incoming());
        pool
    }

    /// Sends `GET /path` to `route` from node `from`; the body text.
    pub async fn get(
        &self,
        from: &str,
        route: &str,
        path: &str,
    ) -> Result<String, weftmux_cluster::ForwardError> {
        let req = http::Request::get(format!("http://svc{path}"))
            .body(Empty::<Bytes>::new())
            .unwrap();
        let res = self.nodes[from]
            .send_request(&RouteKey::from(route), req)
            .await?;
        let body = res.into_body().collect().await.unwrap().to_bytes();
        Ok(String::from_utf8(body.to_vec()).unwrap())
    }

    pub async fn post(
        &self,
        from: &str,
        route: &str,
        body: Bytes,
    ) -> Result<String, weftmux_cluster::ForwardError> {
        let req = http::Request::post("http://svc/upload")
            .body(Full::new(body))
            .unwrap();
        let res = self.nodes[from]
            .send_request(&RouteKey::from(route), req)
            .await?;
        let body = res.into_body().collect().await.unwrap().to_bytes();
        Ok(String::from_utf8(body.to_vec()).unwrap())
    }
}

/// Answers every request with `client_id path`, and the request body's
/// length for POSTs. `/slow/<ms>` waits first.
pub fn echo(client_id: String, mut incoming: weftmux_cluster::PoolIncoming) {
    tokio::spawn(async move {
        while let Some(inbound) = incoming.next().await {
            let id = client_id.clone();
            tokio::spawn(async move {
                if inbound.responder.is_tunnel() {
                    // Echo the tunnel's bytes back.
                    let ok = http::Response::builder().status(200).body(()).unwrap();
                    if let Ok(t) = inbound.responder.accept_tunnel(ok).await {
                        let (mut r, mut w) = tokio::io::split(t);
                        let _ = tokio::io::copy(&mut r, &mut w).await;
                        let _ = tokio::io::AsyncWriteExt::shutdown(&mut w).await;
                    }
                    return;
                }
                let (parts, body) = inbound.request.into_parts();
                let path = parts.uri.path().to_owned();
                if let Some(ms) = path.strip_prefix("/slow/") {
                    tokio::time::sleep(Duration::from_millis(ms.parse().unwrap_or(0))).await;
                }
                let n = body
                    .collect()
                    .await
                    .map(|b| b.to_bytes().len())
                    .unwrap_or(0);
                let mut text = format!("{id} {path}");
                if n > 0 {
                    text.push_str(&format!(" {n}"));
                }
                if let Some(t) = parts.headers.get("traceparent") {
                    text.push_str(&format!(" trace={}", t.to_str().unwrap()));
                }
                for h in ["weft-hop", "weft-deadline", "weft-route"] {
                    if parts.headers.contains_key(h) {
                        text.push_str(&format!(" LEAKED {h}"));
                    }
                }
                let _ = inbound
                    .responder
                    .send_response(http::Response::new(Full::new(Bytes::from(text))))
                    .await;
            });
        }
    });
}

/// Polls `f` every 20 ms until it holds, for at most `secs` seconds.
pub async fn eventually(secs: u64, what: &str, mut f: impl FnMut() -> bool) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(secs);
    while tokio::time::Instant::now() < deadline {
        if f() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("timed out waiting for: {what}");
}

/// The nodes a pool is connected to, by node ID.
pub fn nodes_of(pool: &ClientPool) -> Vec<String> {
    let mut v: Vec<String> = pool
        .connections()
        .iter()
        .map(|c| c.address.split(':').next().unwrap().to_owned())
        .collect();
    v.sort();
    v
}

/// The nodes holding a pool's session, from the nodes' own state.
pub fn holders(c: &Cluster, pool: &ClientPool) -> Vec<String> {
    let sid = pool.session_id();
    let mut v: Vec<String> = c
        .nodes
        .iter()
        .filter(|(_, n)| {
            n.sessions()
                .iter()
                .any(|(_, s, conns)| *s == sid && *conns > 0)
        })
        .map(|(id, _)| id.clone())
        .collect();
    v.sort();
    v
}

/// True once a pool is on exactly `n` nodes with no landing connection
/// left and none being released: a settled state to take a baseline from.
pub fn placed(c: &Cluster, pool: &ClientPool, n: usize) -> bool {
    let conns = pool.connections();
    holders(c, pool).len() == n && conns.len() == n && conns.iter().all(|p| !p.landing)
}
