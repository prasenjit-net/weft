# weftmux-cluster guide

The optional cluster layer. Use it when one edge server is not enough: several edge **nodes** behind a load balancer, each client instance connected to several of them, and a request for a client reachable from any node.

Status: implemented and tested in one process with a simulated network. It has not yet run in a real deployment. Prefer plain `weftmux-core` plus `weftmux-hyper` unless you need several edge nodes.

Runnable in-process example: [recipes.md §10](recipes.md#10-a-cluster-in-one-process). Production-shaped examples: `crates/weftmux-cluster/README.md` and `crates/weftmux-cluster/examples/cluster_node.rs` / `cluster_client.rs`.

## Model

```text
                     ┌──────── gossip (UDP, chitchat): membership, directory, revocations ────────┐
 browser ─HTTP─▶  node-1 ◀══ peer link (Weft over mTLS) ══▶ node-2 ◀══ peer link ══▶ node-3
                    ▲                                          ▲
                    ╚═══════ client connections (Weft over TLS) ╝  ◀── ClientPool "orders-svc/7"
```

- A **client instance** (`ClientPool`) has a stable `client_id` such as `orders-svc/7`, and a random `session_id` per process. It dials a **bootstrap** address (the load balancer), is admitted, and is told its **placement**: which nodes to connect to. It then keeps connections to those nodes, about `pool_size` (3) of them.
- Admission runs your **`Admit`** hook, which returns the **routes** (`RouteKey`) the client serves, for example `orders-svc`.
- Every node computes the same placement (weighted rendezvous hashing, spread across zones), so the client's landing node does not matter. A node outside the placement admits the client only as a temporary **landing** connection and releases it once the client is connected elsewhere.
- Later connections present an HMAC **join token** instead of full authentication, so reconnect storms are cheap.
- Nodes publish which clients they hold through **gossip** (the `Membership` trait). Any node can `send_request(route, req)`: it serves it on a local client connection, or forwards it over a **peer link** to a node that has one.
- Revocations spread through gossip within seconds. A second live process with the same `client_id` displaces the older one.

## Dependencies

```toml
weftmux-cluster = "0.1.0-alpha.1"   # default features: gossip (chitchat), zstd
```

Without the `gossip` feature, implement `Membership` yourself.

## Node

```rust,ignore
let node: Node = Node::builder("edge-3")             // node ID, unique and stable
    .zone("eu-west-1b")                               // failure zone; placements spread across zones
    .client_address("edge-3.example.net:7443", "edge-3.example.net") // direct address + TLS name sent to clients
    .peer_address("10.0.1.13:7444")                   // internal address other nodes dial
    .membership(ChitchatMembership::start(gossip).await?)  // REQUIRED; its node ID must equal "edge-3"
    .cluster_key(ClusterKey::new(secret_32_bytes)?)   // REQUIRED; same on every node; ≥ 16 bytes
    .admit(MyAdmit)                                   // REQUIRED
    .peer_dialer(|node_id, address| async move { /* mTLS dial */ })  // needed to dial peer links
    .start()?;                                        // inside a tokio runtime
```

`start()` fails with `BuildError::Missing("membership" | "cluster_key" | "admit")`, or `BuildError::Invalid(..)` if the membership's node ID differs from the builder's, or `pool_size`, `forward_attempts`, or `max_peer_links` is 0.

Every pair of nodes keeps a peer link, dialed by the node with the lower ID. Give every node a `peer_dialer`; a node without one only accepts links.

**Builder settings** (each also a field of `NodeConfig`, readable through `node.config()`):

| Setter | Default | Meaning |
| --- | --- | --- |
| `zone(s)` | `"default"` | Failure zone |
| `capacity(u32)` | 1 | Relative weight in placement. 0 takes no clients |
| `client_address(addr, tls_name)` | the node ID | Direct client address sent in PLACEMENT |
| `peer_address(addr)` | the node ID | Address peers dial |
| `pool_size(usize)` | 3 | Nodes per client instance |
| `join_token_ttl(Duration)` | 10 min | Join-token lifetime |
| `token_skew(Duration)` | 30 s | Clock allowance on token expiry |
| `forward_attempts(u32)` | 2 | Attempts per request before 502 or 503 |
| `replay_buffer(usize)` | 64 KiB | Body bytes kept to replay a refused forward |
| `request_timeout(Duration)` | 60 s | Time until the response head. `Admission::request_timeout` overrides per client |
| `local_slack(f64)` | 0.25 | How much busier a local holder may be before a remote one wins |
| `max_peer_links(usize)` | 4 | Peer links per node pair |
| `admission_rate((u32, u32))` | (200, 1,000) | Admissions per second, and burst |
| `require_admission(bool)` | false | Close clients that do not do cluster admission (plain `handshake` clients) |
| `revalidate_interval(Option<Duration>)` | `None` | Re-run `Admit` on open connections this often |
| `duplicate_client_ids(DuplicateClientIds)` | `Displace` | `Displace` the older session, or `Allow` |
| `tick(Duration)` | 1 s | Timer, load-publishing, and token-refresh period |
| `memory_budget(MemoryBudget)` | half the cgroup memory limit, or 4 GiB (`default_memory_budget()`) | Shared by all of the node's connections. Above 90% for 10 s, the node stops admitting clients |
| `client_config(Config)` | `client_config(&budget)`: 4 MiB connection window, 4 MiB send buffer, 8 compressed streams | Settings for client connections |
| `peer_config(Config)` | `peer_config(&budget)`: 10,000 streams, 1 MiB stream window, 64 MiB connection window, no compression | Settings for peer links |
| `clock(impl Clock)` | `SystemClock` | Time source for tokens |
| `inject_trace_context(Fn(&mut HeaderMap))` | none | Add trace context to forwarded requests (for example an OpenTelemetry propagator) |

If you pass your own `client_config` or `peer_config`, give it the same `MemoryBudget` (`.memory_budget(budget.clone())`), or those connections escape the budget.

**`Node` methods.** `Node` is `Clone` (cheap).

```rust,ignore
pub async fn serve_client<T: Io>(&self, io: T, identity: TransportIdentity) -> Result<(), ServeError>;
pub async fn serve_peer<T: Io>(&self, io: T, identity: TransportIdentity) -> Result<(), ServeError>;
pub async fn send_request<B: Body>(&self, route: &RouteKey, req: http::Request<B>)
    -> Result<http::Response<RecvBody>, ForwardError>;
pub async fn open_tunnel(&self, route: &RouteKey, req: http::Request<()>)
    -> Result<TunnelOutcome, ForwardError>;
pub fn revoke(&self, target: Revocation, reason: &str);
pub fn lift(&self, target: Revocation);
pub async fn drain(&self, timeout: Duration);   // leave placements, move clients off, close
pub async fn shutdown(&self);                   // close everything, leave gossip, stop tasks
pub fn abort(&self);                            // stop at once, no GOAWAY (tests)
pub fn metrics(&self) -> NodeMetrics;
pub fn sessions(&self) -> Vec<(String, [u8; 16], usize)>;  // (client_id, session_id, connections)
pub fn live_nodes(&self) -> Vec<String>;
pub fn node_id(&self) -> &str;
pub fn config(&self) -> &NodeConfig;
```

- `serve_client`: run one per accepted client transport, on its own task. It does the handshake and admission, registers the client, and returns when the connection ends. Pass what your TLS layer verified as `TransportIdentity` (`TransportIdentity::none()` for plain TCP). A client that does plain `handshake` instead of admission is served as an ordinary, unrouted connection, or closed if `require_admission` is set.
- `serve_peer`: run one per accepted transport on the **internal** peer port. `identity.name` must be the dialing node's ID, verified by mTLS under a cluster CA. Without it: `ServeError::PeerRefused`. Never expose this port publicly. Peer links carry the trusted `weft-hop`/`weft-deadline` headers.
- `send_request`: what your browser-facing service calls. It strips the internal headers, chooses a holder of the route by power-of-two choices (local preferred within `local_slack`), and retries refused attempts at another holder while the body is replayable. The deadline covers the time until the response head: `request_timeout`, the client's override, or a sooner `Deadline(Instant)` request extension. Right after a client connects, gossip may not list it yet (`ForwardError::NoRoute`).
- `open_tunnel`: the same for WebSocket/CONNECT. The deadline covers only the acceptance. There is no `Forwarder` for nodes: in a hyper service, call `hyper::upgrade::on(&mut req)` before handing the request over, then join the upgraded connection to the `Tunnel` with `copy_bidirectional`, rebuilding `Upgrade`/`Connection` on the 101 as `weftmux_hyper::edge` does.

```rust,ignore
pub enum ForwardError { NoRoute(RouteKey), Refused, Overloaded, Deadline, NotReplayable, Upstream(Error) }
impl ForwardError { pub fn status(&self) -> StatusCode; }  // Overloaded → 503, Deadline → 504, else 502
pub enum ServeError { Connection(weftmux_core::Error), Refused(ErrorCode), PeerRefused(&'static str) }
pub struct Deadline(pub tokio::time::Instant);             // request extension
pub const WEFT_HOP: HeaderName;  pub const WEFT_DEADLINE: HeaderName;  pub const WEFT_ROUTE: HeaderName;
pub fn strip_internal_headers(headers: &mut HeaderMap);    // send_request does this for you
```

## Admission hook

```rust,ignore
pub trait Admit: Send + Sync + 'static {
    fn admit(&self, hello: &Hello, transport: &TransportIdentity)
        -> impl Future<Output = Result<Admission, Reject>> + Send;
}
// Implement it with `async fn admit(&self, hello: &Hello, transport: &TransportIdentity) -> Result<Admission, Reject>`.

pub struct Hello { pub client_id: String, pub session_id: [u8; 16], pub max_connections: u16, pub token: TokenStatus }
pub enum TokenStatus { Absent, Valid, Invalid(TokenError) }
pub struct TransportIdentity { pub certificate: Option<Bytes>, pub name: Option<String> }
//   TransportIdentity::none(), ::verified(name, cert), .certificate_hash()
pub struct Admission { pub routes: Vec<RouteKey>, pub request_timeout: Option<Duration> }
pub struct Reject { pub reason: String }   // Reject::new("why"); logged, not sent
pub struct RouteKey;                        // From<&str>, From<String>, as_str(), Display
```

- Admit if the `client_id` matches the verified transport identity (for example the mTLS certificate's name), **or** if `hello.token == TokenStatus::Valid`. Whether a valid token alone is enough is your decision.
- The node has already checked the revocation list, the admission rate, memory, and the token before calling the hook.
- The hook runs within the handshake timeout (10 s), and again every `revalidate_interval` if set. Keep it fast.
- A `Reject` closes the connection with GOAWAY `ADMISSION_FAILED`.

## ClientPool

```rust,ignore
let pool: ClientPool = ClientPool::builder()
    .client_id("orders-svc/7")                          // REQUIRED, stable per instance
    .bootstrap("edge.example.net:7443", "edge.example.net")   // REQUIRED: (address, TLS name)
    .dial(|address, tls_name| async move { /* TLS dial with this client's cert */ })   // REQUIRED
    .connect()                                          // resolves once one connection is admitted
    .await?;
```

| Builder | Default | Meaning |
| --- | --- | --- |
| `max_connections(u16)` | 8 | Most connections held at once |
| `config(Config)` | `Config::default()` | Connection settings |
| `placement_dwell(Duration)` | 30 s | Minimum time between placement changes, and how long one node's report must stand before it alone is adopted |
| `redial_backoff(min, max)` | 1 s to 60 s, full jitter | Redial backoff |
| `dial_jitter(Duration)` | 250 ms | Random delay before each parallel dial |

`dial` is `Fn(String, String) -> impl Future<Output = io::Result<impl Io>>`, where `Io` is `AsyncRead + AsyncWrite + Unpin + Send + 'static`. It is called for the bootstrap and for each placed node's direct address. Return the transport, already TLS-wrapped.

```rust,ignore
impl ClientPool {
    pub fn incoming(&self) -> PoolIncoming;      // merged requests from all connections; FIRST call only
    pub async fn closed(&self) -> PoolError;     // Displaced | Shutdown
    pub fn shutdown(&self);
    pub fn connections(&self) -> Vec<PoolConnection>;   // { address, landing, view_id }
    pub async fn wait_for(&self, f: impl Fn(&[PoolConnection]) -> bool);
    pub fn session_id(&self) -> [u8; 16];
    pub fn metrics(&self) -> PoolMetrics;
}
impl PoolIncoming { pub async fn next(&mut self) -> Option<Inbound>; }   // None once the pool stopped
```

- The pool answers requests; it does not send them. Answer each `Inbound` as with `weftmux-core` (`inbound.responder.send_response(..)`), each on its own task. Unlike `Incoming`, `PoolIncoming::next` yields `Inbound` directly, not a `Result`.
- `incoming()` hands the stream out once. Later calls get an empty stream that yields `None` at once.
- `connect()` retries failed dials with backoff, and fails only with `PoolError::Refused` (full authentication refused) or `Displaced`.
- `closed()` resolves with `PoolError::Displaced` if another process took over the `client_id`. The pool does not reconnect after that; exit, or restart with care.
- The pool reconnects, follows placement changes make-before-break, and backs off with jitter on its own.

## Membership and gossip

```rust,ignore
pub trait Membership: Send + Sync + 'static {
    fn node_id(&self) -> &str;
    fn set(&self, key: &str, value: &str);
    fn delete(&self, key: &str);
    fn live(&self) -> Vec<NodeState>;           // NodeState { node_id, generation, values }
    fn subscribe(&self) -> watch::Receiver<u64>;
    fn leave(&self) {}
}
```

- `gossip::ChitchatMembership::start(GossipConfig).await?` (feature `gossip`). `GossipConfig::new(node_id, udp_addr)`, then set `seeds` (`"host:port"` of a few nodes), and optionally `cluster_id` (default `"weft"`), `advertise_addr`, `gossip_interval` (500 ms), and `dead_node_grace_period` (1 h). Gossip is UDP and unauthenticated: keep it on a private network.
- `MemoryNetwork::new(interval, failure_timeout)` and `net.join(node_id) -> MemoryMembership` simulate gossip in one process, for tests. `kill`, `partition`, `cut_one_way`, `heal`, and `round` control the simulation.

## Keys, tokens, revocation

- `ClusterKey::new(bytes)` needs at least 16 bytes (32 random bytes recommended), and fails with `WeakKey` otherwise. To rotate: deploy `ClusterKey::new(new)?.with_previous(old)?` everywhere, then drop `previous` after one `join_token_ttl`.
- Join tokens are issued by nodes and carried by the pool automatically. `token::JoinTokens` is public for tests and tools.
- `node.revoke(Revocation::client("orders-svc/7"), "reason")` closes every session of that client cluster-wide within the gossip convergence time and refuses its tokens, until `node.lift(..)`. `Revocation::session(id)` revokes one process; the entry expires on its own.

## Metrics

`node.metrics()` returns `NodeMetrics` (`#[non_exhaustive]`): admissions (`admitted`, `admitted_with_token`, `full_authentications`, `refused_admission_failed`, `refused_enhance_your_calm`), traffic (`served_locally`, `forwarded`, `relayed`, `failed: [502, 503, 504]`, `retries_after_refused`, `retries_skipped_not_replayable`, `deadline_expired: [first hop, holder]`, `holder_refused`), placement (`placements_sent`, `view_changes`, `landing_open`, `landing_released`), safety (`sessions_displaced`, `revocations_enforced`), and topology (`client_connections`, `peer_links`, `peer_links_dialed`, `directory_age`). `pool.metrics()` returns `PoolMetrics { admitted, full_authentications, dial_failures, placement_changes, view_disagreements }`.

## Security checklist

- Client port: TLS. Admit on the mTLS identity (`TransportIdentity::verified(name, Some(cert_der))`) or a valid join token. Tokens are bound to the certificate when one was presented.
- Peer port: mTLS under a cluster CA, on a private network only. `identity.name` = the peer's node ID.
- Gossip: a private network only.
- `ClusterKey`: secret, random, identical on every node.
- The examples use plain TCP and admit everyone. Do not ship that.
