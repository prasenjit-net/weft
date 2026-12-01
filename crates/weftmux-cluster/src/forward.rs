//! Requests to routes, served locally or forwarded to the node holding the
//! route's client (DESIGN.md section 11, "Directory and forwarding").

use std::collections::HashSet;
use std::time::Duration;

use http::header::{HeaderMap, HeaderName, HeaderValue};
use http::{Request, Response, StatusCode};
use http_body::Body;
use tokio::time::Instant;
use tracing::Instrument;
use weftmux_core::{
    BoxError, Error, ErrorCode, Handle, Inbound, RecvBody, ReplayBody, SendError, TunnelOutcome,
};

use crate::admit::RouteKey;
use crate::directory::NodeStatus;
use crate::metrics::Counters;
use crate::node::Node;

/// Names the first node of a forwarded request; a request that carries it
/// is never forwarded again (W-CLU-09).
pub const WEFT_HOP: HeaderName = HeaderName::from_static("weft-hop");
/// Milliseconds left until the response head is due (W-CLU-10).
pub const WEFT_DEADLINE: HeaderName = HeaderName::from_static("weft-deadline");
/// The route the first node chose a holder for.
pub const WEFT_ROUTE: HeaderName = HeaderName::from_static("weft-route");

/// A deadline the edge sets for one request, as a request extension; the
/// node uses it when it is sooner than the route's `request_timeout`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Deadline(pub Instant);

/// Why a request to a route got no response.
#[derive(Debug, thiserror::Error)]
pub enum ForwardError {
    /// No client serves the route.
    #[error("no client serves route {0}")]
    NoRoute(RouteKey),
    /// Every attempt was refused (`forward_attempts` used up).
    #[error("every attempt was refused")]
    Refused,
    /// Every attempt was refused because the holder was overloaded.
    #[error("every holder was overloaded")]
    Overloaded,
    /// The deadline passed before a response head arrived.
    #[error("deadline passed before the response head")]
    Deadline,
    /// Refused after part of a body larger than `replay_buffer` was sent,
    /// so it could not be sent again.
    #[error("refused, and the body could not be replayed")]
    NotReplayable,
    /// A holder failed after it may have acted on the request.
    #[error("upstream failed: {0}")]
    Upstream(Error),
}

impl ForwardError {
    /// The status the edge answers with: 503 when every attempt was
    /// overloaded, 504 when the deadline passed, 502 otherwise.
    pub fn status(&self) -> StatusCode {
        match self {
            Self::Overloaded => StatusCode::SERVICE_UNAVAILABLE,
            Self::Deadline => StatusCode::GATEWAY_TIMEOUT,
            _ => StatusCode::BAD_GATEWAY,
        }
    }
}

/// Where one attempt goes.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
enum Holder {
    Local([u8; 16]),
    Remote(String, [u8; 16]),
    /// Every holder on a node: excluded after the node refused.
    Node(String),
}

/// Removes the internal headers; the edge does this to every browser
/// request (W-CLU-09).
pub fn strip_internal_headers(headers: &mut HeaderMap) {
    headers.remove(WEFT_HOP);
    headers.remove(WEFT_DEADLINE);
    headers.remove(WEFT_ROUTE);
}

/// The parts of a request head needed to send it again.
struct Template {
    method: http::Method,
    uri: http::Uri,
    version: http::Version,
    headers: HeaderMap,
}

impl Template {
    fn of(parts: &http::request::Parts) -> Self {
        Self {
            method: parts.method.clone(),
            uri: parts.uri.clone(),
            version: parts.version,
            headers: parts.headers.clone(),
        }
    }

    fn build<B>(&self, body: B) -> Request<B> {
        let mut req = Request::new(body);
        *req.method_mut() = self.method.clone();
        *req.uri_mut() = self.uri.clone();
        *req.version_mut() = self.version;
        *req.headers_mut() = self.headers.clone();
        req
    }
}

/// How one attempt ended.
enum Attempt<T> {
    Done(T),
    /// Not processed by the holder: try the next one.
    Retry {
        overloaded: bool,
    },
    Failed(ForwardError),
}

fn classify<T>(e: Error) -> Attempt<T> {
    if e.is_retryable() {
        Attempt::Retry {
            overloaded: matches!(e, Error::Overloaded),
        }
    } else {
        Attempt::Failed(ForwardError::Upstream(e))
    }
}

impl Node {
    /// Sends a request to a client serving `route`: on a local connection,
    /// or forwarded to a node that has one (DESIGN.md section 11).
    ///
    /// The holder is chosen by power of two choices. A refused attempt is
    /// retried at another holder if the body can be replayed, up to
    /// `forward_attempts`. The deadline (`request_timeout`, the route's
    /// override, or a sooner [`Deadline`] extension) covers the time until
    /// the response head; the body then streams under flow control.
    pub async fn send_request<B>(
        &self,
        route: &RouteKey,
        req: Request<B>,
    ) -> Result<Response<RecvBody>, ForwardError>
    where
        B: Body + Send + 'static,
        B::Data: Send,
        B::Error: Into<BoxError>,
    {
        let span =
            tracing::debug_span!("weft_forward", %route, hop = "first", node = %self.node_id());
        self.send_inner(route, req).instrument(span).await
    }

    async fn send_inner<B>(
        &self,
        route: &RouteKey,
        req: Request<B>,
    ) -> Result<Response<RecvBody>, ForwardError>
    where
        B: Body + Send + 'static,
        B::Data: Send,
        B::Error: Into<BoxError>,
    {
        let (mut parts, body) = req.into_parts();
        strip_internal_headers(&mut parts.headers);
        let deadline = self.deadline_for(route, parts.extensions.get::<Deadline>());
        let template = Template::of(&parts);
        let (first, rewind) = ReplayBody::new(body, self.inner.cfg.replay_buffer);
        let mut body = Some(first);
        let mut tried = HashSet::new();
        let mut attempts = 0;
        let mut all_overloaded = true;
        loop {
            if Instant::now() >= deadline {
                return Err(self.fail(ForwardError::Deadline, true));
            }
            if attempts == self.inner.cfg.forward_attempts {
                let e = if all_overloaded {
                    ForwardError::Overloaded
                } else {
                    ForwardError::Refused
                };
                return Err(self.fail(e, true));
            }
            let Some(holder) = self.choose(route, &tried) else {
                let e = match attempts {
                    0 => ForwardError::NoRoute(route.clone()),
                    _ if all_overloaded => ForwardError::Overloaded,
                    _ => ForwardError::Refused,
                };
                return Err(self.fail(e, true));
            };
            // A remote holder needs a link; without one it is skipped, not
            // counted as an attempt.
            let link = match &holder {
                Holder::Local(_) | Holder::Node(_) => None,
                Holder::Remote(node, _) => match self.link_to(node) {
                    Some(l) => Some(l),
                    None => {
                        tried.insert(holder.clone());
                        continue;
                    }
                },
            };
            let b = match body.take() {
                Some(b) => b,
                None => match rewind.rewind() {
                    Some(b) => b,
                    None => {
                        Counters::inc(&self.inner.metrics.retries_skipped_not_replayable);
                        return Err(self.fail(ForwardError::NotReplayable, true));
                    }
                },
            };
            let req = template.build(b);
            let outcome = match (&holder, link) {
                (Holder::Remote(node, sid), Some(link)) => {
                    self.count_forward(node, sid);
                    self.send_remote(&link, route, req, deadline).await
                }
                (Holder::Local(sid), _) | (Holder::Remote(_, sid), None) => {
                    self.send_local(sid, req, deadline).await
                }
                (Holder::Node(_), _) => Attempt::Retry { overloaded: false },
            };
            attempts += 1;
            match outcome {
                Attempt::Done(res) => {
                    let c = match holder {
                        Holder::Local(_) => &self.inner.metrics.served_locally,
                        Holder::Remote(..) | Holder::Node(_) => &self.inner.metrics.forwarded,
                    };
                    Counters::inc(c);
                    return Ok(res);
                }
                Attempt::Retry { overloaded } => {
                    all_overloaded &= overloaded;
                    if !overloaded {
                        Counters::inc(&self.inner.metrics.retries_after_refused);
                    }
                    // A node that refused no longer holds the route at all.
                    if let Holder::Remote(node, _) = &holder {
                        tried.insert(Holder::Node(node.clone()));
                    }
                    tried.insert(holder);
                }
                Attempt::Failed(e) => return Err(self.fail(e, true)),
            }
        }
    }

    fn fail(&self, e: ForwardError, first_hop: bool) -> ForwardError {
        let m = &self.inner.metrics;
        match e.status() {
            StatusCode::SERVICE_UNAVAILABLE => Counters::inc(&m.failed_503),
            StatusCode::GATEWAY_TIMEOUT => {
                Counters::inc(&m.failed_504);
                if first_hop {
                    Counters::inc(&m.deadline_first_hop);
                }
            }
            _ => Counters::inc(&m.failed_502),
        }
        e
    }

    fn deadline_for(&self, route: &RouteKey, edge: Option<&Deadline>) -> Instant {
        // The route's override, from a local holder or, for a route held
        // elsewhere, from the directory.
        let local = {
            let st = self.state();
            st.sessions
                .values()
                .filter(|s| s.routes.contains(route))
                .find_map(|s| s.request_timeout)
        };
        let timeout = local
            .or_else(|| self.directory().route_timeout(route))
            .unwrap_or(self.inner.cfg.request_timeout);
        let route_deadline = Instant::now() + timeout;
        match edge {
            Some(Deadline(d)) if *d < route_deadline => *d,
            _ => route_deadline,
        }
    }

    fn count_forward(&self, node: &str, sid: &[u8; 16]) {
        let seen = self.directory().load(node, sid);
        let mut st = self.state();
        let e = st
            .forwarded
            .entry((node.to_owned(), *sid))
            .or_insert((seen, 0));
        if e.0 != seen {
            *e = (seen, 0);
        }
        e.1 += 1;
    }

    /// Chooses a holder by power of two choices: two random candidates, and
    /// the one with fewer streams in flight. A local holder wins ties and
    /// keeps winning unless it has more than `local_slack` more streams in
    /// flight than the remote one (W-CLU-11).
    fn choose(&self, route: &RouteKey, tried: &HashSet<Holder>) -> Option<Holder> {
        let dir = self.directory();
        let me = self.node_id();
        let mut cands: Vec<(Holder, f64)> = Vec::new();
        let mut draining: Vec<Holder> = Vec::new();
        {
            let st = self.state();
            for (sid, s) in &st.sessions {
                if !s.routes.contains(route) {
                    continue;
                }
                let usable = s.conns.iter().any(|c| !c.handle.is_draining());
                let h = Holder::Local(*sid);
                if usable && !tried.contains(&h) {
                    let load: usize = s.conns.iter().map(|c| c.handle.in_flight()).sum();
                    cands.push((h, load as f64));
                }
            }
            if let Some(remote) = dir.routes.get(route) {
                for (sid, node) in remote {
                    if node == me
                        || !dir.nodes.contains_key(node)
                        || tried.contains(&Holder::Node(node.clone()))
                    {
                        continue;
                    }
                    let linked = st
                        .peers
                        .get(node)
                        .is_some_and(|p| p.links.iter().any(|l| !l.handle.is_draining()));
                    let h = Holder::Remote(node.clone(), *sid);
                    if !linked || tried.contains(&h) {
                        continue;
                    }
                    // A draining node's clients are moving away: use it only
                    // when nothing else serves the route.
                    if dir
                        .nodes
                        .get(node)
                        .is_some_and(|n| n.status == NodeStatus::Draining)
                    {
                        draining.push(h);
                        continue;
                    }
                    let gossip = dir.load(node, sid);
                    let since = st
                        .forwarded
                        .get(&(node.clone(), *sid))
                        .filter(|(seen, _)| *seen == gossip)
                        .map_or(0, |(_, n)| *n);
                    cands.push((h, f64::from(gossip + since)));
                }
            }
        }
        if cands.is_empty() && !draining.is_empty() {
            return Some(draining.swap_remove(rand::random_range(0..draining.len())));
        }
        match cands.len() {
            0 => None,
            1 => cands.pop().map(|(h, _)| h),
            n => {
                let i = rand::random_range(0..n);
                let mut j = rand::random_range(0..n - 1);
                if j >= i {
                    j += 1;
                }
                let (a, b) = (&cands[i], &cands[j]);
                let slack = 1.0 + self.inner.cfg.local_slack;
                let pick_a = match (&a.0, &b.0) {
                    (Holder::Local(_), Holder::Remote(..)) => a.1 <= b.1 * slack,
                    (Holder::Remote(..), Holder::Local(_)) => b.1 > a.1 * slack,
                    _ => a.1 < b.1 || (a.1 == b.1 && rand::random::<bool>()),
                };
                Some(if pick_a { a.0.clone() } else { b.0.clone() })
            }
        }
    }

    /// The local connection of `sid` with the fewest streams in flight.
    fn local_conn(&self, sid: &[u8; 16]) -> Option<Handle> {
        let st = self.state();
        st.sessions
            .get(sid)?
            .conns
            .iter()
            .filter(|c| !c.handle.is_draining())
            .min_by_key(|c| c.handle.in_flight())
            .map(|c| c.handle.clone())
    }

    async fn send_local<B>(
        &self,
        sid: &[u8; 16],
        req: Request<B>,
        deadline: Instant,
    ) -> Attempt<Response<RecvBody>>
    where
        B: Body + Send + 'static,
        B::Data: Send,
        B::Error: Into<BoxError>,
    {
        let Some(conn) = self.local_conn(sid) else {
            return Attempt::Retry { overloaded: false };
        };
        match tokio::time::timeout_at(deadline, conn.send_request(req)).await {
            Ok(Ok(res)) => Attempt::Done(res),
            // Whatever failed once the deadline passed (a holder that gave
            // up at the same moment resets with CANCEL) is the deadline.
            Ok(Err(_)) if Instant::now() >= deadline => Attempt::Failed(ForwardError::Deadline),
            Ok(Err(e)) => classify(SendError::into_error(e)),
            Err(_) => Attempt::Failed(ForwardError::Deadline),
        }
    }

    fn forward_headers(&self, route: &RouteKey, headers: &mut HeaderMap, deadline: Instant) {
        let left = deadline
            .saturating_duration_since(Instant::now())
            .as_millis()
            .max(1);
        if let Ok(v) = HeaderValue::from_str(self.node_id()) {
            headers.insert(WEFT_HOP, v);
        }
        headers.insert(WEFT_DEADLINE, HeaderValue::from(left as u64));
        if let Ok(v) = HeaderValue::from_str(route.as_str()) {
            headers.insert(WEFT_ROUTE, v);
        }
        if let Some(inject) = &self.inner.inject {
            inject(headers);
        }
    }

    async fn send_remote<B>(
        &self,
        link: &Handle,
        route: &RouteKey,
        mut req: Request<B>,
        deadline: Instant,
    ) -> Attempt<Response<RecvBody>>
    where
        B: Body + Send + 'static,
        B::Data: Send,
        B::Error: Into<BoxError>,
    {
        self.forward_headers(route, req.headers_mut(), deadline);
        match tokio::time::timeout_at(deadline, link.send_request(req)).await {
            Ok(Ok(res)) => Attempt::Done(res),
            Ok(Err(_)) if Instant::now() >= deadline => Attempt::Failed(ForwardError::Deadline),
            Ok(Err(e)) => classify(SendError::into_error(e)),
            Err(_) => Attempt::Failed(ForwardError::Deadline),
        }
    }

    // ============================================================ tunnels

    /// Opens an Upgrade or CONNECT tunnel to a client serving `route`,
    /// relayed hop by hop through the holder's node. The deadline covers
    /// only the wait for the tunnel to be accepted.
    pub async fn open_tunnel(
        &self,
        route: &RouteKey,
        req: Request<()>,
    ) -> Result<TunnelOutcome, ForwardError> {
        let (mut parts, ()) = req.into_parts();
        strip_internal_headers(&mut parts.headers);
        let deadline = self.deadline_for(route, parts.extensions.get::<Deadline>());
        let template = Template::of(&parts);
        let mut tried = HashSet::new();
        let mut attempts = 0;
        let mut all_overloaded = true;
        while attempts < self.inner.cfg.forward_attempts {
            let Some(holder) = self.choose(route, &tried) else {
                break;
            };
            let mut req = template.build(());
            if let Some(p) = parts.extensions.get::<weftmux_core::ext::Protocol>() {
                req.extensions_mut().insert(p.clone());
            }
            let handle = match &holder {
                Holder::Local(sid) => self.local_conn(sid),
                Holder::Remote(node, _) => {
                    self.forward_headers(route, req.headers_mut(), deadline);
                    self.link_to(node)
                }
                Holder::Node(_) => None,
            };
            tried.insert(holder);
            let Some(handle) = handle else { continue };
            attempts += 1;
            match tokio::time::timeout_at(deadline, handle.open_tunnel(req)).await {
                Ok(Ok(outcome)) => return Ok(outcome),
                Ok(Err(e)) => match classify::<()>(e) {
                    Attempt::Retry { overloaded } => all_overloaded &= overloaded,
                    Attempt::Failed(e) => return Err(self.fail(e, true)),
                    Attempt::Done(()) => {}
                },
                Err(_) => return Err(self.fail(ForwardError::Deadline, true)),
            }
        }
        let e = match attempts {
            0 => ForwardError::NoRoute(route.clone()),
            _ if all_overloaded => ForwardError::Overloaded,
            _ => ForwardError::Refused,
        };
        Err(self.fail(e, true))
    }

    // ============================================================ holder

    /// Serves a request a peer forwarded: deliver it to a local client of
    /// its route, or refuse with `REFUSED_STREAM` so the first node tries
    /// the next holder. Never forwards it again (W-CLU-09).
    pub(crate) async fn relay(&self, from: String, inbound: Inbound) {
        let span = tracing::debug_span!("weft_forward", hop = "holder", from = %from);
        self.relay_inner(inbound).instrument(span).await;
    }

    async fn relay_inner(&self, inbound: Inbound) {
        let Inbound { request, responder } = inbound;
        let (mut parts, body) = request.into_parts();
        let route = parts
            .headers
            .get(&WEFT_ROUTE)
            .and_then(|v| v.to_str().ok())
            .map(RouteKey::from);
        let (Some(route), true) = (route, parts.headers.contains_key(&WEFT_HOP)) else {
            responder.reset(ErrorCode::PROTOCOL_ERROR);
            return;
        };
        let left = parts
            .headers
            .get(&WEFT_DEADLINE)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.parse::<u64>().ok())
            .map_or(self.inner.cfg.request_timeout, Duration::from_millis);
        if left.is_zero() {
            Counters::inc(&self.inner.metrics.deadline_holder);
            responder.reset(ErrorCode::CANCEL);
            return;
        }
        let deadline = Instant::now() + left;
        strip_internal_headers(&mut parts.headers);
        let local = {
            let mut tried = HashSet::new();
            let mut pick = None;
            // Only local holders: a forwarded request is never forwarded.
            while let Some(h) = self.choose(&route, &tried) {
                match h {
                    Holder::Local(sid) => {
                        pick = Some(sid);
                        break;
                    }
                    other => {
                        tried.insert(other);
                    }
                }
            }
            pick.and_then(|sid| self.local_conn(&sid))
        };
        let Some(conn) = local else {
            Counters::inc(&self.inner.metrics.holder_refused);
            responder.reset(ErrorCode::REFUSED_STREAM);
            return;
        };
        if responder.is_tunnel() {
            drop(body);
            let mut req = Request::from_parts(parts, ());
            req.extensions_mut().clear();
            let outcome = tokio::time::timeout_at(deadline, conn.open_tunnel(req)).await;
            match outcome {
                Ok(Ok(TunnelOutcome::Accepted {
                    response,
                    tunnel: mut down,
                })) => {
                    Counters::inc(&self.inner.metrics.relayed);
                    if let Ok(mut up) = responder.accept_tunnel(response).await {
                        let _ = tokio::io::copy_bidirectional(&mut up, &mut down).await;
                    }
                }
                Ok(Ok(TunnelOutcome::Rejected(res))) => {
                    let _ = responder.send_response(res).await;
                }
                Ok(Err(e)) if e.is_retryable() => responder.reset(ErrorCode::REFUSED_STREAM),
                Ok(Err(e)) => responder.reset(e.code().unwrap_or(ErrorCode::INTERNAL_ERROR)),
                Err(_) => {
                    Counters::inc(&self.inner.metrics.deadline_holder);
                    responder.reset(ErrorCode::CANCEL);
                }
            }
            return;
        }
        let req = Request::from_parts(parts, body);
        match tokio::time::timeout_at(deadline, conn.send_request(req)).await {
            Ok(Ok(res)) => {
                Counters::inc(&self.inner.metrics.relayed);
                let _ = responder.send_response(res).await;
            }
            Ok(Err(e)) => {
                let e = e.into_error();
                if e.is_retryable() {
                    responder.reset(ErrorCode::REFUSED_STREAM);
                } else {
                    responder.reset(e.code().unwrap_or(ErrorCode::INTERNAL_ERROR));
                }
            }
            Err(_) => {
                // Dropping the request resets it toward the client (CANCEL).
                Counters::inc(&self.inner.metrics.deadline_holder);
                responder.reset(ErrorCode::CANCEL);
            }
        }
    }
}
