//! The cluster directory: a typed view of every live node's published
//! state (DESIGN.md section 11, "Directory and forwarding").
//!
//! Each node publishes these keys through [`Membership`](crate::Membership):
//!
//! | Key | Value |
//! | --- | --- |
//! | `n` | `zone\|capacity\|client address\|TLS name\|peer address\|versions` (versions joined by `.`) |
//! | `st` | `a` accepting clients, `f` full (memory), `d` draining |
//! | `s:<session hex>` | `first admitted ms\|connections\|max_connections\|request timeout ms (0 for none)\|client ID\|routes` (routes joined by `,`) |
//! | `l:<session hex>` | streams in flight to that session on this node |
//! | `r:c:<client ID>`, `r:s:<session hex>` | a revocation (see `revoke.rs`) |
//!
//! Strings are escaped so `|`, `,`, and `%` never appear raw.

use std::collections::{BTreeMap, HashMap};
use std::time::Duration;

use crate::admit::RouteKey;
use crate::membership::NodeState;
use crate::placement::{self, Candidate};
use crate::revoke::{Entry, RevocationList};
use crate::wire::{esc, hex, unesc, unhex};

/// A node's static description, as published under `n`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct NodeInfo {
    pub(crate) node_id: String,
    pub(crate) generation: u64,
    pub(crate) zone: String,
    pub(crate) capacity: u32,
    pub(crate) client_address: String,
    pub(crate) tls_name: String,
    pub(crate) peer_address: String,
    pub(crate) versions: Vec<u8>,
    pub(crate) status: NodeStatus,
}

/// Whether a node takes new clients.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub(crate) enum NodeStatus {
    #[default]
    Accepting,
    /// Over its memory budget: keeps its clients, takes no new ones.
    Full,
    Draining,
}

impl NodeStatus {
    pub(crate) fn code(self) -> &'static str {
        match self {
            Self::Accepting => "a",
            Self::Full => "f",
            Self::Draining => "d",
        }
    }
}

impl NodeInfo {
    pub(crate) fn value(&self) -> String {
        let versions: Vec<String> = self.versions.iter().map(u8::to_string).collect();
        format!(
            "{}|{}|{}|{}|{}|{}",
            esc(&self.zone),
            self.capacity,
            esc(&self.client_address),
            esc(&self.tls_name),
            esc(&self.peer_address),
            versions.join(".")
        )
    }

    fn parse(state: &NodeState) -> Option<Self> {
        let v = state.values.get("n")?;
        let mut p = v.split('|');
        let zone = unesc(p.next()?)?;
        let capacity = p.next()?.parse().ok()?;
        let client_address = unesc(p.next()?)?;
        let tls_name = unesc(p.next()?)?;
        let peer_address = unesc(p.next()?)?;
        let versions = p
            .next()?
            .split('.')
            .filter_map(|x| x.parse().ok())
            .collect();
        let status = match state.values.get("st").map(String::as_str) {
            Some("d") => NodeStatus::Draining,
            Some("f") => NodeStatus::Full,
            _ => NodeStatus::Accepting,
        };
        Some(Self {
            node_id: state.node_id.clone(),
            generation: state.generation,
            zone,
            capacity,
            client_address,
            tls_name,
            peer_address,
            versions,
            status,
        })
    }
}

/// One node's hold on a client session, as published under `s:`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Hold {
    pub(crate) node_id: String,
    pub(crate) session_id: [u8; 16],
    pub(crate) client_id: String,
    pub(crate) admitted_ms: u64,
    pub(crate) connections: u32,
    pub(crate) max_connections: u16,
    pub(crate) routes: Vec<RouteKey>,
    /// The `Admit` hook's `request_timeout` for this client's routes.
    pub(crate) request_timeout: Option<Duration>,
    /// Streams in flight, from `l:`.
    pub(crate) in_flight: u32,
}

impl Hold {
    pub(crate) fn key(session: &[u8; 16]) -> String {
        format!("s:{}", hex(session))
    }

    pub(crate) fn load_key(session: &[u8; 16]) -> String {
        format!("l:{}", hex(session))
    }

    pub(crate) fn value(&self) -> String {
        let routes: Vec<String> = self.routes.iter().map(|r| esc(r.as_str())).collect();
        format!(
            "{}|{}|{}|{}|{}|{}",
            self.admitted_ms,
            self.connections,
            self.max_connections,
            self.request_timeout
                .map_or(0, |d| d.as_millis().max(1) as u64),
            esc(&self.client_id),
            routes.join(",")
        )
    }

    fn parse(node_id: &str, key: &str, value: &str, load: Option<&String>) -> Option<Self> {
        let session_id = unhex(key.strip_prefix("s:")?)?;
        let mut p = value.splitn(6, '|');
        let admitted_ms = p.next()?.parse().ok()?;
        let connections = p.next()?.parse().ok()?;
        let max_connections = p.next()?.parse().ok()?;
        let timeout_ms: u64 = p.next()?.parse().ok()?;
        let client_id = unesc(p.next()?)?;
        let routes = p
            .next()?
            .split(',')
            .filter(|r| !r.is_empty())
            .map(|r| unesc(r).map(RouteKey::from))
            .collect::<Option<Vec<_>>>()?;
        Some(Self {
            node_id: node_id.to_owned(),
            session_id,
            client_id,
            admitted_ms,
            connections,
            max_connections,
            routes,
            request_timeout: (timeout_ms > 0).then(|| Duration::from_millis(timeout_ms)),
            in_flight: load.and_then(|l| l.parse().ok()).unwrap_or(0),
        })
    }
}

/// Everything the directory knows at one moment.
#[derive(Clone, Debug, Default)]
pub(crate) struct Directory {
    pub(crate) nodes: BTreeMap<String, NodeInfo>,
    /// Every node's hold on each session.
    pub(crate) holds: HashMap<[u8; 16], Vec<Hold>>,
    /// Sessions serving each route, with the node holding them.
    pub(crate) routes: HashMap<RouteKey, Vec<([u8; 16], String)>>,
    /// Sessions of each client ID.
    pub(crate) clients: HashMap<String, Vec<[u8; 16]>>,
    pub(crate) revocations: RevocationList,
}

impl Directory {
    pub(crate) fn build(states: &[NodeState]) -> Self {
        let mut d = Directory::default();
        for state in states {
            let Some(info) = NodeInfo::parse(state) else {
                continue;
            };
            for (k, v) in &state.values {
                if k.starts_with("s:") {
                    let load = k.get(2..).and_then(|s| state.values.get(&format!("l:{s}")));
                    if let Some(h) = Hold::parse(&state.node_id, k, v, load) {
                        for r in &h.routes {
                            d.routes
                                .entry(r.clone())
                                .or_default()
                                .push((h.session_id, h.node_id.clone()));
                        }
                        let sessions = d.clients.entry(h.client_id.clone()).or_default();
                        if !sessions.contains(&h.session_id) {
                            sessions.push(h.session_id);
                        }
                        d.holds.entry(h.session_id).or_default().push(h);
                    }
                } else if k.starts_with("r:")
                    && let Some(e) = Entry::parse(k, v)
                {
                    d.revocations.merge(e);
                }
            }
            d.nodes.insert(state.node_id.clone(), info);
        }
        d
    }

    /// The placement algorithm version all live nodes share.
    pub(crate) fn version(&self, supported: &[u8]) -> u8 {
        placement::common_version(
            self.nodes.values().map(|n| n.versions.as_slice()),
            supported,
        )
        .unwrap_or(1)
    }

    /// Nodes that may be placed: alive, accepting, with capacity.
    pub(crate) fn candidates(&self) -> Vec<Candidate> {
        self.nodes
            .values()
            .filter(|n| n.status == NodeStatus::Accepting && n.capacity > 0)
            .map(|n| Candidate {
                node_id: n.node_id.clone(),
                zone: n.zone.clone(),
                capacity: n.capacity,
                address: n.client_address.clone(),
                tls_name: n.tls_name.clone(),
            })
            .collect()
    }

    /// Total connections of a session across the cluster.
    #[cfg(test)]
    pub(crate) fn session_connections(&self, session: &[u8; 16]) -> u32 {
        self.holds
            .get(session)
            .map_or(0, |h| h.iter().map(|x| x.connections).sum())
    }

    /// Nodes holding a session.
    pub(crate) fn session_nodes(&self, session: &[u8; 16]) -> Vec<&str> {
        self.holds
            .get(session)
            .map(|h| h.iter().map(|x| x.node_id.as_str()).collect())
            .unwrap_or_default()
    }

    /// When a session was first admitted anywhere.
    fn first_admitted(&self, session: &[u8; 16]) -> u64 {
        self.holds
            .get(session)
            .and_then(|h| h.iter().map(|x| x.admitted_ms).min())
            .unwrap_or(0)
    }

    /// The session that keeps a client ID when several are live: the one
    /// first admitted most recently, ties broken by the larger session ID.
    /// Every node compares the same values, so all pick the same winner
    /// (W-CLU-08).
    pub(crate) fn winner(&self, client_id: &str) -> Option<[u8; 16]> {
        self.clients
            .get(client_id)?
            .iter()
            .max_by_key(|s| (self.first_admitted(s), **s))
            .copied()
    }

    /// The `request_timeout` a route's clients were admitted with.
    pub(crate) fn route_timeout(&self, route: &RouteKey) -> Option<Duration> {
        self.routes.get(route)?.iter().find_map(|(sid, node)| {
            self.holds
                .get(sid)?
                .iter()
                .find(|h| h.node_id == *node)?
                .request_timeout
        })
    }

    /// The streams in flight to `session` on `node`, from its load summary.
    pub(crate) fn load(&self, node: &str, session: &[u8; 16]) -> u32 {
        self.holds
            .get(session)
            .and_then(|h| h.iter().find(|x| x.node_id == node))
            .map_or(0, |x| x.in_flight)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn node(id: &str, extra: &[(&str, String)]) -> NodeState {
        let info = NodeInfo {
            node_id: id.into(),
            generation: 1,
            zone: "z|1".into(),
            capacity: 2,
            client_address: format!("{id}:7443"),
            tls_name: id.into(),
            peer_address: format!("{id}:7444"),
            versions: vec![1, 2],
            status: NodeStatus::Accepting,
        };
        let mut values: BTreeMap<String, String> =
            [("n".to_owned(), info.value())].into_iter().collect();
        for (k, v) in extra {
            values.insert((*k).to_owned(), v.clone());
        }
        NodeState {
            node_id: id.into(),
            generation: 1,
            values,
        }
    }

    fn hold(node: &str, session: u8, client: &str, admitted_ms: u64) -> (String, String) {
        let h = Hold {
            node_id: node.into(),
            session_id: [session; 16],
            client_id: client.into(),
            admitted_ms,
            connections: 1,
            max_connections: 8,
            routes: vec!["orders,eu".into(), "pay".into()],
            request_timeout: Some(Duration::from_secs(5)),
            in_flight: 0,
        };
        (Hold::key(&h.session_id), h.value())
    }

    #[test]
    fn parses_nodes_sessions_and_load() {
        let (k, v) = hold("a", 1, "c|1", 100);
        let lk = Hold::load_key(&[1; 16]);
        let d = Directory::build(&[
            node("a", &[(&k, v.clone()), (&lk, "7".into())]),
            node("b", &[(&k, v), ("st", "d".into())]),
        ]);
        assert_eq!(d.nodes["a"].zone, "z|1");
        assert_eq!(d.nodes["a"].versions, [1, 2]);
        assert_eq!(d.nodes["b"].status, NodeStatus::Draining);
        assert_eq!(d.candidates().len(), 1);
        assert_eq!(d.session_connections(&[1; 16]), 2);
        assert_eq!(d.load("a", &[1; 16]), 7);
        assert_eq!(d.load("b", &[1; 16]), 0);
        assert_eq!(d.routes[&RouteKey::from("orders,eu")].len(), 2);
        assert_eq!(d.clients["c|1"], [[1; 16]]);
        assert_eq!(d.route_timeout(&"pay".into()), Some(Duration::from_secs(5)));
    }

    #[test]
    fn w_clu_08_newest_session_wins_and_ties_break_on_session_id() {
        let (k1, v1) = hold("a", 1, "dup", 100);
        let (k2, v2) = hold("b", 2, "dup", 200);
        let (k1b, v1b) = hold("c", 1, "dup", 300); // a later hold on session 1
        let d = Directory::build(&[
            node("a", &[(&k1, v1)]),
            node("b", &[(&k2, v2)]),
            node("c", &[(&k1b, v1b)]),
        ]);
        // Session 1 was first admitted at 100, session 2 at 200.
        assert_eq!(d.winner("dup"), Some([2; 16]));
        let (k3, v3) = hold("a", 3, "tie", 500);
        let (k4, v4) = hold("b", 4, "tie", 500);
        let d = Directory::build(&[node("a", &[(&k3, v3)]), node("b", &[(&k4, v4)])]);
        assert_eq!(d.winner("tie"), Some([4; 16]));
    }
}
