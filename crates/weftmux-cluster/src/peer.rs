//! Peer links (DESIGN.md section 11, "Peer links"): a full mesh of Weft
//! connections between nodes, first dialed by the lower node ID, with their
//! own settings profile and no admission.

use std::time::Duration;

use tokio::time::Instant;
use weftmux_core::{Handle, Incoming, Role, handshake};

use crate::admit::TransportIdentity;
use crate::directory::Directory;
use crate::metrics::Counters;
use crate::node::{Node, PeerLink, ServeError, run_tracked_pub};
use crate::util::Io;

/// Share of a link's stream limit in use above which another link is
/// opened.
const BUSY_SHARE: f64 = 0.8;

impl Node {
    /// Serves a peer link a node dialed to this one. `identity.name` must
    /// be the dialing node's ID, verified by the TLS layer against the
    /// cluster certificate authority; client certificates are not accepted
    /// here. Run it on its own task for every accepted transport on the
    /// internal peer port.
    pub async fn serve_peer<T: Io>(
        &self,
        io: T,
        identity: TransportIdentity,
    ) -> Result<(), ServeError> {
        let Some(peer) = identity.name.clone() else {
            return Err(ServeError::PeerRefused("no verified peer identity"));
        };
        if peer == self.node_id() {
            return Err(ServeError::PeerRefused("a node cannot link to itself"));
        }
        let open = self.state().peers.get(&peer).map_or(0, |p| {
            p.links.iter().filter(|l| !l.handle.is_closed()).count()
        });
        if open >= self.inner.cfg.max_peer_links {
            return Err(ServeError::PeerRefused("max_peer_links reached"));
        }
        let (handle, incoming, connection) =
            handshake(io, Role::Server, self.inner.peer_config.clone()).await?;
        let id = self.add_link(&peer, handle);
        self.serve_forwards(peer.clone(), incoming);
        let result = run_tracked_pub(self, connection).await;
        self.remove_link(&peer, id);
        Ok(result?)
    }

    fn add_link(&self, peer: &str, handle: Handle) -> u64 {
        let id = self.next_id();
        let mut st = self.state();
        let slot = st.peers.entry(peer.to_owned()).or_default();
        slot.links.push(PeerLink { id, handle });
        slot.backoff.reset();
        id
    }

    fn remove_link(&self, peer: &str, id: u64) {
        let mut st = self.state();
        if let Some(slot) = st.peers.get_mut(peer) {
            slot.links.retain(|l| l.id != id);
        }
        drop(st);
        // A lost link is replaced at once if this node is the dialer.
        let dir = self.directory();
        self.maintain_peers(&dir);
    }

    /// Dials missing links: one per live node with a higher ID, a
    /// replacement as soon as a link drains (make-before-break), and an
    /// extra link, up to `max_peer_links`, when every link is busy.
    pub(crate) fn maintain_peers(&self, dir: &Directory) {
        let Some(dialer) = self.inner.dialer.clone() else {
            return;
        };
        let me = self.node_id().to_owned();
        let now = Instant::now();
        let mut dials = Vec::new();
        {
            let mut st = self.state();
            for (id, info) in &dir.nodes {
                if *id == me {
                    continue;
                }
                let slot = st.peers.entry(id.clone()).or_default();
                slot.links.retain(|l| !l.handle.is_closed());
                if slot.dialing > 0 || now < slot.next_dial {
                    continue;
                }
                let usable: Vec<&PeerLink> = slot
                    .links
                    .iter()
                    .filter(|l| !l.handle.is_draining())
                    .collect();
                let want = if usable.is_empty() {
                    // The lower ID dials the first link and its replacements.
                    me < *id
                } else {
                    let busy = usable.iter().all(|l| {
                        let limit =
                            f64::from(l.handle.peer_settings().max_concurrent_streams.max(1));
                        l.handle.in_flight() as f64 > BUSY_SHARE * limit
                    });
                    busy && slot.links.len() < self.inner.cfg.max_peer_links
                };
                if want {
                    slot.dialing += 1;
                    dials.push((id.clone(), info.peer_address.clone()));
                }
            }
            let live: Vec<String> = dir.nodes.keys().cloned().collect();
            st.peers
                .retain(|id, p| live.contains(id) || !p.links.is_empty() || p.dialing > 0);
        }
        for (peer, address) in dials {
            let node = self.clone();
            let dialer = dialer.clone();
            self.spawn(async move {
                let result = async {
                    let io = dialer(peer.clone(), address)
                        .await
                        .map_err(weftmux_core::Error::Io)?;
                    handshake(io, Role::Client, node.inner.peer_config.clone()).await
                }
                .await;
                match result {
                    Ok((handle, incoming, connection)) => {
                        Counters::inc(&node.inner.metrics.peer_links_dialed);
                        let id = node.add_link(&peer, handle);
                        if let Some(slot) = node.state().peers.get_mut(&peer) {
                            slot.dialing -= 1;
                        }
                        node.serve_forwards(peer.clone(), incoming);
                        let _ = run_tracked_pub(&node, connection).await;
                        node.remove_link(&peer, id);
                    }
                    Err(e) => {
                        tracing::debug!(%peer, error = %e, "peer link dial failed");
                        let mut st = node.state();
                        if let Some(slot) = st.peers.get_mut(&peer) {
                            slot.dialing -= 1;
                            let wait = slot.backoff.fail().max(Duration::from_millis(10));
                            slot.next_dial = Instant::now() + wait;
                        }
                    }
                }
            });
        }
    }

    /// The link to `peer` with the fewest streams in flight, if any is up.
    pub(crate) fn link_to(&self, peer: &str) -> Option<Handle> {
        let st = self.state();
        st.peers
            .get(peer)?
            .links
            .iter()
            .filter(|l| !l.handle.is_draining())
            .min_by_key(|l| l.handle.in_flight())
            .map(|l| l.handle.clone())
    }

    /// Serves the requests a peer forwards over one link.
    fn serve_forwards(&self, peer: String, mut incoming: Incoming) {
        let node = self.clone();
        self.spawn(async move {
            while let Some(next) = incoming.next().await {
                let Ok(inbound) = next else { break };
                let node2 = node.clone();
                let from = peer.clone();
                node.spawn(async move { node2.relay(from, inbound).await });
            }
        });
    }
}
