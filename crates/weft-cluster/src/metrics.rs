//! Cluster metrics (DESIGN.md section 10, "Cluster metrics").

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

/// Counters kept by a node; read them with [`Node::metrics`](crate::Node::metrics).
#[derive(Debug, Default)]
pub(crate) struct Counters {
    pub(crate) admitted: AtomicU64,
    pub(crate) admitted_with_token: AtomicU64,
    pub(crate) full_authentications: AtomicU64,
    pub(crate) refused_admission_failed: AtomicU64,
    pub(crate) refused_enhance_your_calm: AtomicU64,
    pub(crate) served_locally: AtomicU64,
    pub(crate) forwarded: AtomicU64,
    pub(crate) relayed: AtomicU64,
    pub(crate) failed_502: AtomicU64,
    pub(crate) failed_503: AtomicU64,
    pub(crate) failed_504: AtomicU64,
    pub(crate) retries_after_refused: AtomicU64,
    pub(crate) retries_skipped_not_replayable: AtomicU64,
    pub(crate) deadline_first_hop: AtomicU64,
    pub(crate) deadline_holder: AtomicU64,
    pub(crate) holder_refused: AtomicU64,
    pub(crate) placements_sent: AtomicU64,
    pub(crate) view_changes: AtomicU64,
    pub(crate) landing_released: AtomicU64,
    pub(crate) sessions_displaced: AtomicU64,
    pub(crate) revocations_enforced: AtomicU64,
    pub(crate) peer_links_dialed: AtomicU64,
}

impl Counters {
    pub(crate) fn inc(c: &AtomicU64) {
        c.fetch_add(1, Ordering::Relaxed);
    }
}

fn get(c: &AtomicU64) -> u64 {
    c.load(Ordering::Relaxed)
}

/// A snapshot of a node's metrics.
#[derive(Clone, Debug, Default)]
#[non_exhaustive]
pub struct NodeMetrics {
    /// Client connections admitted.
    pub admitted: u64,
    /// ... of which with a valid join token.
    pub admitted_with_token: u64,
    /// Admission checks that ran without a valid join token: full
    /// authentication.
    pub full_authentications: u64,
    /// Admissions refused with `ADMISSION_FAILED`.
    pub refused_admission_failed: u64,
    /// Admissions refused with `ENHANCE_YOUR_CALM` (rate or memory).
    pub refused_enhance_your_calm: u64,
    /// Requests sent to a local client connection.
    pub served_locally: u64,
    /// Requests forwarded to another node.
    pub forwarded: u64,
    /// Forwarded requests this node relayed to its client.
    pub relayed: u64,
    /// Requests answered 502, 503, and 504.
    pub failed: [u64; 3],
    /// Retries after a refused attempt.
    pub retries_after_refused: u64,
    /// Refused attempts not retried because the body could not be replayed.
    pub retries_skipped_not_replayable: u64,
    /// Requests whose deadline passed on the first node, and on the holder.
    pub deadline_expired: [u64; 2],
    /// Forwarded requests refused because this node no longer held the route.
    pub holder_refused: u64,
    /// PLACEMENT frames sent.
    pub placements_sent: u64,
    /// Changes of the membership view placements are computed from.
    pub view_changes: u64,
    /// Landing connections open now, with the age of the oldest.
    pub landing_open: (u64, Duration),
    /// Landing connections released.
    pub landing_released: u64,
    /// Sessions displaced by a newer session with the same client ID.
    pub sessions_displaced: u64,
    /// Connections closed because of a revocation.
    pub revocations_enforced: u64,
    /// Client connections open now.
    pub client_connections: u64,
    /// Peer links per node, with the share of the peer's stream limit in
    /// use on the busiest one.
    pub peer_links: Vec<(String, usize, f64)>,
    /// Peer links dialed.
    pub peer_links_dialed: u64,
    /// Time since the directory last saw a change from each node: a
    /// measure of staleness.
    pub directory_age: Vec<(String, Duration)>,
}

impl Counters {
    pub(crate) fn snapshot(&self) -> NodeMetrics {
        NodeMetrics {
            admitted: get(&self.admitted),
            admitted_with_token: get(&self.admitted_with_token),
            full_authentications: get(&self.full_authentications),
            refused_admission_failed: get(&self.refused_admission_failed),
            refused_enhance_your_calm: get(&self.refused_enhance_your_calm),
            served_locally: get(&self.served_locally),
            forwarded: get(&self.forwarded),
            relayed: get(&self.relayed),
            failed: [
                get(&self.failed_502),
                get(&self.failed_503),
                get(&self.failed_504),
            ],
            retries_after_refused: get(&self.retries_after_refused),
            retries_skipped_not_replayable: get(&self.retries_skipped_not_replayable),
            deadline_expired: [get(&self.deadline_first_hop), get(&self.deadline_holder)],
            holder_refused: get(&self.holder_refused),
            placements_sent: get(&self.placements_sent),
            view_changes: get(&self.view_changes),
            landing_released: get(&self.landing_released),
            sessions_displaced: get(&self.sessions_displaced),
            revocations_enforced: get(&self.revocations_enforced),
            peer_links_dialed: get(&self.peer_links_dialed),
            ..NodeMetrics::default()
        }
    }
}
