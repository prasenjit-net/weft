//! Client placement (DESIGN.md section 11, "Placement").
//!
//! A client instance's placement is the set of `pool_size` nodes it should
//! be connected to. Every node computes it the same way from the same
//! candidates, so whichever node a client lands on gives the same answer
//! (W-CLU-01):
//!
//! 1. Each candidate gets a weighted rendezvous-hash score for the client
//!    ID, weighted by the node's capacity.
//! 2. The placement takes the best-scoring node of each zone in turn until
//!    every zone is used, then continues in score order (W-CLU-02).
//!
//! The view digest names the candidate set a placement came from (W-CLU-03),
//! and the algorithm is versioned: all nodes compute with the newest
//! version every live node supports (W-CLU-04).
//!
//! Scores use `f64::ln`. Two nodes on different platforms could disagree
//! only when two scores fall within one unit in the last place of each
//! other, and the placement then differs by one swapped node until the
//! views settle, which the client pool's agreement rule already tolerates.

use std::collections::HashSet;

use sha2::{Digest, Sha256};

/// Placement algorithm versions this build can compute, oldest first.
pub const SUPPORTED_VERSIONS: &[u8] = &[1];

/// Test-only: version 2, version 1 with another hash domain, to exercise a
/// rolling upgrade (`tests/placement.rs`). Not a real algorithm.
#[doc(hidden)]
pub const TEST_VERSION_2: u8 = 2;

/// A node that may be placed: alive, not draining, accepting clients, and
/// with capacity above 0.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Candidate {
    /// Node ID.
    pub node_id: String,
    /// Failure zone.
    pub zone: String,
    /// Relative weight; a node of capacity 2 gets about twice the clients.
    pub capacity: u32,
    /// Direct client address, `host:port`.
    pub address: String,
    /// TLS server name for the direct address.
    pub tls_name: String,
}

fn domain(version: u8) -> &'static [u8] {
    match version {
        TEST_VERSION_2 => b"weft-placement/2-test\0",
        _ => b"weft-placement/1\0",
    }
}

/// The candidate's rendezvous score for `client_id`; higher is better.
///
/// `capacity / -ln(u)`, where `u` in (0, 1) comes from SHA-256 over the
/// client and node IDs: the standard weighted rendezvous hash, under which
/// each node wins a share of clients proportional to its capacity.
pub fn score(version: u8, client_id: &str, node_id: &str, capacity: u32) -> f64 {
    let mut h = Sha256::new();
    h.update(domain(version));
    h.update([client_id.len().min(255) as u8]);
    h.update(client_id.as_bytes());
    h.update([node_id.len().min(255) as u8]);
    h.update(node_id.as_bytes());
    let digest = h.finalize();
    let mut first = [0u8; 8];
    first.copy_from_slice(&digest[..8]);
    let x = u64::from_be_bytes(first) >> 11;
    let u = (x as f64 + 0.5) / (1u64 << 53) as f64;
    f64::from(capacity) / -u.ln()
}

/// The placement for `client_id`: up to `pool_size` candidates, best first,
/// spread across zones (W-CLU-01, W-CLU-02).
pub fn place<'a>(
    version: u8,
    client_id: &str,
    candidates: &'a [Candidate],
    pool_size: usize,
) -> Vec<&'a Candidate> {
    let mut ranked: Vec<(f64, &Candidate)> = candidates
        .iter()
        .filter(|c| c.capacity > 0)
        .map(|c| (score(version, client_id, &c.node_id, c.capacity), c))
        .collect();
    // Ties (practically impossible) break on node ID, so every node agrees.
    ranked.sort_by(|a, b| {
        b.0.total_cmp(&a.0)
            .then_with(|| a.1.node_id.cmp(&b.1.node_id))
    });
    let mut out: Vec<&Candidate> = Vec::with_capacity(pool_size);
    let mut zones: HashSet<&str> = HashSet::new();
    for (_, c) in &ranked {
        if out.len() == pool_size {
            return out;
        }
        if zones.insert(c.zone.as_str()) {
            out.push(c);
        }
    }
    for (_, c) in &ranked {
        if out.len() == pool_size {
            break;
        }
        if !out.iter().any(|o| o.node_id == c.node_id) {
            out.push(c);
        }
    }
    out
}

/// The view digest: the first 8 bytes of SHA-256 over the algorithm
/// version and the candidates sorted by node ID (ID, zone, capacity).
/// Equal views give equal digests; it is not a time and has no order
/// (W-CLU-03).
pub fn view_id(version: u8, candidates: &[Candidate]) -> [u8; 8] {
    let mut sorted: Vec<&Candidate> = candidates.iter().collect();
    sorted.sort_by(|a, b| a.node_id.cmp(&b.node_id));
    let mut h = Sha256::new();
    h.update(b"weft-view/1\0");
    h.update([version]);
    for c in sorted {
        h.update([c.node_id.len().min(255) as u8]);
        h.update(c.node_id.as_bytes());
        h.update([c.zone.len().min(255) as u8]);
        h.update(c.zone.as_bytes());
        h.update(c.capacity.to_be_bytes());
    }
    let digest = h.finalize();
    let mut out = [0u8; 8];
    out.copy_from_slice(&digest[..8]);
    out
}

/// The version every node computes with: the lowest of the newest versions
/// the live nodes advertise, so a rolling upgrade never mixes algorithms
/// (W-CLU-04). `None` if a node advertises nothing this build supports.
pub fn common_version<'a>(
    advertised: impl IntoIterator<Item = &'a [u8]>,
    supported: &[u8],
) -> Option<u8> {
    let newest = advertised
        .into_iter()
        .filter_map(|v| v.iter().copied().max())
        .min()
        .or_else(|| supported.iter().copied().max())?;
    // The newest version this build supports that is not above it.
    supported.iter().copied().filter(|v| *v <= newest).max()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn nodes(spec: &[(&str, &str, u32)]) -> Vec<Candidate> {
        spec.iter()
            .map(|(id, zone, cap)| Candidate {
                node_id: (*id).into(),
                zone: (*zone).into(),
                capacity: *cap,
                address: format!("{id}:7443"),
                tls_name: (*id).into(),
            })
            .collect()
    }

    #[test]
    fn w_clu_02_spreads_across_zones_first() {
        let c = nodes(&[
            ("a1", "a", 1),
            ("a2", "a", 1),
            ("a3", "a", 1),
            ("b1", "b", 1),
            ("c1", "c", 1),
        ]);
        for i in 0..200 {
            let p = place(1, &format!("client-{i}"), &c, 3);
            let zones: HashSet<&str> = p.iter().map(|n| n.zone.as_str()).collect();
            assert_eq!(zones.len(), 3, "client-{i} got {p:?}");
        }
    }

    #[test]
    fn w_clu_01_weighted_by_capacity() {
        let c = nodes(&[("big", "a", 3), ("small", "a", 1)]);
        let big = (0..4000)
            .filter(|i| place(1, &format!("c{i}"), &c, 1)[0].node_id == "big")
            .count();
        // Expected share 3/4.
        assert!((2800..3200).contains(&big), "big won {big} of 4000");
    }

    #[test]
    fn w_clu_01_minimal_movement_when_a_node_joins() {
        let before = nodes(&[
            ("n1", "a", 1),
            ("n2", "a", 1),
            ("n3", "a", 1),
            ("n4", "a", 1),
        ]);
        let mut after = before.clone();
        after.extend(nodes(&[("n5", "a", 1)]));
        let moved = (0..2000)
            .filter(|i| {
                let id = format!("c{i}");
                place(1, &id, &before, 1)[0] != place(1, &id, &after, 1)[0]
            })
            .count();
        // About 1/5 of clients move, all of them to the new node.
        assert!((300..500).contains(&moved), "{moved} of 2000 moved");
    }

    #[test]
    fn w_clu_03_view_id_ignores_order_and_addresses() {
        let a = nodes(&[("n1", "a", 1), ("n2", "b", 2)]);
        let mut b = a.clone();
        b.reverse();
        b[0].address = "elsewhere:1".into();
        assert_eq!(view_id(1, &a), view_id(1, &b));
        let mut c = a.clone();
        c[1].capacity = 3;
        assert_ne!(view_id(1, &a), view_id(1, &c));
        assert_ne!(view_id(1, &a), view_id(2, &a));
    }

    #[test]
    fn w_clu_04_common_version() {
        let old: &[u8] = &[1];
        let new: &[u8] = &[1, 2];
        assert_eq!(common_version([old, new], &[1, 2]), Some(1));
        assert_eq!(common_version([new, new], &[1, 2]), Some(2));
        // A build that only knows 1 stays on 1.
        assert_eq!(common_version([new, new], &[1]), Some(1));
        assert_eq!(common_version([], &[1, 2]), Some(2));
    }

    #[test]
    fn fewer_candidates_than_pool_size() {
        let c = nodes(&[("n1", "a", 1), ("n2", "a", 0)]);
        assert_eq!(place(1, "x", &c, 3).len(), 1);
        assert!(place(1, "x", &[], 3).is_empty());
    }
}
