//! Optional cluster layer for WEFT/1 (DESIGN.md section 11): admission,
//! placement, client pools, join tokens, a gossip directory, peer links, and
//! forwarding between nodes.
//!
//! This commit holds the pieces every node must agree on; the node and the
//! client pool that use them follow.
// Crate-internal helpers are used by the node, added next.
#![allow(dead_code)]

pub mod admit;
mod directory;
#[cfg(feature = "gossip")]
pub mod gossip;
pub mod membership;
pub mod placement;
pub mod revoke;
pub mod token;
mod wire;

pub use admit::{Admission, Admit, Hello, Reject, RouteKey, TokenStatus, TransportIdentity};
pub use membership::{Membership, MemoryMembership, MemoryNetwork, NodeState};
pub use revoke::Revocation;
pub use token::{Clock, ClusterKey, JoinTokens, SystemClock, TokenError};
