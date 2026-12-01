//! Optional cluster layer for WEFT/1 (DESIGN.md section 11): admission,
//! placement, client pools, join tokens, a gossip directory, peer links, and
//! forwarding between nodes.
//!
//! - A [`Node`] serves clients ([`Node::serve_client`]) and peer links
//!   ([`Node::serve_peer`]), publishes its clients through [`Membership`],
//!   and sends requests to routes, locally or forwarded
//!   ([`Node::send_request`], [`Node::open_tunnel`]).
//! - A [`ClientPool`] is one client instance's connections to the cluster.
//! - [`placement`] and [`token`] hold the deterministic pieces every node
//!   must agree on.
//!
//! Transport security is the caller's: run clients over TLS, peer links
//! over mTLS under a cluster certificate authority, and pass what the TLS
//! layer verified as a [`TransportIdentity`].

pub mod admit;
mod directory;
mod forward;
#[cfg(feature = "gossip")]
pub mod gossip;
pub mod membership;
mod metrics;
mod node;
mod peer;
pub mod placement;
pub mod pool;
pub mod revoke;
pub mod token;
mod util;
mod wire;

pub use admit::{Admission, Admit, Hello, Reject, RouteKey, TokenStatus, TransportIdentity};
pub use forward::{
    Deadline, ForwardError, WEFT_DEADLINE, WEFT_HOP, WEFT_ROUTE, strip_internal_headers,
};
pub use membership::{Membership, MemoryMembership, MemoryNetwork, NodeState};
pub use metrics::NodeMetrics;
pub use node::{
    BuildError, DuplicateClientIds, Node, NodeBuilder, NodeConfig, ServeError, client_config,
    default_memory_budget, peer_config,
};
pub use pool::{ClientPool, PoolBuilder, PoolConnection, PoolError, PoolIncoming, PoolMetrics};
pub use revoke::Revocation;
pub use token::{Clock, ClusterKey, JoinTokens, SystemClock, TokenError};
pub use util::{BoxIo, Io};

/// The README's examples, compiled as doctests.
#[cfg(all(doctest, feature = "gossip"))]
#[doc = include_str!("../README.md")]
pub struct ReadmeDoctests;
