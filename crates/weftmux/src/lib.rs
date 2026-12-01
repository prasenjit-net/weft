//! weftmux carries HTTP messages over one persistent, multiplexed,
//! compressed connection, using the `WEFT/1` protocol, so a reverse proxy
//! can hand requests to a client that dialed out to it.
//!
//! This crate gathers the family under one name:
//!
//! - the connection API of [`weftmux-core`](weftmux_core) at the top level:
//!   [`handshake`], [`Handle`], [`Incoming`], [`Responder`], [`Config`];
//! - [`proto`]: the sans-IO wire codecs ([`weftmux-proto`](weftmux_proto));
//! - `hyper` (feature `hyper`): adapters between hyper and Weft;
//! - `cluster` (feature `cluster`, or `gossip` with chitchat membership):
//!   nodes, client pools, and forwarding.
//!
//! See the repository's DESIGN.md for the protocol and the design.

pub use weftmux_core::*;

/// The sans-IO wire codecs: frames, HPACK, heads, bodies, and state.
pub use weftmux_proto as proto;

/// Adapters between hyper (or any tower service) and Weft.
#[cfg(feature = "hyper")]
pub use weftmux_hyper as hyper;

/// The cluster layer: admission, placement, client pools, and forwarding.
#[cfg(feature = "cluster")]
pub use weftmux_cluster as cluster;

/// The README's examples, compiled as doctests.
#[cfg(doctest)]
#[doc = include_str!("../README.md")]
pub struct ReadmeDoctests;
