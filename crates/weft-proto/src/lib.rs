//! Sans-IO codecs for the WEFT/1 protocol.
//!
//! This crate turns bytes into typed values and back, with no sockets, no
//! async code, and no tokio. Everything here is deterministic and is tested
//! and fuzzed in isolation. See `DESIGN.md` for the protocol and
//! `spec/WEFT-1.md` for the numbered rules that tests cite.
//!
//! - [`frame`]: the preface, the 9-byte frame header, all frame types, and
//!   an incremental decoder.
//! - [`settings`]: the SETTINGS payload.
//! - [`admission`]: HELLO and PLACEMENT payloads for cluster admission.
//! - [`hpack`]: HPACK with never-indexed fields and bounded decoding.
//! - [`head`]: mapping between `http` messages and heads, with validation.
//! - [`body`]: the zstd body codec and the compression policy.
//! - [`stream`], [`flow`], [`abuse`]: stream IDs and half grammars,
//!   flow-control windows and credit reclaim, and abuse counters. Time is
//!   passed in, so these are deterministic.
//!
//! All input is treated as untrusted. Decoders return errors carrying the
//! code to send and whether it ends the connection or one stream; they never
//! panic.

#![forbid(unsafe_code)]
#![cfg_attr(
    not(test),
    deny(
        clippy::unwrap_used,
        clippy::expect_used,
        clippy::indexing_slicing,
        clippy::panic
    )
)]

pub mod abuse;
pub mod admission;
pub mod body;
pub mod error;
pub mod flow;
pub mod frame;
pub mod head;
pub mod hpack;
pub mod settings;
pub mod stream;
mod validate;

pub use error::{Error, ErrorCode, Result, Scope};
pub use frame::{Decoder as FrameDecoder, Frame, FrameHeader, HeadersPrefix, StreamId};
pub use settings::{BodyCodecs, Features, Settings};

/// The README's examples, compiled as doctests.
#[cfg(doctest)]
#[doc = include_str!("../README.md")]
pub struct ReadmeDoctests;
