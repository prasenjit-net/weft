//! The tokio driver for WEFT/1: HTTP messages over one persistent,
//! multiplexed, compressed connection (see `DESIGN.md`).
//!
//! [`handshake`] runs the connection preface and SETTINGS exchange over any
//! `AsyncRead + AsyncWrite` transport and returns three things:
//!
//! - a [`Handle`] for sending requests (cheap to clone),
//! - [`Incoming`], the stream of requests the peer opens, each with a
//!   [`Responder`],
//! - the [`Connection`] future, which drives everything; spawn it.
//!
//! Bodies stream in both directions with flow control. Outgoing bodies are
//! pulled by a pump task per stream; incoming bodies ([`RecvBody`]) return
//! credit to the peer as the application reads them.

#![forbid(unsafe_code)]

mod body;
mod budget;
pub mod config;
mod driver;
mod error;
mod handle;
pub mod metrics;
mod msg;
mod pump;
mod replay;

pub use body::RecvBody;
pub use budget::MemoryBudget;
pub use config::{Config, ConfigBuilder, ConfigError};
pub use driver::{Connection, Role, handshake};
pub use error::{BoxError, Error, SendError, TimeoutKind};
pub use handle::{Handle, Inbound, Incoming, Responder};
pub use replay::{ReplayBody, Rewind};
pub use weft_proto::ErrorCode;
pub use weft_proto::settings::Settings as PeerSettings;

/// Types carried in request extensions.
pub mod ext {
    pub use weft_proto::head::Protocol;
}
