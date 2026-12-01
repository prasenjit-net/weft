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
//!
//! # Example
//!
//! Either side can send requests. Here the side that dialed answers them,
//! as an origin behind a reverse tunnel would:
//!
//! ```
//! use bytes::Bytes;
//! use http_body_util::{BodyExt, Empty, Full};
//! use weftmux_core::{Config, Role, handshake};
//!
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() -> Result<(), Box<dyn std::error::Error>> {
//! // Any AsyncRead + AsyncWrite transport works: TCP, TLS, or a pipe.
//! let (edge_io, origin_io) = tokio::io::duplex(64 * 1024);
//!
//! let origin = tokio::spawn(async move {
//!     let (_handle, mut incoming, conn) =
//!         handshake(origin_io, Role::Client, Config::default()).await?;
//!     tokio::spawn(conn);
//!     while let Some(inbound) = incoming.next().await {
//!         let inbound = inbound?;
//!         let path = inbound.request.uri().path().to_owned();
//!         let res = http::Response::new(Full::new(Bytes::from(format!("hello from {path}"))));
//!         inbound.responder.send_response(res).await?;
//!     }
//!     Ok::<_, weftmux_core::Error>(())
//! });
//!
//! let (edge, _incoming, conn) = handshake(edge_io, Role::Server, Config::default()).await?;
//! tokio::spawn(conn);
//! let req = http::Request::get("http://app.example/greeting").body(Empty::<Bytes>::new())?;
//! let res = edge.send_request(req).await?;
//! assert_eq!(res.status(), 200);
//! let body = res.into_body().collect().await?.to_bytes();
//! assert_eq!(body, "hello from /greeting");
//!
//! edge.graceful_shutdown();
//! # let _ = origin;
//! # Ok(())
//! # }
//! ```
//!
//! The `weftmux-hyper` crate connects this to hyper servers and clients.

#![forbid(unsafe_code)]

pub mod admission;
mod body;
mod budget;
pub mod config;
mod driver;
mod error;
pub mod ext;
mod handle;
pub mod metrics;
mod msg;
mod pump;
mod replay;
mod tunnel;

pub use body::RecvBody;
pub use budget::MemoryBudget;
pub use config::{Config, ConfigBuilder, ConfigError};
pub use driver::{Connection, Role, handshake};
pub use error::{BoxError, Error, SendError, TimeoutKind};
pub use handle::{Handle, Inbound, Incoming, Responder};
pub use replay::{ReplayBody, Rewind};
pub use tunnel::{Tunnel, TunnelOutcome};
pub use weftmux_proto::ErrorCode;
pub use weftmux_proto::settings::Settings as PeerSettings;

/// The README's examples, compiled as doctests.
#[cfg(doctest)]
#[doc = include_str!("../README.md")]
pub struct ReadmeDoctests;
