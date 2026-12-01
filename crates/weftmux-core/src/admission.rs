//! Cluster admission inside the handshake (DESIGN.md section 11).
//!
//! Admission is one exchange right after SETTINGS: the client sends HELLO,
//! the node checks it and answers with PLACEMENT, and only then may either
//! side open a stream (W-ADM-03, W-ADM-04). It runs only when both sides
//! set `FEATURES.ADMISSION`. Deciding whom to admit, and what to place them
//! on, is the job of `weftmux-cluster`; this module only carries the frames.
//!
//! - A client calls [`connect`] with its HELLO. It resolves once the node's
//!   PLACEMENT arrives, or with [`Error::GoAway`] if the node refused.
//! - A node calls [`accept`]. When the client sent HELLO, it gets a
//!   [`PendingAdmission`], runs its checks, and calls
//!   [`PendingAdmission::admit`] or [`PendingAdmission::refuse`].

use std::time::Duration;

use bytes::{Bytes, BytesMut};
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt};
use tokio::time::Instant;
pub use weftmux_proto::admission::{
    Hello, MAX_PLACEMENT_ENTRIES, MAX_TOKEN_LEN, Placement, PlacementEntry,
};
use weftmux_proto::{ErrorCode, Frame, StreamId};

use crate::Connection;
use crate::config::Config;
use crate::driver::{Exchanged, Got, Intro, Role, build, exchange};
use crate::error::Error;
use crate::handle::{AdmissionSide, Handle, Incoming};

/// A PLACEMENT frame: the placement and its `RELEASE` flag.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PlacementUpdate {
    /// The nodes this client should be connected to, minus the sender.
    pub placement: Placement,
    /// The connection carrying the frame is temporary: the node closes it
    /// gracefully once the client is connected elsewhere.
    pub release: bool,
}

/// An admitted client connection.
#[derive(Debug)]
pub struct Admitted<T> {
    /// Sends requests to the node.
    pub handle: Handle,
    /// Requests from the node.
    pub incoming: Incoming,
    /// The driver; spawn it.
    pub connection: Connection<T>,
    /// The node's first PLACEMENT, or `None` if the node did not take part
    /// in admission. Later ones arrive through [`Handle::placements`].
    pub placement: Option<PlacementUpdate>,
}

/// Dials as a cluster client: handshake, HELLO, then waits for PLACEMENT,
/// all within `handshake_timeout`.
///
/// If the node did not set `ADMISSION`, the connection runs without
/// placement and [`Admitted::placement`] is `None`. If the node refuses, the
/// result is [`Error::GoAway`] with its code: `ADMISSION_FAILED` means go
/// back to full authentication, `ENHANCE_YOUR_CALM` means back off.
pub async fn connect<T>(mut io: T, config: Config, hello: Hello) -> Result<Admitted<T>, Error>
where
    T: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let mut ex = exchange(&mut io, &config, &Intro::Hello(hello)).await?;
    let (side, placement) = match std::mem::replace(&mut ex.got, Got::Nothing) {
        Got::Placement(p) => (AdmissionSide::Client, Some(p)),
        _ => (AdmissionSide::None, None),
    };
    let (handle, incoming, connection) =
        build(io, Role::Client, config, ex, side, placement.clone());
    Ok(Admitted {
        handle,
        incoming,
        connection,
        placement,
    })
}

/// What arrived on a node's client listener.
#[derive(Debug)]
pub enum Arrival<T> {
    /// The client sent HELLO; decide whether to admit it.
    Hello(Box<PendingAdmission<T>>),
    /// The client did not set `ADMISSION`: an ordinary connection. A node
    /// that requires admission closes it with `ADMISSION_FAILED`.
    Plain {
        /// Sends requests to the client.
        handle: Handle,
        /// Requests from the client.
        incoming: Incoming,
        /// The driver; spawn it.
        connection: Connection<T>,
    },
}

/// Accepts a connection as a cluster node: handshake with `ADMISSION` set,
/// then the client's HELLO, within `handshake_timeout`.
pub async fn accept<T>(mut io: T, config: Config) -> Result<Arrival<T>, Error>
where
    T: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let started = Instant::now();
    let mut ex = exchange(&mut io, &config, &Intro::Node).await?;
    match std::mem::replace(&mut ex.got, Got::Nothing) {
        Got::Hello(hello) => Ok(Arrival::Hello(Box::new(PendingAdmission {
            deadline: started + config.handshake_timeout,
            io,
            config,
            ex,
            hello,
        }))),
        _ => {
            let (handle, incoming, connection) =
                build(io, Role::Server, config, ex, AdmissionSide::None, None);
            Ok(Arrival::Plain {
                handle,
                incoming,
                connection,
            })
        }
    }
}

/// A client waiting for the node's decision. Nothing is read from the
/// transport until [`admit`](Self::admit) or [`refuse`](Self::refuse).
pub struct PendingAdmission<T> {
    io: T,
    config: Config,
    ex: Exchanged,
    hello: Hello,
    deadline: Instant,
}

impl<T> std::fmt::Debug for PendingAdmission<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PendingAdmission")
            .field("client_id", &self.hello.client_id)
            .finish_non_exhaustive()
    }
}

/// Longest wait for a refusal's GOAWAY to flush.
const REFUSE_FLUSH: Duration = Duration::from_secs(1);

impl<T> PendingAdmission<T>
where
    T: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    /// The client's HELLO.
    pub fn hello(&self) -> &Hello {
        &self.hello
    }

    /// When admission must be complete: the handshake's start plus
    /// `handshake_timeout` (W-ADM-04). Bound the admission checks by it.
    pub fn deadline(&self) -> Instant {
        self.deadline
    }

    /// The client's settings.
    pub fn peer_settings(&self) -> crate::PeerSettings {
        self.ex.peer
    }

    /// Admits the client: PLACEMENT is the first frame the node sends, and
    /// streams may be opened as soon as this returns.
    pub fn admit(
        self,
        update: PlacementUpdate,
    ) -> Result<(Handle, Incoming, Connection<T>), Error> {
        update
            .placement
            .validate()
            .map_err(|e| Error::InvalidMessage(e.reason))?;
        Ok(build(
            self.io,
            Role::Server,
            self.config,
            self.ex,
            AdmissionSide::Node,
            Some(update),
        ))
    }

    /// Refuses the client: GOAWAY with `code` (`ADMISSION_FAILED` or
    /// `ENHANCE_YOUR_CALM`), a short flush, then the transport closes.
    pub async fn refuse(mut self, code: ErrorCode) -> Result<(), Error> {
        if let Some(b) = &self.config.memory_budget {
            b.release(self.ex.reserved);
        }
        let mut out = BytesMut::new();
        Frame::GoAway {
            last_stream_id: StreamId::ZERO,
            code,
            debug: Bytes::new(),
        }
        .encode(&mut out)
        .map_err(|_| Error::Protocol(ErrorCode::INTERNAL_ERROR))?;
        let io = &mut self.io;
        let flush = async move {
            io.write_all(&out).await?;
            io.flush().await?;
            io.shutdown().await
        };
        match tokio::time::timeout(REFUSE_FLUSH, flush).await {
            Ok(r) => r.map_err(Error::Io),
            Err(_) => Ok(()),
        }
    }
}
