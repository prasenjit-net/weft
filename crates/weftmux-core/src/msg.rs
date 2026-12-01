//! Messages from handles, body pumps, and bodies to the driver task.

use bytes::Bytes;
use http::{HeaderMap, Version};
use tokio::sync::oneshot;
use weftmux_proto::head::HeadKind;
use weftmux_proto::hpack::Field;
use weftmux_proto::{ErrorCode, StreamId};

use crate::body::RecvBody;
use crate::error::{Error, SendError};
use crate::ext::OnInformational;
use crate::pump::BodyStarter;
use crate::tunnel::{Tunnel, TunnelOutcome};

/// A head waiting to be HPACK-encoded when its frame is written.
pub(crate) struct OutHead {
    pub(crate) kind: HeadKind,
    pub(crate) version: Version,
    pub(crate) fields: Vec<Field>,
    pub(crate) end_stream: bool,
    /// The message may be compressed if a codec slot is free (the policy's
    /// head-only checks already passed).
    pub(crate) compressible: bool,
    /// The message's `Content-Length`, checked by the pump.
    pub(crate) content_length: Option<u64>,
    /// The `TUNNEL` flag: a tunnel request, or a response accepting one.
    pub(crate) tunnel: bool,
}

/// Where the answer to a local request goes: a response, or the outcome
/// of a tunnel request.
pub(crate) enum Waiter {
    Request(oneshot::Sender<Result<http::Response<RecvBody>, SendError>>),
    Tunnel(oneshot::Sender<Result<TunnelOutcome, SendError>>),
}

impl Waiter {
    /// Reports a failure. Returns `Err` if the requester has gone.
    pub(crate) fn send(
        self,
        result: Result<std::convert::Infallible, SendError>,
    ) -> Result<(), ()> {
        let Err(e) = result;
        match self {
            Waiter::Request(tx) => tx.send(Err(e)).map_err(|_| ()),
            Waiter::Tunnel(tx) => tx.send(Err(e)).map_err(|_| ()),
        }
    }

    /// True once the requester has dropped its future.
    pub(crate) fn is_closed(&self) -> bool {
        match self {
            Waiter::Request(tx) => tx.is_closed(),
            Waiter::Tunnel(tx) => tx.is_closed(),
        }
    }
}

/// A local request waiting for a stream ID.
pub(crate) struct PendingOpen {
    pub(crate) key: u64,
    pub(crate) parts: http::request::Parts,
    pub(crate) head: OutHead,
    pub(crate) body: Option<BodyStarter>,
    pub(crate) is_head_request: bool,
    pub(crate) response: Waiter,
    pub(crate) on_informational: Option<OnInformational>,
}

/// Completion of a response body (for `Responder::send_response`).
pub(crate) type DoneTx = oneshot::Sender<Result<(), Error>>;

pub(crate) enum Cmd {
    // ---- from Handle
    Open(Box<PendingOpen>),
    CancelOpen {
        key: u64,
    },
    /// Two-phase GOAWAY carrying this code.
    Shutdown(ErrorCode),
    /// GOAWAY with this code at once, then close.
    Close(ErrorCode),
    /// A PLACEMENT frame (node side of cluster admission).
    Placement(crate::admission::PlacementUpdate),
    // ---- from Responder
    Respond {
        id: StreamId,
        head: OutHead,
        body: Option<BodyStarter>,
        done: Option<DoneTx>,
    },
    Informational {
        id: StreamId,
        head: OutHead,
    },
    Reset {
        id: StreamId,
        code: ErrorCode,
    },
    AcceptTunnel {
        id: StreamId,
        head: OutHead,
        tx: oneshot::Sender<Result<Tunnel, Error>>,
    },
    // ---- from Tunnel
    TunnelDropped {
        id: StreamId,
    },
    // ---- from body pumps
    Data {
        id: StreamId,
        bytes: Bytes,
        budget: usize,
        allowance: usize,
    },
    Trailers {
        id: StreamId,
        fields: Vec<Field>,
    },
    End {
        id: StreamId,
    },
    BodyFailed {
        id: StreamId,
        error: Error,
    },
    // ---- from RecvBody
    Consumed {
        id: StreamId,
        n: u32,
    },
    RecvDropped {
        id: StreamId,
    },
    RecvFailed {
        id: StreamId,
        code: ErrorCode,
    },
}

/// Events delivered to a `RecvBody`.
pub(crate) enum RecvEvent {
    Data(Bytes),
    Trailers(HeaderMap),
    End,
    Error(Error),
}
