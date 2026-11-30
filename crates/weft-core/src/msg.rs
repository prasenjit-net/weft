//! Messages from handles, body pumps, and bodies to the driver task.

use bytes::Bytes;
use http::{HeaderMap, Version};
use tokio::sync::oneshot;
use weft_proto::head::HeadKind;
use weft_proto::hpack::Field;
use weft_proto::{ErrorCode, StreamId};

use crate::body::RecvBody;
use crate::error::{Error, SendError};
use crate::pump::BodyStarter;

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
}

/// Where a response to a local request goes.
pub(crate) type ResponseTx = oneshot::Sender<Result<http::Response<RecvBody>, SendError>>;

/// A local request waiting for a stream ID.
pub(crate) struct PendingOpen {
    pub(crate) key: u64,
    pub(crate) parts: http::request::Parts,
    pub(crate) head: OutHead,
    pub(crate) body: Option<BodyStarter>,
    pub(crate) is_head_request: bool,
    pub(crate) response: ResponseTx,
}

/// Completion of a response body (for `Responder::send_response`).
pub(crate) type DoneTx = oneshot::Sender<Result<(), Error>>;

pub(crate) enum Cmd {
    // ---- from Handle
    Open(Box<PendingOpen>),
    CancelOpen {
        key: u64,
    },
    Shutdown,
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
