//! The public handles: `Handle` for sending requests, `Incoming` and
//! `Responder` for receiving them (DESIGN.md section 9).

use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

use http::header::{self, HeaderMap};
use http::{Method, StatusCode};
use http_body::Body;
use tokio::sync::mpsc::{self, UnboundedSender};
use tokio::sync::{oneshot, watch};
use weftmux_proto::body::{PolicyInput, choose_codec};
use weftmux_proto::head::{self, BodyCodec, HeadKind, HeadOptions};
use weftmux_proto::settings::{Features, Settings};
use weftmux_proto::{ErrorCode, StreamId};

use crate::admission::PlacementUpdate;
use crate::body::RecvBody;
use crate::config::Config;
use crate::error::{BoxError, Error, SendError};
use crate::ext::{OnInformational, Protocol};
use crate::msg::{Cmd, OutHead, PendingOpen, Waiter};
use crate::pump;
use crate::tunnel::{Tunnel, TunnelOutcome};

/// Connection lifecycle, as handles see it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ConnState {
    Running,
    Draining,
    Closed,
}

/// State shared by every handle of one connection.
pub(crate) struct Shared {
    pub(crate) cmd: UnboundedSender<Cmd>,
    pub(crate) peer: Settings,
    pub(crate) config: Arc<Config>,
    pub(crate) head_opts: HeadOptions,
    pub(crate) next_key: AtomicU64,
    pub(crate) state: watch::Receiver<ConnState>,
    pub(crate) terminal: Mutex<Option<Error>>,
    /// The code of the last GOAWAY received; `u32::MAX` before any.
    pub(crate) peer_goaway: AtomicU32,
    /// Streams this side opened that are still open, plus requests waiting
    /// for a stream slot. Updated by the driver after each turn.
    pub(crate) in_flight: AtomicUsize,
    /// This side's part in cluster admission.
    pub(crate) admission: AdmissionSide,
    /// Placements received (client side of admission only).
    pub(crate) placements: Option<watch::Receiver<Option<PlacementUpdate>>>,
}

/// Which side of cluster admission a connection took (DESIGN.md section 11).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum AdmissionSide {
    /// Admission was not negotiated.
    None,
    /// This side sent HELLO and receives PLACEMENT.
    Client,
    /// This side admitted the peer and sends PLACEMENT.
    Node,
}

impl Shared {
    fn send_limit(&self) -> usize {
        head::send_limit(&self.peer)
    }

    /// The head-only part of the compression policy (DESIGN.md section 7).
    /// The driver checks the codec-slot count when it writes the head.
    fn compressible(&self, headers: &HeaderMap, may_have_body: bool) -> bool {
        let types: Vec<&str> = self
            .config
            .compressible_types
            .iter()
            .map(String::as_str)
            .collect();
        let max = self
            .config
            .max_compressed_streams
            .min(self.peer.max_compressed_streams) as usize;
        let input = PolicyInput {
            peer_accepts_zstd: self.peer.body_codecs.accepts_zstd(),
            enabled: self.config.compression,
            may_have_body,
            headers,
            compressible_types: &types,
            min_compress_size: self.config.min_compress_size,
            active_compressed: 0,
            max_compressed: max,
            hook: self.config.should_compress.as_ref().map(|f| f(headers)),
        };
        choose_codec(&input) == BodyCodec::Zstd
    }
}

fn content_length(headers: &HeaderMap) -> Option<u64> {
    headers
        .get(header::CONTENT_LENGTH)?
        .to_str()
        .ok()?
        .parse()
        .ok()
}

/// Sends requests on a connection. Cheap to clone.
#[derive(Clone)]
pub struct Handle {
    pub(crate) shared: Arc<Shared>,
}

impl std::fmt::Debug for Handle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Handle")
            .field("state", &*self.shared.state.borrow())
            .finish_non_exhaustive()
    }
}

/// Sends `CancelOpen` if the `send_request` future is dropped early.
struct CancelOnDrop {
    key: u64,
    cmd: UnboundedSender<Cmd>,
    armed: bool,
}

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        if self.armed {
            let _ = self.cmd.send(Cmd::CancelOpen { key: self.key });
        }
    }
}

impl Handle {
    /// Sends a request and waits for the response head.
    ///
    /// Waits for a stream slot if the peer's `MAX_CONCURRENT_STREAMS` is
    /// reached, within `max_pending_opens` and `open_timeout` (otherwise
    /// [`Error::Overloaded`]). Refuses CONNECT and requests with an `Upgrade`
    /// header, which need a tunnel (phase 3).
    ///
    /// Dropping the future before the head is written leaves no trace;
    /// after that, the stream is reset with `CANCEL`.
    pub async fn send_request<B>(
        &self,
        req: http::Request<B>,
    ) -> Result<http::Response<RecvBody>, SendError>
    where
        B: Body + Send + 'static,
        B::Data: Send,
        B::Error: Into<BoxError>,
    {
        let shared = &self.shared;
        let (parts, body) = req.into_parts();
        if parts.method == Method::CONNECT || parts.headers.contains_key(header::UPGRADE) {
            return Err(SendError::new(
                Error::Unsupported("tunnels need open_tunnel"),
                None,
            ));
        }
        let fields = match head::request_fields(&parts, false, &shared.head_opts) {
            Ok(f) => f,
            Err(e) => return Err(SendError::new(Error::InvalidMessage(e.reason), None)),
        };
        if head::counted_size(&fields) > shared.send_limit() {
            return Err(SendError::new(Error::HeadTooLarge, None));
        }
        let end_stream = body.is_end_stream();
        let compressible = !end_stream && shared.compressible(&parts.headers, true);
        let head = OutHead {
            kind: HeadKind::Request,
            version: parts.version,
            fields,
            end_stream,
            compressible,
            content_length: content_length(&parts.headers),
            tunnel: false,
        };
        let on_informational = parts.extensions.get::<OnInformational>().cloned();
        let key = shared.next_key.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = oneshot::channel();
        let open = PendingOpen {
            key,
            is_head_request: parts.method == Method::HEAD,
            parts,
            head,
            body: (!end_stream).then(|| pump::starter(body)),
            response: Waiter::Request(tx),
            on_informational,
        };
        if let Err(mpsc::error::SendError(Cmd::Open(open))) =
            shared.cmd.send(Cmd::Open(Box::new(open)))
        {
            return Err(SendError::new(
                Error::Closed { retryable: true },
                Some(open.parts),
            ));
        }
        let mut guard = CancelOnDrop {
            key,
            cmd: shared.cmd.clone(),
            armed: true,
        };
        let result = rx.await;
        guard.armed = false;
        result.unwrap_or_else(|_| Err(SendError::new(Error::Closed { retryable: false }, None)))
    }

    /// Opens an Upgrade or CONNECT tunnel (DESIGN.md section 6).
    ///
    /// `req` is either a CONNECT request, whose URI is the target authority,
    /// or a request with an `Upgrade` header (or a [`Protocol`]
    /// extension). Fails with [`Error::Unsupported`] if the peer did not
    /// advertise `FEATURES.TUNNEL`. Resolves when the peer accepts or rejects.
    pub async fn open_tunnel(&self, req: http::Request<()>) -> Result<TunnelOutcome, Error> {
        let shared = &self.shared;
        if !shared.peer.features.contains(Features::TUNNEL) {
            return Err(Error::Unsupported("the peer does not accept tunnels"));
        }
        let (parts, ()) = req.into_parts();
        let is_tunnel = parts.method == Method::CONNECT
            || parts.headers.contains_key(header::UPGRADE)
            || parts.extensions.get::<Protocol>().is_some();
        if !is_tunnel {
            return Err(Error::InvalidMessage(
                "open_tunnel needs CONNECT or an Upgrade request",
            ));
        }
        let fields = head::request_fields(&parts, true, &shared.head_opts)
            .map_err(|e| Error::InvalidMessage(e.reason))?;
        if head::counted_size(&fields) > shared.send_limit() {
            return Err(Error::HeadTooLarge);
        }
        let head = OutHead {
            kind: HeadKind::Request,
            version: parts.version,
            fields,
            end_stream: false,
            compressible: false,
            content_length: None,
            tunnel: true,
        };
        let key = shared.next_key.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = oneshot::channel();
        let open = PendingOpen {
            key,
            is_head_request: false,
            parts,
            head,
            body: None,
            response: Waiter::Tunnel(tx),
            on_informational: None,
        };
        if shared.cmd.send(Cmd::Open(Box::new(open))).is_err() {
            return Err(Error::Closed { retryable: true });
        }
        let mut guard = CancelOnDrop {
            key,
            cmd: shared.cmd.clone(),
            armed: true,
        };
        let result = rx.await;
        guard.armed = false;
        match result {
            Ok(Ok(outcome)) => Ok(outcome),
            Ok(Err(e)) => Err(e.into_error()),
            Err(_) => Err(Error::Closed { retryable: false }),
        }
    }

    /// The peer's settings, fixed for the connection's life.
    pub fn peer_settings(&self) -> Settings {
        self.shared.peer
    }

    /// Starts a graceful shutdown: two-phase GOAWAY, drain, then close.
    pub fn graceful_shutdown(&self) {
        self.graceful_shutdown_with(ErrorCode::NO_ERROR);
    }

    /// Like [`Handle::graceful_shutdown`], with `code` in both GOAWAY
    /// frames, so the peer learns why (for example `SESSION_DISPLACED`).
    /// Streams in flight still finish.
    pub fn graceful_shutdown_with(&self, code: ErrorCode) {
        let _ = self.shared.cmd.send(Cmd::Shutdown(code));
    }

    /// Closes at once: GOAWAY with `code`, a short flush, then the
    /// transport closes and every stream fails. For revoked credentials and
    /// other cases where nothing more may be served.
    pub fn close(&self, code: ErrorCode) {
        let _ = self.shared.cmd.send(Cmd::Close(code));
    }

    /// The code of the last GOAWAY the peer sent, if any.
    pub fn peer_goaway_code(&self) -> Option<ErrorCode> {
        match self.shared.peer_goaway.load(Ordering::Relaxed) {
            u32::MAX => None,
            code => Some(ErrorCode(code)),
        }
    }

    /// Requests from this side still in flight: streams it opened that
    /// have not closed, plus requests waiting for a stream slot. Updated
    /// each time the driver runs, so it may lag by one turn.
    pub fn in_flight(&self) -> usize {
        self.shared.in_flight.load(Ordering::Relaxed)
    }

    /// Sends a fresh PLACEMENT (DESIGN.md section 11). Only on a connection
    /// returned by [`PendingAdmission::admit`](crate::admission::PendingAdmission::admit).
    pub fn send_placement(&self, update: PlacementUpdate) -> Result<(), Error> {
        if self.shared.admission != AdmissionSide::Node {
            return Err(Error::Unsupported(
                "PLACEMENT is sent only on a connection this side admitted",
            ));
        }
        update
            .placement
            .validate()
            .map_err(|e| Error::InvalidMessage(e.reason))?;
        self.shared
            .cmd
            .send(Cmd::Placement(update))
            .map_err(|_| Error::Closed { retryable: false })
    }

    /// The latest PLACEMENT the node sent, as a watch that changes with
    /// every new one. Only on a connection from
    /// [`admission::connect`](crate::admission::connect) where the node
    /// took part in admission.
    pub fn placements(&self) -> Option<watch::Receiver<Option<PlacementUpdate>>> {
        self.shared.placements.clone()
    }

    /// Resolves as soon as either side starts a graceful shutdown, or the
    /// connection ends: dial a replacement now (make-before-break).
    pub async fn draining(&self) {
        let mut rx = self.shared.state.clone();
        let _ = rx.wait_for(|s| *s != ConnState::Running).await;
    }

    /// Resolves when the connection has ended.
    pub async fn closed(&self) {
        let mut rx = self.shared.state.clone();
        let _ = rx.wait_for(|s| *s == ConnState::Closed).await;
    }

    /// True once either side has started a graceful shutdown, or the
    /// connection has ended: new requests should go elsewhere.
    pub fn is_draining(&self) -> bool {
        *self.shared.state.borrow() != ConnState::Running
    }

    /// True once the connection has ended.
    pub fn is_closed(&self) -> bool {
        *self.shared.state.borrow() == ConnState::Closed
    }
}

/// A request from the peer, with the means to answer it.
#[derive(Debug)]
pub struct Inbound {
    /// The request. Its body streams in as the application reads it.
    pub request: http::Request<RecvBody>,
    /// Answers the request.
    pub responder: Responder,
}

/// Requests opened by the peer, in arrival order.
pub struct Incoming {
    pub(crate) rx: mpsc::Receiver<Inbound>,
    pub(crate) shared: Arc<Shared>,
    pub(crate) reported: bool,
}

impl std::fmt::Debug for Incoming {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Incoming").finish_non_exhaustive()
    }
}

impl Incoming {
    /// The next request, `Some(Err(_))` once if the connection failed, then
    /// `None`.
    pub async fn next(&mut self) -> Option<Result<Inbound, Error>> {
        std::future::poll_fn(|cx| self.poll_next_inbound(cx)).await
    }

    fn poll_next_inbound(&mut self, cx: &mut Context<'_>) -> Poll<Option<Result<Inbound, Error>>> {
        match self.rx.poll_recv(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Some(inbound)) => {
                inbound.responder.accepted.store(true, Ordering::Relaxed);
                Poll::Ready(Some(Ok(inbound)))
            }
            Poll::Ready(None) => {
                if self.reported {
                    return Poll::Ready(None);
                }
                self.reported = true;
                let terminal = self
                    .shared
                    .terminal
                    .lock()
                    .ok()
                    .and_then(|t| t.as_ref().map(Error::duplicate));
                Poll::Ready(terminal.map(Err))
            }
        }
    }
}

impl futures_core::Stream for Incoming {
    type Item = Result<Inbound, Error>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.get_mut().poll_next_inbound(cx)
    }
}

/// Answers one inbound request.
///
/// Dropping a `Responder` without answering resets the stream with `CANCEL`.
pub struct Responder {
    pub(crate) id: StreamId,
    pub(crate) shared: Arc<Shared>,
    pub(crate) is_head_request: bool,
    pub(crate) tunnel: bool,
    pub(crate) answered: bool,
    pub(crate) accepted: Arc<AtomicBool>,
}

impl std::fmt::Debug for Responder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Responder")
            .field("stream", &self.id)
            .finish_non_exhaustive()
    }
}

impl Responder {
    /// The stream this responder answers.
    pub fn stream_id(&self) -> StreamId {
        self.id
    }

    /// True for Upgrade and CONNECT requests.
    pub fn is_tunnel(&self) -> bool {
        self.tunnel
    }

    /// Sends a 1xx response other than 101 (100, 102, 103, ...).
    pub async fn send_informational(&mut self, res: http::Response<()>) -> Result<(), Error> {
        let (parts, ()) = res.into_parts();
        let (kind, fields) =
            head::response_fields(parts.status, &parts.headers, false, &self.shared.head_opts)
                .map_err(|e| Error::InvalidMessage(e.reason))?;
        if kind != HeadKind::Informational {
            return Err(Error::InvalidMessage(
                "send_informational takes a 1xx status other than 101",
            ));
        }
        if head::counted_size(&fields) > self.shared.send_limit() {
            return Err(Error::HeadTooLarge);
        }
        let head = OutHead {
            kind,
            version: parts.version,
            fields,
            end_stream: false,
            compressible: false,
            content_length: None,
            tunnel: false,
        };
        self.shared
            .cmd
            .send(Cmd::Informational { id: self.id, head })
            .map_err(|_| Error::Closed { retryable: false })
    }

    /// Sends the response head and hands the body to a pump task.
    ///
    /// Resolves when the whole body is queued, or the stream is reset.
    /// Dropping this future does not cancel the response.
    pub async fn send_response<B>(mut self, res: http::Response<B>) -> Result<(), Error>
    where
        B: Body + Send + 'static,
        B::Data: Send,
        B::Error: Into<BoxError>,
    {
        let (parts, body) = res.into_parts();
        let (kind, fields) =
            head::response_fields(parts.status, &parts.headers, false, &self.shared.head_opts)
                .map_err(|e| Error::InvalidMessage(e.reason))?;
        if kind != HeadKind::Response {
            return Err(Error::InvalidMessage(
                "send_response takes a final status; use send_informational for 1xx",
            ));
        }
        if head::counted_size(&fields) > self.shared.send_limit() {
            return Err(Error::HeadTooLarge);
        }
        let no_body = self.is_head_request
            || parts.status == StatusCode::NO_CONTENT
            || parts.status == StatusCode::NOT_MODIFIED;
        let end_stream = no_body || body.is_end_stream();
        let compressible = !end_stream && self.shared.compressible(&parts.headers, true);
        let head = OutHead {
            kind,
            version: parts.version,
            fields,
            end_stream,
            compressible,
            content_length: if no_body {
                None
            } else {
                content_length(&parts.headers)
            },
            tunnel: false,
        };
        self.answered = true;
        if end_stream {
            return self
                .shared
                .cmd
                .send(Cmd::Respond {
                    id: self.id,
                    head,
                    body: None,
                    done: None,
                })
                .map_err(|_| Error::Closed { retryable: false });
        }
        let (tx, rx) = oneshot::channel();
        let cmd = Cmd::Respond {
            id: self.id,
            head,
            body: Some(pump::starter(body)),
            done: Some(tx),
        };
        self.shared
            .cmd
            .send(cmd)
            .map_err(|_| Error::Closed { retryable: false })?;
        rx.await.unwrap_or(Err(Error::Closed { retryable: false }))
    }

    /// Accepts a tunnel request (DESIGN.md section 6). `res` has status 101
    /// for an Upgrade or 2xx for CONNECT; its `upgrade` and `connection`
    /// fields are stripped, and the requester's edge rebuilds them. To
    /// reject, call [`Responder::send_response`] with any other response.
    pub async fn accept_tunnel(mut self, res: http::Response<()>) -> Result<Tunnel, Error> {
        if !self.tunnel {
            return Err(Error::InvalidMessage(
                "accept_tunnel on a request that is not a tunnel",
            ));
        }
        let (parts, ()) = res.into_parts();
        let (kind, fields) =
            head::response_fields(parts.status, &parts.headers, true, &self.shared.head_opts)
                .map_err(|e| Error::InvalidMessage(e.reason))?;
        if kind != HeadKind::Response {
            return Err(Error::InvalidMessage(
                "a tunnel is accepted with 101 or 2xx",
            ));
        }
        if head::counted_size(&fields) > self.shared.send_limit() {
            return Err(Error::HeadTooLarge);
        }
        let head = OutHead {
            kind,
            version: parts.version,
            fields,
            end_stream: false,
            compressible: false,
            content_length: None,
            tunnel: true,
        };
        self.answered = true;
        let (tx, rx) = oneshot::channel();
        self.shared
            .cmd
            .send(Cmd::AcceptTunnel {
                id: self.id,
                head,
                tx,
            })
            .map_err(|_| Error::Closed { retryable: false })?;
        rx.await.unwrap_or(Err(Error::Closed { retryable: false }))
    }

    /// Resets the stream with `code` instead of answering.
    pub fn reset(mut self, code: ErrorCode) {
        self.answered = true;
        let _ = self.shared.cmd.send(Cmd::Reset { id: self.id, code });
    }
}

impl Drop for Responder {
    fn drop(&mut self) {
        if !self.answered {
            let _ = self.shared.cmd.send(Cmd::Reset {
                id: self.id,
                code: ErrorCode::CANCEL,
            });
        }
    }
}
