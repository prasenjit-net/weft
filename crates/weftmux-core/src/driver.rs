//! The driver: one task that owns the transport, the stream table, both
//! HPACK contexts, and every window (DESIGN.md sections 2, 3, 5, and 8).
//!
//! It reads and decodes frames in arrival order, writes frames from a
//! scheduler (control frames first, then new request heads in FIFO order,
//! then ready streams round-robin), and runs the timers. It never waits on
//! the application: inbound data is bounded by the windows, inbound heads by
//! the accept queue, and control replies by a bounded queue.

use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::{Buf, Bytes, BytesMut};
use http::StatusCode;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::sync::mpsc::{self, UnboundedReceiver, UnboundedSender};
use tokio::sync::{Semaphore, oneshot, watch};
use tokio::time::{Instant, Sleep};
use weftmux_proto::abuse::{JunkBudget, ResetShare, SlidingCount};
use weftmux_proto::admission::Hello;
use weftmux_proto::flow::{self, ReclaimCandidate, RecvWindow, SendWindow};
use weftmux_proto::frame::{self, FrameHeader, HeadersPrefix, kind};
use weftmux_proto::head::{self, BodyCodec, HeadKind, HeadOptions, HeadPrefix};
use weftmux_proto::hpack::{self, Field};
use weftmux_proto::settings::{Features, Settings};
use weftmux_proto::stream::{Half, HalfFrame, Side, StreamIds, Unknown};
use weftmux_proto::{ErrorCode, Frame, FrameDecoder, Scope, StreamId};

use crate::admission::PlacementUpdate;
use crate::body::{BodyParams, RecvBody};
use crate::config::Config;
use crate::error::{Error, SendError, TimeoutKind};
use crate::ext::OnInformational;
use crate::handle::{AdmissionSide, ConnState, Handle, Inbound, Incoming, Responder, Shared};
use crate::metrics::{Observer, StreamOutcome};
use crate::msg::{Cmd, DoneTx, OutHead, PendingOpen, RecvEvent, Waiter};
use crate::pump::{BodyStarter, PumpCtx};
use crate::tunnel::{Tunnel, TunnelOutcome, TunnelParts};

/// Which side of the connection this is.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Role {
    /// The side that accepted the transport (opens odd stream IDs).
    Server,
    /// The side that dialed (opens even stream IDs).
    Client,
}

/// Memory of one zstd encoder context at the defaults (level 3, window log
/// 17), charged to the memory budget: measured at 1.62 MiB with zstd 1.6.0
/// (`weftmux-proto` `tests/zstd_contexts.rs`), rounded up (DESIGN.md section 10).
const ENCODER_ESTIMATE: usize = 1792 * 1024;
/// Credit every connection may always hold, whatever the budget.
const BASE_WINDOW: u32 = 65_535;
/// Bytes read past the peer's SETTINGS while the handshake still writes.
const HANDSHAKE_READ_LIMIT: usize = 1024 * 1024;
/// How long a connection error's GOAWAY may take to flush.
const ERROR_FLUSH: Duration = Duration::from_secs(1);
/// Coarse tick for stream-level timers (credit stall, reclaim, idle).
const TICK: Duration = Duration::from_secs(1);
/// Frames processed per poll before yielding to the runtime.
const READ_BUDGET: usize = 128;

const PING_KEEPALIVE: u8 = 1;
const PING_SHUTDOWN: u8 = 2;

/// Writes the preface and SETTINGS, then waits for the peer's preface and
/// SETTINGS (bounded by `handshake_timeout`). When it returns, streams may be
/// opened immediately and [`Handle::peer_settings`] is final.
pub async fn handshake<T>(
    mut io: T,
    role: Role,
    config: Config,
) -> Result<(Handle, Incoming, Connection<T>), Error>
where
    T: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let ex = exchange(&mut io, &config, &Intro::Plain).await?;
    Ok(build(io, role, config, ex, AdmissionSide::None, None))
}

/// What the handshake adds for cluster admission (DESIGN.md section 11).
pub(crate) enum Intro {
    /// No admission: `FEATURES.ADMISSION` is not set.
    Plain,
    /// Client: set `ADMISSION` and send this HELLO right after SETTINGS.
    Hello(Hello),
    /// Node: set `ADMISSION` and read the client's HELLO.
    Node,
}

/// The admission frame the handshake read, if admission was negotiated.
pub(crate) enum Got {
    Nothing,
    Hello(Hello),
    Placement(PlacementUpdate),
}

/// Everything the handshake learned, ready for [`build`].
pub(crate) struct Exchanged {
    pub(crate) local: Settings,
    pub(crate) peer: Settings,
    pub(crate) rbuf: BytesMut,
    pub(crate) reserved: usize,
    pub(crate) initial_update: u32,
    pub(crate) got: Got,
}

/// Exchanges prefaces and SETTINGS and, when both sides set `ADMISSION`,
/// reads up to the admission frame: HELLO on a node, PLACEMENT on a client
/// (W-ADM-03). The whole exchange is bounded by `handshake_timeout`.
pub(crate) async fn exchange<T>(
    io: &mut T,
    config: &Config,
    intro: &Intro,
) -> Result<Exchanged, Error>
where
    T: AsyncRead + AsyncWrite + Unpin,
{
    config.validate().map_err(|e| Error::InvalidMessage(e.0))?;
    let mut local = config.local_settings();
    if !matches!(intro, Intro::Plain) {
        local.features = local.features.with(Features::ADMISSION);
    }
    let node = matches!(intro, Intro::Node);
    let reserved = config
        .memory_budget
        .as_ref()
        .map_or(0, |b| b.reserve_up_to(recv_reservation_target(config, b)));
    let initial_update = if config.memory_budget.is_some() {
        reserved as u32
    } else {
        config.initial_connection_window.saturating_sub(BASE_WINDOW)
    };

    let mut written = 0usize;
    let mut got_preface = false;
    let mut peer: Option<Settings> = None;
    let mut got = Got::Nothing;
    // Control frames that arrived before PLACEMENT, re-encoded for the
    // driver to process in order.
    let mut replay = BytesMut::new();
    let mut rbuf = BytesMut::with_capacity(16 * 1024);
    let mut scratch = vec![0u8; 16 * 1024];
    let mut decoder = FrameDecoder::new(local.max_frame_size);
    let mut out = BytesMut::with_capacity(64);
    out.extend_from_slice(&frame::PREFACE);
    let encode = |f: Frame, out: &mut BytesMut| {
        f.encode(out)
            .map_err(|_| Error::Protocol(ErrorCode::INTERNAL_ERROR))
    };
    encode(Frame::Settings(local), &mut out)?;
    if let Intro::Hello(hello) = intro {
        // HELLO is the client's first frame after SETTINGS (W-ADM-03).
        hello
            .validate()
            .map_err(|e| Error::InvalidMessage(e.reason))?;
        encode(Frame::Hello(hello.clone()), &mut out)?;
    }
    if initial_update > 0 {
        encode(
            Frame::WindowUpdate {
                stream: StreamId::ZERO,
                increment: initial_update,
            },
            &mut out,
        )?;
    }

    // Read and write at the same time: with small transport buffers, a side
    // that wrote everything before reading could wait on its peer forever.
    let io_ref = &mut *io;
    let exchange = std::future::poll_fn(move |cx| {
        let io = &mut *io_ref;
        while written < out.len() {
            match Pin::new(&mut *io).poll_write(cx, &out[written..]) {
                Poll::Ready(Ok(0)) => {
                    return Poll::Ready(Err(Error::Io(std::io::ErrorKind::WriteZero.into())));
                }
                Poll::Ready(Ok(n)) => written += n,
                Poll::Ready(Err(e)) => return Poll::Ready(Err(Error::Io(e))),
                Poll::Pending => break,
            }
        }
        let flushed = written == out.len() && Pin::new(&mut *io).poll_flush(cx).is_ready();
        let mut done = false;
        loop {
            if !got_preface {
                match frame::read_preface(&mut rbuf) {
                    Ok(true) => got_preface = true,
                    Ok(false) => {}
                    Err(_) => return Poll::Ready(Err(Error::Protocol(ErrorCode::PROTOCOL_ERROR))),
                }
            }
            if got_preface && peer.is_none() {
                match decoder.decode(&mut rbuf) {
                    Ok(Some(Frame::Settings(s))) => peer = Some(s),
                    Ok(Some(_)) | Err(_) => {
                        return Poll::Ready(Err(Error::Protocol(ErrorCode::PROTOCOL_ERROR)));
                    }
                    Ok(None) => {}
                }
            }
            if let Some(p) = &peer {
                let negotiated = local.features.contains(Features::ADMISSION)
                    && p.features.contains(Features::ADMISSION);
                if negotiated
                    && matches!(got, Got::Nothing)
                    && let Err(e) =
                        read_admission(node, &mut decoder, &mut rbuf, &mut got, &mut replay)
                {
                    return Poll::Ready(Err(e));
                }
                done = !negotiated || !matches!(got, Got::Nothing);
            }
            // Keep reading until our own bytes are out too: the peer may be
            // blocked writing frames that follow its SETTINGS.
            let all_written = written == out.len();
            if done && (all_written || rbuf.len() > HANDSHAKE_READ_LIMIT) {
                break;
            }
            let mut buf = ReadBuf::new(&mut scratch[..]);
            match Pin::new(&mut *io).poll_read(cx, &mut buf) {
                Poll::Ready(Ok(())) if buf.filled().is_empty() => {
                    return Poll::Ready(Err(Error::Closed { retryable: false }));
                }
                Poll::Ready(Ok(())) => rbuf.extend_from_slice(buf.filled()),
                Poll::Ready(Err(e)) => return Poll::Ready(Err(Error::Io(e))),
                Poll::Pending => break,
            }
        }
        match (flushed && done, peer) {
            (true, Some(p)) => {
                let got = std::mem::replace(&mut got, Got::Nothing);
                let mut rest = std::mem::take(&mut replay);
                rest.extend_from_slice(&rbuf);
                rbuf.clear();
                Poll::Ready(Ok((p, rest, got)))
            }
            _ => Poll::Pending,
        }
    });
    let result = tokio::time::timeout(config.handshake_timeout, exchange).await;
    let (peer, rbuf, got) = match result {
        Ok(Ok(v)) => v,
        Ok(Err(e)) => {
            release_reserved(config, reserved);
            return Err(e);
        }
        Err(_) => {
            release_reserved(config, reserved);
            return Err(Error::Timeout(TimeoutKind::Handshake));
        }
    };
    Ok(Exchanged {
        local,
        peer,
        rbuf,
        reserved,
        initial_update,
        got,
    })
}

/// Decodes frames after the peer's SETTINGS until the admission frame.
///
/// A node's first frame from the client must be HELLO. A client may see
/// the node's WINDOW\_UPDATE and PING before PLACEMENT, which are kept for
/// the driver, and a GOAWAY, which refuses admission. Anything else, such
/// as a stream frame, breaks W-ADM-04.
fn read_admission(
    node: bool,
    decoder: &mut FrameDecoder,
    rbuf: &mut BytesMut,
    got: &mut Got,
    replay: &mut BytesMut,
) -> Result<(), Error> {
    let violation = Error::Protocol(ErrorCode::PROTOCOL_ERROR);
    loop {
        let frame = match decoder.decode(rbuf) {
            Ok(Some(f)) => f,
            Ok(None) => return Ok(()),
            Err(e) => return Err(Error::Protocol(e.code)),
        };
        match (node, frame) {
            (true, Frame::Hello(h)) => {
                *got = Got::Hello(h);
                return Ok(());
            }
            (true, _) => return Err(violation),
            (false, Frame::Placement { release, placement }) => {
                *got = Got::Placement(PlacementUpdate { placement, release });
                return Ok(());
            }
            (
                false,
                Frame::GoAway {
                    last_stream_id,
                    code,
                    ..
                },
            ) => {
                return Err(Error::GoAway {
                    last_stream_id: last_stream_id.get(),
                    code,
                });
            }
            (false, f @ Frame::WindowUpdate { .. }) if f.stream().is_zero() => {
                f.encode(replay).map_err(|_| violation.duplicate())?;
            }
            (false, f @ Frame::Ping { .. }) => {
                f.encode(replay).map_err(|_| violation.duplicate())?;
            }
            (false, Frame::Unknown { .. }) => {}
            (false, _) => return Err(violation),
        }
    }
}

/// The most receive credit one connection reserves from a budget: its window
/// beyond the base, capped at a quarter of the budget so a single connection
/// cannot starve the send buffers of every other one.
fn recv_reservation_target(config: &Config, budget: &crate::MemoryBudget) -> usize {
    (config.initial_connection_window.saturating_sub(BASE_WINDOW) as usize).min(budget.total() / 4)
}

fn release_reserved(config: &Config, reserved: usize) {
    if let Some(b) = &config.memory_budget {
        b.release(reserved);
    }
}

pub(crate) fn build<T>(
    io: T,
    role: Role,
    config: Config,
    ex: Exchanged,
    admission: AdmissionSide,
    placement: Option<PlacementUpdate>,
) -> (Handle, Incoming, Connection<T>) {
    let Exchanged {
        local,
        peer,
        rbuf,
        reserved,
        initial_update,
        got: _,
    } = ex;
    let config = Arc::new(config);
    let (cmd_tx, cmd_rx) = mpsc::unbounded_channel();
    // A node's PLACEMENT is its first frame after admission; a client
    // publishes the one it read during the handshake.
    let mut control = VecDeque::new();
    let (placement_tx, placement_rx) = match (admission, placement) {
        (AdmissionSide::Node, Some(p)) => {
            control.push_back(Frame::Placement {
                release: p.release,
                placement: p.placement,
            });
            (None, None)
        }
        (AdmissionSide::Client, first) => {
            let (tx, rx) = watch::channel(first);
            (Some(tx), Some(rx))
        }
        _ => (None, None),
    };
    let (state_tx, state_rx) = watch::channel(ConnState::Running);
    let (accept_tx, accept_rx) = mpsc::channel(config.accept_queue);
    let head_opts = HeadOptions {
        split_cookies: config.split_cookies,
        sensitive_headers: config.sensitive_headers.clone(),
        default_scheme: config.default_scheme.clone(),
    };
    let shared = Arc::new(Shared {
        cmd: cmd_tx.clone(),
        peer,
        config: config.clone(),
        head_opts: head_opts.clone(),
        next_key: AtomicU64::new(0),
        state: state_rx,
        terminal: Mutex::new(None),
        peer_goaway: AtomicU32::new(u32::MAX),
        in_flight: AtomicUsize::new(0),
        admission,
        placements: placement_rx,
    });
    let side = match role {
        Role::Server => Side::Server,
        Role::Client => Side::Client,
    };
    let ids = match config.first_stream_id {
        Some(first) => StreamIds::starting_at(side, first),
        None => StreamIds::new(side),
    };
    let now = Instant::now();
    let mut conn_recv = RecvWindow::new(BASE_WINDOW);
    conn_recv.grow(initial_update);
    let _ = conn_recv.take_update(0);
    let driver = Driver {
        io,
        config: config.clone(),
        shared: shared.clone(),
        observer: config.observer.clone(),
        ids,
        peer,
        local,
        frames: FrameDecoder::new(local.max_frame_size),
        rbuf,
        read_scratch: vec![0u8; 16 * 1024].into_boxed_slice(),
        read_closed: false,
        wbuf: BytesMut::with_capacity(config.write_buffer_limit + 1024),
        hpack_enc: hpack::Encoder::new(peer.header_table_size, config.max_encoder_table_size),
        hpack_dec: hpack::Decoder::new(local.header_table_size),
        head_opts,
        cmd_rx,
        cmd_tx,
        accept_tx: Some(accept_tx),
        state_tx,
        streams: HashMap::new(),
        ready: VecDeque::new(),
        conn_blocked: Vec::new(),
        pending: VecDeque::new(),
        key_to_stream: HashMap::new(),
        local_open: 0,
        peer_open: 0,
        conn_send: SendWindow::new(BASE_WINDOW),
        conn_recv,
        conn_credit: Arc::new(Semaphore::new(config.send_buffer_limit)),
        send_allowance: Arc::new(Semaphore::new(config.stream_send_buffer)),
        budget_reserved: reserved,
        send_compressed: 0,
        recv_compressed: 0,
        control,
        admission,
        placement_tx,
        shutdown_code: ErrorCode::NO_ERROR,
        last_recv: now,
        keepalive_sent: None,
        ping_counter: 0,
        write_stalled_since: None,
        goaway_sent: None,
        goaway_recv: None,
        drain_deadline: None,
        closing: None,
        finished: None,
        unaccepted_resets: SlidingCount::new(Duration::from_secs(10), now.into_std()),
        reset_share: ResetShare::new(1_000),
        junk: JunkBudget::new(
            config.max_junk_frames,
            Duration::from_secs(10),
            now.into_std(),
        ),
        timer: Box::pin(tokio::time::sleep_until(now)),
        timer_at: now,
    };
    let handle = Handle {
        shared: shared.clone(),
    };
    let incoming = Incoming {
        rx: accept_rx,
        shared,
        reported: false,
    };
    (
        handle,
        incoming,
        Connection {
            driver: Box::new(driver),
        },
    )
}

/// The driver future. Nothing happens until it is polled; normally you spawn
/// it. Dropping it closes the transport at once and fails every stream.
pub struct Connection<T> {
    driver: Box<Driver<T>>,
}

impl<T> std::fmt::Debug for Connection<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Connection")
            .field("streams", &self.driver.streams.len())
            .finish_non_exhaustive()
    }
}

impl<T: AsyncRead + AsyncWrite + Unpin> Future for Connection<T> {
    type Output = Result<(), Error>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.driver.poll_drive(cx)
    }
}

impl<T> Drop for Connection<T> {
    fn drop(&mut self) {
        if self.driver.finished.is_none() {
            self.driver
                .fail_everything(|| Error::Closed { retryable: false });
            self.driver
                .publish_end(Some(Error::Closed { retryable: false }));
        }
    }
}

#[derive(Debug, Clone, Copy)]
enum GoawaySent {
    /// Notice sent; waiting for the PING round trip or the notice timeout.
    Notice { deadline: Instant, payload: [u8; 8] },
    /// Final GOAWAY sent with this `last_stream_id`.
    Final { last: StreamId },
}

/// The connection is ending: flush what is buffered, then close.
struct Closing {
    result: Result<(), Error>,
    deadline: Instant,
}

/// One stream.
struct Stream {
    id: StreamId,
    local: bool,
    send_half: Half,
    recv_half: Half,
    // ---- sending
    send_window: SendWindow,
    heads: VecDeque<OutHead>,
    send_buf: VecDeque<Bytes>,
    send_buffered: usize,
    budget_owed: usize,
    allowance_owed: usize,
    stream_credit: Arc<Semaphore>,
    body: Option<(BodyStarter, Option<u64>)>,
    send_end: bool,
    trailers: Option<Vec<Field>>,
    send_ended: bool,
    send_compressed: bool,
    encoder_reserved: usize,
    pump_cancel: Option<oneshot::Sender<()>>,
    done: Option<DoneTx>,
    stalled_since: Option<Instant>,
    queued: bool,
    // ---- receiving
    recv_window: RecvWindow,
    recv_tx: Option<UnboundedSender<RecvEvent>>,
    unread: u32,
    last_read: Instant,
    last_activity: Instant,
    recv_compressed: bool,
    recv_ended: bool,
    discard_recv: bool,
    no_body_response: bool,
    is_head_request: bool,
    // ---- local requests
    response_tx: Option<Waiter>,
    parts: Option<http::request::Parts>,
    key: Option<u64>,
    on_informational: Option<OnInformational>,
    // ---- peer requests
    accepted: Option<Arc<AtomicBool>>,
    /// Sequence number in the reset-share window (W-ABUSE-02).
    share_seq: u64,
    // ---- tunnels
    tunnel: TunnelPhase,
    tunnel_rx: Option<UnboundedReceiver<RecvEvent>>,
    tunnel_reset: Option<Arc<AtomicBool>>,
}

/// Where a stream stands as a tunnel (DESIGN.md section 6).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum TunnelPhase {
    /// An ordinary exchange.
    None,
    /// A tunnel request, not yet accepted or rejected.
    Requested,
    /// Accepted: DATA carries raw bytes both ways.
    Accepted,
}

impl Stream {
    fn new(
        id: StreamId,
        local: bool,
        peer: &Settings,
        local_settings: &Settings,
        now: Instant,
        buffer: usize,
    ) -> Self {
        Self {
            id,
            local,
            send_half: if local {
                Half::initiator()
            } else {
                Half::responder()
            },
            recv_half: if local {
                Half::responder()
            } else {
                Half::initiator()
            },
            send_window: SendWindow::new(peer.initial_stream_window),
            heads: VecDeque::new(),
            send_buf: VecDeque::new(),
            send_buffered: 0,
            budget_owed: 0,
            allowance_owed: 0,
            stream_credit: Arc::new(Semaphore::new(buffer)),
            body: None,
            send_end: false,
            trailers: None,
            send_ended: false,
            send_compressed: false,
            encoder_reserved: 0,
            pump_cancel: None,
            done: None,
            stalled_since: None,
            queued: false,
            recv_window: RecvWindow::new(local_settings.initial_stream_window),
            recv_tx: None,
            unread: 0,
            last_read: now,
            last_activity: now,
            recv_compressed: false,
            recv_ended: false,
            discard_recv: false,
            no_body_response: false,
            is_head_request: false,
            response_tx: None,
            parts: None,
            key: None,
            on_informational: None,
            accepted: None,
            share_seq: 0,
            tunnel: TunnelPhase::None,
            tunnel_rx: None,
            tunnel_reset: None,
        }
    }
}

struct Driver<T> {
    io: T,
    config: Arc<Config>,
    shared: Arc<Shared>,
    observer: Arc<dyn Observer>,
    ids: StreamIds,
    peer: Settings,
    local: Settings,
    frames: FrameDecoder,
    rbuf: BytesMut,
    read_scratch: Box<[u8]>,
    read_closed: bool,
    wbuf: BytesMut,
    hpack_enc: hpack::Encoder,
    hpack_dec: hpack::Decoder,
    head_opts: HeadOptions,
    cmd_rx: UnboundedReceiver<Cmd>,
    cmd_tx: UnboundedSender<Cmd>,
    accept_tx: Option<mpsc::Sender<Inbound>>,
    state_tx: watch::Sender<ConnState>,
    streams: HashMap<StreamId, Stream>,
    ready: VecDeque<StreamId>,
    conn_blocked: Vec<StreamId>,
    pending: VecDeque<(PendingOpen, Instant)>,
    key_to_stream: HashMap<u64, StreamId>,
    local_open: usize,
    peer_open: usize,
    conn_send: SendWindow,
    conn_recv: RecvWindow,
    conn_credit: Arc<Semaphore>,
    send_allowance: Arc<Semaphore>,
    budget_reserved: usize,
    send_compressed: usize,
    recv_compressed: usize,
    control: VecDeque<Frame>,
    admission: AdmissionSide,
    placement_tx: Option<watch::Sender<Option<PlacementUpdate>>>,
    /// The code carried by this side's GOAWAY frames in a graceful shutdown.
    shutdown_code: ErrorCode,
    last_recv: Instant,
    keepalive_sent: Option<Instant>,
    ping_counter: u64,
    write_stalled_since: Option<Instant>,
    goaway_sent: Option<GoawaySent>,
    goaway_recv: Option<StreamId>,
    drain_deadline: Option<Instant>,
    closing: Option<Closing>,
    finished: Option<bool>,
    unaccepted_resets: SlidingCount,
    reset_share: ResetShare,
    junk: JunkBudget,
    timer: Pin<Box<Sleep>>,
    timer_at: Instant,
}

/// Turns a codec error into "reset this stream" or "end the connection".
enum Fault {
    Stream(StreamId, ErrorCode),
    Connection(ErrorCode),
}

fn fault(e: weftmux_proto::Error, id: StreamId) -> Fault {
    match e.scope {
        Scope::Connection => Fault::Connection(e.code),
        Scope::Stream(s) => Fault::Stream(s, e.code),
        Scope::CurrentStream => Fault::Stream(id, e.code),
    }
}

type FrameResult = Result<(), Fault>;

impl<T> Driver<T> {
    // ================================================================ loop

    /// True once the connection should close: an error's GOAWAY has been
    /// flushed (or its time ran out), or a graceful drain has finished.
    fn check_done(&mut self) -> bool {
        let now = Instant::now();
        if let Some(c) = &self.closing {
            return self.wbuf.is_empty() || now >= c.deadline;
        }
        if self.read_closed && self.wbuf.is_empty() {
            self.closing = Some(Closing {
                result: Ok(()),
                deadline: now,
            });
            return true;
        }
        if matches!(self.goaway_sent, Some(GoawaySent::Final { .. }))
            && self.streams.is_empty()
            && self.wbuf.is_empty()
            && self.control.is_empty()
        {
            self.closing = Some(Closing {
                result: Ok(()),
                deadline: now,
            });
            return true;
        }
        false
    }

    /// Starts closing with an error: GOAWAY with `code`, flush for at most
    /// one second, then close (DESIGN.md section 3, "Errors").
    fn connection_error(&mut self, code: ErrorCode, result: Error) {
        if self.closing.is_some() {
            return;
        }
        tracing::debug!(?code, "weft connection error");
        self.control.clear();
        self.control.push_back(Frame::GoAway {
            last_stream_id: self.ids.last_peer(),
            code,
            debug: Bytes::new(),
        });
        self.observer.goaway(code, false);
        self.closing = Some(Closing {
            result: Err(result),
            deadline: Instant::now() + ERROR_FLUSH,
        });
        self.fail_everything(|| Error::Protocol(code));
        self.set_state(ConnState::Closed);
    }

    /// Closes on this side's decision: GOAWAY with `code`, flush for at
    /// most one second, then close. Unlike [`Self::connection_error`], the
    /// connection's result is `Ok`: nothing went wrong on the wire.
    fn close_now(&mut self, code: ErrorCode) {
        if self.closing.is_some() {
            return;
        }
        self.control.clear();
        self.control.push_back(Frame::GoAway {
            last_stream_id: self.ids.last_peer(),
            code,
            debug: Bytes::new(),
        });
        self.observer.goaway(code, false);
        self.closing = Some(Closing {
            result: Ok(()),
            deadline: Instant::now() + ERROR_FLUSH,
        });
        self.fail_everything(|| Error::GoAway {
            last_stream_id: 0,
            code,
        });
        self.set_state(ConnState::Closed);
    }

    fn set_state(&mut self, state: ConnState) {
        self.state_tx.send_if_modified(|s| {
            let advance = matches!(
                (*s, state),
                (ConnState::Running, _) | (ConnState::Draining, ConnState::Closed)
            );
            if advance {
                *s = state;
            }
            advance
        });
    }

    fn publish_end(&mut self, terminal: Option<Error>) {
        if let Ok(mut t) = self.shared.terminal.lock()
            && t.is_none()
        {
            *t = terminal;
        }
        self.accept_tx = None;
        self.set_state(ConnState::Closed);
    }

    // ================================================================ commands

    fn poll_commands(&mut self, cx: &mut Context<'_>) -> bool {
        let mut progress = false;
        for _ in 0..1024 {
            match self.cmd_rx.poll_recv(cx) {
                Poll::Ready(Some(cmd)) => {
                    progress = true;
                    self.on_command(cmd);
                }
                Poll::Ready(None) | Poll::Pending => break,
            }
        }
        progress
    }

    fn on_command(&mut self, cmd: Cmd) {
        let now = Instant::now();
        match cmd {
            Cmd::Open(open) => self.on_open(*open, now),
            Cmd::CancelOpen { key } => {
                if let Some(pos) = self.pending.iter().position(|(p, _)| p.key == key) {
                    self.pending.remove(pos);
                } else if let Some(id) = self.key_to_stream.get(&key).copied()
                    && self
                        .streams
                        .get(&id)
                        .is_some_and(|s| s.response_tx.is_some())
                {
                    self.reset_stream(id, ErrorCode::CANCEL);
                }
            }
            Cmd::Shutdown(code) => self.begin_shutdown(code),
            Cmd::Close(code) => self.close_now(code),
            Cmd::Placement(update) => {
                if self.closing.is_none() {
                    self.control.push_back(Frame::Placement {
                        release: update.release,
                        placement: update.placement,
                    });
                }
            }
            Cmd::Respond {
                id,
                head,
                body,
                done,
            } => {
                let Some(s) = self.streams.get_mut(&id) else {
                    if let Some(done) = done {
                        let _ = done.send(Err(Error::Closed { retryable: false }));
                    }
                    return;
                };
                let content_length = head.content_length;
                if s.tunnel == TunnelPhase::Requested {
                    // An ordinary response rejects the tunnel; the initiator's
                    // half carries nothing and is discarded.
                    s.tunnel = TunnelPhase::None;
                    s.tunnel_rx = None;
                    s.recv_tx = None;
                    s.discard_recv = true;
                }
                s.heads.push_back(head);
                s.body = body.map(|b| (b, content_length));
                s.done = done;
                self.mark_ready(id);
            }
            Cmd::Informational { id, head } => {
                if let Some(s) = self.streams.get_mut(&id) {
                    s.heads.push_back(head);
                    self.mark_ready(id);
                }
            }
            Cmd::Reset { id, code } => self.reset_stream(id, code),
            Cmd::AcceptTunnel { id, head, tx } => {
                let ok = self
                    .streams
                    .get(&id)
                    .is_some_and(|s| s.tunnel == TunnelPhase::Requested && !s.local);
                let rx = self.streams.get_mut(&id).and_then(|s| s.tunnel_rx.take());
                let (true, Some(rx)) = (ok, rx) else {
                    let _ = tx.send(Err(Error::Closed { retryable: false }));
                    return;
                };
                let reset = Arc::new(AtomicBool::new(false));
                let Some(s) = self.streams.get(&id) else {
                    return;
                };
                let tunnel = Tunnel::new(self.tunnel_parts(s, rx, reset.clone()));
                if let Some(s) = self.streams.get_mut(&id) {
                    s.tunnel = TunnelPhase::Accepted;
                    s.recv_half.set_tunnel();
                    s.send_half.set_tunnel();
                    s.tunnel_reset = Some(reset);
                    s.heads.push_back(head);
                }
                self.mark_ready(id);
                let _ = tx.send(Ok(tunnel));
            }
            Cmd::TunnelDropped { id } => {
                if self.streams.contains_key(&id) {
                    self.reset_stream(id, ErrorCode::CANCEL);
                }
            }
            Cmd::Data {
                id,
                bytes,
                budget,
                allowance,
            } => match self.streams.get_mut(&id) {
                Some(s) if !s.send_ended => {
                    s.send_buffered += bytes.len();
                    s.budget_owed += budget;
                    s.allowance_owed += allowance;
                    s.send_buf.push_back(bytes);
                    self.mark_ready(id);
                }
                _ => {
                    self.conn_credit.add_permits(bytes.len());
                    self.release_budget(budget);
                    self.send_allowance.add_permits(allowance);
                }
            },
            Cmd::Trailers { id, fields } => {
                if let Some(s) = self.streams.get_mut(&id) {
                    s.trailers = Some(fields);
                    s.send_end = true;
                    self.release_encoder(id);
                    self.mark_ready(id);
                }
            }
            Cmd::End { id } => {
                if let Some(s) = self.streams.get_mut(&id) {
                    s.send_end = true;
                    self.release_encoder(id);
                    self.mark_ready(id);
                }
            }
            Cmd::BodyFailed { id, error } => {
                if let Some(s) = self.streams.get_mut(&id) {
                    if let Some(tx) = s.response_tx.take() {
                        let _ = tx.send(Err(SendError::new(error, None)));
                    } else if let Some(done) = s.done.take() {
                        let _ = done.send(Err(error));
                    }
                }
                self.reset_stream(id, ErrorCode::INTERNAL_ERROR);
            }
            Cmd::Consumed { id, n } => {
                let Some(s) = self.streams.get_mut(&id) else {
                    return;
                };
                let n = n.min(s.unread);
                s.unread -= n;
                s.last_read = now;
                self.conn_recv.release(n);
                if !s.discard_recv && !s.recv_ended {
                    s.recv_window.release(n);
                }
            }
            Cmd::RecvDropped { id } => self.on_recv_dropped(id),
            Cmd::RecvFailed { id, code } => self.reset_stream(id, code),
        }
    }

    fn on_open(&mut self, open: PendingOpen, now: Instant) {
        if self.closing.is_some() || self.goaway_sent.is_some() || self.goaway_recv.is_some() {
            let err = match self.goaway_recv {
                Some(last) => Error::GoAway {
                    last_stream_id: last.get(),
                    code: ErrorCode::NO_ERROR,
                },
                None => Error::Closed { retryable: true },
            };
            let _ = open
                .response
                .send(Err(SendError::new(err, Some(open.parts))));
            return;
        }
        if self.pending.len() >= self.config.max_pending_opens {
            self.observer.overloaded();
            let _ = open
                .response
                .send(Err(SendError::new(Error::Overloaded, Some(open.parts))));
            return;
        }
        self.pending.push_back((open, now));
    }

    fn on_recv_dropped(&mut self, id: StreamId) {
        let Some(s) = self.streams.get_mut(&id) else {
            return;
        };
        s.recv_tx = None;
        let unread = std::mem::take(&mut s.unread);
        self.conn_recv.release(unread);
        if s.recv_ended {
            return;
        }
        if s.local {
            // A dropped response body: tell the peer to stop.
            self.reset_stream(id, ErrorCode::CANCEL);
        } else {
            // A dropped request body: early-response rules (section 5).
            s.discard_recv = true;
            if s.send_ended {
                self.reset_stream(id, ErrorCode::NO_ERROR);
            }
        }
    }

    fn release_budget(&self, n: usize) {
        if let Some(b) = &self.config.memory_budget {
            b.release(n);
        }
    }

    fn release_encoder(&mut self, id: StreamId) {
        if let Some(s) = self.streams.get_mut(&id) {
            let n = std::mem::take(&mut s.encoder_reserved);
            if let Some(b) = &self.config.memory_budget {
                b.release(n);
            }
        }
    }

    fn mark_ready(&mut self, id: StreamId) {
        if let Some(s) = self.streams.get_mut(&id)
            && !s.queued
        {
            s.queued = true;
            self.ready.push_back(id);
        }
    }

    // ================================================================ reading

    fn on_frame(&mut self, frame: Frame) {
        let now = Instant::now();
        self.last_recv = now;
        let (ty, len) = frame_meta(&frame);
        self.observer.frame_received(ty, len);
        let id = frame.stream();
        let result = match frame {
            Frame::Data {
                stream,
                end_stream,
                payload,
            } => self.on_data(stream, end_stream, payload, now),
            Frame::Headers {
                stream,
                end_stream,
                tunnel,
                prefix,
                block,
            } => self.on_headers(stream, end_stream, tunnel, prefix, &block, now),
            Frame::Trailers {
                stream,
                end_stream,
                block,
            } => self.on_trailers(stream, end_stream, &block, now),
            Frame::RstStream { stream, code } => self.on_rst(stream, code, now),
            Frame::Settings(_) => Err(Fault::Connection(ErrorCode::PROTOCOL_ERROR)),
            Frame::Ping { ack, payload } => self.on_ping(ack, payload, now),
            Frame::GoAway {
                last_stream_id,
                code,
                ..
            } => self.on_goaway(last_stream_id, code),
            Frame::WindowUpdate { stream, increment } => {
                self.on_window_update(stream, increment, now)
            }
            Frame::Hello(_) => match self.admission {
                // A side that did not negotiate admission ignores HELLO;
                // after admission, a second HELLO, or one from the node,
                // is a violation (W-ADM-05).
                AdmissionSide::None => self.count_junk(now),
                _ => Err(Fault::Connection(ErrorCode::PROTOCOL_ERROR)),
            },
            Frame::Placement { release, placement } => match self.admission {
                AdmissionSide::None => self.count_junk(now),
                AdmissionSide::Node => Err(Fault::Connection(ErrorCode::PROTOCOL_ERROR)),
                AdmissionSide::Client => {
                    if let Some(tx) = &self.placement_tx {
                        tx.send_replace(Some(PlacementUpdate { placement, release }));
                    }
                    self.useful(now);
                    Ok(())
                }
            },
            Frame::Unknown { .. } => self.count_junk(now),
        };
        match result {
            Ok(()) => {}
            Err(Fault::Stream(_, _)) if self.control.len() >= self.config.max_control_queue => {
                // A RST_STREAM reply is a control reply like a PING
                // acknowledgement: a peer that provokes them faster than it
                // reads them is cut off (W-ABUSE-04).
                let code = ErrorCode::ENHANCE_YOUR_CALM;
                self.connection_error(code, Error::Protocol(code));
            }
            Err(Fault::Stream(sid, code)) => {
                self.reset_stream(if sid.is_zero() { id } else { sid }, code)
            }
            Err(Fault::Connection(code)) => self.connection_error(code, Error::Protocol(code)),
        }
    }

    fn count_junk(&mut self, now: Instant) -> FrameResult {
        if self.junk.junk(now.into_std()) {
            return Err(Fault::Connection(ErrorCode::ENHANCE_YOUR_CALM));
        }
        Ok(())
    }

    fn useful(&mut self, now: Instant) {
        self.junk.useful(now.into_std());
    }

    fn unknown_stream(&mut self, id: StreamId, now: Instant) -> FrameResult {
        match self.ids.classify(id) {
            Unknown::Closed => self.count_junk(now),
            Unknown::PeerIdle | Unknown::LocalIdle => {
                Err(Fault::Connection(ErrorCode::PROTOCOL_ERROR))
            }
        }
    }

    fn on_data(&mut self, id: StreamId, end: bool, payload: Bytes, now: Instant) -> FrameResult {
        let len = payload.len() as u32;
        flow::checked(StreamId::ZERO, self.conn_recv.receive(len)).map_err(|e| fault(e, id))?;
        let Some(s) = self.streams.get_mut(&id) else {
            self.conn_recv.release(len);
            self.observer.data_discarded(len);
            return self.unknown_stream(id, now);
        };
        s.last_activity = now;
        if s.recv_ended {
            self.conn_recv.release(len);
            return Err(Fault::Stream(id, ErrorCode::STREAM_CLOSED));
        }
        if s.tunnel == TunnelPhase::Requested && !s.local {
            // The initiator sent bytes before seeing the accepting response.
            self.conn_recv.release(len);
            return Err(Fault::Stream(id, ErrorCode::PROTOCOL_ERROR));
        }
        if s.discard_recv {
            self.conn_recv.release(len);
            self.observer.data_discarded(len);
            if end {
                s.recv_ended = true;
                self.maybe_close(id);
            }
            return Ok(());
        }
        if let Err(e) = flow::checked(id, s.recv_window.receive(len)) {
            self.conn_recv.release(len);
            return Err(fault(e, id));
        }
        if let Err(e) = s.recv_half.on_frame(HalfFrame::Data { end_stream: end }) {
            self.conn_recv.release(len);
            return Err(fault(e, id));
        }
        if s.no_body_response && len > 0 {
            self.conn_recv.release(len);
            return Err(Fault::Stream(id, ErrorCode::PROTOCOL_ERROR));
        }
        if len == 0 && !end {
            self.count_junk(now)?;
        } else {
            self.useful(now);
        }
        let s = self
            .streams
            .get_mut(&id)
            .ok_or(Fault::Connection(ErrorCode::INTERNAL_ERROR))?;
        if len > 0 {
            // The payload shares its allocation with the read buffer, so an
            // unread payload would pin a whole buffer block. Copy it out so
            // the heap held by unread bodies matches the bytes counted
            // against the window (DESIGN.md section 10).
            let payload = Bytes::copy_from_slice(&payload);
            match &s.recv_tx {
                Some(tx) if tx.send(RecvEvent::Data(payload)).is_ok() => s.unread += len,
                _ => {
                    self.conn_recv.release(len);
                    s.recv_window.release(len);
                }
            }
        }
        if end {
            self.end_recv(id);
        }
        Ok(())
    }

    /// The peer's half has ended normally.
    fn end_recv(&mut self, id: StreamId) {
        if let Some(s) = self.streams.get_mut(&id) {
            s.recv_ended = true;
            if let Some(tx) = s.recv_tx.take() {
                let _ = tx.send(RecvEvent::End);
            }
            if std::mem::take(&mut s.recv_compressed) {
                self.recv_compressed -= 1;
            }
        }
        self.maybe_close(id);
    }

    fn decode_block(&mut self, block: &[u8]) -> Result<hpack::Decoded, Fault> {
        self.hpack_dec
            .decode(block, self.local.max_head_size as usize)
            .map_err(|e| Fault::Connection(e.code))
    }

    fn on_headers(
        &mut self,
        id: StreamId,
        end: bool,
        tunnel: bool,
        raw: HeadersPrefix,
        block: &[u8],
        now: Instant,
    ) -> FrameResult {
        // Decode first, always: the HPACK table depends on every block.
        let decoded = self.decode_block(block)?;
        if self.streams.contains_key(&id) {
            return self.on_response_headers(id, end, tunnel, raw, decoded, now);
        }
        match self.ids.classify(id) {
            Unknown::PeerIdle => {}
            Unknown::Closed => return self.count_junk(now),
            Unknown::LocalIdle => return Err(Fault::Connection(ErrorCode::PROTOCOL_ERROR)),
        }
        self.ids.open_peer(id).map_err(|e| fault(e, id))?;
        self.useful(now);
        if let Some(GoawaySent::Final { last }) = self.goaway_sent
            && id > last
        {
            return Ok(());
        }
        let prefix = HeadPrefix::parse(raw).map_err(|e| fault(e, id))?;
        if prefix.kind != HeadKind::Request {
            return Err(Fault::Stream(id, ErrorCode::PROTOCOL_ERROR));
        }
        prefix
            .check_body_codec(end, tunnel)
            .map_err(|e| fault(e, id))?;
        if tunnel && !self.local.features.contains(Features::TUNNEL) {
            return Err(Fault::Stream(id, ErrorCode::UNSUPPORTED));
        }
        if tunnel && end {
            // A tunnel request never ends its half with the head.
            return Err(Fault::Stream(id, ErrorCode::PROTOCOL_ERROR));
        }
        if decoded.too_large {
            return Err(Fault::Stream(id, ErrorCode::HEAD_TOO_LARGE));
        }
        let compressed = prefix.body_codec == BodyCodec::Zstd;
        if self.peer_open >= self.local.max_concurrent_streams as usize
            || self.accept_tx.as_ref().is_none_or(|tx| tx.capacity() == 0)
        {
            self.observer.stream_closed(StreamOutcome::Refused);
            return Err(Fault::Stream(id, ErrorCode::REFUSED_STREAM));
        }
        if compressed && self.recv_compressed >= self.local.max_compressed_streams as usize {
            return Err(Fault::Stream(id, ErrorCode::PROTOCOL_ERROR));
        }
        let request = head::decode_request(decoded.fields, prefix.version, tunnel)
            .map_err(|e| fault(e, id))?;
        let mut s = Stream::new(
            id,
            false,
            &self.peer,
            &self.local,
            now,
            self.config.stream_send_buffer,
        );
        s.recv_half
            .on_frame(HalfFrame::Headers {
                kind: HeadKind::Request,
                end_stream: end,
            })
            .map_err(|e| fault(e, id))?;
        s.is_head_request = request.method() == http::Method::HEAD;
        let accepted = Arc::new(AtomicBool::new(false));
        s.accepted = Some(accepted.clone());
        let body = if end {
            s.recv_ended = true;
            RecvBody::empty()
        } else if tunnel {
            // The bytes go to the Tunnel once the application accepts.
            let (tx, rx) = mpsc::unbounded_channel();
            s.recv_tx = Some(tx);
            s.tunnel_rx = Some(rx);
            s.tunnel = TunnelPhase::Requested;
            RecvBody::empty()
        } else {
            let (tx, rx) = mpsc::unbounded_channel();
            s.recv_tx = Some(tx);
            if compressed {
                s.recv_compressed = true;
                self.recv_compressed += 1;
            }
            RecvBody::new(
                id,
                rx,
                self.cmd_tx.clone(),
                self.body_params(compressed, &request.headers().clone()),
            )
        };
        let responder = Responder {
            id,
            shared: self.shared.clone(),
            is_head_request: s.is_head_request,
            tunnel,
            answered: false,
            accepted,
        };
        let (parts, ()) = request.into_parts();
        let inbound = Inbound {
            request: http::Request::from_parts(parts, body),
            responder,
        };
        s.share_seq = self.reset_share.open();
        self.streams.insert(id, s);
        self.peer_open += 1;
        self.observer.stream_opened(false);
        #[allow(clippy::result_large_err)] // the error hands the Inbound back
        let sent = self.accept_tx.as_ref().map(|tx| tx.try_send(inbound));
        if !matches!(sent, Some(Ok(()))) {
            // Raced with the queue filling or Incoming being dropped. Disarm
            // the responder (it would reset with CANCEL) and refuse instead.
            if let Some(Err(e)) = sent {
                let mut inbound = e.into_inner();
                inbound.responder.answered = true;
            }
            return Err(Fault::Stream(id, ErrorCode::REFUSED_STREAM));
        }
        Ok(())
    }

    fn body_params(&self, compressed: bool, headers: &http::HeaderMap) -> BodyParams {
        BodyParams {
            compressed,
            content_length: headers
                .get(http::header::CONTENT_LENGTH)
                .and_then(|v| v.to_str().ok()?.parse().ok()),
            #[cfg(feature = "zstd")]
            limits: weftmux_proto::body::DecodeLimits {
                max_window_log: self.local.max_body_window_log,
                chunk: self.config.decode_chunk,
                max_ratio: self.config.max_decompression_ratio,
                grace: self.config.decompression_grace,
            },
        }
    }

    fn on_response_headers(
        &mut self,
        id: StreamId,
        end: bool,
        tunnel: bool,
        raw: HeadersPrefix,
        decoded: hpack::Decoded,
        now: Instant,
    ) -> FrameResult {
        self.useful(now);
        let prefix = HeadPrefix::parse(raw).map_err(|e| fault(e, id))?;
        let s = self
            .streams
            .get_mut(&id)
            .ok_or(Fault::Connection(ErrorCode::INTERNAL_ERROR))?;
        s.last_activity = now;
        if s.recv_ended {
            return Err(Fault::Stream(id, ErrorCode::STREAM_CLOSED));
        }
        s.recv_half
            .on_frame(HalfFrame::Headers {
                kind: prefix.kind,
                end_stream: end,
            })
            .map_err(|e| fault(e, id))?;
        prefix
            .check_body_codec(end, tunnel)
            .map_err(|e| fault(e, id))?;
        if tunnel && s.tunnel != TunnelPhase::Requested {
            return Err(Fault::Stream(id, ErrorCode::PROTOCOL_ERROR));
        }
        if decoded.too_large {
            return Err(Fault::Stream(id, ErrorCode::HEAD_TOO_LARGE));
        }
        if prefix.kind == HeadKind::Informational {
            let res = head::decode_response(decoded.fields, prefix.kind, prefix.version, false)
                .map_err(|e| fault(e, id))?;
            if let Some(hook) = &s.on_informational {
                hook.call(res);
            }
            return Ok(());
        }
        let response = head::decode_response(decoded.fields, prefix.kind, prefix.version, tunnel)
            .map_err(|e| fault(e, id))?;
        if tunnel {
            return self.on_tunnel_accepted(id, end, response);
        }
        let no_body = s.is_head_request
            || response.status() == StatusCode::NO_CONTENT
            || response.status() == StatusCode::NOT_MODIFIED;
        let compressed = prefix.body_codec == BodyCodec::Zstd;
        if no_body && compressed {
            return Err(Fault::Stream(id, ErrorCode::PROTOCOL_ERROR));
        }
        if compressed && self.recv_compressed >= self.local.max_compressed_streams as usize {
            return Err(Fault::Stream(id, ErrorCode::PROTOCOL_ERROR));
        }
        let params = self.body_params(compressed, response.headers());
        let s = self
            .streams
            .get_mut(&id)
            .ok_or(Fault::Connection(ErrorCode::INTERNAL_ERROR))?;
        s.no_body_response = no_body;
        s.parts = None;
        let body = if end {
            RecvBody::empty()
        } else {
            let (tx, rx) = mpsc::unbounded_channel();
            s.recv_tx = Some(tx);
            if compressed {
                s.recv_compressed = true;
                self.recv_compressed += 1;
            }
            // Without zstd, BodyParams has no other fields to carry over.
            #[cfg_attr(not(feature = "zstd"), allow(clippy::needless_update))]
            let params = if no_body {
                BodyParams {
                    content_length: None,
                    compressed: false,
                    ..params
                }
            } else {
                params
            };
            RecvBody::new(id, rx, self.cmd_tx.clone(), params)
        };
        let rejected_tunnel = s.tunnel == TunnelPhase::Requested;
        let (parts, ()) = response.into_parts();
        let res = http::Response::from_parts(parts, body);
        let delivered = match s.response_tx.take() {
            Some(Waiter::Request(tx)) => tx.send(Ok(res)).is_ok(),
            Some(Waiter::Tunnel(tx)) => tx.send(Ok(TunnelOutcome::Rejected(res))).is_ok(),
            None => false,
        };
        if rejected_tunnel {
            // An ordinary answer to a tunnel request: close our half, which
            // never carried a body.
            s.tunnel = TunnelPhase::None;
            s.send_end = true;
        }
        if let Some(key) = s.key.take() {
            self.key_to_stream.remove(&key);
        }
        if rejected_tunnel {
            self.mark_ready(id);
        }
        if !delivered {
            return Err(Fault::Stream(id, ErrorCode::CANCEL));
        }
        if end {
            self.end_recv(id);
        }
        Ok(())
    }

    fn tunnel_parts(
        &self,
        s: &Stream,
        rx: UnboundedReceiver<RecvEvent>,
        reset: Arc<AtomicBool>,
    ) -> TunnelParts {
        TunnelParts {
            id: s.id,
            cmd: self.cmd_tx.clone(),
            rx,
            stream_credit: s.stream_credit.clone(),
            conn_credit: self.conn_credit.clone(),
            allowance: self.send_allowance.clone(),
            budget: self.config.memory_budget.clone(),
            reset,
            chunk: self.config.stream_send_buffer,
        }
    }

    /// The peer accepted our tunnel request.
    fn on_tunnel_accepted(
        &mut self,
        id: StreamId,
        end: bool,
        response: http::Response<()>,
    ) -> FrameResult {
        let (tx, rx) = mpsc::unbounded_channel();
        let reset = Arc::new(AtomicBool::new(false));
        let s = self
            .streams
            .get(&id)
            .ok_or(Fault::Connection(ErrorCode::INTERNAL_ERROR))?;
        let tunnel = Tunnel::new(self.tunnel_parts(s, rx, reset.clone()));
        let s = self
            .streams
            .get_mut(&id)
            .ok_or(Fault::Connection(ErrorCode::INTERNAL_ERROR))?;
        s.tunnel = TunnelPhase::Accepted;
        s.recv_half.set_tunnel();
        s.send_half.set_tunnel();
        s.recv_tx = Some(tx);
        s.tunnel_reset = Some(reset);
        s.parts = None;
        let delivered = match s.response_tx.take() {
            Some(Waiter::Tunnel(w)) => w
                .send(Ok(TunnelOutcome::Accepted { response, tunnel }))
                .is_ok(),
            _ => false,
        };
        if let Some(key) = s.key.take() {
            self.key_to_stream.remove(&key);
        }
        if !delivered {
            return Err(Fault::Stream(id, ErrorCode::CANCEL));
        }
        if end {
            self.end_recv(id);
        }
        Ok(())
    }

    fn on_trailers(&mut self, id: StreamId, end: bool, block: &[u8], now: Instant) -> FrameResult {
        let decoded = self.decode_block(block)?;
        let Some(s) = self.streams.get_mut(&id) else {
            return self.unknown_stream(id, now);
        };
        self.junk.useful(now.into_std());
        s.last_activity = now;
        if s.recv_ended {
            return Err(Fault::Stream(id, ErrorCode::STREAM_CLOSED));
        }
        s.recv_half
            .on_frame(HalfFrame::Trailers { end_stream: end })
            .map_err(|e| fault(e, id))?;
        if decoded.too_large {
            return Err(Fault::Stream(id, ErrorCode::HEAD_TOO_LARGE));
        }
        let trailers = head::decode_trailers(decoded.fields).map_err(|e| fault(e, id))?;
        if !s.discard_recv
            && let Some(tx) = s.recv_tx.take()
        {
            let _ = tx.send(RecvEvent::Trailers(trailers));
        }
        self.end_recv(id);
        Ok(())
    }

    fn on_rst(&mut self, id: StreamId, code: ErrorCode, now: Instant) -> FrameResult {
        if !self.streams.contains_key(&id) {
            // Absorbed on a closed stream, so it counts as junk (W-ABUSE-03).
            return self.unknown_stream(id, now);
        }
        self.useful(now);
        let s = self
            .streams
            .get_mut(&id)
            .ok_or(Fault::Connection(ErrorCode::INTERNAL_ERROR))?;
        if !s.local {
            let accepted = s
                .accepted
                .as_ref()
                .is_some_and(|a| a.load(Ordering::Relaxed));
            if !accepted
                && self.unaccepted_resets.add(now.into_std(), 1)
                    > u64::from(self.config.max_unaccepted_resets)
            {
                return Err(Fault::Connection(ErrorCode::ENHANCE_YOUR_CALM));
            }
            if accepted {
                self.reset_share.reset(s.share_seq);
                if self
                    .reset_share
                    .exceeds(self.config.max_accepted_reset_percent, 100)
                {
                    return Err(Fault::Connection(ErrorCode::ENHANCE_YOUR_CALM));
                }
            }
        }
        // "Stop sending, the response is done" (section 5, early responses).
        if code == ErrorCode::NO_ERROR && s.local && s.recv_ended {
            s.send_ended = true;
            self.close_stream(id, None);
            return Ok(());
        }
        let parts = s.parts.take();
        if let Some(tx) = s.response_tx.take() {
            let _ = tx.send(Err(SendError::new(
                Error::Reset {
                    code,
                    by_peer: true,
                },
                parts,
            )));
        }
        self.observer
            .stream_closed(StreamOutcome::ResetByPeer(code));
        self.close_stream(
            id,
            Some(Error::Reset {
                code,
                by_peer: true,
            }),
        );
        Ok(())
    }

    fn on_ping(&mut self, ack: bool, payload: [u8; 8], now: Instant) -> FrameResult {
        if !ack {
            self.useful(now);
            if self.control.len() >= self.config.max_control_queue {
                return Err(Fault::Connection(ErrorCode::ENHANCE_YOUR_CALM));
            }
            self.control.push_back(Frame::Ping { ack: true, payload });
            return Ok(());
        }
        let notice_ack = matches!(
            self.goaway_sent,
            Some(GoawaySent::Notice { payload: p, .. }) if p == payload
        );
        match payload[0] {
            PING_KEEPALIVE if self.keepalive_sent.is_some() => {
                if let Some(sent) = self.keepalive_sent.take() {
                    self.observer.ping_rtt(now - sent);
                }
            }
            PING_SHUTDOWN if notice_ack => self.send_final_goaway(now),
            // An acknowledgement of nothing we sent (W-ABUSE-03).
            _ => return self.count_junk(now),
        }
        self.useful(now);
        Ok(())
    }

    fn on_goaway(&mut self, last: StreamId, code: ErrorCode) -> FrameResult {
        if let Some(prev) = self.goaway_recv
            && last > prev
        {
            return Err(Fault::Connection(ErrorCode::PROTOCOL_ERROR));
        }
        if !(last.is_zero() || last == StreamId::MAX || self.ids.is_local(last)) {
            return Err(Fault::Connection(ErrorCode::PROTOCOL_ERROR));
        }
        self.observer.goaway(code, true);
        self.shared.peer_goaway.store(code.0, Ordering::Relaxed);
        self.goaway_recv = Some(last);
        self.set_state(ConnState::Draining);
        self.observer.draining();
        let err = || Error::GoAway {
            last_stream_id: last.get(),
            code,
        };
        for (open, _) in std::mem::take(&mut self.pending) {
            let _ = open
                .response
                .send(Err(SendError::new(err(), Some(open.parts))));
        }
        let unprocessed: Vec<StreamId> = self
            .streams
            .values()
            .filter(|s| s.local && s.id > last)
            .map(|s| s.id)
            .collect();
        for id in unprocessed {
            if let Some(s) = self.streams.get_mut(&id) {
                let parts = s.parts.take();
                if let Some(tx) = s.response_tx.take() {
                    let _ = tx.send(Err(SendError::new(err(), parts)));
                }
            }
            self.close_stream(id, Some(err()));
        }
        Ok(())
    }

    fn on_window_update(&mut self, id: StreamId, increment: u32, now: Instant) -> FrameResult {
        if id.is_zero() {
            flow::checked(id, self.conn_send.grant(increment)).map_err(|e| fault(e, id))?;
            for sid in std::mem::take(&mut self.conn_blocked) {
                self.mark_ready(sid);
            }
            return Ok(());
        }
        let Some(s) = self.streams.get_mut(&id) else {
            return self.unknown_stream(id, now);
        };
        flow::checked(id, s.send_window.grant(increment)).map_err(|e| fault(e, id))?;
        if self.conn_send.available() > 0 {
            s.stalled_since = None;
        }
        self.mark_ready(id);
        Ok(())
    }

    // ================================================================ streams

    /// Resets a stream from this side: RST_STREAM, then clean up.
    fn reset_stream(&mut self, id: StreamId, code: ErrorCode) {
        if !self.streams.contains_key(&id) {
            // A stream refused or rejected before it was created.
            if !id.is_zero() {
                self.control
                    .push_back(Frame::RstStream { stream: id, code });
            }
            return;
        }
        self.control
            .push_back(Frame::RstStream { stream: id, code });
        if let Some(s) = self.streams.get_mut(&id) {
            if !s.local && code == ErrorCode::NO_ERROR {
                // Early response complete: not a failure.
                self.close_stream(id, None);
                return;
            }
            let parts = s.parts.take();
            if let Some(tx) = s.response_tx.take() {
                let err = if code == ErrorCode::HEAD_TOO_LARGE {
                    Error::HeadTooLarge
                } else {
                    Error::Reset {
                        code,
                        by_peer: false,
                    }
                };
                let _ = tx.send(Err(SendError::new(err, parts)));
            }
        }
        self.observer
            .stream_closed(StreamOutcome::ResetLocally(code));
        self.close_stream(
            id,
            Some(Error::Reset {
                code,
                by_peer: false,
            }),
        );
    }

    /// Closes a stream once both halves have ended.
    fn maybe_close(&mut self, id: StreamId) {
        let Some(s) = self.streams.get(&id) else {
            return;
        };
        if s.send_ended && s.recv_ended {
            self.observer.stream_closed(StreamOutcome::Complete);
            self.close_stream(id, None);
        } else if s.send_ended && s.discard_recv && !s.local {
            // Early response finished while the request body is discarded.
            self.reset_stream(id, ErrorCode::NO_ERROR);
        }
    }

    /// Removes a stream and releases everything it held. `error` goes to
    /// anyone still waiting on it.
    fn close_stream(&mut self, id: StreamId, error: Option<Error>) {
        let Some(mut s) = self.streams.remove(&id) else {
            return;
        };
        if let Some(reset) = &s.tunnel_reset
            && error.is_some()
        {
            reset.store(true, Ordering::Relaxed);
        }
        if s.send_buffered > 0 {
            self.conn_credit.add_permits(s.send_buffered);
        }
        self.release_budget(s.budget_owed + s.encoder_reserved);
        self.send_allowance.add_permits(s.allowance_owed);
        s.pump_cancel = None;
        if s.unread > 0 {
            self.conn_recv.release(s.unread);
        }
        if s.local {
            self.local_open -= 1;
        } else {
            self.peer_open -= 1;
        }
        if s.send_compressed {
            self.send_compressed -= 1;
        }
        if s.recv_compressed {
            self.recv_compressed -= 1;
        }
        if let Some(key) = s.key.take() {
            self.key_to_stream.remove(&key);
        }
        let err = || {
            error
                .as_ref()
                .map_or(Error::Closed { retryable: false }, Error::duplicate)
        };
        if let Some(tx) = s.recv_tx.take()
            && !s.recv_ended
        {
            let _ = tx.send(RecvEvent::Error(err()));
        }
        if let Some(tx) = s.response_tx.take() {
            let _ = tx.send(Err(SendError::new(err(), s.parts.take())));
        }
        if let Some(done) = s.done.take() {
            let _ = done.send(match &error {
                None if s.send_ended => Ok(()),
                _ => Err(err()),
            });
        }
    }

    /// Fails every stream and every pending request.
    fn fail_everything(&mut self, error: impl Fn() -> Error) {
        for (open, _) in std::mem::take(&mut self.pending) {
            let _ = open.response.send(Err(SendError::new(
                Error::Closed { retryable: true },
                Some(open.parts),
            )));
        }
        let ids: Vec<StreamId> = self.streams.keys().copied().collect();
        for id in ids {
            self.observer.stream_closed(StreamOutcome::ConnectionClosed);
            self.close_stream(id, Some(error()));
        }
        self.ready.clear();
        self.conn_blocked.clear();
        if let Some(b) = &self.config.memory_budget {
            b.release(std::mem::take(&mut self.budget_reserved));
        }
    }

    // ================================================================ shutdown

    fn begin_shutdown(&mut self, code: ErrorCode) {
        if self.goaway_sent.is_some() || self.closing.is_some() {
            return;
        }
        let now = Instant::now();
        self.shutdown_code = code;
        self.ping_counter += 1;
        let mut payload = self.ping_counter.to_be_bytes();
        payload[0] = PING_SHUTDOWN;
        self.control.push_back(Frame::GoAway {
            last_stream_id: StreamId::MAX,
            code,
            debug: Bytes::new(),
        });
        self.control.push_back(Frame::Ping {
            ack: false,
            payload,
        });
        self.goaway_sent = Some(GoawaySent::Notice {
            deadline: now + self.config.goaway_notice_timeout,
            payload,
        });
        self.observer.goaway(code, false);
        self.observer.draining();
        self.set_state(ConnState::Draining);
        for (open, _) in std::mem::take(&mut self.pending) {
            let _ = open.response.send(Err(SendError::new(
                Error::Closed { retryable: true },
                Some(open.parts),
            )));
        }
    }

    fn send_final_goaway(&mut self, now: Instant) {
        let last = self.ids.last_peer();
        self.control.push_back(Frame::GoAway {
            last_stream_id: last,
            code: self.shutdown_code,
            debug: Bytes::new(),
        });
        self.goaway_sent = Some(GoawaySent::Final { last });
        self.drain_deadline = Some(now + self.config.drain_timeout);
    }

    // ================================================================ timers

    fn poll_timers(&mut self, cx: &mut Context<'_>) {
        let now = Instant::now();
        if now >= self.timer_at {
            self.on_timer(now);
        }
        let next = self.next_deadline(now);
        if next != self.timer_at {
            self.timer_at = next;
            self.timer.as_mut().reset(next);
        }
        if self.timer.as_mut().poll(cx).is_ready() {
            self.on_timer(Instant::now());
            let next = self.next_deadline(Instant::now());
            self.timer_at = next;
            self.timer.as_mut().reset(next);
            let _ = self.timer.as_mut().poll(cx);
        }
    }

    fn next_deadline(&self, now: Instant) -> Instant {
        let cfg = &self.config;
        let mut next = match self.keepalive_sent {
            Some(sent) => sent + cfg.ping_timeout,
            None => self.last_recv + cfg.ping_interval,
        };
        let mut consider = |t: Option<Instant>| {
            if let Some(t) = t {
                next = next.min(t);
            }
        };
        consider(self.write_stalled_since.map(|t| t + cfg.write_timeout));
        consider(match self.goaway_sent {
            Some(GoawaySent::Notice { deadline, .. }) => Some(deadline),
            _ => None,
        });
        consider(self.drain_deadline);
        consider(self.closing.as_ref().map(|c| c.deadline));
        consider(self.pending.front().map(|(_, t)| *t + cfg.open_timeout));
        if !self.streams.is_empty() {
            consider(Some(now + TICK));
        }
        next.max(now)
    }

    fn on_timer(&mut self, now: Instant) {
        let cfg = self.config.clone();
        // Keepalive.
        match self.keepalive_sent {
            Some(sent) if self.last_recv < sent && now >= sent + cfg.ping_timeout => {
                self.closing = Some(Closing {
                    result: Err(Error::Timeout(TimeoutKind::Ping)),
                    deadline: now,
                });
                return;
            }
            Some(sent) if self.last_recv >= sent => self.keepalive_sent = None,
            None if now >= self.last_recv + cfg.ping_interval && self.closing.is_none() => {
                self.ping_counter += 1;
                let mut payload = self.ping_counter.to_be_bytes();
                payload[0] = PING_KEEPALIVE;
                self.control.push_back(Frame::Ping {
                    ack: false,
                    payload,
                });
                self.keepalive_sent = Some(now);
            }
            _ => {}
        }
        if let Some(since) = self.write_stalled_since
            && now >= since + cfg.write_timeout
        {
            self.closing = Some(Closing {
                result: Err(Error::Timeout(TimeoutKind::Write)),
                deadline: now,
            });
            return;
        }
        if let Some(GoawaySent::Notice { deadline, .. }) = self.goaway_sent
            && now >= deadline
        {
            self.send_final_goaway(now);
        }
        if let Some(deadline) = self.drain_deadline
            && now >= deadline
            && !self.streams.is_empty()
        {
            let ids: Vec<StreamId> = self.streams.keys().copied().collect();
            for id in ids {
                self.reset_stream(id, ErrorCode::CANCEL);
            }
        }
        while let Some((_, at)) = self.pending.front() {
            if now < *at + cfg.open_timeout {
                break;
            }
            if let Some((open, _)) = self.pending.pop_front() {
                self.observer.overloaded();
                let _ = open
                    .response
                    .send(Err(SendError::new(Error::Overloaded, Some(open.parts))));
            }
        }
        // Credit stall, idle streams, credit reclaim.
        let mut to_reset = Vec::new();
        for s in self.streams.values() {
            let stalled = s
                .stalled_since
                .is_some_and(|t| now >= t + cfg.credit_stall_timeout);
            let idle = cfg
                .stream_idle_timeout
                .is_some_and(|idle| now >= s.last_activity + idle);
            if stalled || idle {
                to_reset.push(s.id);
            }
        }
        for id in to_reset {
            self.reset_stream(id, ErrorCode::CANCEL);
        }
        loop {
            let candidates = self.streams.values().map(|s| ReclaimCandidate {
                id: s.id,
                unread: s.unread,
                idle_for: now.saturating_duration_since(s.last_read),
            });
            let Some(id) = flow::pick_reclaim(&self.conn_recv, cfg.reclaim_after, candidates)
            else {
                break;
            };
            let unread = self.streams.get(&id).map_or(0, |s| s.unread);
            self.observer.credit_reclaimed(unread);
            self.reset_stream(id, ErrorCode::CANCEL);
        }
    }

    // ================================================================ writing

    fn queue_window_updates(&mut self) {
        if self.closing.is_some() {
            return;
        }
        // Grow the connection window toward its target as the budget allows.
        if let Some(budget) = &self.config.memory_budget {
            let target = recv_reservation_target(&self.config, budget);
            if self.budget_reserved < target {
                let got = budget.reserve_up_to(target - self.budget_reserved);
                self.budget_reserved += got;
                self.conn_recv.grow(got as u32);
            }
        }
        if let Some(n) = self
            .conn_recv
            .take_update(update_threshold(&self.conn_recv))
        {
            self.control.push_back(Frame::WindowUpdate {
                stream: StreamId::ZERO,
                increment: n,
            });
        }
        for s in self.streams.values_mut() {
            if s.recv_ended || s.discard_recv {
                continue;
            }
            if let Some(n) = s.recv_window.take_update(update_threshold(&s.recv_window)) {
                self.control.push_back(Frame::WindowUpdate {
                    stream: s.id,
                    increment: n,
                });
            }
        }
    }

    fn write_frame(&mut self, frame: &Frame) {
        let (ty, len) = frame_meta(frame);
        if frame.encode(&mut self.wbuf).is_ok() {
            self.observer.frame_sent(ty, len);
        }
    }

    fn can_open(&self) -> bool {
        self.closing.is_none()
            && self.goaway_sent.is_none()
            && self.goaway_recv.is_none()
            && self.local_open < self.peer.max_concurrent_streams as usize
    }

    fn fill_write_buffer(&mut self) {
        let limit = self.config.write_buffer_limit;
        while self.wbuf.len() < limit {
            if let Some(frame) = self.control.pop_front() {
                self.write_frame(&frame);
                continue;
            }
            if self.closing.is_some() {
                break;
            }
            if self.can_open() && !self.pending.is_empty() {
                if let Some((open, _)) = self.pending.pop_front() {
                    self.open_local(open);
                }
                continue;
            }
            let Some(id) = self.ready.pop_front() else {
                break;
            };
            if let Some(s) = self.streams.get_mut(&id) {
                s.queued = false;
            }
            self.write_stream(id);
        }
    }

    fn choose_codec(&mut self, compressible: bool) -> Option<(i32, u32)> {
        let max = self
            .config
            .max_compressed_streams
            .min(self.peer.max_compressed_streams) as usize;
        if !compressible || !cfg!(feature = "zstd") || self.send_compressed >= max {
            return None;
        }
        if let Some(b) = &self.config.memory_budget
            && !b.try_reserve(ENCODER_ESTIMATE)
        {
            return None;
        }
        self.send_compressed += 1;
        Some((
            self.config.body_level,
            self.config
                .body_window_log
                .min(self.peer.max_body_window_log),
        ))
    }

    fn encode_head(
        &mut self,
        id: StreamId,
        head: &OutHead,
        codec: BodyCodec,
    ) -> Result<(), ErrorCode> {
        let mut block = BytesMut::new();
        head::encode_block(
            &mut self.hpack_enc,
            &head.fields,
            head::send_limit(&self.peer),
            &mut block,
        )
        .map_err(|e| e.code)?;
        let prefix = HeadPrefix {
            kind: head.kind,
            version: head.version,
            body_codec: codec,
        };
        let frame = Frame::Headers {
            stream: id,
            end_stream: head.end_stream,
            tunnel: head.tunnel,
            prefix: prefix.to_wire(),
            block: block.freeze(),
        };
        self.write_frame(&frame);
        Ok(())
    }

    fn open_local(&mut self, open: PendingOpen) {
        if open.response.is_closed() {
            return;
        }
        let Some(id) = self.ids.next_local() else {
            let _ = open.response.send(Err(SendError::new(
                Error::Closed { retryable: true },
                Some(open.parts),
            )));
            self.begin_shutdown(ErrorCode::NO_ERROR);
            return;
        };
        let zstd = if open.head.end_stream || open.head.tunnel {
            None
        } else {
            self.choose_codec(open.head.compressible)
        };
        let codec = if zstd.is_some() {
            BodyCodec::Zstd
        } else {
            BodyCodec::None
        };
        if let Err(code) = self.encode_head(id, &open.head, codec) {
            if zstd.is_some() {
                self.send_compressed -= 1;
                if let Some(b) = &self.config.memory_budget {
                    b.release(ENCODER_ESTIMATE);
                }
            }
            let err = if code == ErrorCode::HEAD_TOO_LARGE {
                Error::HeadTooLarge
            } else {
                Error::Protocol(code)
            };
            let _ = open.response.send(Err(SendError::new(err, None)));
            return;
        }
        let now = Instant::now();
        let mut s = Stream::new(
            id,
            true,
            &self.peer,
            &self.local,
            now,
            self.config.stream_send_buffer,
        );
        let _ = s.send_half.on_frame(HalfFrame::Headers {
            kind: HeadKind::Request,
            end_stream: open.head.end_stream,
        });
        s.is_head_request = open.is_head_request;
        s.send_compressed = zstd.is_some();
        s.encoder_reserved = if zstd.is_some() && self.config.memory_budget.is_some() {
            ENCODER_ESTIMATE
        } else {
            0
        };
        s.send_ended = open.head.end_stream;
        s.response_tx = Some(open.response);
        s.on_informational = open.on_informational;
        if open.head.tunnel {
            s.tunnel = TunnelPhase::Requested;
        }
        s.parts = Some(open.parts);
        s.key = Some(open.key);
        self.key_to_stream.insert(open.key, id);
        if let Some(body) = open.body {
            self.start_pump(&mut s, body, zstd, open.head.content_length);
        }
        self.streams.insert(id, s);
        self.local_open += 1;
        self.observer.stream_opened(true);
        if self.ids.should_retire() {
            self.begin_shutdown(ErrorCode::NO_ERROR);
        }
    }

    fn start_pump(
        &self,
        s: &mut Stream,
        body: BodyStarter,
        zstd: Option<(i32, u32)>,
        content_length: Option<u64>,
    ) {
        let (cancel_tx, cancel_rx) = oneshot::channel();
        s.pump_cancel = Some(cancel_tx);
        body(PumpCtx {
            id: s.id,
            cmd: self.cmd_tx.clone(),
            zstd,
            stream_credit: s.stream_credit.clone(),
            conn_credit: self.conn_credit.clone(),
            budget: self.config.memory_budget.clone(),
            allowance: self.send_allowance.clone(),
            cancel: cancel_rx,
            content_length,
            chunk: self.config.stream_send_buffer,
            head_opts: self.head_opts.clone(),
        });
    }

    /// Writes one unit for a ready stream: a head, a DATA frame, trailers,
    /// or the closing empty DATA. Re-queues the stream if it is still ready.
    fn write_stream(&mut self, id: StreamId) {
        let now = Instant::now();
        let Some(s) = self.streams.get_mut(&id) else {
            return;
        };
        if let Some(head) = s.heads.pop_front() {
            let is_final = head.kind == HeadKind::Response;
            let end = head.end_stream;
            let zstd = if is_final && !end {
                self.choose_codec(head.compressible)
            } else {
                None
            };
            let codec = if zstd.is_some() {
                BodyCodec::Zstd
            } else {
                BodyCodec::None
            };
            match self.encode_head(id, &head, codec) {
                Ok(()) => {}
                Err(code) => {
                    if zstd.is_some() {
                        self.send_compressed -= 1;
                        self.release_budget(ENCODER_ESTIMATE);
                    }
                    self.reset_stream(id, code);
                    return;
                }
            }
            let budgeted = zstd.is_some() && self.config.memory_budget.is_some();
            let Some(mut s) = self.streams.remove(&id) else {
                return;
            };
            let _ = s.send_half.on_frame(HalfFrame::Headers {
                kind: head.kind,
                end_stream: end,
            });
            s.last_activity = now;
            if is_final {
                s.send_compressed = zstd.is_some();
                s.encoder_reserved = if budgeted { ENCODER_ESTIMATE } else { 0 };
                if end {
                    s.send_ended = true;
                    if let Some(done) = s.done.take() {
                        let _ = done.send(Ok(()));
                    }
                } else if let Some((body, len)) = s.body.take() {
                    self.start_pump(&mut s, body, zstd, len);
                }
            }
            self.streams.insert(id, s);
            if end {
                self.maybe_close(id);
            }
            self.requeue_if_ready(id);
            return;
        }
        if s.send_buffered > 0 {
            let max = self.peer.max_frame_size as usize;
            let credit =
                (s.send_window.available() as usize).min(self.conn_send.available() as usize);
            if credit == 0 {
                // No credit at either level starts the stall clock: a peer
                // that withholds connection credit is as stuck as one that
                // withholds stream credit (W-FLOW-07).
                s.stalled_since.get_or_insert(now);
                if s.send_window.available() > 0 {
                    self.conn_blocked.push(id);
                }
                return;
            }
            let n = s.send_buffered.min(max).min(credit);
            let last = n == s.send_buffered && s.send_end && s.trailers.is_none();
            let header = FrameHeader {
                length: n as u32,
                frame_type: kind::DATA,
                flags: if last { frame::flags::END_STREAM } else { 0 },
                stream: id,
            };
            if header.encode(&mut self.wbuf).is_err() {
                return;
            }
            let mut left = n;
            while left > 0 {
                let Some(front) = s.send_buf.front_mut() else {
                    break;
                };
                let take = left.min(front.len());
                self.wbuf.extend_from_slice(&front[..take]);
                front.advance(take);
                if front.is_empty() {
                    s.send_buf.pop_front();
                }
                left -= take;
            }
            s.send_buffered -= n;
            s.send_window.consume(n as u32);
            self.conn_send.consume(n as u32);
            s.stream_credit.add_permits(n);
            self.conn_credit.add_permits(n);
            let budget = n.min(s.budget_owed);
            s.budget_owed -= budget;
            let allowance = (n - budget).min(s.allowance_owed);
            s.allowance_owed -= allowance;
            self.send_allowance.add_permits(allowance);
            s.last_activity = now;
            // Still holding data with no stream credit left: the stall clock
            // starts now (DESIGN.md section 8, "Credit stall").
            if s.send_buffered > 0
                && (s.send_window.available() == 0 || self.conn_send.available() == 0)
            {
                s.stalled_since.get_or_insert(now);
            } else {
                s.stalled_since = None;
            }
            if let Some(b) = &self.config.memory_budget {
                b.release(budget);
            }
            self.observer.frame_sent(kind::DATA, n);
            if last {
                self.finish_send(id);
            } else {
                self.requeue_if_ready(id);
            }
            return;
        }
        if let Some(fields) = s.trailers.take() {
            let mut block = BytesMut::new();
            match head::encode_block(
                &mut self.hpack_enc,
                &fields,
                head::send_limit(&self.peer),
                &mut block,
            ) {
                Ok(()) => {
                    self.write_frame(&Frame::Trailers {
                        stream: id,
                        end_stream: true,
                        block: block.freeze(),
                    });
                    self.finish_send(id);
                }
                Err(e) => {
                    if let Some(s) = self.streams.get_mut(&id)
                        && let Some(done) = s.done.take()
                    {
                        let _ = done.send(Err(Error::HeadTooLarge));
                    }
                    self.reset_stream(id, e.code);
                }
            }
            return;
        }
        if s.send_end && !s.send_ended {
            self.write_frame(&Frame::Data {
                stream: id,
                end_stream: true,
                payload: Bytes::new(),
            });
            self.finish_send(id);
        }
    }

    /// Our half has ended.
    fn finish_send(&mut self, id: StreamId) {
        if let Some(s) = self.streams.get_mut(&id) {
            s.send_ended = true;
            s.pump_cancel = None;
            if let Some(done) = s.done.take() {
                let _ = done.send(Ok(()));
            }
            if std::mem::take(&mut s.send_compressed) {
                self.send_compressed -= 1;
            }
        }
        self.maybe_close(id);
    }

    fn requeue_if_ready(&mut self, id: StreamId) {
        let conn_credit = self.conn_send.available() > 0;
        let Some(s) = self.streams.get(&id) else {
            return;
        };
        let ready = !s.heads.is_empty()
            || (s.send_buffered > 0 && s.send_window.available() > 0 && conn_credit)
            || (s.send_buffered == 0 && (s.trailers.is_some() || (s.send_end && !s.send_ended)));
        if ready {
            self.mark_ready(id);
        } else if s.send_buffered > 0 && !conn_credit {
            self.conn_blocked.push(id);
        }
    }
}

impl<T: AsyncRead + AsyncWrite + Unpin> Driver<T> {
    fn poll_drive(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Error>> {
        if let Some(clean) = self.finished {
            return self.poll_shutdown_io(cx, clean);
        }
        for _ in 0..16 {
            let mut progress = self.poll_commands(cx);
            if self.closing.is_none() && !self.read_closed {
                progress |= self.poll_read(cx);
            }
            self.poll_timers(cx);
            self.queue_window_updates();
            self.fill_write_buffer();
            progress |= self.poll_write(cx);
            self.shared
                .in_flight
                .store(self.local_open + self.pending.len(), Ordering::Relaxed);
            if self.check_done() {
                let clean = matches!(
                    self.closing.as_ref().map(|c| &c.result),
                    Some(Ok(())) | None
                );
                return self.poll_shutdown_io(cx, clean);
            }
            if !progress {
                return Poll::Pending;
            }
        }
        cx.waker().wake_by_ref();
        Poll::Pending
    }

    fn poll_shutdown_io(&mut self, cx: &mut Context<'_>, clean: bool) -> Poll<Result<(), Error>> {
        if self.finished.is_none() {
            let result = match self.closing.take() {
                Some(c) => c.result,
                None => Ok(()),
            };
            let terminal = result.as_ref().err().map(Error::duplicate);
            self.fail_everything(|| Error::Closed { retryable: false });
            self.publish_end(terminal);
            self.finished = Some(clean);
            // Keep the result for the return below.
            self.closing = Some(Closing {
                result,
                deadline: Instant::now(),
            });
        }
        let _ = Pin::new(&mut self.io).poll_shutdown(cx).is_pending();
        let result = match self.closing.take() {
            Some(c) => c.result,
            None => Ok(()),
        };
        Poll::Ready(result)
    }

    fn poll_read(&mut self, cx: &mut Context<'_>) -> bool {
        let mut progress = false;
        for _ in 0..READ_BUDGET {
            match self.frames.decode(&mut self.rbuf) {
                Ok(Some(frame)) => {
                    progress = true;
                    self.on_frame(frame);
                    if self.closing.is_some() {
                        return true;
                    }
                    continue;
                }
                Ok(None) => {}
                Err(e) => {
                    self.connection_error(e.code, Error::Protocol(e.code));
                    return true;
                }
            }
            let mut buf = ReadBuf::new(&mut self.read_scratch[..]);
            match Pin::new(&mut self.io).poll_read(cx, &mut buf) {
                Poll::Pending => return progress,
                Poll::Ready(Err(e)) => {
                    self.closing = Some(Closing {
                        result: Err(Error::Io(e)),
                        deadline: Instant::now(),
                    });
                    return true;
                }
                Poll::Ready(Ok(())) => {
                    let n = buf.filled().len();
                    if n == 0 {
                        self.read_closed = true;
                        self.fail_everything(|| Error::Closed { retryable: false });
                        self.set_state(ConnState::Closed);
                        return true;
                    }
                    self.rbuf.extend_from_slice(buf.filled());
                    progress = true;
                }
            }
        }
        cx.waker().wake_by_ref();
        progress
    }

    fn poll_write(&mut self, cx: &mut Context<'_>) -> bool {
        let mut progress = false;
        while !self.wbuf.is_empty() {
            match Pin::new(&mut self.io).poll_write(cx, &self.wbuf) {
                Poll::Ready(Ok(0)) => {
                    self.closing.get_or_insert(Closing {
                        result: Err(Error::Io(std::io::ErrorKind::WriteZero.into())),
                        deadline: Instant::now(),
                    });
                    self.wbuf.clear();
                    return true;
                }
                Poll::Ready(Ok(n)) => {
                    self.wbuf.advance(n);
                    self.write_stalled_since = None;
                    progress = true;
                }
                Poll::Ready(Err(e)) => {
                    if self.closing.is_none() {
                        self.closing = Some(Closing {
                            result: Err(Error::Io(e)),
                            deadline: Instant::now(),
                        });
                    }
                    self.wbuf.clear();
                    return true;
                }
                Poll::Pending => {
                    self.write_stalled_since.get_or_insert_with(Instant::now);
                    return progress;
                }
            }
            if self.wbuf.len() < self.config.write_buffer_limit / 2 {
                self.fill_write_buffer();
            }
        }
        if progress {
            let _ = Pin::new(&mut self.io).poll_flush(cx);
        }
        progress
    }
}

/// When to return credit: once half the window is pending, or sooner if the
/// peer holds less than a quarter of it, so a sender is never left waiting
/// on credit the receiver already has (DESIGN.md section 8).
fn update_threshold(w: &RecvWindow) -> u32 {
    if u64::from(w.remaining()) * 4 < u64::from(w.capacity()) {
        1
    } else {
        (w.capacity() / 2).max(1)
    }
}

fn frame_meta(frame: &Frame) -> (u8, usize) {
    match frame {
        Frame::Data { payload, .. } => (kind::DATA, payload.len()),
        Frame::Headers { block, .. } => (kind::HEADERS, block.len() + 4),
        Frame::Trailers { block, .. } => (kind::TRAILERS, block.len()),
        Frame::RstStream { .. } => (kind::RST_STREAM, 4),
        Frame::Settings(s) => (kind::SETTINGS, s.encoded_len()),
        Frame::Ping { .. } => (kind::PING, 8),
        Frame::GoAway { debug, .. } => (kind::GOAWAY, 8 + debug.len()),
        Frame::WindowUpdate { .. } => (kind::WINDOW_UPDATE, 4),
        Frame::Hello(h) => (kind::HELLO, h.encoded_len()),
        Frame::Placement { placement, .. } => (kind::PLACEMENT, placement.encoded_len()),
        Frame::Unknown {
            frame_type, length, ..
        } => (*frame_type, *length as usize),
    }
}
