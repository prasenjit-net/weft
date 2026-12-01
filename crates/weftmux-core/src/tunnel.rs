//! Upgrade and CONNECT tunnels (DESIGN.md section 6).
//!
//! After a tunnel is accepted, DATA frames in both directions carry raw
//! bytes: no body codec, no `Content-Length`, no trailers. `END_STREAM` is a
//! half-close, like a TCP FIN, and RST_STREAM aborts both directions. DATA
//! stays under flow control, so a slow reader slows the writer.

use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll, ready};

use bytes::Bytes;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::sync::OwnedSemaphorePermit;
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender};
use tokio_util::sync::PollSemaphore;
use weftmux_proto::StreamId;

use crate::body::RecvBody;
use crate::budget::MemoryBudget;
use crate::msg::{Cmd, RecvEvent};

/// The answer to [`Handle::open_tunnel`](crate::Handle::open_tunnel).
#[derive(Debug)]
pub enum TunnelOutcome {
    /// The peer accepted: 101 for an Upgrade, 2xx for CONNECT.
    Accepted {
        /// The accepting response head. Its `upgrade` and `connection`
        /// fields were stripped; the edge rebuilds them.
        response: http::Response<()>,
        /// The byte stream.
        tunnel: Tunnel,
    },
    /// The peer answered with an ordinary response instead.
    Rejected(http::Response<RecvBody>),
}

/// What a tunnel needs to send data under flow control.
pub(crate) struct TunnelParts {
    pub(crate) id: StreamId,
    pub(crate) cmd: UnboundedSender<Cmd>,
    pub(crate) rx: UnboundedReceiver<RecvEvent>,
    pub(crate) stream_credit: Arc<tokio::sync::Semaphore>,
    pub(crate) conn_credit: Arc<tokio::sync::Semaphore>,
    pub(crate) allowance: Arc<tokio::sync::Semaphore>,
    pub(crate) budget: Option<MemoryBudget>,
    pub(crate) reset: Arc<AtomicBool>,
    pub(crate) chunk: usize,
}

/// Permits gathered for one write, kept across `Pending`.
#[derive(Default)]
struct Held {
    n: usize,
    stream: Option<OwnedSemaphorePermit>,
    conn: Option<OwnedSemaphorePermit>,
}

/// A tunnel's byte stream: [`AsyncRead`] + [`AsyncWrite`].
///
/// `poll_shutdown` sends `END_STREAM`, a half-close. Dropping a `Tunnel`
/// before both directions have ended resets the stream with `CANCEL`.
pub struct Tunnel {
    inner: Box<State>,
}

impl std::fmt::Debug for Tunnel {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.inner.fmt(f)
    }
}

impl Tunnel {
    pub(crate) fn new(p: TunnelParts) -> Self {
        Self {
            inner: Box::new(State::new(p)),
        }
    }

    /// The stream carrying this tunnel.
    pub fn stream_id(&self) -> StreamId {
        self.inner.id
    }
}

impl AsyncRead for Tunnel {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut *self.inner).poll_read(cx, buf)
    }
}

impl AsyncWrite for Tunnel {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        data: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut *self.inner).poll_write(cx, data)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut *self.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut *self.inner).poll_shutdown(cx)
    }
}

struct State {
    id: StreamId,
    cmd: UnboundedSender<Cmd>,
    rx: UnboundedReceiver<RecvEvent>,
    leftover: Bytes,
    read_done: bool,
    write_done: bool,
    reset: Arc<AtomicBool>,
    stream_credit: PollSemaphore,
    conn_credit: PollSemaphore,
    allowance: PollSemaphore,
    budget: Option<MemoryBudget>,
    held: Held,
    chunk: usize,
}

impl std::fmt::Debug for State {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Tunnel")
            .field("stream", &self.id)
            .field("read_done", &self.read_done)
            .field("write_done", &self.write_done)
            .finish_non_exhaustive()
    }
}

impl State {
    fn new(p: TunnelParts) -> Self {
        Self {
            id: p.id,
            cmd: p.cmd,
            rx: p.rx,
            leftover: Bytes::new(),
            read_done: false,
            write_done: false,
            reset: p.reset,
            stream_credit: PollSemaphore::new(p.stream_credit),
            conn_credit: PollSemaphore::new(p.conn_credit),
            allowance: PollSemaphore::new(p.allowance),
            budget: p.budget,
            held: Held::default(),
            chunk: p.chunk.max(1),
        }
    }

    fn broken() -> io::Error {
        io::Error::new(io::ErrorKind::BrokenPipe, "tunnel reset or closed")
    }
}

impl AsyncRead for State {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = &mut *self;
        loop {
            if !this.leftover.is_empty() {
                let n = this.leftover.len().min(buf.remaining());
                buf.put_slice(&this.leftover.split_to(n));
                return Poll::Ready(Ok(()));
            }
            if this.read_done {
                return Poll::Ready(Ok(()));
            }
            match ready!(this.rx.poll_recv(cx)) {
                Some(RecvEvent::Data(bytes)) => {
                    let n = u32::try_from(bytes.len()).unwrap_or(u32::MAX);
                    let _ = this.cmd.send(Cmd::Consumed { id: this.id, n });
                    this.leftover = bytes;
                }
                Some(RecvEvent::End) | Some(RecvEvent::Trailers(_)) => this.read_done = true,
                Some(RecvEvent::Error(e)) => {
                    this.read_done = true;
                    return Poll::Ready(Err(io::Error::other(e)));
                }
                None => {
                    this.read_done = true;
                    return Poll::Ready(Err(Self::broken()));
                }
            }
        }
    }
}

impl AsyncWrite for State {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        data: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = &mut *self;
        if this.write_done || this.reset.load(Ordering::Relaxed) {
            return Poll::Ready(Err(Self::broken()));
        }
        if data.is_empty() {
            return Poll::Ready(Ok(0));
        }
        if this.held.n == 0 {
            this.held.n = data.len().min(this.chunk);
        }
        let n = this.held.n;
        let permits = n as u32;
        // Stream credit, then connection credit: the same buffers that bound
        // a body pump bound a tunnel writer.
        if this.held.stream.is_none() {
            match ready!(this.stream_credit.poll_acquire_many(cx, permits)) {
                Some(p) => this.held.stream = Some(p),
                None => return Poll::Ready(Err(Self::broken())),
            }
        }
        if this.held.conn.is_none() {
            match ready!(this.conn_credit.poll_acquire_many(cx, permits)) {
                Some(p) => this.held.conn = Some(p),
                None => return Poll::Ready(Err(Self::broken())),
            }
        }
        // Memory: the shared budget, or the connection's small allowance.
        let (budget, allowance) = match &this.budget {
            None => (0, 0),
            Some(b) if b.try_reserve(n) => (n, 0),
            Some(_) => match ready!(this.allowance.poll_acquire_many(cx, permits)) {
                Some(p) => {
                    p.forget();
                    (0, n)
                }
                None => return Poll::Ready(Err(Self::broken())),
            },
        };
        let held = std::mem::take(&mut this.held);
        if let Some(p) = held.stream {
            p.forget();
        }
        if let Some(p) = held.conn {
            p.forget();
        }
        // A caller may retry with a shorter buffer after Pending.
        let n = n.min(data.len());
        let bytes = Bytes::copy_from_slice(&data[..n]);
        let extra = held.n - n;
        if extra > 0 {
            this.stream_credit.add_permits(extra);
            this.conn_credit.add_permits(extra);
        }
        if this
            .cmd
            .send(Cmd::Data {
                id: this.id,
                bytes,
                budget: budget.min(n),
                allowance: allowance.min(n),
            })
            .is_err()
        {
            return Poll::Ready(Err(Self::broken()));
        }
        if let Some(b) = &this.budget {
            b.release(budget.saturating_sub(n));
        }
        if allowance > n {
            this.allowance.add_permits(allowance - n);
        }
        Poll::Ready(Ok(n))
    }

    fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        // Written bytes are already with the driver, which writes them as
        // soon as flow control allows.
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        if !self.write_done {
            self.write_done = true;
            let id = self.id;
            let _ = self.cmd.send(Cmd::End { id });
        }
        Poll::Ready(Ok(()))
    }
}

impl Drop for State {
    fn drop(&mut self) {
        if !(self.read_done && self.write_done) {
            let _ = self.cmd.send(Cmd::TunnelDropped { id: self.id });
        }
    }
}
