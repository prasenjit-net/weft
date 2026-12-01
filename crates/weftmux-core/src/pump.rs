//! Body pumps: one task per outgoing body (DESIGN.md sections 2 and 8).
//!
//! A pump polls the application's body only while the stream's send buffer
//! and the connection's total have room, compresses if the stream uses zstd,
//! and hands chunks to the driver. A slow or CPU-heavy body therefore never
//! stalls the driver.

use std::future::poll_fn;
use std::pin::pin;
use std::sync::Arc;
use std::task::Poll;

use bytes::{Buf, Bytes};
use http_body::Body;
use tokio::sync::mpsc::UnboundedSender;
use tokio::sync::{Semaphore, oneshot};
use weftmux_proto::StreamId;
use weftmux_proto::head::{self, HeadOptions};

use crate::budget::MemoryBudget;
use crate::error::{BoxError, Error};
use crate::msg::Cmd;

/// Starts a pump for a body whose type was erased at the API boundary.
pub(crate) type BodyStarter = Box<dyn FnOnce(PumpCtx) + Send>;

/// What a pump needs from the driver.
pub(crate) struct PumpCtx {
    pub(crate) id: StreamId,
    pub(crate) cmd: UnboundedSender<Cmd>,
    /// zstd `(level, window_log)` when the stream's half is compressed.
    pub(crate) zstd: Option<(i32, u32)>,
    pub(crate) stream_credit: Arc<Semaphore>,
    pub(crate) conn_credit: Arc<Semaphore>,
    pub(crate) budget: Option<MemoryBudget>,
    /// Send buffer each connection may use outside the budget, so a
    /// connection always makes progress (DESIGN.md section 10).
    pub(crate) allowance: Arc<Semaphore>,
    /// Fires (or is dropped) when the stream is reset or closed.
    pub(crate) cancel: oneshot::Receiver<()>,
    pub(crate) content_length: Option<u64>,
    pub(crate) chunk: usize,
    pub(crate) head_opts: HeadOptions,
}

/// Wraps a body into a [`BodyStarter`] that spawns its pump.
pub(crate) fn starter<B>(body: B) -> BodyStarter
where
    B: Body + Send + 'static,
    B::Data: Send,
    B::Error: Into<BoxError>,
{
    Box::new(move |ctx: PumpCtx| {
        tokio::spawn(run(body, ctx));
    })
}

enum Exit {
    Cancelled,
    Failed(Error),
}

enum Step<D> {
    Frame(Option<Result<http_body::Frame<D>, BoxError>>),
    Flush,
    Cancelled,
}

async fn run<B>(body: B, mut ctx: PumpCtx)
where
    B: Body,
    B::Error: Into<BoxError>,
{
    if let Err(Exit::Failed(error)) = pump(body, &mut ctx).await {
        let _ = ctx.cmd.send(Cmd::BodyFailed { id: ctx.id, error });
    }
}

#[cfg(feature = "zstd")]
type Encoder = weftmux_proto::body::BodyEncoder;
#[cfg(not(feature = "zstd"))]
type Encoder = std::convert::Infallible;

fn new_encoder(zstd: Option<(i32, u32)>) -> Result<Option<Encoder>, Exit> {
    #[cfg(feature = "zstd")]
    {
        zstd.map(|(level, window_log)| Encoder::new(level, window_log))
            .transpose()
            .map_err(|_| Exit::Failed(Error::Body("zstd encoder could not start".into())))
    }
    #[cfg(not(feature = "zstd"))]
    {
        let _ = zstd;
        Ok(None)
    }
}

fn length_error() -> Exit {
    Exit::Failed(Error::Body(
        "body length does not match its Content-Length".into(),
    ))
}

async fn pump<B>(body: B, ctx: &mut PumpCtx) -> Result<(), Exit>
where
    B: Body,
    B::Error: Into<BoxError>,
{
    let mut body = pin!(body);
    let mut encoder = new_encoder(ctx.zstd)?;
    let mut dirty = false;
    let mut sent: u64 = 0;
    loop {
        let step = poll_fn(|cx| {
            if std::pin::Pin::new(&mut ctx.cancel).poll(cx).is_ready() {
                return Poll::Ready(Step::Cancelled);
            }
            match body.as_mut().poll_frame(cx) {
                Poll::Pending if dirty => Poll::Ready(Step::Flush),
                Poll::Pending => Poll::Pending,
                Poll::Ready(frame) => {
                    Poll::Ready(Step::Frame(frame.map(|r| r.map_err(Into::into))))
                }
            }
        })
        .await;
        match step {
            Step::Cancelled => return Err(Exit::Cancelled),
            Step::Flush => {
                dirty = false;
                let out = flush(&mut encoder)?;
                send(ctx, out).await?;
            }
            Step::Frame(Some(Err(e))) => return Err(Exit::Failed(Error::Body(e))),
            Step::Frame(Some(Ok(frame))) => match frame.into_data() {
                Ok(mut data) => {
                    let bytes = data.copy_to_bytes(data.remaining());
                    sent += bytes.len() as u64;
                    if ctx.content_length.is_some_and(|len| sent > len) {
                        return Err(length_error());
                    }
                    let out = match &mut encoder {
                        Some(enc) => {
                            dirty = true;
                            compress(enc, &bytes)?
                        }
                        None => bytes,
                    };
                    send(ctx, out).await?;
                }
                Err(frame) => {
                    let Ok(trailers) = frame.into_trailers() else {
                        continue;
                    };
                    if ctx.content_length.is_some_and(|len| sent != len) {
                        return Err(length_error());
                    }
                    let tail = finish(&mut encoder)?;
                    send(ctx, tail).await?;
                    let fields = head::trailer_fields(&trailers, &ctx.head_opts)
                        .map_err(|e| Exit::Failed(Error::InvalidMessage(e.reason)))?;
                    let _ = ctx.cmd.send(Cmd::Trailers { id: ctx.id, fields });
                    return Ok(());
                }
            },
            Step::Frame(None) => {
                if ctx.content_length.is_some_and(|len| sent != len) {
                    return Err(length_error());
                }
                let tail = finish(&mut encoder)?;
                send(ctx, tail).await?;
                let _ = ctx.cmd.send(Cmd::End { id: ctx.id });
                return Ok(());
            }
        }
    }
}

#[cfg(feature = "zstd")]
fn compress(enc: &mut Encoder, input: &[u8]) -> Result<Bytes, Exit> {
    let mut out = bytes::BytesMut::new();
    enc.compress(input, &mut out)
        .map_err(|_| Exit::Failed(Error::Body("zstd compression failed".into())))?;
    Ok(out.freeze())
}

#[cfg(not(feature = "zstd"))]
fn compress(enc: &mut Encoder, _: &[u8]) -> Result<Bytes, Exit> {
    match *enc {}
}

fn flush(encoder: &mut Option<Encoder>) -> Result<Bytes, Exit> {
    #[cfg(feature = "zstd")]
    if let Some(enc) = encoder {
        let mut out = bytes::BytesMut::new();
        enc.flush(&mut out)
            .map_err(|_| Exit::Failed(Error::Body("zstd flush failed".into())))?;
        return Ok(out.freeze());
    }
    let _ = encoder;
    Ok(Bytes::new())
}

fn finish(encoder: &mut Option<Encoder>) -> Result<Bytes, Exit> {
    #[cfg(feature = "zstd")]
    if let Some(enc) = encoder {
        let mut out = bytes::BytesMut::new();
        enc.finish(&mut out)
            .map_err(|_| Exit::Failed(Error::Body("zstd end failed".into())))?;
        return Ok(out.freeze());
    }
    let _ = encoder;
    Ok(Bytes::new())
}

/// Hands `bytes` to the driver in chunks, waiting for buffer room first.
async fn send(ctx: &mut PumpCtx, mut bytes: Bytes) -> Result<(), Exit> {
    while !bytes.is_empty() {
        let n = bytes.len().min(ctx.chunk);
        let chunk = bytes.split_to(n);
        let permits = n as u32;
        let reserve = async {
            let stream = ctx.stream_credit.acquire_many(permits).await;
            let conn = ctx.conn_credit.acquire_many(permits).await;
            // Memory comes from the shared budget, or from this connection's
            // small allowance when the budget is exhausted.
            let (budget, allowance) = match &ctx.budget {
                None => (0, None),
                Some(b) if b.try_reserve(n) => (n, None),
                Some(b) => tokio::select! {
                    got = b.reserve(n) => (got, None),
                    permit = ctx.allowance.acquire_many(permits) => (0, permit.ok()),
                },
            };
            // Nothing awaits after this point, so permits cannot leak.
            match (stream, conn) {
                (Ok(s), Ok(c)) => {
                    s.forget();
                    c.forget();
                    let allowance = allowance.map_or(0, |p| {
                        p.forget();
                        n
                    });
                    Ok((budget, allowance))
                }
                _ => Err(budget),
            }
        };
        let (budget, allowance) = tokio::select! {
            biased;
            _ = &mut ctx.cancel => return Err(Exit::Cancelled),
            r = reserve => match r {
                Ok(b) => b,
                Err(b) => {
                    if let Some(budget) = &ctx.budget { budget.release(b) }
                    return Err(Exit::Cancelled);
                }
            },
        };
        if ctx
            .cmd
            .send(Cmd::Data {
                id: ctx.id,
                bytes: chunk,
                budget,
                allowance,
            })
            .is_err()
        {
            return Err(Exit::Cancelled);
        }
    }
    Ok(())
}
