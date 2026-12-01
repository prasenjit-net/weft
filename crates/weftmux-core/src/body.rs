//! `RecvBody`: an incoming body (DESIGN.md sections 7 and 8).
//!
//! Polling a `RecvBody` is what returns flow-control credit to the peer.
//! Compressed bodies are decoded here, lazily, on whichever task reads the
//! body, at most `decode_chunk` bytes per poll.

use std::pin::Pin;
use std::task::{Context, Poll};

use bytes::Bytes;
use http::HeaderMap;
use http_body::{Body, Frame, SizeHint};
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender};
use weftmux_proto::{ErrorCode, StreamId};

use crate::error::Error;
use crate::msg::{Cmd, RecvEvent};

#[cfg(feature = "zstd")]
use weftmux_proto::body::{BodyDecoder, DecodeLimits};

/// Settings a body needs from the connection.
#[derive(Clone, Copy, Debug)]
pub(crate) struct BodyParams {
    #[cfg_attr(not(feature = "zstd"), allow(dead_code))]
    pub(crate) compressed: bool,
    pub(crate) content_length: Option<u64>,
    #[cfg(feature = "zstd")]
    pub(crate) limits: DecodeLimits,
}

/// The body of a received request or response.
///
/// Implements [`http_body::Body`]: data frames, then optional trailers.
/// Dropping it before the end discards what is buffered and tells the peer
/// to stop (DESIGN.md section 8).
pub struct RecvBody {
    inner: Option<Box<Inner>>,
}

struct Inner {
    id: StreamId,
    rx: UnboundedReceiver<RecvEvent>,
    cmd: UnboundedSender<Cmd>,
    params: BodyParams,
    #[cfg(feature = "zstd")]
    decoder: Option<BodyDecoder>,
    trailers: Option<HeaderMap>,
    received: u64,
    finished: bool,
    #[cfg_attr(not(feature = "zstd"), allow(dead_code))]
    input_ended: bool,
    #[cfg_attr(not(feature = "zstd"), allow(dead_code))]
    frame_complete: bool,
}

impl std::fmt::Debug for RecvBody {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.inner {
            Some(i) => f
                .debug_struct("RecvBody")
                .field("stream", &i.id)
                .field("finished", &i.finished)
                .finish(),
            None => f.write_str("RecvBody(empty)"),
        }
    }
}

impl RecvBody {
    /// A body with nothing in it.
    pub fn empty() -> Self {
        Self { inner: None }
    }

    pub(crate) fn new(
        id: StreamId,
        rx: UnboundedReceiver<RecvEvent>,
        cmd: UnboundedSender<Cmd>,
        params: BodyParams,
    ) -> Self {
        Self {
            inner: Some(Box::new(Inner {
                id,
                rx,
                cmd,
                params,
                #[cfg(feature = "zstd")]
                decoder: None,
                trailers: None,
                received: 0,
                finished: false,
                input_ended: false,
                frame_complete: false,
            })),
        }
    }
}

impl Inner {
    fn fail(&mut self, code: ErrorCode, error: Error) -> Poll<Option<Result<Frame<Bytes>, Error>>> {
        self.finished = true;
        let _ = self.cmd.send(Cmd::RecvFailed { id: self.id, code });
        Poll::Ready(Some(Err(error)))
    }

    fn consumed(&self, n: usize) {
        if n > 0 {
            let _ = self.cmd.send(Cmd::Consumed {
                id: self.id,
                n: u32::try_from(n).unwrap_or(u32::MAX),
            });
        }
    }

    /// Counts decoded bytes against `Content-Length` (DESIGN.md section 6).
    fn count(&mut self, n: usize) -> Result<(), ()> {
        self.received += n as u64;
        match self.params.content_length {
            Some(len) if self.received > len => Err(()),
            _ => Ok(()),
        }
    }

    fn length_complete(&self) -> bool {
        self.params
            .content_length
            .is_none_or(|len| len == self.received)
    }

    fn end(&mut self) -> Poll<Option<Result<Frame<Bytes>, Error>>> {
        if !self.length_complete() {
            return self.fail(
                ErrorCode::PROTOCOL_ERROR,
                Error::Protocol(ErrorCode::PROTOCOL_ERROR),
            );
        }
        self.finished = true;
        match self.trailers.take() {
            Some(t) => Poll::Ready(Some(Ok(Frame::trailers(t)))),
            None => Poll::Ready(None),
        }
    }

    fn data(&mut self, bytes: Bytes) -> Poll<Option<Result<Frame<Bytes>, Error>>> {
        if self.count(bytes.len()).is_err() {
            return self.fail(
                ErrorCode::PROTOCOL_ERROR,
                Error::Protocol(ErrorCode::PROTOCOL_ERROR),
            );
        }
        Poll::Ready(Some(Ok(Frame::data(bytes))))
    }

    fn poll_plain(&mut self, cx: &mut Context<'_>) -> Poll<Option<Result<Frame<Bytes>, Error>>> {
        match self.rx.poll_recv(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Some(RecvEvent::Data(bytes))) => {
                self.consumed(bytes.len());
                self.data(bytes)
            }
            Poll::Ready(Some(RecvEvent::Trailers(t))) => {
                self.trailers = Some(t);
                self.end()
            }
            Poll::Ready(Some(RecvEvent::End)) => self.end(),
            Poll::Ready(Some(RecvEvent::Error(e))) => {
                self.finished = true;
                Poll::Ready(Some(Err(e)))
            }
            Poll::Ready(None) => {
                self.finished = true;
                Poll::Ready(Some(Err(Error::Closed { retryable: false })))
            }
        }
    }

    #[cfg(feature = "zstd")]
    fn poll_compressed(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Error>>> {
        let corrupt = || Error::Protocol(ErrorCode::COMPRESSION_ERROR);
        loop {
            if let Some(dec) = &mut self.decoder
                && !self.frame_complete
            {
                let out = match dec.decode() {
                    Ok(out) => out,
                    Err(_) => return self.fail(ErrorCode::COMPRESSION_ERROR, corrupt()),
                };
                self.consumed(out.consumed);
                if !out.data.is_empty() {
                    return self.data(out.data);
                }
                self.frame_complete = out.done;
            }
            // The zstd frame can finish before the half does: wait for
            // END_STREAM or TRAILERS before ending the body.
            if self.input_ended && (self.frame_complete || self.decoder.is_none()) {
                return self.end();
            }
            match self.rx.poll_recv(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Some(RecvEvent::Data(bytes))) => {
                    let dec = match &mut self.decoder {
                        Some(d) => d,
                        None => match BodyDecoder::new(self.params.limits) {
                            Ok(d) => self.decoder.insert(d),
                            Err(_) => {
                                return self.fail(
                                    ErrorCode::INTERNAL_ERROR,
                                    Error::Protocol(ErrorCode::INTERNAL_ERROR),
                                );
                            }
                        },
                    };
                    if dec.push(bytes).is_err() {
                        return self.fail(ErrorCode::COMPRESSION_ERROR, corrupt());
                    }
                }
                Poll::Ready(Some(RecvEvent::Trailers(t))) => {
                    self.trailers = Some(t);
                    self.end_of_input();
                }
                Poll::Ready(Some(RecvEvent::End)) => self.end_of_input(),
                Poll::Ready(Some(RecvEvent::Error(e))) => {
                    self.finished = true;
                    return Poll::Ready(Some(Err(e)));
                }
                Poll::Ready(None) => {
                    self.finished = true;
                    return Poll::Ready(Some(Err(Error::Closed { retryable: false })));
                }
            }
        }
    }

    #[cfg(feature = "zstd")]
    fn end_of_input(&mut self) {
        self.input_ended = true;
        if let Some(d) = &mut self.decoder {
            d.end_of_input();
        }
    }
}

impl Body for RecvBody {
    type Data = Bytes;
    type Error = Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Error>>> {
        let Some(inner) = self.inner.as_mut() else {
            return Poll::Ready(None);
        };
        if inner.finished {
            return Poll::Ready(None);
        }
        #[cfg(feature = "zstd")]
        if inner.params.compressed {
            return inner.poll_compressed(cx);
        }
        inner.poll_plain(cx)
    }

    fn is_end_stream(&self) -> bool {
        self.inner.as_ref().is_none_or(|i| i.finished)
    }

    fn size_hint(&self) -> SizeHint {
        match &self.inner {
            None => SizeHint::with_exact(0),
            Some(i) => match i.params.content_length {
                Some(len) => SizeHint::with_exact(len.saturating_sub(i.received)),
                None => SizeHint::default(),
            },
        }
    }
}

impl Drop for RecvBody {
    fn drop(&mut self) {
        if let Some(inner) = &self.inner
            && !inner.finished
        {
            let _ = inner.cmd.send(Cmd::RecvDropped { id: inner.id });
        }
    }
}
