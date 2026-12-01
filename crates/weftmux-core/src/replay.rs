//! A body that can be sent again after a retryable error (DESIGN.md
//! section 9, D25).

use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard};
use std::task::{Context, Poll};

use bytes::{Buf, Bytes};
use http::HeaderMap;
use http_body::{Body, Frame, SizeHint};

use crate::error::BoxError;

struct Shared<B> {
    body: Pin<Box<B>>,
    kept: Vec<Bytes>,
    kept_len: usize,
    limit: usize,
    overflowed: bool,
    trailers: Option<HeaderMap>,
    ended: bool,
    generation: u64,
}

/// Wraps an outgoing body so it can be sent again after a retryable error.
///
/// Keeps up to `limit` bytes of what has been polled. Past that it keeps
/// nothing, and the body can no longer be replayed. A request refused by
/// the peer can arrive after part of its body was already sent, which is why
/// a retry needs this (DESIGN.md section 9).
pub struct ReplayBody<B> {
    shared: Arc<Mutex<Shared<B>>>,
    generation: u64,
    pos: usize,
    trailers_sent: bool,
}

/// The handle that produces a fresh [`ReplayBody`] for a retry.
pub struct Rewind<B> {
    shared: Arc<Mutex<Shared<B>>>,
}

impl<B> std::fmt::Debug for ReplayBody<B> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReplayBody")
            .field("generation", &self.generation)
            .finish_non_exhaustive()
    }
}

impl<B> std::fmt::Debug for Rewind<B> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Rewind").finish_non_exhaustive()
    }
}

fn lock<B>(m: &Mutex<Shared<B>>) -> MutexGuard<'_, Shared<B>> {
    m.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

impl<B: Body> ReplayBody<B> {
    /// Wraps `body`, keeping up to `limit` bytes for replay.
    pub fn new(body: B, limit: usize) -> (Self, Rewind<B>) {
        let shared = Arc::new(Mutex::new(Shared {
            body: Box::pin(body),
            kept: Vec::new(),
            kept_len: 0,
            limit,
            overflowed: false,
            trailers: None,
            ended: false,
            generation: 0,
        }));
        (
            Self {
                shared: shared.clone(),
                generation: 0,
                pos: 0,
                trailers_sent: false,
            },
            Rewind { shared },
        )
    }
}

impl<B: Body> Rewind<B> {
    /// A body that yields the kept bytes, then the rest of the original
    /// body. `None` if more than `limit` bytes were polled. Any earlier
    /// `ReplayBody` from this pair stops yielding data.
    ///
    /// Drop the `Rewind` once the response head arrives, to free the kept
    /// bytes.
    pub fn rewind(&self) -> Option<ReplayBody<B>> {
        let mut s = lock(&self.shared);
        if s.overflowed {
            return None;
        }
        s.generation += 1;
        Some(ReplayBody {
            shared: self.shared.clone(),
            generation: s.generation,
            pos: 0,
            trailers_sent: false,
        })
    }

    /// True while a rewind is still possible.
    pub fn can_rewind(&self) -> bool {
        !lock(&self.shared).overflowed
    }
}

impl<B> Body for ReplayBody<B>
where
    B: Body,
    B::Error: Into<BoxError>,
{
    type Data = Bytes;
    type Error = BoxError;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, BoxError>>> {
        let this = &mut *self;
        let mut s = lock(&this.shared);
        if s.generation != this.generation {
            return Poll::Ready(Some(Err("body superseded by a rewind".into())));
        }
        if let Some(chunk) = s.kept.get(this.pos) {
            let chunk = chunk.clone();
            this.pos += 1;
            return Poll::Ready(Some(Ok(Frame::data(chunk))));
        }
        if s.ended {
            if !this.trailers_sent {
                this.trailers_sent = true;
                if let Some(t) = s.trailers.clone() {
                    return Poll::Ready(Some(Ok(Frame::trailers(t))));
                }
            }
            return Poll::Ready(None);
        }
        let frame = match s.body.as_mut().poll_frame(cx) {
            Poll::Pending => return Poll::Pending,
            Poll::Ready(None) => {
                s.ended = true;
                this.trailers_sent = true;
                return Poll::Ready(None);
            }
            Poll::Ready(Some(Err(e))) => return Poll::Ready(Some(Err(e.into()))),
            Poll::Ready(Some(Ok(frame))) => frame,
        };
        match frame.into_data() {
            Ok(mut data) => {
                let bytes = data.copy_to_bytes(data.remaining());
                if !s.overflowed {
                    if s.kept_len + bytes.len() <= s.limit {
                        s.kept_len += bytes.len();
                        s.kept.push(bytes.clone());
                        this.pos = s.kept.len();
                    } else {
                        s.overflowed = true;
                        s.kept = Vec::new();
                        s.kept_len = 0;
                    }
                }
                Poll::Ready(Some(Ok(Frame::data(bytes))))
            }
            Err(frame) => {
                let trailers = frame.into_trailers().unwrap_or_default();
                s.ended = true;
                s.trailers = Some(trailers.clone());
                this.trailers_sent = true;
                Poll::Ready(Some(Ok(Frame::trailers(trailers))))
            }
        }
    }

    fn is_end_stream(&self) -> bool {
        let s = lock(&self.shared);
        s.generation == self.generation
            && self.pos >= s.kept.len()
            && ((s.ended && self.trailers_sent)
                || (s.kept.is_empty() && !s.ended && s.body.is_end_stream()))
    }

    fn size_hint(&self) -> SizeHint {
        let s = lock(&self.shared);
        if self.pos == 0 && s.kept.is_empty() && !s.ended {
            s.body.size_hint()
        } else {
            SizeHint::default()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use http_body_util::{BodyExt, Full, StreamBody};

    #[tokio::test]
    async fn replays_what_was_sent_then_continues() {
        let chunks: Vec<Result<Frame<Bytes>, std::convert::Infallible>> = vec![
            Ok(Frame::data(Bytes::from_static(b"ab"))),
            Ok(Frame::data(Bytes::from_static(b"cd"))),
        ];
        let stream = StreamBody::new(futures_iter(chunks));
        let (mut first, rewind) = ReplayBody::new(stream, 16);
        let f = first.frame().await.unwrap().unwrap();
        assert_eq!(f.into_data().unwrap(), "ab");
        let second = rewind.rewind().unwrap();
        assert!(first.frame().await.unwrap().is_err(), "superseded");
        let all = second.collect().await.unwrap().to_bytes();
        assert_eq!(all, "abcd");
    }

    #[tokio::test]
    async fn overflow_disables_rewind() {
        let (body, rewind) = ReplayBody::new(Full::new(Bytes::from(vec![0u8; 100])), 10);
        assert_eq!(body.collect().await.unwrap().to_bytes().len(), 100);
        assert!(rewind.rewind().is_none());
    }

    fn futures_iter<T>(items: Vec<T>) -> impl futures_core::Stream<Item = T> {
        struct Iter<T>(std::vec::IntoIter<T>);
        impl<T> futures_core::Stream for Iter<T> {
            type Item = T;
            fn poll_next(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Option<T>> {
                Poll::Ready(self.0.next())
            }
        }
        impl<T> Unpin for Iter<T> {}
        Iter(items.into_iter())
    }
}
