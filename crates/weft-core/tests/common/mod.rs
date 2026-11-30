//! Test helpers: connected pairs, an echo server, and body builders.
#![allow(dead_code, unreachable_pub)]

use std::convert::Infallible;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Poll};

use bytes::Bytes;
use http_body::Frame;
use http_body_util::{BodyExt, Full, StreamBody};
use tokio::io::{AsyncRead, AsyncWrite, DuplexStream};
use weft_core::metrics::{Observer, StreamOutcome};
use weft_core::{Config, Handle, Incoming, Role, handshake};

/// Counts streams opened and closed, to check nothing leaks.
#[derive(Default)]
pub struct Counts {
    pub opened: AtomicUsize,
    pub closed: AtomicUsize,
}

impl Observer for Counts {
    fn stream_opened(&self, _local: bool) {
        self.opened.fetch_add(1, Ordering::Relaxed);
    }
    fn stream_closed(&self, outcome: StreamOutcome) {
        if outcome != StreamOutcome::Refused {
            self.closed.fetch_add(1, Ordering::Relaxed);
        }
    }
}

pub struct Pair {
    pub client: Handle,
    pub client_incoming: Incoming,
    pub server: Handle,
    pub server_incoming: Incoming,
    pub client_task: tokio::task::JoinHandle<Result<(), weft_core::Error>>,
    pub server_task: tokio::task::JoinHandle<Result<(), weft_core::Error>>,
}

/// A client and a server connected over an in-memory pipe.
pub async fn pair(server: Config, client: Config) -> Pair {
    let (a, b) = tokio::io::duplex(256 * 1024);
    pair_over(a, b, server, client).await
}

pub async fn pair_over<A, B>(server_io: A, client_io: B, server: Config, client: Config) -> Pair
where
    A: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    B: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    // Each side starts its driver as soon as its own handshake completes, as
    // an application would; with tiny transport buffers the other side may
    // still be finishing its writes.
    let s = tokio::spawn(async move {
        let (h, inc, conn) = handshake(server_io, Role::Server, server).await?;
        Ok::<_, weft_core::Error>((h, inc, tokio::spawn(conn)))
    });
    let c = tokio::spawn(async move {
        let (h, inc, conn) = handshake(client_io, Role::Client, client).await?;
        Ok::<_, weft_core::Error>((h, inc, tokio::spawn(conn)))
    });
    let (server, server_incoming, server_task) = s.await.unwrap().expect("server handshake");
    let (client, client_incoming, client_task) = c.await.unwrap().expect("client handshake");
    Pair {
        client,
        client_incoming,
        server,
        server_incoming,
        client_task,
        server_task,
    }
}

/// Answers every request with 200 and the request body; copies `content-type`.
pub fn spawn_echo(mut incoming: Incoming) -> tokio::task::JoinHandle<usize> {
    tokio::spawn(async move {
        let mut served = 0;
        while let Some(Ok(inbound)) = incoming.next().await {
            served += 1;
            tokio::spawn(async move {
                let (parts, body) = inbound.request.into_parts();
                let Ok(collected) = body.collect().await else {
                    return;
                };
                let trailers = collected.trailers().cloned();
                let data = collected.to_bytes();
                let mut res = http::Response::builder().status(200);
                if let Some(ct) = parts.headers.get("content-type") {
                    res = res.header("content-type", ct);
                }
                if let Some(t) = trailers {
                    let frames: Vec<Result<Frame<Bytes>, Infallible>> =
                        vec![Ok(Frame::data(data)), Ok(Frame::trailers(t))];
                    let body = StreamBody::new(iter(frames));
                    let _ = inbound
                        .responder
                        .send_response(res.body(body).unwrap())
                        .await;
                } else {
                    let _ = inbound
                        .responder
                        .send_response(res.body(Full::new(data)).unwrap())
                        .await;
                }
            });
        }
        served
    })
}

pub fn iter<T>(items: Vec<T>) -> impl futures_core::Stream<Item = T> + Send + Unpin + 'static
where
    T: Send + 'static,
{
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

pub fn text(n: usize) -> Bytes {
    let mut out = Vec::with_capacity(n);
    let mut i = 0u64;
    while out.len() < n {
        out.extend_from_slice(format!("line {i} of a compressible body\n").as_bytes());
        i += 1;
    }
    out.truncate(n);
    Bytes::from(out)
}

pub fn post(path: &str, body: Bytes) -> http::Request<Full<Bytes>> {
    http::Request::post(format!("http://test.example{path}"))
        .header("content-type", "text/plain")
        .body(Full::new(body))
        .unwrap()
}

pub fn get(path: &str) -> http::Request<http_body_util::Empty<Bytes>> {
    http::Request::get(format!("http://test.example{path}"))
        .body(http_body_util::Empty::new())
        .unwrap()
}

pub fn counted() -> (Arc<Counts>, Config) {
    let counts = Arc::new(Counts::default());
    let cfg = Config::builder().observer(counts.clone()).build().unwrap();
    (counts, cfg)
}

pub type Duplex = DuplexStream;

/// A peer that speaks raw frames, for protocol tests.
pub struct RawPeer {
    pub io: DuplexStream,
    pub rbuf: bytes::BytesMut,
    pub dec: weft_proto::FrameDecoder,
    pub hpack_enc: weft_proto::hpack::Encoder,
    pub hpack_dec: weft_proto::hpack::Decoder,
    pub peer_settings: weft_proto::Settings,
}

impl RawPeer {
    /// Exchanges prefaces and SETTINGS with the library on the other end.
    pub async fn connect(
        io: DuplexStream,
        settings: weft_proto::Settings,
        conn_window_update: u32,
    ) -> Self {
        use tokio::io::AsyncWriteExt;
        let mut io = io;
        let mut out = bytes::BytesMut::new();
        out.extend_from_slice(&weft_proto::frame::PREFACE);
        weft_proto::Frame::Settings(settings)
            .encode(&mut out)
            .unwrap();
        if conn_window_update > 0 {
            weft_proto::Frame::WindowUpdate {
                stream: weft_proto::StreamId::ZERO,
                increment: conn_window_update,
            }
            .encode(&mut out)
            .unwrap();
        }
        io.write_all(&out).await.unwrap();
        let mut peer = RawPeer {
            io,
            rbuf: bytes::BytesMut::new(),
            dec: weft_proto::FrameDecoder::new(16_777_215),
            hpack_enc: weft_proto::hpack::Encoder::new(4096, 4096),
            hpack_dec: weft_proto::hpack::Decoder::new(4096),
            peer_settings: weft_proto::Settings::default(),
        };
        loop {
            if weft_proto::frame::read_preface(&mut peer.rbuf).unwrap() {
                break;
            }
            peer.fill().await;
        }
        match peer.next_frame().await {
            Some(weft_proto::Frame::Settings(s)) => peer.peer_settings = s,
            other => panic!("expected SETTINGS, got {other:?}"),
        }
        peer
    }

    async fn fill(&mut self) -> bool {
        use tokio::io::AsyncReadExt;
        self.io.read_buf(&mut self.rbuf).await.unwrap_or(0) > 0
    }

    /// The next frame, or `None` at end of stream.
    pub async fn next_frame(&mut self) -> Option<weft_proto::Frame> {
        loop {
            if let Some(f) = self.dec.decode(&mut self.rbuf).unwrap() {
                return Some(f);
            }
            if !self.fill().await {
                return None;
            }
        }
    }

    /// Reads frames until `pred` matches one, returning it.
    pub async fn until(
        &mut self,
        mut pred: impl FnMut(&weft_proto::Frame) -> bool,
    ) -> Option<weft_proto::Frame> {
        while let Some(f) = self.next_frame().await {
            if pred(&f) {
                return Some(f);
            }
        }
        None
    }

    pub async fn send(&mut self, frames: &[weft_proto::Frame]) {
        use tokio::io::AsyncWriteExt;
        let mut out = bytes::BytesMut::new();
        for f in frames {
            f.encode(&mut out).unwrap();
        }
        self.io.write_all(&out).await.unwrap();
    }

    /// Like `send`, but ignores a transport the other side has closed.
    pub async fn send_lossy(&mut self, frames: &[weft_proto::Frame]) {
        use tokio::io::AsyncWriteExt;
        let mut out = bytes::BytesMut::new();
        for f in frames {
            f.encode(&mut out).unwrap();
        }
        let _ = self.io.write_all(&out).await;
    }

    /// A request HEADERS frame for `GET /` on `stream`.
    pub fn request(&mut self, stream: u32, end_stream: bool) -> weft_proto::Frame {
        let fields = vec![
            weft_proto::hpack::Field::new(":method", if end_stream { "GET" } else { "POST" }),
            weft_proto::hpack::Field::new(":scheme", "http"),
            weft_proto::hpack::Field::new(":path", "/raw"),
            weft_proto::hpack::Field::new(":authority", "raw.example"),
        ];
        let mut block = bytes::BytesMut::new();
        self.hpack_enc.encode(&fields, &mut block);
        weft_proto::Frame::Headers {
            stream: weft_proto::StreamId::new(stream).unwrap(),
            end_stream,
            tunnel: false,
            prefix: weft_proto::HeadersPrefix {
                kind: 0,
                http_version: 2,
                body_codec: 0,
            },
            block: block.freeze(),
        }
    }
}

pub fn goaway_code(f: &weft_proto::Frame) -> Option<weft_proto::ErrorCode> {
    match f {
        weft_proto::Frame::GoAway { code, .. } => Some(*code),
        _ => None,
    }
}
