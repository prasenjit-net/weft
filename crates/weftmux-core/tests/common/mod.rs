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
use weftmux_core::metrics::{Observer, StreamOutcome};
use weftmux_core::{Config, Handle, Incoming, Role, handshake};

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
    pub client_task: tokio::task::JoinHandle<Result<(), weftmux_core::Error>>,
    pub server_task: tokio::task::JoinHandle<Result<(), weftmux_core::Error>>,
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
        Ok::<_, weftmux_core::Error>((h, inc, tokio::spawn(conn)))
    });
    let c = tokio::spawn(async move {
        let (h, inc, conn) = handshake(client_io, Role::Client, client).await?;
        Ok::<_, weftmux_core::Error>((h, inc, tokio::spawn(conn)))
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
    pub dec: weftmux_proto::FrameDecoder,
    pub hpack_enc: weftmux_proto::hpack::Encoder,
    pub hpack_dec: weftmux_proto::hpack::Decoder,
    pub peer_settings: weftmux_proto::Settings,
}

impl RawPeer {
    /// Exchanges prefaces and SETTINGS with the library on the other end.
    pub async fn connect(
        io: DuplexStream,
        settings: weftmux_proto::Settings,
        conn_window_update: u32,
    ) -> Self {
        use tokio::io::AsyncWriteExt;
        let mut io = io;
        let mut out = bytes::BytesMut::new();
        out.extend_from_slice(&weftmux_proto::frame::PREFACE);
        weftmux_proto::Frame::Settings(settings)
            .encode(&mut out)
            .unwrap();
        if conn_window_update > 0 {
            weftmux_proto::Frame::WindowUpdate {
                stream: weftmux_proto::StreamId::ZERO,
                increment: conn_window_update,
            }
            .encode(&mut out)
            .unwrap();
        }
        io.write_all(&out).await.unwrap();
        let mut peer = RawPeer {
            io,
            rbuf: bytes::BytesMut::new(),
            dec: weftmux_proto::FrameDecoder::new(16_777_215),
            hpack_enc: weftmux_proto::hpack::Encoder::new(4096, 4096),
            hpack_dec: weftmux_proto::hpack::Decoder::new(4096),
            peer_settings: weftmux_proto::Settings::default(),
        };
        loop {
            if weftmux_proto::frame::read_preface(&mut peer.rbuf).unwrap() {
                break;
            }
            peer.fill().await;
        }
        match peer.next_frame().await {
            Some(weftmux_proto::Frame::Settings(s)) => peer.peer_settings = s,
            other => panic!("expected SETTINGS, got {other:?}"),
        }
        peer
    }

    async fn fill(&mut self) -> bool {
        use tokio::io::AsyncReadExt;
        self.io.read_buf(&mut self.rbuf).await.unwrap_or(0) > 0
    }

    /// The next frame, or `None` at end of stream.
    pub async fn next_frame(&mut self) -> Option<weftmux_proto::Frame> {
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
        mut pred: impl FnMut(&weftmux_proto::Frame) -> bool,
    ) -> Option<weftmux_proto::Frame> {
        while let Some(f) = self.next_frame().await {
            if pred(&f) {
                return Some(f);
            }
        }
        None
    }

    pub async fn send(&mut self, frames: &[weftmux_proto::Frame]) {
        use tokio::io::AsyncWriteExt;
        let mut out = bytes::BytesMut::new();
        for f in frames {
            f.encode(&mut out).unwrap();
        }
        self.io.write_all(&out).await.unwrap();
    }

    /// Like `send`, but ignores a transport the other side has closed.
    pub async fn send_lossy(&mut self, frames: &[weftmux_proto::Frame]) {
        use tokio::io::AsyncWriteExt;
        let mut out = bytes::BytesMut::new();
        for f in frames {
            f.encode(&mut out).unwrap();
        }
        let _ = self.io.write_all(&out).await;
    }

    /// A request HEADERS frame for `GET /` on `stream`.
    pub fn request(&mut self, stream: u32, end_stream: bool) -> weftmux_proto::Frame {
        let fields = vec![
            weftmux_proto::hpack::Field::new(":method", if end_stream { "GET" } else { "POST" }),
            weftmux_proto::hpack::Field::new(":scheme", "http"),
            weftmux_proto::hpack::Field::new(":path", "/raw"),
            weftmux_proto::hpack::Field::new(":authority", "raw.example"),
        ];
        let mut block = bytes::BytesMut::new();
        self.hpack_enc.encode(&fields, &mut block);
        weftmux_proto::Frame::Headers {
            stream: weftmux_proto::StreamId::new(stream).unwrap(),
            end_stream,
            tunnel: false,
            prefix: weftmux_proto::HeadersPrefix {
                kind: 0,
                http_version: 2,
                body_codec: 0,
            },
            block: block.freeze(),
        }
    }
}

pub fn goaway_code(f: &weftmux_proto::Frame) -> Option<weftmux_proto::ErrorCode> {
    match f {
        weftmux_proto::Frame::GoAway { code, .. } => Some(*code),
        _ => None,
    }
}

/// The library as server, a raw client on the other end.
pub async fn server_with_raw_client(
    cfg: Config,
) -> (
    RawPeer,
    Incoming,
    tokio::task::JoinHandle<Result<(), weftmux_core::Error>>,
    weftmux_core::Handle,
) {
    let (a, b) = tokio::io::duplex(256 * 1024);
    let (lib, raw) = tokio::join!(
        handshake(a, Role::Server, cfg),
        RawPeer::connect(b, weftmux_proto::Settings::default(), 0)
    );
    let (handle, incoming, conn) = lib.unwrap();
    (raw, incoming, tokio::spawn(conn), handle)
}

pub fn answer_all(mut incoming: Incoming) {
    tokio::spawn(async move {
        while let Some(Ok(inbound)) = incoming.next().await {
            tokio::spawn(async move {
                let _ = inbound.request.into_body().collect().await;
                let _ = inbound
                    .responder
                    .send_response(http::Response::new(Full::new(Bytes::from_static(b"ok"))))
                    .await;
            });
        }
    });
}

/// The library as server; the raw client advertises `settings` and adds
/// `conn_window_update` to the connection window.
pub async fn server_with_client(
    cfg: Config,
    settings: weftmux_proto::Settings,
    conn_window_update: u32,
) -> (RawPeer, Incoming) {
    let (a, b) = tokio::io::duplex(256 * 1024);
    let (lib, raw) = tokio::join!(
        handshake(a, Role::Server, cfg),
        RawPeer::connect(b, settings, conn_window_update)
    );
    let (_handle, incoming, conn) = lib.unwrap();
    tokio::spawn(conn);
    (raw, incoming)
}

/// Answers every request with `size` bytes of `content_type`, made 16 KiB
/// at a time as the driver pulls them, like a file being streamed. Text
/// types get compressible lines; anything else gets noise.
pub fn answer_lazily(mut incoming: Incoming, content_type: &'static str, size: usize) {
    tokio::spawn(async move {
        while let Some(Ok(inbound)) = incoming.next().await {
            tokio::spawn(async move {
                let res = http::Response::builder()
                    .header("content-type", content_type)
                    .body(StreamBody::new(Chunks {
                        left: size,
                        text: content_type.starts_with("text/"),
                    }))
                    .unwrap();
                let _ = inbound.responder.send_response(res).await;
            });
        }
    });
}

/// `left` bytes in fresh 16 KiB chunks: text lines or noise.
pub struct Chunks {
    pub left: usize,
    pub text: bool,
}

impl futures_core::Stream for Chunks {
    type Item = Result<Frame<Bytes>, Infallible>;
    fn poll_next(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if self.left == 0 {
            return Poll::Ready(None);
        }
        let n = self.left.min(16 * 1024);
        self.left -= n;
        let chunk = if self.text {
            text(n)
        } else {
            let noise: Vec<u8> = (0..n as u32)
                .map(|i| (i.wrapping_mul(2_654_435_761) >> 24) as u8)
                .collect();
            Bytes::from(noise)
        };
        Poll::Ready(Some(Ok(Frame::data(chunk))))
    }
}
