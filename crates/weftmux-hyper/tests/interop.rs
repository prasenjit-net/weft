//! Interop: real hyper on both ends.
//!
//! browser (hyper client) → edge (hyper server + Forwarder) → Weft →
//! UpstreamProxy → upstream (hyper server). Responses must arrive as the
//! upstream sent them.

use std::convert::Infallible;
use std::net::SocketAddr;
use std::time::Duration;

use bytes::Bytes;
use http::{HeaderMap, Request, Response, StatusCode};
use http_body::Frame;
use http_body_util::combinators::BoxBody;
use http_body_util::{BodyExt, Empty, Full, StreamBody};
use hyper::body::Incoming as HyperBody;
use hyper::client::conn::http1::SendRequest;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use weftmux_core::{Config, Role, handshake};
use weftmux_hyper::{Forwarder, UpstreamProxy};

type TestBody = BoxBody<Bytes, Infallible>;

fn full(b: impl Into<Bytes>) -> TestBody {
    Full::new(b.into()).boxed()
}

fn text(n: usize) -> Bytes {
    let mut out = Vec::with_capacity(n);
    let mut i = 0;
    while out.len() < n {
        out.extend_from_slice(format!("event {i}: something happened\n").as_bytes());
        i += 1;
    }
    out.truncate(n);
    Bytes::from(out)
}

fn chunks(items: Vec<Result<Frame<Bytes>, Infallible>>) -> TestBody {
    struct Iter(std::vec::IntoIter<Result<Frame<Bytes>, Infallible>>);
    impl futures_core::Stream for Iter {
        type Item = Result<Frame<Bytes>, Infallible>;
        fn poll_next(
            mut self: std::pin::Pin<&mut Self>,
            _: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Option<Self::Item>> {
            std::task::Poll::Ready(self.0.next())
        }
    }
    StreamBody::new(Iter(items.into_iter())).boxed()
}

/// The upstream application.
async fn upstream(req: Request<HyperBody>) -> Result<Response<TestBody>, Infallible> {
    let path = req.uri().path().to_owned();
    Ok(match path.as_str() {
        "/echo" => {
            let ct = req.headers().get("content-type").cloned();
            let collected = req.into_body().collect().await.unwrap();
            let trailers = collected.trailers().cloned();
            let data = collected.to_bytes();
            let mut res = Response::builder().status(200);
            if let Some(ct) = ct {
                res = res.header("content-type", ct);
            }
            let body = match trailers {
                Some(t) => chunks(vec![Ok(Frame::data(data)), Ok(Frame::trailers(t))]),
                None => full(data),
            };
            res.body(body).unwrap()
        }
        "/host" => {
            let host = req
                .headers()
                .get("host")
                .map(|h| h.to_str().unwrap().to_owned())
                .unwrap_or_default();
            Response::new(full(host))
        }
        "/hello" => Response::builder()
            .header("content-type", "text/plain")
            .body(full("hello"))
            .unwrap(),
        "/empty" => Response::builder()
            .status(204)
            .body(full(Bytes::new()))
            .unwrap(),
        "/early" => {
            // Answer at once, without waiting for the upload. Like a
            // well-behaved server, keep reading in the background so closing
            // the socket does not reset the connection and lose the answer.
            tokio::spawn(async move {
                let _ = req.into_body().collect().await;
            });
            Response::builder()
                .status(413)
                .body(full("too large"))
                .unwrap()
        }
        "/trailers" => {
            let mut t = HeaderMap::new();
            t.insert("grpc-status", "0".parse().unwrap());
            t.insert("grpc-message", "ok".parse().unwrap());
            // hyper's HTTP/1.1 server sends only the trailers it was told about.
            Response::builder()
                .header("content-type", "application/grpc")
                .header("trailer", "grpc-status, grpc-message")
                .body(chunks(vec![
                    Ok(Frame::data(Bytes::from_static(b"payload"))),
                    Ok(Frame::trailers(t)),
                ]))
                .unwrap()
        }
        "/stream" => {
            let (tx, rx) = tokio::sync::mpsc::channel::<Result<Frame<Bytes>, Infallible>>(4);
            tokio::spawn(async move {
                let _ = tx
                    .send(Ok(Frame::data(Bytes::from_static(b"data: first\n\n"))))
                    .await;
                tokio::time::sleep(Duration::from_millis(1500)).await;
                let _ = tx
                    .send(Ok(Frame::data(Bytes::from_static(b"data: second\n\n"))))
                    .await;
            });
            let body = StreamBody::new(ReceiverStream(rx)).boxed();
            Response::builder()
                .header("content-type", "text/event-stream")
                .body(body)
                .unwrap()
        }
        "/ws" => {
            if req.headers().get("upgrade").map(|v| v.as_bytes()) != Some(b"echo") {
                return Ok(Response::builder()
                    .status(400)
                    .body(full("expected Upgrade: echo"))
                    .unwrap());
            }
            let on_upgrade = hyper::upgrade::on(req);
            tokio::spawn(async move {
                let mut io = TokioIo::new(on_upgrade.await.unwrap());
                let mut buf = [0u8; 4096];
                loop {
                    let n = io.read(&mut buf).await.unwrap_or(0);
                    if n == 0 {
                        break;
                    }
                    io.write_all(&buf[..n]).await.unwrap();
                }
                let _ = io.shutdown().await;
            });
            Response::builder()
                .status(101)
                .header("upgrade", "echo")
                .header("connection", "upgrade")
                .header("x-upstream", "accepted")
                .body(full(Bytes::new()))
                .unwrap()
        }
        _ => Response::builder()
            .status(404)
            .body(full("not found"))
            .unwrap(),
    })
}

struct ReceiverStream<T>(tokio::sync::mpsc::Receiver<T>);
impl<T> futures_core::Stream for ReceiverStream<T> {
    type Item = T;
    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<T>> {
        self.0.poll_recv(cx)
    }
}

async fn listen<F>(serve: F) -> SocketAddr
where
    F: Fn(TcpStream) + Send + 'static,
{
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            serve(stream);
        }
    });
    addr
}

struct Stack {
    edge: SocketAddr,
    echo: SocketAddr,
    forwarder: Forwarder,
}

/// Starts upstream, a TCP echo server, the Weft pair, and the edge.
async fn stack() -> Stack {
    let upstream_addr = listen(|stream| {
        tokio::spawn(async move {
            let _ = hyper::server::conn::http1::Builder::new()
                .serve_connection(TokioIo::new(stream), service_fn(upstream))
                .with_upgrades()
                .await;
        });
    })
    .await;
    let echo = listen(|mut stream| {
        tokio::spawn(async move {
            let (mut r, mut w) = stream.split();
            let _ = tokio::io::copy(&mut r, &mut w).await;
            let _ = w.shutdown().await;
        });
    })
    .await;

    let (a, b) = tokio::io::duplex(1024 * 1024);
    let (edge_side, origin_side) = tokio::join!(
        handshake(a, Role::Server, Config::default()),
        handshake(b, Role::Client, Config::default())
    );
    let (edge_handle, _edge_incoming, edge_conn) = edge_side.unwrap();
    let (_origin_handle, origin_incoming, origin_conn) = origin_side.unwrap();
    tokio::spawn(edge_conn);
    tokio::spawn(origin_conn);
    tokio::spawn(
        UpstreamProxy::new(upstream_addr.to_string())
            .allow_connect(true)
            .serve(origin_incoming),
    );

    let forwarder = Forwarder::new(edge_handle);
    let f = forwarder.clone();
    let edge = listen(move |stream| {
        let f = f.clone();
        tokio::spawn(async move {
            let _ = hyper::server::conn::http1::Builder::new()
                .serve_connection(TokioIo::new(stream), f)
                .with_upgrades()
                .await;
        });
    })
    .await;
    Stack {
        edge,
        echo,
        forwarder,
    }
}

async fn browser(addr: SocketAddr) -> SendRequest<TestBody> {
    let stream = TcpStream::connect(addr).await.unwrap();
    let (sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
        .await
        .unwrap();
    tokio::spawn(conn.with_upgrades());
    sender
}

fn req(method: &str, path: &str, body: TestBody) -> Request<TestBody> {
    Request::builder()
        .method(method)
        .uri(path)
        .header("host", "app.example")
        .body(body)
        .unwrap()
}

#[tokio::test]
async fn get_keeps_the_original_host() {
    let s = stack().await;
    let mut b = browser(s.edge).await;
    let res = b
        .send_request(req("GET", "/host", full(Bytes::new())))
        .await
        .unwrap();
    assert_eq!(res.status(), 200);
    assert_eq!(
        res.into_body().collect().await.unwrap().to_bytes(),
        "app.example"
    );
}

#[tokio::test]
async fn large_bodies_round_trip() {
    let s = stack().await;
    let mut b = browser(s.edge).await;
    let body = text(3_000_000);
    let mut r = req("POST", "/echo", full(body.clone()));
    r.headers_mut()
        .insert("content-type", "text/plain".parse().unwrap());
    let res = b.send_request(r).await.unwrap();
    assert_eq!(res.headers()["content-type"], "text/plain");
    assert_eq!(res.into_body().collect().await.unwrap().to_bytes(), body);

    let binary = Bytes::from(
        (0..2_000_000u64)
            .map(|i| (i * 7919 % 251) as u8)
            .collect::<Vec<_>>(),
    );
    let mut r = req("POST", "/echo", full(binary.clone()));
    r.headers_mut()
        .insert("content-type", "application/octet-stream".parse().unwrap());
    let res = b.send_request(r).await.unwrap();
    assert_eq!(res.into_body().collect().await.unwrap().to_bytes(), binary);
}

#[tokio::test]
async fn head_and_no_content() {
    let s = stack().await;
    let mut b = browser(s.edge).await;
    let res = b
        .send_request(req("HEAD", "/hello", full(Bytes::new())))
        .await
        .unwrap();
    assert_eq!(res.status(), 200);
    assert_eq!(res.headers()["content-length"], "5");
    assert!(
        res.into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .is_empty()
    );
    let res = b
        .send_request(req("GET", "/empty", full(Bytes::new())))
        .await
        .unwrap();
    assert_eq!(res.status(), 204);
    assert!(
        res.into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .is_empty()
    );
}

#[tokio::test]
async fn early_413_without_reading_the_upload() {
    let s = stack().await;
    let mut b = browser(s.edge).await;
    let upload = full(Bytes::from(vec![7u8; 8 * 1024 * 1024]));
    let res = tokio::time::timeout(
        Duration::from_secs(20),
        b.send_request(req("POST", "/early", upload)),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(res.status(), 413);
    assert_eq!(
        res.into_body().collect().await.unwrap().to_bytes(),
        "too large"
    );
}

#[tokio::test]
async fn response_trailers_arrive() {
    let s = stack().await;
    let mut b = browser(s.edge).await;
    let mut r = req("GET", "/trailers", full(Bytes::new()));
    r.headers_mut().insert("te", "trailers".parse().unwrap());
    let res = b.send_request(r).await.unwrap();
    let collected = res.into_body().collect().await.unwrap();
    let trailers = collected.trailers().cloned().expect("trailers");
    assert_eq!(trailers["grpc-status"], "0");
    assert_eq!(trailers["grpc-message"], "ok");
    assert_eq!(collected.to_bytes(), "payload");
}

#[tokio::test]
async fn streaming_responses_are_not_held_back() {
    let s = stack().await;
    let mut b = browser(s.edge).await;
    let res = b
        .send_request(req("GET", "/stream", full(Bytes::new())))
        .await
        .unwrap();
    assert_eq!(res.headers()["content-type"], "text/event-stream");
    let mut body = res.into_body();
    // The upstream waits 1.5 s before its second event; the first must not
    // wait for it, even though the body is compressed.
    let first = tokio::time::timeout(Duration::from_millis(700), body.frame())
        .await
        .expect("first event in time");
    let first = first.unwrap().unwrap().into_data().unwrap();
    assert_eq!(first, "data: first\n\n");
    let rest = body.collect().await.unwrap().to_bytes();
    assert_eq!(rest, "data: second\n\n");
}

#[tokio::test]
async fn websocket_style_upgrade() {
    let s = stack().await;
    let mut b = browser(s.edge).await;
    let mut r = req("GET", "/ws", Empty::new().boxed());
    r.headers_mut().insert("upgrade", "echo".parse().unwrap());
    r.headers_mut()
        .insert("connection", "upgrade".parse().unwrap());
    let res = b.send_request(r).await.unwrap();
    assert_eq!(res.status(), 101);
    assert_eq!(res.headers()["upgrade"], "echo");
    assert_eq!(res.headers()["connection"], "upgrade");
    assert_eq!(res.headers()["x-upstream"], "accepted");
    let mut io = TokioIo::new(hyper::upgrade::on(res).await.unwrap());
    io.write_all(b"ping over weft").await.unwrap();
    let mut buf = [0u8; 14];
    io.read_exact(&mut buf).await.unwrap();
    assert_eq!(&buf, b"ping over weft");
    io.shutdown().await.unwrap();
    let mut rest = Vec::new();
    io.read_to_end(&mut rest).await.unwrap();
    assert!(rest.is_empty());
}

#[tokio::test]
async fn connect_tunnel_with_half_close() {
    let s = stack().await;
    let mut b = browser(s.edge).await;
    let r = Request::builder()
        .method("CONNECT")
        .uri(s.echo.to_string())
        .body(Empty::new().boxed())
        .unwrap();
    let res = b.send_request(r).await.unwrap();
    assert_eq!(res.status(), 200);
    let mut io = TokioIo::new(hyper::upgrade::on(res).await.unwrap());
    let payload = text(500_000);
    io.write_all(&payload).await.unwrap();
    io.shutdown().await.unwrap();
    let mut got = Vec::new();
    tokio::time::timeout(Duration::from_secs(10), io.read_to_end(&mut got))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(got.len(), payload.len());
    assert!(got == payload);
}

#[tokio::test]
async fn unknown_routes_pass_through() {
    let s = stack().await;
    let mut b = browser(s.edge).await;
    let res = b
        .send_request(req("GET", "/nope", full(Bytes::new())))
        .await
        .unwrap();
    assert_eq!(res.status(), 404);
}

#[tokio::test]
async fn a_closed_weft_connection_answers_502() {
    let s = stack().await;
    // A forwarder whose only connection has already shut down.
    let (a, b) = tokio::io::duplex(64 * 1024);
    let (x, y) = tokio::join!(
        handshake(a, Role::Server, Config::default()),
        handshake(b, Role::Client, Config::default())
    );
    let (h, _i, conn) = x.unwrap();
    let (_h2, _i2, conn2) = y.unwrap();
    let t1 = tokio::spawn(conn);
    let t2 = tokio::spawn(conn2);
    h.graceful_shutdown();
    let _ = t1.await;
    let _ = t2.await;
    let dead = Forwarder::new(h);
    let res = dead
        .forward(
            Request::get("http://app.example/")
                .body(Empty::<Bytes>::new())
                .unwrap(),
        )
        .await;
    assert_eq!(res.status(), StatusCode::BAD_GATEWAY);
    let _ = s.forwarder;
}
