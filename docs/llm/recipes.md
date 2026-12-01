# weftmux recipes

Complete, compilable programs for the common jobs. Every block in this file is compiled, and the ones not marked `no_run` are run, against the current crates. Copy the closest one and change it; don't build up from the signatures alone.

Imports use the individual crates (`weftmux_core`, `weftmux_hyper`, `weftmux_cluster`). With the umbrella crate, swap the paths as shown in [concepts.md](concepts.md#crates-and-features).

Contents:

1. [Dependencies](#1-dependencies)
2. [Two peers in one process (also: how to test)](#2-two-peers-in-one-process)
3. [Public edge: browsers in, Weft out](#3-public-edge-browsers-in-weft-out)
4. [Origin agent behind NAT: dial out, proxy to a local service](#4-origin-agent-behind-nat)
5. [Origin agent answering with your own axum or tower app](#5-origin-agent-answering-with-your-own-app)
6. [Sending requests yourself, with retry](#6-sending-requests-yourself-with-retry)
7. [Streaming bodies, trailers, and 103 Early Hints](#7-streaming-bodies-trailers-and-103-early-hints)
8. [Tunnels without hyper: CONNECT and Upgrade](#8-tunnels-without-hyper)
9. [Configuration, memory budget, and metrics](#9-configuration-memory-budget-and-metrics)
10. [A cluster in one process](#10-a-cluster-in-one-process)

## 1. Dependencies

The crates are published as a pre-release, so name the version exactly; `"0.1"` does not match `0.1.0-alpha.1`.

```toml
[dependencies]
weftmux-core = "0.1.0-alpha.1"
weftmux-hyper = "0.1.0-alpha.1"      # edge Forwarder, origin UpstreamProxy / serve
# weftmux-cluster = "0.1.0-alpha.1"  # only for multi-node clusters
tokio = { version = "1", features = ["rt-multi-thread", "macros", "net", "io-util", "time"] }
http = "1"
bytes = "1"
http-body = "1"
http-body-util = "0.1"
hyper = { version = "1", features = ["http1", "server"] }   # the browser-facing server at the edge
hyper-util = { version = "0.1", features = ["tokio"] }      # TokioIo
```

Rust 1.88 or later. The library runs only on tokio.

## 2. Two peers in one process

Both ends of a connection over an in-memory pipe. This is also the pattern for unit tests: `tokio::io::duplex` stands in for TCP or TLS, and both handshakes must run at the same time (`tokio::join!` or a spawned task), because each one waits for the other's SETTINGS.

```rust
use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use weftmux_core::{Config, Error, Role, handshake};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let (edge_io, origin_io) = tokio::io::duplex(64 * 1024);

    // Run both handshakes concurrently. Awaiting one, then the other, would
    // wait for `handshake_timeout` (10 s) and fail.
    let (edge, origin) = tokio::join!(
        handshake(edge_io, Role::Server, Config::default()),   // accepted the transport
        handshake(origin_io, Role::Client, Config::default()), // dialed it
    );
    let (edge, _edge_incoming, edge_conn) = edge?;
    let (_origin_handle, mut incoming, origin_conn) = origin?;

    // The Connection futures do all the I/O. Spawn them, or nothing moves.
    tokio::spawn(edge_conn);
    tokio::spawn(origin_conn);

    // The origin answers what the edge sends. One task per request, so a slow
    // request does not hold up the others.
    let server = tokio::spawn(async move {
        while let Some(inbound) = incoming.next().await {
            let inbound = inbound?; // Err once if the connection failed, then None
            tokio::spawn(async move {
                let (parts, body) = inbound.request.into_parts();
                let received = body.collect().await?.to_bytes(); // reading returns credit
                let text = format!("{} {} got {} bytes", parts.method, parts.uri.path(), received.len());
                inbound
                    .responder
                    .send_response(http::Response::new(Full::new(Bytes::from(text))))
                    .await
            });
        }
        Ok::<_, Error>(())
    });

    // The edge sends. Either side may send; here only the edge does.
    let req = http::Request::post("http://app.example/upload")
        .header("content-type", "text/plain")
        .body(Full::new(Bytes::from_static(b"hello")))?;
    let res = edge.send_request(req).await?;
    assert_eq!(res.status(), 200);
    let body = res.into_body().collect().await?.to_bytes();
    assert_eq!(body, "POST /upload got 5 bytes");

    // Two-phase GOAWAY: in-flight streams finish, then the transport closes.
    edge.graceful_shutdown();
    edge.closed().await;
    server.await??;
    Ok(())
}
```

## 3. Public edge: browsers in, Weft out

The public server. Origin agents dial in on one port; browsers connect on another, and `Forwarder` sends each browser request over a Weft connection. Requests go to the newest connection that is not draining, and a refused request is retried once on the next one.

```rust,no_run
use std::sync::{Arc, Mutex};

use hyper_util::rt::TokioIo;
use tokio::net::TcpListener;
use weftmux_core::{Config, Handle, Role, handshake};
use weftmux_hyper::Forwarder;

#[tokio::main]
async fn main() -> std::io::Result<()> {
    // Your registry of origin connections. Routing is the caller's job.
    let origins: Arc<Mutex<Vec<Handle>>> = Arc::default();

    // Origin agents dial in here. Production: wrap each TcpStream in TLS with
    // client certificates before `handshake`; the library authenticates nobody.
    let weft = TcpListener::bind("0.0.0.0:7000").await?;
    let registry = origins.clone();
    tokio::spawn(async move {
        while let Ok((tcp, peer)) = weft.accept().await {
            let registry = registry.clone();
            tokio::spawn(async move {
                // `_incoming` is dropped: requests the origin opens toward the
                // edge are refused with REFUSED_STREAM. Keep it to serve them.
                let (handle, _incoming, conn) =
                    match handshake(tcp, Role::Server, Config::default()).await {
                        Ok(parts) => parts,
                        Err(e) => return eprintln!("handshake with {peer} failed: {e}"),
                    };
                registry.lock().unwrap().push(handle);
                let result = conn.await; // runs until the connection ends
                registry.lock().unwrap().retain(|h| !h.is_closed());
                eprintln!("origin {peer} gone: {result:?}");
            });
        }
    });

    // Best first: newest connection, skipping ones that are shutting down.
    let forwarder = Forwarder::with_router(move |_parts: &http::request::Parts| {
        origins
            .lock()
            .unwrap()
            .iter()
            .rev()
            .filter(|h| !h.is_draining())
            .cloned()
            .collect::<Vec<Handle>>()
    });

    let browsers = TcpListener::bind("0.0.0.0:8080").await?;
    loop {
        let (tcp, _) = browsers.accept().await?;
        let forwarder = forwarder.clone();
        tokio::spawn(async move {
            let _ = hyper::server::conn::http1::Builder::new()
                .serve_connection(TokioIo::new(tcp), forwarder)
                .with_upgrades() // required for WebSocket and other Upgrade tunnels
                .await;
        });
    }
}
```

To route by host or path, look at `parts.uri` or `parts.headers` in the router and return the matching handles. An empty list answers 502.

## 4. Origin agent behind NAT

Runs next to the private service. It dials the edge, answers every inbound request by proxying it to `127.0.0.1:3000` (WebSockets included), and reconnects. When the edge starts a graceful shutdown it dials the replacement at once, while in-flight requests finish on the old connection (make-before-break). `weftmux-core` never reconnects by itself; this loop is how you do it.

```rust,no_run
use std::time::Duration;

use tokio::net::TcpStream;
use weftmux_core::{Config, Role, handshake};
use weftmux_hyper::UpstreamProxy;

#[tokio::main]
async fn main() {
    let edge = "edge.example.net:7000";
    let proxy = UpstreamProxy::new("127.0.0.1:3000"); // host:port of an HTTP/1.1 server
    let mut backoff = Duration::from_millis(250);
    loop {
        // Production: TLS with this agent's client certificate goes here.
        let connected = async {
            let tcp = TcpStream::connect(edge).await?;
            handshake(tcp, Role::Client, Config::default()).await
        };
        let (handle, incoming, conn) = match connected.await {
            Ok(parts) => parts,
            Err(e) => {
                eprintln!("connect failed: {e}; retrying in {backoff:?}");
                tokio::time::sleep(backoff).await;
                backoff = (backoff * 2).min(Duration::from_secs(30));
                continue;
            }
        };
        backoff = Duration::from_millis(250);
        tokio::spawn(conn);
        tokio::spawn(proxy.clone().serve(incoming)); // one task per request inside
        handle.draining().await; // the edge (or we) started shutting down
    }
}
```

`UpstreamProxy` refuses CONNECT with 403 unless you call `.allow_connect(true)`; a client that dials whatever it is asked to is an open proxy.

## 5. Origin agent answering with your own app

Instead of proxying to a separate process, answer requests in-process with any tower service whose request body is `weftmux_core::RecvBody`. An `axum::Router` qualifies. This example runs both ends in one process to show the request reaching the router.

```rust
use bytes::Bytes;
use http_body_util::{BodyExt, Empty};
use weftmux_core::{Config, Role, handshake};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let app = axum::Router::new()
        .route("/hello", axum::routing::get(|| async { "hello from axum" }));

    let (edge_io, origin_io) = tokio::io::duplex(64 * 1024);
    let (edge, origin) = tokio::join!(
        handshake(edge_io, Role::Server, Config::default()),
        handshake(origin_io, Role::Client, Config::default()),
    );
    let (edge, _, edge_conn) = edge?;
    let (_, incoming, origin_conn) = origin?;
    tokio::spawn(edge_conn);
    tokio::spawn(origin_conn);

    // On the origin: answer every request with the router, one task each,
    // until the connection ends. Tunnel requests get 501.
    tokio::spawn(weftmux_hyper::serve(incoming, app));

    let req = http::Request::get("http://app.example/hello").body(Empty::<Bytes>::new())?;
    let res = edge.send_request(req).await?;
    assert_eq!(res.status(), 200);
    assert_eq!(res.into_body().collect().await?.to_bytes(), "hello from axum");
    Ok(())
}
```

Without axum, `tower::service_fn` works the same way:

```rust,no_run
use std::convert::Infallible;

use bytes::Bytes;
use http_body_util::Full;
use weftmux_core::{Incoming, RecvBody};

async fn answer(incoming: Incoming) {
    let service = tower::service_fn(|req: http::Request<RecvBody>| async move {
        let text = format!("you asked for {}", req.uri().path());
        Ok::<_, Infallible>(http::Response::new(Full::new(Bytes::from(text))))
    });
    weftmux_hyper::serve(incoming, service).await;
}
```

## 6. Sending requests yourself, with retry

`Forwarder` already does this for hyper servers. Write it yourself only when you call `Handle::send_request` directly. A retry is safe only when the error is retryable (the peer cannot have acted on the request), and the body must come from `Rewind::rewind`, because part of it may already have been sent.

```rust
use weftmux_core::{BoxError, Error, Handle, RecvBody, ReplayBody};

/// Sends `req` on the first handle, then on the next ones while the failure
/// is retryable and the body can be replayed.
async fn send_with_retry<B>(
    handles: &[Handle],
    req: http::Request<B>,
) -> Result<http::Response<RecvBody>, Error>
where
    B: http_body::Body + Send + 'static,
    B::Data: Send,
    B::Error: Into<BoxError>,
{
    let (parts, body) = req.into_parts();
    // Keep up to 64 KiB of the body for a replay; a larger body cannot be retried.
    let (body, rewind) = ReplayBody::new(body, 64 * 1024);
    let mut req = http::Request::from_parts(parts, body);
    let mut handles = handles.iter();
    let Some(mut handle) = handles.next() else {
        return Err(Error::Closed { retryable: true });
    };
    loop {
        let err = match handle.send_request(req).await {
            Ok(res) => return Ok(res), // drop `rewind` now to free the kept bytes
            Err(err) => err,
        };
        let replay = if err.is_retryable() { rewind.rewind() } else { None };
        let (Some(body), Some(next)) = (replay, handles.next()) else {
            return Err(err.into_error());
        };
        // A retryable SendError hands the request head back.
        let Some(parts) = err.into_head() else {
            return Err(Error::Closed { retryable: true });
        };
        req = http::Request::from_parts(parts, body);
        handle = next;
    }
}
# fn main() {}
```

## 7. Streaming bodies, trailers, and 103 Early Hints

Bodies are any `http_body::Body`, so streaming, trailers, and unknown lengths work in both directions. Informational responses (1xx other than 101) arrive through an `OnInformational` callback in the request's extensions.

```rust
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use http::HeaderMap;
use http_body_util::{BodyExt, Empty, Full};
use weftmux_core::ext::OnInformational;
use weftmux_core::{Config, Role, handshake};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let (a, b) = tokio::io::duplex(64 * 1024);
    let (edge, origin) = tokio::join!(
        handshake(a, Role::Server, Config::default()),
        handshake(b, Role::Client, Config::default()),
    );
    let (edge, _, edge_conn) = edge?;
    let (_, mut incoming, origin_conn) = origin?;
    tokio::spawn(edge_conn);
    tokio::spawn(origin_conn);

    tokio::spawn(async move {
        let Some(Ok(inbound)) = incoming.next().await else { return };
        let mut responder = inbound.responder;
        // A 103 before the final response. Needs `&mut`, so it comes first.
        let hint = http::Response::builder()
            .status(103)
            .header("link", "</app.css>; rel=preload")
            .body(())
            .unwrap();
        let _ = responder.send_informational(hint).await;

        // A body followed by trailers.
        let mut trailers = HeaderMap::new();
        trailers.insert("x-checksum", "abc123".parse().unwrap());
        let body = Full::new(Bytes::from_static(b"payload"))
            .with_trailers(async move { Some(Ok(trailers)) });
        let _ = responder.send_response(http::Response::new(body)).await;
    });

    let hints = Arc::new(Mutex::new(Vec::new()));
    let seen = hints.clone();
    let mut req = http::Request::get("http://app.example/page").body(Empty::<Bytes>::new())?;
    // Runs on the connection's driver task: keep it cheap.
    req.extensions_mut().insert(OnInformational::new(move |res| {
        seen.lock().unwrap().push(res.status().as_u16());
    }));

    let res = edge.send_request(req).await?;
    let collected = res.into_body().collect().await?;
    let trailers = collected.trailers().cloned();
    assert_eq!(collected.to_bytes(), "payload");
    assert_eq!(trailers.unwrap()["x-checksum"], "abc123");
    assert_eq!(*hints.lock().unwrap(), vec![103]);
    Ok(())
}
```

Over an HTTP/1.1 edge, trailers reach the browser only if the request had `TE: trailers` and the response names them in a `Trailer` header (hyper's rule, not Weft's).

## 8. Tunnels without hyper

Tunnels carry raw bytes after the peer accepts: CONNECT (to a target authority) or an Upgrade such as WebSocket. `send_request` refuses both; use `open_tunnel` and `accept_tunnel`. A `Tunnel` is `AsyncRead + AsyncWrite`; `shutdown()` is a half-close, like TCP FIN.

```rust
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use weftmux_core::{Config, Role, TunnelOutcome, handshake};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let (a, b) = tokio::io::duplex(64 * 1024);
    let (edge, origin) = tokio::join!(
        handshake(a, Role::Server, Config::default()),
        handshake(b, Role::Client, Config::default()),
    );
    let (edge, _, edge_conn) = edge?;
    let (_, mut incoming, origin_conn) = origin?;
    tokio::spawn(edge_conn);
    tokio::spawn(origin_conn);

    // Origin: accept CONNECT tunnels and echo their bytes back.
    tokio::spawn(async move {
        while let Some(Ok(inbound)) = incoming.next().await {
            if !inbound.responder.is_tunnel() {
                inbound.responder.reset(weftmux_core::ErrorCode::REFUSED_STREAM);
                continue;
            }
            // `inbound.request.method()` is CONNECT here, and the target is
            // `inbound.request.uri().authority()`. An Upgrade request instead
            // carries `weftmux_core::ext::Protocol` (e.g. "websocket") in its
            // extensions; accept it with status 101.
            tokio::spawn(async move {
                let tunnel = inbound.responder.accept_tunnel(http::Response::new(())).await?; // 200
                let (mut rd, mut wr) = tokio::io::split(tunnel);
                tokio::io::copy(&mut rd, &mut wr).await?; // until the edge half-closes
                wr.shutdown().await?;                     // then half-close ours
                Ok::<_, Box<dyn std::error::Error + Send + Sync>>(())
            });
        }
    });

    // Edge: open a tunnel, write, half-close, read the echo.
    let req = http::Request::builder()
        .method(http::Method::CONNECT)
        .uri("db.internal:5432")
        .body(())?;
    match edge.open_tunnel(req).await? {
        TunnelOutcome::Accepted { response, mut tunnel } => {
            assert_eq!(response.status(), 200);
            tunnel.write_all(b"ping").await?;
            tunnel.shutdown().await?;
            let mut echoed = Vec::new();
            tunnel.read_to_end(&mut echoed).await?;
            assert_eq!(echoed, b"ping");
        }
        TunnelOutcome::Rejected(res) => panic!("rejected with {}", res.status()),
    }
    Ok(())
}
```

An Upgrade request is built as `http::Request::get("http://app.example/ws").header("upgrade", "websocket").body(())`, plus whatever the protocol needs (`sec-websocket-key`, `sec-websocket-version`). The `upgrade` and `connection` headers are stripped on the wire; the HTTP/1.1 side must put them back (`Forwarder` and `UpstreamProxy` do).

## 9. Configuration, memory budget, and metrics

`Config` is `#[non_exhaustive]`: build it with `Config::builder()` (validated) or start from `Config::default()` and assign fields. `handshake` validates too, and fails with `Error::InvalidMessage` on a bad config.

```rust
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use weftmux_core::metrics::{Observer, StreamOutcome};
use weftmux_core::{Config, ErrorCode, MemoryBudget};

/// Counts streams by outcome. Callbacks run on the driver task: no blocking.
#[derive(Default)]
struct Metrics {
    opened: AtomicU64,
    reset: AtomicU64,
}

impl Observer for Metrics {
    fn stream_opened(&self, _local: bool) {
        self.opened.fetch_add(1, Ordering::Relaxed);
    }
    fn stream_closed(&self, outcome: StreamOutcome) {
        if !matches!(outcome, StreamOutcome::Complete) {
            self.reset.fetch_add(1, Ordering::Relaxed);
        }
    }
    fn goaway(&self, code: ErrorCode, by_peer: bool) {
        let _ = (code, by_peer); // log it, for example
    }
}

fn main() -> Result<(), weftmux_core::ConfigError> {
    // One budget shared by every connection in the process caps total buffering.
    // Overload becomes backpressure, not errors.
    let budget = MemoryBudget::new(512 * 1024 * 1024);
    let metrics = Arc::new(Metrics::default());

    let config = Config::builder()
        .max_concurrent_streams(2_000)            // every WebSocket holds one stream
        .initial_stream_window(1024 * 1024)       // raise for high-latency links
        .initial_connection_window(32 * 1024 * 1024)
        .ping_interval(Duration::from_secs(15))   // keepalive under aggressive NAT timeouts
        .open_timeout(Duration::from_secs(2))     // fail fast with Overloaded
        .memory_budget(budget.clone())
        .observer(metrics.clone())
        .should_compress(|headers| !headers.contains_key("x-no-compress"))
        .build()?;
    assert_eq!(config.max_concurrent_streams, 2_000);

    // Or mutate the defaults (not validated until handshake).
    let mut quiet = Config::default();
    quiet.compression = false;
    quiet.validate()?;
    Ok(())
}
```

`StreamOutcome` is one of `Complete`, `ResetLocally(code)`, `ResetByPeer(code)`, `Refused`, or `ConnectionClosed`.

## 10. A cluster in one process

One node, simulated gossip (`MemoryNetwork`), and one client instance connected over in-memory pipes. A production node swaps in `ChitchatMembership`, TLS listeners, and a real `Admit` check; see the [cluster guide](cluster.md) and `crates/weftmux-cluster/examples/`.

```rust
use std::time::Duration;

use bytes::Bytes;
use http_body_util::{BodyExt, Empty, Full};
use weftmux_cluster::{
    Admission, Admit, ClientPool, ClusterKey, ForwardError, Hello, MemoryNetwork, Node, Reject,
    RouteKey, TransportIdentity,
};

/// Admits everyone. A real hook checks `transport.name` (from mTLS) or
/// `hello.token == TokenStatus::Valid`, and decides the client's routes.
struct AllowAll;

impl Admit for AllowAll {
    async fn admit(&self, hello: &Hello, _transport: &TransportIdentity) -> Result<Admission, Reject> {
        // Client "orders/1" serves route "orders".
        let service = hello.client_id.split('/').next().unwrap_or_default();
        Ok(Admission { routes: vec![RouteKey::from(service)], request_timeout: None })
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let net = MemoryNetwork::new(Duration::from_millis(50), Duration::from_secs(2));
    let node = Node::builder("n1")
        .membership(net.join("n1")) // its node ID must equal the builder's
        .cluster_key(ClusterKey::new([7u8; 32])?) // shared by every node; at least 16 bytes
        .admit(AllowAll)
        .start()?;

    // The client instance. `dial` turns (address, TLS name) into a transport;
    // here every address leads to `node` through an in-memory pipe.
    let n = node.clone();
    let pool = ClientPool::builder()
        .client_id("orders/1")
        .bootstrap("lb.example:7443", "lb.example")
        .dial(move |_address, _tls_name| {
            let n = n.clone();
            async move {
                let (client_io, node_io) = tokio::io::duplex(256 * 1024);
                tokio::spawn(async move {
                    let _ = n.serve_client(node_io, TransportIdentity::none()).await;
                });
                Ok::<_, std::io::Error>(client_io)
            }
        })
        .connect()
        .await?;

    // The client answers what the cluster sends it.
    let mut incoming = pool.incoming(); // only the first call gets the requests
    tokio::spawn(async move {
        while let Some(inbound) = incoming.next().await {
            let text = format!("orders saw {}", inbound.request.uri().path());
            let res = http::Response::new(Full::new(Bytes::from(text)));
            tokio::spawn(inbound.responder.send_response(res));
        }
    });

    // Any node can send to a route. Right after a client connects, the
    // directory may not list it yet: NoRoute is worth a short retry then.
    let route = RouteKey::from("orders");
    let mut tries = 0;
    let res = loop {
        let req = http::Request::get("http://shop.example/orders/42").body(Empty::<Bytes>::new())?;
        match node.send_request(&route, req).await {
            Ok(res) => break res,
            Err(ForwardError::NoRoute(_)) if tries < 100 => {
                tries += 1;
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            Err(e) => return Err(e.into()), // e.status() gives the 502/503/504 to answer
        }
    };
    assert_eq!(res.into_body().collect().await?.to_bytes(), "orders saw /orders/42");

    pool.shutdown();
    node.shutdown().await;
    Ok(())
}
```
