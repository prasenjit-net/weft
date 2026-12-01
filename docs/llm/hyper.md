# weftmux-hyper API reference

Glue between hyper (or any tower service) and a Weft connection, one module per end:

- **`edge`**, next to the browsers: `Forwarder` sends each browser request over Weft.
- **`origin`**, next to the service: `UpstreamProxy` proxies inbound Weft requests to an HTTP/1.1 server; `serve` answers them with any tower service.

Runnable programs: [recipes.md §3 to §5](recipes.md#3-public-edge-browsers-in-weft-out).

## Crate root

```rust,ignore
pub use edge::Forwarder;
pub use origin::{UpstreamProxy, serve};
pub use weftmux_core::BoxError;

pub type ProxyBody = http_body_util::combinators::UnsyncBoxBody<Bytes, BoxError>;
pub fn boxed<B>(body: B) -> ProxyBody
    where B: http_body::Body<Data = Bytes> + Send + 'static, B::Error: Into<BoxError>;
pub fn status_response(status: http::StatusCode) -> http::Response<ProxyBody>; // empty body
pub fn is_tunnel_request<B>(req: &http::Request<B>) -> bool;  // CONNECT or has Upgrade
pub fn edge::error_status(error: &weftmux_core::Error) -> http::StatusCode;
```

`ProxyBody` is `!Sync` (`UnsyncBoxBody`). hyper accepts it; if something else needs a `Sync` body, re-box it.

## `Forwarder` (edge)

```rust,ignore
#[derive(Clone)]
pub struct Forwarder;
impl Forwarder {
    pub fn new(handle: Handle) -> Self;
    pub fn with_router(
        router: impl Fn(&http::request::Parts) -> Vec<Handle> + Send + Sync + 'static,
    ) -> Self;
    pub fn replay_limit(self, bytes: usize) -> Self;   // default 64 KiB
    pub fn max_attempts(self, n: usize) -> Self;       // default 2, minimum 1
    pub async fn forward<B: Body>(&self, req: http::Request<B>) -> http::Response<ProxyBody>;
}
impl<B: Body> tower_service::Service<http::Request<B>> for Forwarder { Error = Infallible, .. }
impl<B: Body> hyper::service::Service<http::Request<B>> for Forwarder { Error = Infallible, .. }
```

Behavior:

- **Routing.** For each request, the router returns the connections that can serve it, **best first**. `Forwarder::new(handle)` always uses that one handle. An empty list answers 502. The router runs once per request and must not block. Skip handles where `is_draining()` is true.
- **Retries.** If an attempt fails with a retryable error (refused, above a GOAWAY, overloaded, or never written) and the body is still replayable (at most `replay_limit` bytes polled so far), the request goes to the next handle in the list. At most `max_attempts` attempts in all.
- **Never fails.** `forward` always returns a response. Errors become statuses through `error_status`:

| Weft error | Status |
| --- | --- |
| `HeadTooLarge` | 431, and no retry |
| `Overloaded` | 503 |
| `Unsupported(_)` | 501 |
| `Timeout(_)` | 504 |
| anything else, or no handle | 502 |

- **Tunnels.** A request with `Upgrade` (WebSocket) or method CONNECT is opened as a tunnel on the **first** handle only, with no retry. On acceptance it answers 101 with `Upgrade` and `Connection: upgrade` rebuilt, then copies bytes between hyper's upgraded connection and the `Tunnel` on a spawned task. **The hyper connection must be served with `.with_upgrades()`**, or WebSockets never connect. A rejection passes the origin's response through.
- The response body is the origin's `RecvBody`, boxed. hyper reads it, which keeps flow control going end to end.
- It does not add `x-forwarded-for` or similar, does not strip anything beyond the hop-by-hop headers, and does not set timeouts. Wrap it in your own hyper/tower service for those (see the `reverse_server` example, which wraps `forward` to add `x-request-id` and an access log).

Serving browsers with it:

```rust,ignore
hyper::server::conn::http1::Builder::new()
    .serve_connection(hyper_util::rt::TokioIo::new(tcp), forwarder.clone())
    .with_upgrades()
    .await
```

Or call `forwarder.forward(req).await` inside your own `hyper::service::service_fn`.

## `UpstreamProxy` (origin)

```rust,ignore
#[derive(Clone, Debug)]
pub struct UpstreamProxy;
impl UpstreamProxy {
    pub fn new(upstream: impl Into<String>) -> Self;   // "host:port", plain HTTP/1.1
    pub fn allow_connect(self, allow: bool) -> Self;   // default false
    pub async fn serve(self, incoming: Incoming);      // until the connection ends
    pub async fn handle(&self, inbound: Inbound);      // one request
}
```

- Ordinary requests go through a pooled hyper client to `http://<upstream><path?query>`. The original authority becomes the `Host` header, unless one is already set. The version is HTTP/1.1. An upstream failure answers 502.
- Upgrade tunnels (WebSocket): a dedicated upstream connection with `Upgrade: <token>` and `Connection: upgrade` rebuilt. An upstream 101 accepts the tunnel and bytes are copied both ways. Any other upstream response rejects it and is passed back.
- CONNECT tunnels dial the requested target directly, **only with `allow_connect(true)`**. Otherwise they get 403. Leaving it off avoids running an open proxy.
- `serve` spawns one task per request. Use `handle` for your own loop, for example to log each request (see the `tunnel_client` example).
- The upstream must be plain HTTP. For HTTPS upstreams, or anything else, use `serve` with your own service.

## `serve` (origin)

```rust,ignore
pub async fn serve<S, B>(incoming: Incoming, service: S)
where
    S: tower_service::Service<http::Request<RecvBody>, Response = http::Response<B>>
        + Clone + Send + 'static,
    S::Future: Send,
    S::Error: Into<BoxError> + Send,
    B: http_body::Body + Send + 'static,
    B::Data: Send,
    B::Error: Into<BoxError>;
```

- Answers every inbound request with a clone of `service`, each on its own task, until the connection ends.
- An `axum::Router` works as is (recipe §5), as does `tower::service_fn`. A hyper `service_fn` does **not**: it implements `hyper::service::Service`, not tower's.
- `poll_ready` failing answers 503. The service returning `Err` answers 502.
- **Tunnel requests are answered 501.** Use `UpstreamProxy`, or your own `Incoming` loop with `Responder::accept_tunnel`, to serve WebSockets.

## Running the examples

From the repository root, in three terminals:

```sh
cargo run -p weftmux-hyper --example demo_upstream    # private service on 127.0.0.1:3000 (/hello, /ws echo)
cargo run -p weftmux-hyper --example reverse_server   # Weft on :7000, browsers on :8080 (WEFT_LISTEN, HTTP_LISTEN)
cargo run -p weftmux-hyper --example tunnel_client    # dials :7000, proxies to :3000 (SERVER, UPSTREAM)
curl http://127.0.0.1:8080/hello
```
