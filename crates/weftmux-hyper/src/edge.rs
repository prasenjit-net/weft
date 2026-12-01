//! The browser-facing side: forward requests over Weft.

use std::convert::Infallible;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use http::header::{CONNECTION, HeaderValue, UPGRADE};
use http::{Request, Response, StatusCode};
use http_body::Body;
use hyper_util::rt::TokioIo;
use weftmux_core::{BoxError, Error, Handle, ReplayBody, TunnelOutcome};

use crate::{ProxyBody, boxed, is_tunnel_request, status_response, upgrade_token};

type Router = Arc<dyn Fn(&http::request::Parts) -> Vec<Handle> + Send + Sync>;

/// Forwards browser requests over Weft connections.
///
/// For each request, the router names the connections that can serve it,
/// best first. A request whose error is retryable (refused, above a GOAWAY,
/// overloaded, never written) is sent again on the next connection, at most
/// `max_attempts` times in all, with its body replayed from a
/// [`ReplayBody`] (DESIGN.md section 9). Upgrade and CONNECT requests
/// become tunnels.
#[derive(Clone)]
pub struct Forwarder {
    router: Router,
    replay_limit: usize,
    max_attempts: usize,
}

impl std::fmt::Debug for Forwarder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Forwarder")
            .field("replay_limit", &self.replay_limit)
            .field("max_attempts", &self.max_attempts)
            .finish_non_exhaustive()
    }
}

impl Forwarder {
    /// Forwards everything over one connection.
    pub fn new(handle: Handle) -> Self {
        Self::with_router(move |_| vec![handle.clone()])
    }

    /// Forwards each request over the connections `router` returns, best
    /// first. An empty list answers 502.
    pub fn with_router(
        router: impl Fn(&http::request::Parts) -> Vec<Handle> + Send + Sync + 'static,
    ) -> Self {
        Self {
            router: Arc::new(router),
            replay_limit: 64 * 1024,
            max_attempts: 2,
        }
    }

    /// Request body bytes kept for a retry. Default 64 KiB.
    #[must_use]
    pub fn replay_limit(mut self, bytes: usize) -> Self {
        self.replay_limit = bytes;
        self
    }

    /// Attempts per request, across connections. Default 2.
    #[must_use]
    pub fn max_attempts(mut self, n: usize) -> Self {
        self.max_attempts = n.max(1);
        self
    }

    /// Forwards one request and returns the response to send the browser.
    /// Never fails: Weft errors become 431, 501, 502, 503, or 504 responses
    /// (see [`error_status`]).
    pub async fn forward<B>(&self, mut req: Request<B>) -> Response<ProxyBody>
    where
        B: Body + Send + 'static,
        B::Data: Send,
        B::Error: Into<BoxError>,
    {
        if is_tunnel_request(&req) {
            let on_upgrade = hyper::upgrade::on(&mut req);
            let (parts, _body) = req.into_parts();
            return self.tunnel(parts, on_upgrade).await;
        }
        let (parts, body) = req.into_parts();
        let handles = (self.router)(&parts);
        let (body, rewind) = ReplayBody::new(body, self.replay_limit);
        let mut req = Request::from_parts(parts, body);
        let mut status = StatusCode::BAD_GATEWAY;
        for handle in handles.iter().take(self.max_attempts) {
            let err = match handle.send_request(req).await {
                Ok(res) => return res.map(boxed),
                Err(err) => err,
            };
            status = error_status(err.error());
            if status == StatusCode::REQUEST_HEADER_FIELDS_TOO_LARGE {
                break;
            }
            // Retry only if the peer did not act on it and the body can be replayed.
            match (err.into_head(), rewind.rewind()) {
                (Some(parts), Some(body)) => req = Request::from_parts(parts, body),
                _ => break,
            }
        }
        status_response(status)
    }

    async fn tunnel(
        &self,
        parts: http::request::Parts,
        on_upgrade: hyper::upgrade::OnUpgrade,
    ) -> Response<ProxyBody> {
        let token = upgrade_token(&parts.headers);
        let handles = (self.router)(&parts);
        let Some(handle) = handles.first() else {
            return status_response(StatusCode::BAD_GATEWAY);
        };
        let req = Request::from_parts(parts, ());
        match handle.open_tunnel(req).await {
            Ok(TunnelOutcome::Accepted {
                response,
                mut tunnel,
            }) => {
                let (mut parts, ()) = response.into_parts();
                if parts.status == StatusCode::SWITCHING_PROTOCOLS {
                    // Weft strips hop-by-hop fields; HTTP/1.1 needs them back.
                    if let Some(value) = token.and_then(|t| HeaderValue::from_str(&t).ok()) {
                        parts.headers.insert(UPGRADE, value);
                    }
                    parts
                        .headers
                        .insert(CONNECTION, HeaderValue::from_static("upgrade"));
                }
                tokio::spawn(async move {
                    match on_upgrade.await {
                        Ok(upgraded) => {
                            let mut client = TokioIo::new(upgraded);
                            if let Err(e) =
                                tokio::io::copy_bidirectional(&mut client, &mut tunnel).await
                            {
                                tracing::debug!(error = %e, "edge tunnel ended");
                            }
                        }
                        Err(e) => tracing::debug!(error = %e, "browser connection did not upgrade"),
                    }
                });
                Response::from_parts(parts, boxed(http_body_util::Empty::new()))
            }
            Ok(TunnelOutcome::Rejected(res)) => res.map(boxed),
            Err(e) => status_response(error_status(&e)),
        }
    }
}

/// The HTTP status an edge answers when forwarding fails.
pub fn error_status(error: &Error) -> StatusCode {
    match error {
        Error::HeadTooLarge => StatusCode::REQUEST_HEADER_FIELDS_TOO_LARGE,
        Error::Overloaded => StatusCode::SERVICE_UNAVAILABLE,
        Error::Unsupported(_) => StatusCode::NOT_IMPLEMENTED,
        Error::Timeout(_) => StatusCode::GATEWAY_TIMEOUT,
        _ => StatusCode::BAD_GATEWAY,
    }
}

impl<B> tower_service::Service<Request<B>> for Forwarder
where
    B: Body + Send + 'static,
    B::Data: Send,
    B::Error: Into<BoxError>,
{
    type Response = Response<ProxyBody>;
    type Error = Infallible;
    type Future = Pin<Box<dyn Future<Output = Result<Response<ProxyBody>, Infallible>> + Send>>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Infallible>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, req: Request<B>) -> Self::Future {
        let this = self.clone();
        Box::pin(async move { Ok(this.forward(req).await) })
    }
}

impl<B> hyper::service::Service<Request<B>> for Forwarder
where
    B: Body + Send + 'static,
    B::Data: Send,
    B::Error: Into<BoxError>,
{
    type Response = Response<ProxyBody>;
    type Error = Infallible;
    type Future = Pin<Box<dyn Future<Output = Result<Response<ProxyBody>, Infallible>> + Send>>;

    fn call(&self, req: Request<B>) -> Self::Future {
        let this = self.clone();
        Box::pin(async move { Ok(this.forward(req).await) })
    }
}
