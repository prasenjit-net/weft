//! The service side: answer inbound Weft requests.

use http::header::{CONNECTION, HOST, HeaderValue, UPGRADE};
use http::{Request, Response, StatusCode, Uri};
use http_body::Body;
use hyper_util::client::legacy::Client;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::{TokioExecutor, TokioIo};
use tokio::net::TcpStream;
use weftmux_core::ext::Protocol;
use weftmux_core::{BoxError, Inbound, Incoming, RecvBody, Responder};

use crate::{ProxyBody, boxed, status_response};

/// Answers every inbound request with `service`, each on its own task.
///
/// Tunnel requests are answered 501: use [`UpstreamProxy`] to carry them.
/// Returns when the connection ends.
pub async fn serve<S, B>(mut incoming: Incoming, service: S)
where
    S: tower_service::Service<Request<RecvBody>, Response = Response<B>> + Clone + Send + 'static,
    S::Future: Send,
    S::Error: Into<BoxError> + Send,
    B: Body + Send + 'static,
    B::Data: Send,
    B::Error: Into<BoxError>,
{
    while let Some(Ok(Inbound { request, responder })) = incoming.next().await {
        let mut service = service.clone();
        tokio::spawn(async move {
            if responder.is_tunnel() {
                let _ = responder
                    .send_response(status_response(StatusCode::NOT_IMPLEMENTED))
                    .await;
                return;
            }
            if std::future::poll_fn(|cx| service.poll_ready(cx))
                .await
                .is_err()
            {
                let _ = responder
                    .send_response(status_response(StatusCode::SERVICE_UNAVAILABLE))
                    .await;
                return;
            }
            match service.call(request).await {
                Ok(res) => {
                    let _ = responder.send_response(res).await;
                }
                Err(e) => {
                    let e: BoxError = e.into();
                    tracing::debug!(error = %e, "service failed");
                    let _ = responder
                        .send_response(status_response(StatusCode::BAD_GATEWAY))
                        .await;
                }
            }
        });
    }
}

/// Proxies inbound Weft requests to an HTTP/1.1 upstream, tunnels included.
///
/// Ordinary requests go through a pooled hyper client. The original
/// authority is kept as the `Host` header. Upgrade tunnels are opened
/// against the upstream with `Upgrade` and `Connection` rebuilt from the
/// request's protocol (DESIGN.md section 6). CONNECT tunnels dial their
/// target directly, only if [`UpstreamProxy::allow_connect`] is set.
#[derive(Clone, Debug)]
pub struct UpstreamProxy {
    upstream: String,
    allow_connect: bool,
    client: Client<HttpConnector, ProxyBody>,
}

impl UpstreamProxy {
    /// Proxies to `upstream`, given as `host:port`.
    pub fn new(upstream: impl Into<String>) -> Self {
        let client = Client::builder(TokioExecutor::new()).build_http();
        Self {
            upstream: upstream.into(),
            allow_connect: false,
            client,
        }
    }

    /// Lets CONNECT requests dial their target. Off by default: a client that
    /// dials anything it is asked to is an open proxy.
    #[must_use]
    pub fn allow_connect(mut self, allow: bool) -> Self {
        self.allow_connect = allow;
        self
    }

    /// Answers every inbound request, each on its own task, until the
    /// connection ends.
    pub async fn serve(self, mut incoming: Incoming) {
        while let Some(Ok(inbound)) = incoming.next().await {
            let this = self.clone();
            tokio::spawn(async move { this.handle(inbound).await });
        }
    }

    /// Answers one inbound request.
    pub async fn handle(&self, inbound: Inbound) {
        let Inbound { request, responder } = inbound;
        if responder.is_tunnel() {
            if request.method() == http::Method::CONNECT {
                self.connect(request, responder).await;
            } else {
                self.upgrade(request, responder).await;
            }
            return;
        }
        let res = match self.forward(request).await {
            Ok(res) => res,
            Err(e) => {
                tracing::debug!(error = %e, "upstream request failed");
                status_response(StatusCode::BAD_GATEWAY)
            }
        };
        let _ = responder.send_response(res).await;
    }

    /// Rewrites the target to the upstream, keeping the original authority
    /// as `Host`.
    fn upstream_parts(&self, parts: &mut http::request::Parts) -> Result<(), BoxError> {
        if let Some(authority) = parts.uri.authority() {
            let host = HeaderValue::from_str(authority.as_str())?;
            parts.headers.entry(HOST).or_insert(host);
        }
        let path = parts.uri.path_and_query().map_or("/", |p| p.as_str());
        parts.uri = Uri::try_from(format!("http://{}{}", self.upstream, path))?;
        parts.version = http::Version::HTTP_11;
        Ok(())
    }

    async fn forward(&self, request: Request<RecvBody>) -> Result<Response<ProxyBody>, BoxError> {
        let (mut parts, body) = request.into_parts();
        self.upstream_parts(&mut parts)?;
        let res = self
            .client
            .request(Request::from_parts(parts, boxed(body)))
            .await?;
        Ok(res.map(boxed))
    }

    async fn connect(&self, request: Request<RecvBody>, responder: Responder) {
        let Some(target) = request.uri().authority().map(|a| a.as_str().to_owned()) else {
            let _ = responder
                .send_response(status_response(StatusCode::BAD_REQUEST))
                .await;
            return;
        };
        if !self.allow_connect {
            let _ = responder
                .send_response(status_response(StatusCode::FORBIDDEN))
                .await;
            return;
        }
        let mut stream = match TcpStream::connect(&target).await {
            Ok(s) => s,
            Err(e) => {
                tracing::debug!(error = %e, %target, "CONNECT target unreachable");
                let _ = responder
                    .send_response(status_response(StatusCode::BAD_GATEWAY))
                    .await;
                return;
            }
        };
        let Ok(mut tunnel) = responder.accept_tunnel(Response::new(())).await else {
            return;
        };
        if let Err(e) = tokio::io::copy_bidirectional(&mut tunnel, &mut stream).await {
            tracing::debug!(error = %e, "CONNECT tunnel ended");
        }
    }

    async fn upgrade(&self, request: Request<RecvBody>, responder: Responder) {
        match self.open_upgrade(request).await {
            Ok(Ok((head, upgraded))) => {
                let Ok(mut tunnel) = responder.accept_tunnel(head).await else {
                    return;
                };
                let mut upstream = TokioIo::new(upgraded);
                if let Err(e) = tokio::io::copy_bidirectional(&mut tunnel, &mut upstream).await {
                    tracing::debug!(error = %e, "upgrade tunnel ended");
                }
            }
            Ok(Err(rejection)) => {
                let _ = responder.send_response(rejection).await;
            }
            Err(e) => {
                tracing::debug!(error = %e, "upstream upgrade failed");
                let _ = responder
                    .send_response(status_response(StatusCode::BAD_GATEWAY))
                    .await;
            }
        }
    }

    /// Sends the Upgrade request to the upstream over a fresh connection.
    /// `Ok(Ok(..))` is a 101 with the upgraded stream; `Ok(Err(..))` is any
    /// other response, which rejects the tunnel.
    #[allow(clippy::type_complexity)]
    async fn open_upgrade(
        &self,
        request: Request<RecvBody>,
    ) -> Result<Result<(Response<()>, hyper::upgrade::Upgraded), Response<ProxyBody>>, BoxError>
    {
        let (mut parts, _) = request.into_parts();
        let token = parts
            .extensions
            .get::<Protocol>()
            .map(|p| p.as_str().to_owned())
            .ok_or("upgrade without a protocol")?;
        self.upstream_parts(&mut parts)?;
        parts
            .headers
            .insert(UPGRADE, HeaderValue::from_str(&token)?);
        parts
            .headers
            .insert(CONNECTION, HeaderValue::from_static("upgrade"));
        // Origin-form target on a dedicated connection.
        let path = parts
            .uri
            .path_and_query()
            .map_or("/", |p| p.as_str())
            .to_owned();
        parts.uri = Uri::try_from(path)?;
        let stream = TcpStream::connect(&self.upstream).await?;
        let (mut sender, conn) =
            hyper::client::conn::http1::handshake(TokioIo::new(stream)).await?;
        tokio::spawn(conn.with_upgrades());
        let req = Request::from_parts(parts, http_body_util::Empty::<bytes::Bytes>::new());
        let res = sender.send_request(req).await?;
        if res.status() != StatusCode::SWITCHING_PROTOCOLS {
            return Ok(Err(res.map(boxed)));
        }
        let (parts, body) = res.into_parts();
        let upgraded = hyper::upgrade::on(Response::from_parts(parts.clone(), body)).await?;
        Ok(Ok((Response::from_parts(parts, ()), upgraded)))
    }
}
