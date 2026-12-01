//! A whole `Connection` fed arbitrary bytes as its peer.
//!
//! The first input byte picks the scenario:
//!
//! - bit 0: the library is the server (else the client, which also sends a
//!   few requests of its own so response paths run);
//! - bit 1: prepend a valid preface and default SETTINGS, so the fuzzer
//!   spends its time past the handshake;
//! - bit 2: after the input, the transport stays open and silent instead of
//!   reaching end of file, so the timers (keepalive, stalls, reclaim) end it;
//! - bits 4-7: read sizes, from one byte up.
//!
//! An application accepts every inbound request, reads its body, and answers
//! with a body; tunnels are accepted and echoed. Time is paused, so timers
//! fire as soon as everything is idle. The connection must end within an
//! hour of virtual time, and libFuzzer's `-rss_limit_mb` and `-timeout`
//! bound memory and wall time.
#![no_main]

use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use http_body_util::{BodyExt, Full};
use libfuzzer_sys::fuzz_target;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf};
use weftmux_core::{Config, Role, TunnelOutcome, handshake};
use weftmux_proto::{Frame, Settings};

struct FuzzIo {
    input: Bytes,
    step: usize,
    hang_at_end: bool,
}

impl AsyncRead for FuzzIo {
    fn poll_read(
        mut self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if self.input.is_empty() {
            // Silent forever: only timers can end the connection now.
            return if self.hang_at_end {
                Poll::Pending
            } else {
                Poll::Ready(Ok(()))
            };
        }
        let n = self.step.min(self.input.len()).min(buf.remaining());
        let piece = self.input.split_to(n);
        buf.put_slice(&piece);
        Poll::Ready(Ok(()))
    }
}

impl AsyncWrite for FuzzIo {
    fn poll_write(self: Pin<&mut Self>, _: &mut Context<'_>, b: &[u8]) -> Poll<io::Result<usize>> {
        Poll::Ready(Ok(b.len()))
    }
    fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
    fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

fuzz_target!(|data: &[u8]| {
    let Some((&flags, rest)) = data.split_first() else {
        return;
    };
    let server = flags & 1 != 0;
    let mut input = BytesMut::new();
    if flags & 2 != 0 {
        input.extend_from_slice(&weftmux_proto::frame::PREFACE);
        Frame::Settings(Settings::default())
            .encode(&mut input)
            .expect("default settings encode");
    }
    input.extend_from_slice(rest);
    let io = FuzzIo {
        input: input.freeze(),
        step: [1, 3, 9, 64, 512, 4096, 16_384, 65_536][usize::from(flags >> 4) % 8],
        hang_at_end: flags & 4 != 0,
    };

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()
        .expect("runtime");
    rt.block_on(async move {
        let role = if server { Role::Server } else { Role::Client };
        let run = async move {
            let Ok((handle, mut incoming, conn)) = handshake(io, role, Config::default()).await
            else {
                return;
            };
            let conn = tokio::spawn(conn);
            tokio::spawn(async move {
                while let Some(Ok(inbound)) = incoming.next().await {
                    tokio::spawn(async move {
                        if inbound.responder.is_tunnel() {
                            let res = http::Response::builder().status(200).body(()).unwrap();
                            if let Ok(mut t) = inbound.responder.accept_tunnel(res).await {
                                let mut buf = [0u8; 4096];
                                while let Ok(n) = t.read(&mut buf).await {
                                    if n == 0 || t.write_all(&buf[..n]).await.is_err() {
                                        break;
                                    }
                                }
                                let _ = t.shutdown().await;
                            }
                            return;
                        }
                        let (_, body) = inbound.request.into_parts();
                        let got = body
                            .collect()
                            .await
                            .map(|c| c.to_bytes())
                            .unwrap_or_default();
                        let res = http::Response::builder()
                            .header("content-type", "text/plain")
                            .body(Full::new(Bytes::from(got.repeat(2))))
                            .unwrap();
                        let _ = inbound.responder.send_response(res).await;
                    });
                }
            });
            if !server {
                for i in 0..3 {
                    let h = handle.clone();
                    tokio::spawn(async move {
                        let req = http::Request::post(format!("http://fuzz.example/{i}"))
                            .header("content-type", "text/plain")
                            .body(Full::new(Bytes::from(vec![b'x'; 2000])))
                            .unwrap();
                        if let Ok(res) = h.send_request(req).await {
                            let _ = res.into_body().collect().await;
                        }
                    });
                }
                let h = handle.clone();
                tokio::spawn(async move {
                    let req = http::Request::connect("db.internal:5432").body(()).unwrap();
                    if let Ok(TunnelOutcome::Accepted { mut tunnel, .. }) = h.open_tunnel(req).await
                    {
                        let _ = tunnel.write_all(b"ping").await;
                        let mut sink = Vec::new();
                        let _ = tunnel.read_to_end(&mut sink).await;
                    }
                });
            }
            drop(handle);
            let _ = conn.await;
        };
        tokio::time::timeout(Duration::from_secs(3600), run)
            .await
            .expect("the connection ends within an hour of virtual time");
    });
});
