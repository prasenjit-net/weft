//! Basic request and response round trips.

mod common;

use bytes::Bytes;
use common::*;
use http_body_util::BodyExt;
use weftmux_core::Config;

#[tokio::test]
async fn get_round_trip() {
    let p = pair(Config::default(), Config::default()).await;
    spawn_echo(p.server_incoming);
    let res = p.client.send_request(get("/hello")).await.unwrap();
    assert_eq!(res.status(), 200);
    let body = res.into_body().collect().await.unwrap().to_bytes();
    assert!(body.is_empty());
}

#[tokio::test]
async fn post_echo_plain_and_compressed() {
    let p = pair(Config::default(), Config::default()).await;
    spawn_echo(p.server_incoming);
    for n in [0usize, 1, 255, 300, 70_000, 3_000_000] {
        let body = text(n);
        let res = p
            .client
            .send_request(post("/echo", body.clone()))
            .await
            .unwrap();
        assert_eq!(res.status(), 200);
        let got = res.into_body().collect().await.unwrap().to_bytes();
        assert_eq!(got.len(), n);
        assert_eq!(got, body);
    }
    let binary = Bytes::from(
        (0..2_000_000u64)
            .map(|i| (i * 7919 % 251) as u8)
            .collect::<Vec<_>>(),
    );
    let req = http::Request::post("http://t/bin")
        .header("content-type", "application/octet-stream")
        .body(http_body_util::Full::new(binary.clone()))
        .unwrap();
    let res = p.client.send_request(req).await.unwrap();
    assert_eq!(res.into_body().collect().await.unwrap().to_bytes(), binary);
}
