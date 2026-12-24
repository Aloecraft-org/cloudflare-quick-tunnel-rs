//! Live test for chunked responses: a keep-alive origin that answers
//! with `Transfer-Encoding: chunked`, served through a real quick
//! tunnel and fetched from the public URL.
//!
//! Gated on `CFQT_LIVE_TESTS=1` because it provisions a real CF
//! quick tunnel and hits the public internet.
//!
//!   CFQT_LIVE_TESTS=1 cargo test --test live_chunked_response -- --ignored --nocapture
//!
//! It checks two things the offline proxy tests can only assume:
//!
//! - the edge wants the *decoded* payload (the proxy strips the chunk
//!   framing and the `Transfer-Encoding` header, as cloudflared does);
//! - a response ends at its last chunk even though the origin keeps
//!   the connection open, so the public request completes instead of
//!   hanging until the origin times out.
//!
//! `origin_serves_chunked_keepalive` is not gated: it checks the
//! origin fixture itself, offline, so a broken fixture cannot be
//! mistaken for a tunnel problem.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use cloudflare_quick_tunnel::QuickTunnelManager;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

/// The response payload, one entry per chunk on the wire.
const CHUNKS: [&str; 3] = ["chunk one, ", "chunk two, ", "chunk three"];

fn expected_body() -> String {
    CHUNKS.concat()
}

/// HTTP/1.1 keep-alive server: answers every request with the same
/// chunked response and leaves the connection open for the next one.
/// Chunks go out in separate writes so the proxy's decoder sees the
/// framing split across reads. Returns the bound port and a counter
/// of accepted connections.
async fn spawn_chunked_origin() -> (u16, Arc<AtomicUsize>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let connections = Arc::new(AtomicUsize::new(0));
    let accepted = connections.clone();
    tokio::spawn(async move {
        loop {
            let Ok((mut sock, _)) = listener.accept().await else {
                break;
            };
            accepted.fetch_add(1, Ordering::Relaxed);
            tokio::spawn(async move {
                let mut pending = Vec::new();
                let mut buf = [0u8; 4096];
                loop {
                    // One request head; requests here never carry a body.
                    let head_end = loop {
                        if let Some(at) = pending.windows(4).position(|w| w == b"\r\n\r\n") {
                            break at + 4;
                        }
                        match sock.read(&mut buf).await {
                            Ok(0) | Err(_) => return,
                            Ok(n) => pending.extend_from_slice(&buf[..n]),
                        }
                    };
                    pending.drain(..head_end);

                    let head = "HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\n\
                                Transfer-Encoding: chunked\r\n\r\n";
                    if sock.write_all(head.as_bytes()).await.is_err() {
                        return;
                    }
                    for chunk in CHUNKS {
                        let framed = format!("{:x}\r\n{chunk}\r\n", chunk.len());
                        if sock.write_all(framed.as_bytes()).await.is_err() {
                            return;
                        }
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                    if sock.write_all(b"0\r\n\r\n").await.is_err() {
                        return;
                    }
                }
            });
        }
    });
    (port, connections)
}

/// Offline check of the fixture: an ordinary HTTP client gets the
/// decoded payload, twice, over a single kept-alive connection.
#[tokio::test]
async fn origin_serves_chunked_keepalive() {
    let (port, connections) = spawn_chunked_origin().await;
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap();
    let url = format!("http://127.0.0.1:{port}/chunked");
    for _ in 0..2 {
        let body = client.get(&url).send().await.unwrap().text().await.unwrap();
        assert_eq!(body, expected_body());
    }
    assert_eq!(connections.load(Ordering::Relaxed), 1, "not kept alive");
}

#[tokio::test]
#[ignore]
async fn live_chunked_response_through_tunnel() {
    if std::env::var_os("CFQT_LIVE_TESTS").is_none() {
        eprintln!("skip: set CFQT_LIVE_TESTS=1 to run");
        return;
    }
    let _ = tracing_subscriber::fmt()
        .with_env_filter("info,cloudflare_quick_tunnel=debug")
        .try_init();

    let (port, connections) = spawn_chunked_origin().await;
    eprintln!("local chunked origin: 127.0.0.1:{port}");

    let handle = QuickTunnelManager::new(port).start().await.expect("start");
    eprintln!(
        "public URL: {} (location {}, tunnel {})",
        handle.url, handle.location, handle.tunnel_id
    );

    // Same DNS override as `live_serve_http`: the hostname is brand
    // new, and a stub resolver may have cached its NXDOMAIN.
    let host = handle.url.trim_start_matches("https://").to_string();
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .resolve(
            &host,
            std::net::SocketAddr::new(
                std::net::IpAddr::V4(std::net::Ipv4Addr::new(104, 16, 230, 132)),
                443,
            ),
        )
        .build()
        .unwrap();
    let url = format!("{}/chunked", handle.url);

    // Edge routing for a fresh quick tunnel takes ~20-90s to warm up.
    // Poll until the first 2xx. A response that never terminates (the
    // origin keeps its connection open) shows up here as the client's
    // 10s timeout on every attempt.
    let mut first = None;
    let mut attempt = 0u32;
    let deadline = std::time::Instant::now() + Duration::from_secs(120);
    while first.is_none() && std::time::Instant::now() < deadline {
        attempt += 1;
        match client.get(&url).send().await {
            Ok(resp) if resp.status().is_success() => match resp.text().await {
                Ok(body) => {
                    eprintln!("attempt {attempt}: 200 OK body={body:?}");
                    first = Some(body);
                }
                Err(e) => eprintln!("attempt {attempt}: 200 OK but body failed: {e}"),
            },
            Ok(resp) => eprintln!("attempt {attempt}: status={} (waiting…)", resp.status()),
            Err(e) => eprintln!("attempt {attempt}: transport error {e}"),
        }
        if first.is_none() {
            tokio::time::sleep(Duration::from_secs(3)).await;
        }
    }
    assert_eq!(
        first.as_deref(),
        Some(expected_body().as_str()),
        "the public response should be the decoded chunk payload"
    );

    // The tunnel is warm now, so a second request must succeed first
    // time. It is also the one that can reuse a pooled origin socket.
    let second = client
        .get(&url)
        .send()
        .await
        .expect("second request")
        .text()
        .await
        .expect("second body");
    assert_eq!(second, expected_body());

    let metrics = handle.metrics();
    eprintln!(
        "streams_total={} bytes_in={} bytes_out={} origin_connections={}",
        metrics.streams_total,
        metrics.bytes_in,
        metrics.bytes_out,
        connections.load(Ordering::Relaxed)
    );
    assert!(metrics.streams_total >= 2, "expected ≥2 streams");
    assert!(
        metrics.bytes_out >= 2 * expected_body().len() as u64,
        "expected bytes_out to cover both payloads"
    );

    // Unregistering takes one round trip to the edge. Anything near
    // the 30s grace period means the call never got there.
    let shutdown_started = std::time::Instant::now();
    handle.shutdown().await.expect("shutdown");
    let shutdown_took = shutdown_started.elapsed();
    eprintln!("shutdown took {shutdown_took:?}");
    assert!(
        shutdown_took < Duration::from_secs(10),
        "shutdown took {shutdown_took:?}"
    );
}
