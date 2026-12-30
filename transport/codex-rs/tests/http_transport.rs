use std::{
    io::{Read as _, Write as _},
    sync::Arc,
    time::Duration,
};

use apiary_codex_transportd::{
    http_forward::{
        HDR_ACCOUNT, HDR_COMPRESS, HDR_ERROR, HDR_FRESH_CONN, HDR_METHOD, HDR_PROXY, HDR_TARGET,
        TransportState, serve_unix,
    },
    tls::build_reqwest_client,
};
use bytes::Bytes;
use flate2::{Compression, write::GzEncoder};
use http::{Method, Request, StatusCode};
use http_body_util::{BodyExt, Full};
use hyper_util::rt::TokioIo;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, UnixStream},
    sync::oneshot,
};

async fn send_unix(
    sock: &std::path::Path,
    req: Request<Full<Bytes>>,
) -> (StatusCode, http::HeaderMap, Bytes) {
    let stream = UnixStream::connect(sock).await.expect("connect unix sock");
    let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
        .await
        .expect("unix http1 handshake");
    tokio::spawn(async move {
        let _ = conn.await;
    });
    let resp = sender.send_request(req).await.expect("send unix req");
    let status = resp.status();
    let headers = resp.headers().clone();
    let body = resp
        .into_body()
        .collect()
        .await
        .expect("collect unix resp body")
        .to_bytes();
    (status, headers, body)
}

async fn start_sidecar() -> (tempfile::TempDir, std::path::PathBuf, oneshot::Sender<()>) {
    let dir = tempfile::tempdir().expect("tempdir");
    let sock = dir.path().join("codex-transportd.sock");
    let (tx, rx) = oneshot::channel::<()>();
    let sock_clone = sock.clone();
    let state = Arc::new(TransportState::with_connect_timeout(Duration::from_secs(3)));
    tokio::spawn(async move {
        let _ = serve_unix(&sock_clone, state, async {
            let _ = rx.await;
        })
        .await;
    });
    for _ in 0..50 {
        if sock.exists() && UnixStream::connect(&sock).await.is_ok() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    (dir, sock, tx)
}

#[tokio::test]
async fn healthz_reports_ok_and_client_count() {
    let (_dir, sock, stop) = start_sidecar().await;
    let req = Request::builder()
        .method(Method::GET)
        .uri("http://localhost/healthz")
        .body(Full::new(Bytes::new()))
        .unwrap();
    let (status, _, body) = send_unix(&sock, req).await;
    assert_eq!(status, StatusCode::OK);
    let val: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(val["ok"], true);
    assert_eq!(val["service"], "apiary-codex-transportd");
    let _ = stop.send(());
}

#[tokio::test]
async fn http_forward_streams_sse_strips_control_headers_and_compresses_zstd() {
    let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = upstream.local_addr().unwrap();

    let server_task = tokio::spawn(async move {
        let (mut socket, _) = upstream.accept().await.unwrap();
        let mut buf = Vec::new();
        let mut chunk = [0u8; 4096];
        let header_end;
        loop {
            let n = socket.read(&mut chunk).await.unwrap();
            assert!(n > 0);
            buf.extend_from_slice(&chunk[..n]);
            if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                header_end = pos + 4;
                break;
            }
        }
        let head_str = String::from_utf8_lossy(&buf[..header_end]).to_string();
        assert!(head_str.starts_with("POST /backend-api/codex/responses HTTP/1.1\r\n"));
        assert!(
            !head_str
                .to_ascii_lowercase()
                .contains("x-apiary-transport-")
        );
        assert!(
            head_str
                .to_ascii_lowercase()
                .contains("content-encoding: zstd")
        );
        assert!(
            head_str
                .to_ascii_lowercase()
                .contains("originator: codex_cli_rs")
        );

        let content_len: usize = head_str
            .lines()
            .find_map(|l| {
                let (k, v) = l.split_once(':')?;
                if k.eq_ignore_ascii_case("content-length") {
                    v.trim().parse().ok()
                } else {
                    None
                }
            })
            .expect("content-length");
        while buf.len() < header_end + content_len {
            let n = socket.read(&mut chunk).await.unwrap();
            assert!(n > 0);
            buf.extend_from_slice(&chunk[..n]);
        }
        let compressed_body = &buf[header_end..header_end + content_len];
        let mut decoded = Vec::new();
        zstd::stream::Decoder::new(compressed_body)
            .unwrap()
            .read_to_end(&mut decoded)
            .unwrap();
        assert_eq!(
            String::from_utf8(decoded).unwrap(),
            r#"{"model":"gpt-6-astra","stream":true}"#
        );

        // Reply with zstd-compressed SSE payload to verify transparent streaming decompression.
        let sse =
            b"data: {\"type\":\"response.created\"}\n\ndata: {\"type\":\"response.completed\"}\n\n";
        let sse_zstd = zstd::stream::encode_all(&sse[..], 3).unwrap();
        let reply = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Encoding: zstd\r\nX-Codex-Turn-State: ts-123\r\nContent-Length: {}\r\n\r\n",
            sse_zstd.len()
        );
        socket.write_all(reply.as_bytes()).await.unwrap();
        socket.write_all(&sse_zstd).await.unwrap();
    });

    let (_dir, sock, stop) = start_sidecar().await;
    let req = Request::builder()
        .method(Method::POST)
        .uri("http://localhost/v1/http")
        .header(HDR_METHOD, "POST")
        .header(
            HDR_TARGET,
            format!("http://{addr}/backend-api/codex/responses"),
        )
        .header(HDR_ACCOUNT, "hv-test-1")
        .header(HDR_COMPRESS, "zstd")
        .header("originator", "codex_cli_rs")
        .header("content-type", "application/json")
        .body(Full::new(Bytes::from_static(
            br#"{"model":"gpt-6-astra","stream":true}"#,
        )))
        .unwrap();

    let (status, headers, body) = send_unix(&sock, req).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        headers
            .get("x-codex-turn-state")
            .and_then(|v| v.to_str().ok()),
        Some("ts-123")
    );
    assert!(headers.get("content-encoding").is_none());
    let text = String::from_utf8(body.to_vec()).unwrap();
    assert!(text.contains("response.created"));
    assert!(text.contains("response.completed"));

    server_task.await.unwrap();
    let _ = stop.send(());
}

#[tokio::test]
async fn http_forward_decompresses_gzip_and_reports_transport_errors() {
    let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = upstream.local_addr().unwrap();

    let server_task = tokio::spawn(async move {
        let (mut socket, _) = upstream.accept().await.unwrap();
        let mut buf = [0u8; 2048];
        let _ = socket.read(&mut buf).await.unwrap();
        let mut gz = GzEncoder::new(Vec::new(), Compression::default());
        gz.write_all(br#"{"usage_scope":"full"}"#).unwrap();
        let body = gz.finish().unwrap();
        let reply = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Encoding: gzip\r\nContent-Length: {}\r\n\r\n",
            body.len()
        );
        socket.write_all(reply.as_bytes()).await.unwrap();
        socket.write_all(&body).await.unwrap();
    });

    let (_dir, sock, stop) = start_sidecar().await;
    let req = Request::builder()
        .method(Method::POST)
        .uri("http://localhost/v1/http")
        .header(HDR_METHOD, "GET")
        .header(HDR_TARGET, format!("http://{addr}/wham/usage"))
        .header(HDR_ACCOUNT, "hv-test-2")
        .header(HDR_FRESH_CONN, "1")
        .body(Full::new(Bytes::new()))
        .unwrap();

    let (status, headers, body) = send_unix(&sock, req).await;
    assert_eq!(status, StatusCode::OK);
    assert!(headers.get("content-encoding").is_none());
    assert_eq!(body.as_ref(), br#"{"usage_scope":"full"}"#);
    server_task.await.unwrap();

    // Unreachable proxy must return 502 with X-Apiary-Transport-Error header.
    let bad_req = Request::builder()
        .method(Method::POST)
        .uri("http://localhost/v1/http")
        .header(HDR_METHOD, "GET")
        .header(HDR_TARGET, "http://127.0.0.1:1/wham/usage")
        .header(HDR_PROXY, "http://127.0.0.1:1")
        .header(HDR_ACCOUNT, "hv-test-3")
        .body(Full::new(Bytes::new()))
        .unwrap();
    let (err_status, err_headers, _) = send_unix(&sock, bad_req).await;
    assert_eq!(err_status, StatusCode::BAD_GATEWAY);
    assert!(err_headers.get(HDR_ERROR).is_some());

    let _ = stop.send(());
}

#[tokio::test]
async fn http_client_hello_offers_no_h2_alpn() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let client = build_reqwest_client(None, true, false, Duration::from_secs(3)).unwrap();

    let accept_task = tokio::spawn(async move {
        let (mut s, _) = listener.accept().await.unwrap();
        let mut hdr = [0u8; 5];
        s.read_exact(&mut hdr).await.unwrap();
        assert_eq!(hdr[0], 22, "expected TLS handshake record");
        let len = u16::from_be_bytes([hdr[3], hdr[4]]) as usize;
        let mut rec = vec![0u8; len];
        s.read_exact(&mut rec).await.unwrap();
        let _ = s.write_all(&[21, 3, 3, 0, 2, 2, 40]).await;
        rec
    });

    let url = format!("https://localhost:{port}/backend-api/codex/models");
    let res = client.get(url).send().await;
    assert!(
        res.is_err(),
        "capture endpoint closes TLS after ClientHello"
    );
    let rec = accept_task.await.unwrap();

    // Parse ClientHello extensions to verify ALPN (0x0010) is absent (HTTP/1.1 only).
    assert_eq!(rec[0], 1, "expected ClientHello");
    let mut off = 4;
    let legacy_ver = u16::from_be_bytes([rec[off], rec[off + 1]]);
    off += 2 + 32;
    let sess_len = rec[off] as usize;
    off += 1 + sess_len;
    let cs_len = u16::from_be_bytes([rec[off], rec[off + 1]]) as usize;
    off += 2;
    let mut cipher_suites = Vec::new();
    for chunk in rec[off..off + cs_len].chunks_exact(2) {
        cipher_suites.push(u16::from_be_bytes([chunk[0], chunk[1]]));
    }
    off += cs_len;
    let comp_len = rec[off] as usize;
    off += 1 + comp_len;
    let ext_total = u16::from_be_bytes([rec[off], rec[off + 1]]) as usize;
    off += 2;
    let ext_end = off + ext_total;
    let mut ext_ids = Vec::new();
    let mut groups = Vec::new();
    let mut key_shares = Vec::new();
    while off + 4 <= ext_end && off + 4 <= rec.len() {
        let id = u16::from_be_bytes([rec[off], rec[off + 1]]);
        let elen = u16::from_be_bytes([rec[off + 2], rec[off + 3]]) as usize;
        let data = &rec[off + 4..off + 4 + elen];
        ext_ids.push(id);
        if id == 10 && data.len() >= 2 {
            let gl = u16::from_be_bytes([data[0], data[1]]) as usize;
            for chunk in data[2..2 + gl].chunks_exact(2) {
                groups.push(u16::from_be_bytes([chunk[0], chunk[1]]));
            }
        }
        if id == 51 && data.len() >= 2 {
            let kl = u16::from_be_bytes([data[0], data[1]]) as usize;
            let mut p = 2;
            while p + 4 <= 2 + kl {
                let g = u16::from_be_bytes([data[p], data[p + 1]]);
                let l = u16::from_be_bytes([data[p + 2], data[p + 3]]) as usize;
                key_shares.push((g, l));
                p += 4 + l;
            }
        }
        off += 4 + elen;
    }
    assert_eq!(legacy_ver, 0x0303);
    assert!(
        !ext_ids.contains(&16),
        "Codex HTTP ClientHello must not offer ALPN (h2), got extensions={ext_ids:?}"
    );

    #[cfg(target_os = "linux")]
    {
        // Linux release builds link vendored OpenSSL 3.x (openssl-sys =0.9.118): lock exact
        // cipher suites, extensions, groups, and post-quantum key shares.
        assert_eq!(
            cipher_suites,
            vec![
                4866, 4867, 4865, 49196, 49200, 159, 52393, 52392, 52394, 49195, 49199, 158, 49188,
                49192, 107, 49187, 49191, 103, 49162, 49172, 57, 49161, 49171, 51, 157, 156, 61,
                60, 53, 47,
            ]
        );
        assert_eq!(ext_ids, vec![65281, 0, 11, 10, 35, 22, 23, 13, 43, 45, 51]);
        assert_eq!(groups, vec![4588, 29, 23, 30, 24, 25, 256, 257]);
        assert_eq!(key_shares, vec![(4588, 1216), (29, 32)]);
    }
    let _ = (cipher_suites, groups, key_shares);
}

#[tokio::test]
async fn http_forward_persists_cookies_per_account_without_cross_leak() {
    let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = upstream.local_addr().unwrap();

    let server_task = tokio::spawn(async move {
        let mut seen_cookies = Vec::new();
        for idx in 0..3 {
            let (mut socket, _) = upstream.accept().await.unwrap();
            let mut buf = Vec::new();
            let mut chunk = [0u8; 4096];
            loop {
                let n = socket.read(&mut chunk).await.unwrap();
                assert!(n > 0);
                buf.extend_from_slice(&chunk[..n]);
                if buf.windows(4).any(|w| w == b"\r\n\r\n") {
                    break;
                }
            }
            let head = String::from_utf8_lossy(&buf).to_string();
            let cookie = head.lines().find_map(|l| {
                let (k, v) = l.split_once(':')?;
                k.eq_ignore_ascii_case("cookie")
                    .then(|| v.trim().to_owned())
            });
            seen_cookies.push(cookie);
            let set_cookie = if idx == 0 {
                "Set-Cookie: __oailb=pin-acct-a; Path=/\r\n"
            } else {
                ""
            };
            let reply = format!(
                "HTTP/1.1 200 OK\r\n{set_cookie}Connection: close\r\nContent-Length: 2\r\n\r\nok"
            );
            socket.write_all(reply.as_bytes()).await.unwrap();
        }
        seen_cookies
    });

    let (_dir, sock, stop) = start_sidecar().await;

    // 1. Account A first request receives Set-Cookie: __oailb=pin-acct-a.
    let req_a1 = Request::builder()
        .method(Method::POST)
        .uri("http://localhost/v1/http")
        .header(HDR_METHOD, "GET")
        .header(
            HDR_TARGET,
            format!("http://{addr}/backend-api/codex/models"),
        )
        .header(HDR_ACCOUNT, "acct-a")
        .body(Full::new(Bytes::new()))
        .unwrap();
    let (s1, _, _) = send_unix(&sock, req_a1).await;
    assert_eq!(s1, StatusCode::OK);

    // 2. Account A second request automatically sends Cookie: __oailb=pin-acct-a.
    let req_a2 = Request::builder()
        .method(Method::POST)
        .uri("http://localhost/v1/http")
        .header(HDR_METHOD, "GET")
        .header(
            HDR_TARGET,
            format!("http://{addr}/backend-api/codex/responses"),
        )
        .header(HDR_ACCOUNT, "acct-a")
        .body(Full::new(Bytes::new()))
        .unwrap();
    let (s2, _, _) = send_unix(&sock, req_a2).await;
    assert_eq!(s2, StatusCode::OK);

    // 3. Account B must NOT receive Account A's cookie.
    let req_b = Request::builder()
        .method(Method::POST)
        .uri("http://localhost/v1/http")
        .header(HDR_METHOD, "GET")
        .header(
            HDR_TARGET,
            format!("http://{addr}/backend-api/codex/responses"),
        )
        .header(HDR_ACCOUNT, "acct-b")
        .body(Full::new(Bytes::new()))
        .unwrap();
    let (s3, _, _) = send_unix(&sock, req_b).await;
    assert_eq!(s3, StatusCode::OK);

    let seen = server_task.await.unwrap();
    assert_eq!(seen[0], None);
    assert_eq!(seen[1].as_deref(), Some("__oailb=pin-acct-a"));
    assert_eq!(seen[2], None);

    let _ = stop.send(());
}

#[tokio::test]
async fn shutdown_unlinks_socket_immediately_and_closes_idle_keepalive() {
    let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = upstream.local_addr().unwrap();
    let (release_tx, release_rx) = oneshot::channel::<()>();
    let (arrived_tx, arrived_rx) = oneshot::channel::<()>();

    let server_task = tokio::spawn(async move {
        // Request 1: fast request to establish an idle keep-alive Unix connection.
        {
            let (mut s, _) = upstream.accept().await.unwrap();
            let mut buf = [0u8; 2048];
            let _ = s.read(&mut buf).await.unwrap();
            s.write_all(b"HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: 4\r\n\r\nfast")
                .await
                .unwrap();
        }
        // Request 2: slow in-flight request held open across shutdown signal.
        {
            let (mut s, _) = upstream.accept().await.unwrap();
            let mut buf = [0u8; 2048];
            let _ = s.read(&mut buf).await.unwrap();
            let _ = arrived_tx.send(());
            let _ = release_rx.await;
            s.write_all(b"HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: 4\r\n\r\nslow")
                .await
                .unwrap();
        }
    });

    let dir = tempfile::tempdir().unwrap();
    let sock = dir.path().join("drain.sock");
    let (stop_tx, stop_rx) = oneshot::channel::<()>();
    let state = Arc::new(TransportState::with_connect_timeout(Duration::from_secs(3)));
    let sock_clone = sock.clone();
    let serve_handle = tokio::spawn(async move {
        serve_unix(&sock_clone, state, async {
            let _ = stop_rx.await;
        })
        .await
    });
    for _ in 0..50 {
        if sock.exists() && UnixStream::connect(&sock).await.is_ok() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // Open a persistent Unix keep-alive client and leave it idle after 1 fast request.
    let idle_stream = UnixStream::connect(&sock).await.unwrap();
    let (mut idle_sender, idle_conn) =
        hyper::client::conn::http1::handshake(TokioIo::new(idle_stream))
            .await
            .unwrap();
    let idle_conn_task = tokio::spawn(idle_conn);
    let fast_req = Request::builder()
        .method(Method::POST)
        .uri("http://localhost/v1/http")
        .header(HDR_METHOD, "GET")
        .header(HDR_TARGET, format!("http://{addr}/fast"))
        .header(HDR_ACCOUNT, "acct-drain")
        .body(Full::new(Bytes::new()))
        .unwrap();
    let fast_resp = idle_sender.send_request(fast_req).await.unwrap();
    assert_eq!(fast_resp.status(), StatusCode::OK);
    let _ = fast_resp.into_body().collect().await.unwrap();

    // Start a slow in-flight request on a second Unix connection.
    let sock_slow = sock.clone();
    let slow_task = tokio::spawn(async move {
        let req = Request::builder()
            .method(Method::POST)
            .uri("http://localhost/v1/http")
            .header(HDR_METHOD, "GET")
            .header(HDR_TARGET, format!("http://{addr}/slow"))
            .header(HDR_ACCOUNT, "acct-drain")
            .body(Full::new(Bytes::new()))
            .unwrap();
        send_unix(&sock_slow, req).await
    });
    arrived_rx.await.unwrap();

    // Trigger shutdown while slow request is still in-flight and idle keep-alive exists.
    let _ = stop_tx.send(());

    // Socket must be unlinked promptly so new callers fail dial immediately (no 30s block).
    let mut rejected = false;
    for _ in 0..30 {
        if UnixStream::connect(&sock).await.is_err() {
            rejected = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(
        rejected,
        "new callers must fail dial immediately once shutdown starts"
    );

    // Idle keep-alive connection must close gracefully without waiting for the slow request.
    tokio::time::timeout(Duration::from_secs(2), idle_conn_task)
        .await
        .expect("idle keep-alive should shut down promptly")
        .unwrap()
        .unwrap();

    // Release slow request and confirm serve_unix finishes cleanly after draining it.
    let _ = release_tx.send(());
    let (slow_status, _, slow_body) = slow_task.await.unwrap();
    assert_eq!(slow_status, StatusCode::OK);
    assert_eq!(slow_body.as_ref(), b"slow");

    tokio::time::timeout(Duration::from_secs(3), serve_handle)
        .await
        .expect("serve_unix should exit promptly after drain")
        .unwrap()
        .unwrap();
    server_task.await.unwrap();
}

#[tokio::test]
async fn serve_unix_refuses_to_overwrite_regular_file_or_active_socket() {
    let dir = tempfile::tempdir().unwrap();

    // 1. Regular file must NEVER be deleted or overwritten.
    let regular = dir.path().join("important.db");
    std::fs::write(&regular, b"do-not-delete").unwrap();
    let err = serve_unix(&regular, Arc::new(TransportState::new()), async {})
        .await
        .expect_err("serve_unix must reject existing regular file");
    assert_eq!(err.kind(), std::io::ErrorKind::AlreadyExists);
    assert_eq!(std::fs::read(&regular).unwrap(), b"do-not-delete");

    // 2. Active live socket must NEVER be stolen or unlinked.
    let active_sock = dir.path().join("active.sock");
    let (stop_tx, stop_rx) = oneshot::channel::<()>();
    let sock_clone = active_sock.clone();
    let first = tokio::spawn(async move {
        serve_unix(&sock_clone, Arc::new(TransportState::new()), async {
            let _ = stop_rx.await;
        })
        .await
    });
    for _ in 0..50 {
        if active_sock.exists() && UnixStream::connect(&active_sock).await.is_ok() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let err2 = serve_unix(&active_sock, Arc::new(TransportState::new()), async {})
        .await
        .expect_err("serve_unix must reject active socket");
    assert_eq!(err2.kind(), std::io::ErrorKind::AddrInUse);
    // Original listener is still alive and serving /healthz.
    let req = Request::builder()
        .method(Method::GET)
        .uri("http://localhost/healthz")
        .body(Full::new(Bytes::new()))
        .unwrap();
    let (status, _, _) = send_unix(&active_sock, req).await;
    assert_eq!(status, StatusCode::OK);
    let _ = stop_tx.send(());
    first.await.unwrap().unwrap();

    // 3. Stale dead socket file (no active listener) IS safely replaced.
    let stale_sock = dir.path().join("stale.sock");
    {
        let _dead = std::os::unix::net::UnixListener::bind(&stale_sock).unwrap();
    }
    assert!(stale_sock.exists());
    let (stop2_tx, stop2_rx) = oneshot::channel::<()>();
    let stale_clone = stale_sock.clone();
    let rebound = tokio::spawn(async move {
        serve_unix(&stale_clone, Arc::new(TransportState::new()), async {
            let _ = stop2_rx.await;
        })
        .await
    });
    for _ in 0..50 {
        if UnixStream::connect(&stale_sock).await.is_ok() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let _ = stop2_tx.send(());
    rebound.await.unwrap().unwrap();

    // 4. If socket path is replaced mid-run by a regular file, shutdown MUST NOT delete the replacement.
    let swap_sock = dir.path().join("swap.sock");
    let (stop3_tx, stop3_rx) = oneshot::channel::<()>();
    let swap_clone = swap_sock.clone();
    let running = tokio::spawn(async move {
        serve_unix(&swap_clone, Arc::new(TransportState::new()), async {
            let _ = stop3_rx.await;
        })
        .await
    });
    for _ in 0..50 {
        if UnixStream::connect(&swap_sock).await.is_ok() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    std::fs::remove_file(&swap_sock).unwrap();
    std::fs::write(&swap_sock, b"replacement-file").unwrap();
    let _ = stop3_tx.send(());
    running.await.unwrap().unwrap();
    assert_eq!(std::fs::read(&swap_sock).unwrap(), b"replacement-file");
}

#[tokio::test]
async fn http_forward_merges_explicit_cookie_with_cookie_jar() {
    let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = upstream.local_addr().unwrap();

    let server_task = tokio::spawn(async move {
        let mut seen_cookies = Vec::new();
        for idx in 0..3 {
            let (mut socket, _) = upstream.accept().await.unwrap();
            let mut buf = Vec::new();
            let mut chunk = [0u8; 4096];
            let header_end;
            loop {
                let n = socket.read(&mut chunk).await.unwrap();
                assert!(n > 0);
                buf.extend_from_slice(&chunk[..n]);
                if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                    header_end = pos + 4;
                    break;
                }
            }
            let head_str = String::from_utf8_lossy(&buf[..header_end]).to_string();
            let cookie = head_str
                .lines()
                .find_map(|line| {
                    let (k, v) = line.split_once(':')?;
                    k.eq_ignore_ascii_case("cookie").then(|| v.trim().to_owned())
                })
                .unwrap_or_default();
            seen_cookies.push(cookie);

            let resp = if idx == 0 {
                "HTTP/1.1 200 OK\r\n\
                 Set-Cookie: __cf_bm=cf-session-1; Path=/\r\n\
                 Set-Cookie: __oailb=old-http-pin; Path=/\r\n\
                 Content-Length: 2\r\n\
                 Connection: close\r\n\r\nok"
            } else {
                "HTTP/1.1 200 OK\r\n\
                 Content-Length: 2\r\n\
                 Connection: close\r\n\r\nok"
            };
            socket.write_all(resp.as_bytes()).await.unwrap();
            socket.shutdown().await.unwrap();
        }
        seen_cookies
    });

    let (_dir, sock, stop) = start_sidecar().await;
    let target = format!("http://{addr}/backend-api/codex/responses");

    // 1. First request populates the account jar with __cf_bm and __oailb.
    let req1 = Request::builder()
        .method(Method::POST)
        .uri("http://localhost/v1/http")
        .header(HDR_METHOD, "GET")
        .header(HDR_TARGET, &target)
        .header(HDR_ACCOUNT, "hv-cookie-merge")
        .body(Full::new(Bytes::new()))
        .unwrap();
    let (status1, _, _) = send_unix(&sock, req1).await;
    assert_eq!(status1, StatusCode::OK);

    // 2. Second request carries an explicit WS-learned __oailb pin:
    //    must preserve jar's __cf_bm AND prefer the explicit __oailb without duplicating it.
    let req2 = Request::builder()
        .method(Method::POST)
        .uri("http://localhost/v1/http")
        .header(HDR_METHOD, "GET")
        .header(HDR_TARGET, &target)
        .header(HDR_ACCOUNT, "hv-cookie-merge")
        .header("Cookie", "__oailb=ws-pin-2; __cflb=cf-pin-2")
        .body(Full::new(Bytes::new()))
        .unwrap();
    let (status2, _, _) = send_unix(&sock, req2).await;
    assert_eq!(status2, StatusCode::OK);

    // 3. Third request without explicit Cookie still receives jar cookies automatically.
    let req3 = Request::builder()
        .method(Method::POST)
        .uri("http://localhost/v1/http")
        .header(HDR_METHOD, "GET")
        .header(HDR_TARGET, &target)
        .header(HDR_ACCOUNT, "hv-cookie-merge")
        .body(Full::new(Bytes::new()))
        .unwrap();
    let (status3, _, _) = send_unix(&sock, req3).await;
    assert_eq!(status3, StatusCode::OK);

    let seen = server_task.await.unwrap();
    assert_eq!(seen[0], "");
    assert!(
        seen[1].contains("__cf_bm=cf-session-1"),
        "jar __cf_bm dropped when explicit Cookie was present: {:?}",
        seen[1]
    );
    assert!(
        seen[1].contains("__oailb=ws-pin-2") && !seen[1].contains("old-http-pin"),
        "explicit __oailb must override stale jar pin: {:?}",
        seen[1]
    );
    assert!(
        seen[1].contains("__cflb=cf-pin-2"),
        "explicit __cflb missing: {:?}",
        seen[1]
    );
    assert!(
        seen[2].contains("__cf_bm=cf-session-1"),
        "jar __cf_bm missing on subsequent automatic request: {:?}",
        seen[2]
    );

    let _ = stop.send(());
}
