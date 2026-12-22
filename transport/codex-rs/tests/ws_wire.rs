use std::{collections::BTreeMap, sync::Arc, time::Duration};

use apiary_codex_transportd::{
    http_forward::{HDR_ACCOUNT, HDR_PROXY, HDR_TARGET, TransportState, serve_unix},
    tls::ensure_rustls_provider,
    ws_bridge::{FRAGMENT_BYTES, build_upstream_ws_request, text_frames, upstream_ws_config},
};
use bytes::{Buf as _, Bytes};
use futures::{SinkExt, StreamExt};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, UnixStream},
    sync::oneshot,
    time::timeout,
};
use tokio_tungstenite::{
    client_async_with_config, connect_async_tls_with_config,
    tungstenite::{
        Message,
        handshake::derive_accept_key,
        protocol::{CloseFrame, Role, WebSocketConfig, frame::coding::CloseCode},
    },
};

#[derive(Debug, PartialEq, Eq)]
struct ClientHello {
    legacy_version: u16,
    supported_versions: Vec<u16>,
    point_formats: Vec<u8>,
    psk_modes: Vec<u8>,
    cipher_suites: Vec<u16>,
    extensions: Vec<u16>,
    groups: Vec<u16>,
    signature_algorithms: Vec<u16>,
    key_shares: Vec<(u16, usize)>,
    alpn: Vec<String>,
}

fn take_vec(b: &mut Bytes) -> Bytes {
    let n = usize::from(b.get_u16());
    b.split_to(n)
}

fn u16_list(mut b: Bytes) -> Vec<u16> {
    let mut out = Vec::new();
    while b.has_remaining() {
        out.push(b.get_u16());
    }
    out
}

async fn read_client_hello(listener: TcpListener) -> ClientHello {
    let (mut s, _) = listener.accept().await.unwrap();
    let mut hdr = [0u8; 5];
    s.read_exact(&mut hdr).await.unwrap();
    assert_eq!(hdr[0], 22);
    let len = usize::from(u16::from_be_bytes([hdr[3], hdr[4]]));
    let mut rec = vec![0u8; len];
    s.read_exact(&mut rec).await.unwrap();
    let _ = s.write_all(&[21, 3, 3, 0, 2, 2, 40]).await;

    let mut b = Bytes::from(rec);
    assert_eq!(b.get_u8(), 1);
    b.advance(3);
    let legacy_version = b.get_u16();
    b.advance(32);
    let sess_len = usize::from(b.get_u8());
    b.advance(sess_len);
    let cipher_suites = u16_list(take_vec(&mut b));
    let comp_len = usize::from(b.get_u8());
    b.advance(comp_len);
    let mut exts_raw = take_vec(&mut b);
    let mut extensions = Vec::new();
    let mut values = BTreeMap::new();
    while exts_raw.has_remaining() {
        let kind = exts_raw.get_u16();
        extensions.push(kind);
        values.insert(kind, take_vec(&mut exts_raw));
    }
    let get_u16 = |k| {
        values
            .get(&k)
            .cloned()
            .map(|mut d| u16_list(take_vec(&mut d)))
            .unwrap_or_default()
    };
    let get_bytes = |k| values.get(&k).map(|d| d.slice(1..)).unwrap_or_default();
    let mut key_shares = Vec::new();
    if let Some(mut d) = values.get(&51).cloned() {
        let mut shares = take_vec(&mut d);
        while shares.has_remaining() {
            let g = shares.get_u16();
            key_shares.push((g, take_vec(&mut shares).len()));
        }
    }
    let mut alpn = Vec::new();
    if let Some(mut d) = values.get(&16).cloned() {
        let mut protos = take_vec(&mut d);
        while protos.has_remaining() {
            let l = usize::from(protos.get_u8());
            alpn.push(String::from_utf8(protos.split_to(l).to_vec()).unwrap());
        }
    }
    ClientHello {
        legacy_version,
        supported_versions: u16_list(get_bytes(43)),
        point_formats: get_bytes(11).to_vec(),
        psk_modes: get_bytes(45).to_vec(),
        cipher_suites,
        extensions,
        groups: get_u16(10),
        signature_algorithms: get_u16(13),
        key_shares,
        alpn,
    }
}

#[tokio::test]
async fn websocket_client_hello_matches_official_rustls_profile() {
    ensure_rustls_provider();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("wss://localhost:{}/", listener.local_addr().unwrap().port());
    let (mut got, res) = timeout(Duration::from_secs(5), async {
        tokio::join!(
            read_client_hello(listener),
            connect_async_tls_with_config(url, Some(upstream_ws_config()), false, None)
        )
    })
    .await
    .unwrap();
    assert!(res.is_err());
    got.extensions.sort_unstable();

    let want = ClientHello {
        legacy_version: 771,
        supported_versions: vec![772, 771],
        point_formats: vec![0],
        psk_modes: vec![1],
        cipher_suites: vec![
            4866, 4865, 4867, 49196, 49195, 52393, 49200, 49199, 52392, 255,
        ],
        extensions: vec![0, 5, 10, 11, 13, 23, 35, 43, 45, 51],
        groups: vec![4588, 29, 23, 24],
        signature_algorithms: vec![
            1283, 1027, 1539, 2055, 2054, 2053, 2052, 1537, 1281, 1025, 2308, 2309, 2310,
        ],
        key_shares: vec![(4588, 1216), (29, 32)],
        alpn: Vec::new(),
    };
    assert_eq!(got, want);
}

#[tokio::test]
async fn websocket_opening_headers_deflate_and_close_code_bridge() {
    // 1. Verify raw opening wire headers produced by tungstenite fork match official Codex order & deflate.
    let business = vec![
        ("version".to_owned(), "0.177.3".to_owned()),
        ("x-codex-beta-features".to_owned(), "feature-a".to_owned()),
        ("x-client-request-id".to_owned(), "req-1".to_owned()),
        ("session-id".to_owned(), "sess-1".to_owned()),
        ("thread-id".to_owned(), "thread-1".to_owned()),
        ("x-codex-window-id".to_owned(), "win-1".to_owned()),
        (
            "x-codex-turn-metadata".to_owned(),
            r#"{"turn_id":"t1"}"#.to_owned(),
        ),
        (
            "x-codex-routing-hint".to_owned(),
            "model=gpt-6-astra".to_owned(),
        ),
        (
            "openai-beta".to_owned(),
            "responses_websockets=2026-02-06".to_owned(),
        ),
        ("x-codex-installation-id".to_owned(), "inst-1".to_owned()),
        ("originator".to_owned(), "codex_cli_rs".to_owned()),
        ("user-agent".to_owned(), "codex_cli_rs/0.177.3".to_owned()),
        ("authorization".to_owned(), "Bearer tok".to_owned()),
        ("chatgpt-account-id".to_owned(), "acct-1".to_owned()),
    ];
    let req = build_upstream_ws_request("wss://chatgpt.com/backend-api/codex/responses", &business)
        .unwrap();
    let cfg = upstream_ws_config();
    let (raw_req, _) =
        tungstenite::handshake::client::generate_request(req, Some(&cfg.extensions)).unwrap();
    let opening = String::from_utf8(raw_req).unwrap();
    assert_eq!(
        opening.lines().next(),
        Some("GET /backend-api/codex/responses HTTP/1.1")
    );
    let header_names: Vec<&str> = opening
        .lines()
        .skip(1)
        .take_while(|l| !l.is_empty())
        .map(|l| l.split_once(':').unwrap().0)
        .collect();
    assert_eq!(
        header_names,
        vec![
            "Host",
            "Connection",
            "Upgrade",
            "Sec-WebSocket-Version",
            "Sec-WebSocket-Key",
            "chatgpt-account-id",
            "authorization",
            "user-agent",
            "originator",
            "x-codex-installation-id",
            "version",
            "x-codex-beta-features",
            "x-client-request-id",
            "session-id",
            "thread-id",
            "x-codex-window-id",
            "x-codex-turn-metadata",
            "x-codex-routing-hint",
            "openai-beta",
            "sec-websocket-extensions",
        ]
    );
    assert!(
        opening
            .contains("sec-websocket-extensions: permessage-deflate; client_max_window_bits\r\n")
    );

    // 2. End-to-end Unix socket GET /v1/ws bridge to upstream WS server (including permessage-deflate & Close 1009).
    let up_ln = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let up_addr = up_ln.local_addr().unwrap();
    let up_task = tokio::spawn(async move {
        let (mut sock, _) = up_ln.accept().await.unwrap();
        let mut buf = Vec::new();
        let mut tmp = [0u8; 4096];
        loop {
            let n = sock.read(&mut tmp).await.unwrap();
            buf.extend_from_slice(&tmp[..n]);
            if buf.windows(4).any(|w| w == b"\r\n\r\n") {
                break;
            }
        }
        let head = String::from_utf8_lossy(&buf);
        assert!(!head.to_ascii_lowercase().contains("x-apiary-transport-"));
        assert!(
            head.contains("sec-websocket-extensions: permessage-deflate; client_max_window_bits")
        );
        let key = head
            .lines()
            .find_map(|l| {
                let (k, v) = l.split_once(':')?;
                k.eq_ignore_ascii_case("sec-websocket-key")
                    .then(|| v.trim().to_owned())
            })
            .unwrap();
        let accept = derive_accept_key(key.as_bytes());
        let resp = format!(
            "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Accept: {accept}\r\nSec-WebSocket-Extensions: permessage-deflate\r\nX-Codex-Turn-State: ts-ws-ok\r\n\r\n"
        );
        sock.write_all(resp.as_bytes()).await.unwrap();

        let mut scfg = WebSocketConfig::default();
        scfg.extensions.permessage_deflate =
            Some(tungstenite::extensions::compression::deflate::DeflateConfig::default());
        let mut ws =
            tokio_tungstenite::WebSocketStream::from_raw_socket(sock, Role::Server, Some(scfg))
                .await;
        let msg = ws.next().await.unwrap().unwrap();
        assert_eq!(
            msg.into_text().unwrap().as_str(),
            r#"{"type":"response.create","model":"gpt-6-astra"}"#
        );
        ws.send(Message::Text(
            r#"{"type":"response.completed","response":{"id":"resp_ws_1"}}"#.into(),
        ))
        .await
        .unwrap();
        ws.send(Message::Close(Some(CloseFrame {
            code: CloseCode::Size,
            reason: "too big".into(),
        })))
        .await
        .unwrap();
    });

    let dir = tempfile::tempdir().unwrap();
    let sock_path = dir.path().join("ws.sock");
    let (stop_tx, stop_rx) = oneshot::channel::<()>();
    let state = Arc::new(TransportState::with_connect_timeout(Duration::from_secs(3)));
    let sock_clone = sock_path.clone();
    tokio::spawn(async move {
        let _ = serve_unix(&sock_clone, state, async {
            let _ = stop_rx.await;
        })
        .await;
    });
    for _ in 0..50 {
        if sock_path.exists() && UnixStream::connect(&sock_path).await.is_ok() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let unix_stream = UnixStream::connect(&sock_path).await.unwrap();
    let local_req = tungstenite::handshake::client::Request::builder()
        .method("GET")
        .uri("ws://codex-transportd/v1/ws")
        .header("Host", "codex-transportd")
        .header("Connection", "Upgrade")
        .header("Upgrade", "websocket")
        .header("Sec-WebSocket-Version", "13")
        .header("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==")
        .header(
            HDR_TARGET,
            format!("ws://{up_addr}/backend-api/codex/responses"),
        )
        .header(HDR_ACCOUNT, "hv-ws-1")
        .header("originator", "codex_cli_rs")
        .header("openai-beta", "responses_websockets=2026-02-06")
        .body(())
        .unwrap();

    let (mut local_ws, local_resp) = client_async_with_config(local_req, unix_stream, None)
        .await
        .unwrap();
    assert_eq!(
        local_resp
            .headers()
            .get("x-codex-turn-state")
            .and_then(|v| v.to_str().ok()),
        Some("ts-ws-ok")
    );
    local_ws
        .send(Message::Text(
            r#"{"type":"response.create","model":"gpt-6-astra"}"#.into(),
        ))
        .await
        .unwrap();
    let reply = local_ws.next().await.unwrap().unwrap();
    assert!(reply.into_text().unwrap().contains("resp_ws_1"));
    let close_msg = local_ws.next().await.unwrap().unwrap();
    match close_msg {
        Message::Close(Some(cf)) => assert_eq!(cf.code, CloseCode::Size),
        other => panic!("expected Close(Size/1009), got {other:?}"),
    }

    up_task.await.unwrap();
    let _ = stop_tx.send(());
}

#[tokio::test]
async fn websocket_upstream_http_rejection_preserves_status_and_retry_veto() {
    let up_ln = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let up_addr = up_ln.local_addr().unwrap();
    let up_task = tokio::spawn(async move {
        // 1. Fixed Content-Length 429 JSON rejection.
        {
            let (mut sock, _) = up_ln.accept().await.unwrap();
            let mut buf = [0u8; 2048];
            let _ = sock.read(&mut buf).await.unwrap();
            let body = r#"{"error":{"code":"rate_limit_exceeded"}}"#;
            let reply = format!(
                "HTTP/1.1 429 Too Many Requests\r\nContent-Type: application/json\r\nX-Should-Retry: false\r\nContent-Length: {}\r\n\r\n{body}",
                body.len()
            );
            sock.write_all(reply.as_bytes()).await.unwrap();
        }
        // 2. Chunked Transfer-Encoding 429 JSON rejection must be de-chunked to valid JSON.
        {
            let (mut sock, _) = up_ln.accept().await.unwrap();
            let mut buf = [0u8; 2048];
            let _ = sock.read(&mut buf).await.unwrap();
            let body = r#"{"error":{"code":"usage_limit_reached"}}"#;
            let reply = format!(
                "HTTP/1.1 429 Too Many Requests\r\nContent-Type: application/json\r\nX-Should-Retry: false\r\nTransfer-Encoding: chunked\r\n\r\n{:x}\r\n{body}\r\n0\r\n\r\n",
                body.len()
            );
            sock.write_all(reply.as_bytes()).await.unwrap();
        }
    });

    let dir = tempfile::tempdir().unwrap();
    let sock_path = dir.path().join("ws-429.sock");
    let (stop_tx, stop_rx) = oneshot::channel::<()>();
    let state = Arc::new(TransportState::with_connect_timeout(Duration::from_secs(3)));
    let sock_clone = sock_path.clone();
    tokio::spawn(async move {
        let _ = serve_unix(&sock_clone, state, async {
            let _ = stop_rx.await;
        })
        .await;
    });
    for _ in 0..50 {
        if sock_path.exists() && UnixStream::connect(&sock_path).await.is_ok() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let unix_stream = UnixStream::connect(&sock_path).await.unwrap();
    let local_req = tungstenite::handshake::client::Request::builder()
        .method("GET")
        .uri("ws://codex-transportd/v1/ws")
        .header("Host", "codex-transportd")
        .header("Connection", "Upgrade")
        .header("Upgrade", "websocket")
        .header("Sec-WebSocket-Version", "13")
        .header("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==")
        .header(
            HDR_TARGET,
            format!("ws://{up_addr}/backend-api/codex/responses"),
        )
        .body(())
        .unwrap();

    let err = client_async_with_config(local_req, unix_stream, None)
        .await
        .expect_err("expected 429 rejection");
    match err {
        tungstenite::Error::Http(resp) => {
            assert_eq!(resp.status().as_u16(), 429);
            assert_eq!(
                resp.headers()
                    .get("x-should-retry")
                    .and_then(|v| v.to_str().ok()),
                Some("false")
            );
            assert!(resp.headers().get("x-apiary-transport-error").is_none());
            assert_eq!(
                resp.body().as_deref(),
                Some(br#"{"error":{"code":"rate_limit_exceeded"}}"#.as_slice())
            );
        }
        other => panic!("expected Http(429), got {other:?}"),
    }

    // Second request verifies chunked 429 rejection is decoded into clean JSON (no hex chunk framing).
    let unix_stream2 = UnixStream::connect(&sock_path).await.unwrap();
    let local_req2 = tungstenite::handshake::client::Request::builder()
        .method("GET")
        .uri("ws://codex-transportd/v1/ws")
        .header("Host", "codex-transportd")
        .header("Connection", "Upgrade")
        .header("Upgrade", "websocket")
        .header("Sec-WebSocket-Version", "13")
        .header("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==")
        .header(
            HDR_TARGET,
            format!("ws://{up_addr}/backend-api/codex/responses"),
        )
        .body(())
        .unwrap();
    let err2 = client_async_with_config(local_req2, unix_stream2, None)
        .await
        .expect_err("expected chunked 429 rejection");
    match err2 {
        tungstenite::Error::Http(resp) => {
            assert_eq!(resp.status().as_u16(), 429);
            let raw = resp.body().as_deref().unwrap_or_default();
            let parsed: serde_json::Value =
                serde_json::from_slice(raw).expect("chunked 429 body must be valid JSON");
            assert_eq!(parsed["error"]["code"], "usage_limit_reached");
        }
        other => panic!("expected Http(429), got {other:?}"),
    }

    up_task.await.unwrap();
    let _ = stop_tx.send(());
}

#[tokio::test]
async fn websocket_ping_burst_sends_single_pong_and_preserves_terminal_frame() {
    let up_ln = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let up_addr = up_ln.local_addr().unwrap();
    let up_task = tokio::spawn(async move {
        let (mut sock, _) = up_ln.accept().await.unwrap();
        let mut buf = Vec::new();
        let mut tmp = [0u8; 4096];
        loop {
            let n = sock.read(&mut tmp).await.unwrap();
            buf.extend_from_slice(&tmp[..n]);
            if buf.windows(4).any(|w| w == b"\r\n\r\n") {
                break;
            }
        }
        let head = String::from_utf8_lossy(&buf).to_string();
        let ws_key = head
            .lines()
            .find_map(|l| {
                let (k, v) = l.split_once(':')?;
                k.eq_ignore_ascii_case("sec-websocket-key")
                    .then(|| v.trim().to_owned())
            })
            .unwrap();
        let accept = derive_accept_key(ws_key.as_bytes());
        let resp = format!(
            "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: {accept}\r\n\r\n"
        );
        sock.write_all(resp.as_bytes()).await.unwrap();

        let mut ws =
            tokio_tungstenite::WebSocketStream::from_raw_socket(sock, Role::Server, None).await;
        let _ = ws.next().await.unwrap().unwrap();

        // Send a burst of 12 Pings (> old bounded channel size 8), then response.completed + Close(1009).
        for i in 0u8..12 {
            ws.send(Message::Ping(Bytes::from(vec![i]))).await.unwrap();
        }
        ws.send(Message::Text(
            r#"{"type":"response.completed","response":{"id":"resp_after_pings"}}"#.into(),
        ))
        .await
        .unwrap();
        ws.send(Message::Close(Some(CloseFrame {
            code: CloseCode::Size,
            reason: "too big".into(),
        })))
        .await
        .unwrap();

        // Drain Pongs sent back by bridge and verify exactly 1 Pong per Ping (no duplicates).
        let mut pongs = Vec::new();
        while let Ok(Some(Ok(msg))) = timeout(Duration::from_millis(400), ws.next()).await {
            if let Message::Pong(p) = msg {
                pongs.push(p.to_vec());
            } else if matches!(msg, Message::Close(_)) {
                break;
            }
        }
        pongs
    });

    let dir = tempfile::tempdir().unwrap();
    let sock_path = dir.path().join("ws-ping-burst.sock");
    let (stop_tx, stop_rx) = oneshot::channel::<()>();
    let state = Arc::new(TransportState::with_connect_timeout(Duration::from_secs(3)));
    let sock_clone = sock_path.clone();
    let serve_handle = tokio::spawn(async move {
        serve_unix(&sock_clone, state, async {
            let _ = stop_rx.await;
        })
        .await
    });
    for _ in 0..50 {
        if sock_path.exists() && UnixStream::connect(&sock_path).await.is_ok() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let unix_stream = UnixStream::connect(&sock_path).await.unwrap();
    let local_req = tungstenite::handshake::client::Request::builder()
        .method("GET")
        .uri("ws://codex-transportd/v1/ws")
        .header("Host", "codex-transportd")
        .header("Connection", "Upgrade")
        .header("Upgrade", "websocket")
        .header("Sec-WebSocket-Version", "13")
        .header("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==")
        .header(
            HDR_TARGET,
            format!("ws://{up_addr}/backend-api/codex/responses"),
        )
        .header(HDR_ACCOUNT, "hv-ws-ping")
        .body(())
        .unwrap();
    let (mut local_ws, _) = client_async_with_config(local_req, unix_stream, None)
        .await
        .unwrap();
    local_ws
        .send(Message::Text(r#"{"type":"response.create"}"#.into()))
        .await
        .unwrap();

    let terminal = timeout(Duration::from_secs(2), local_ws.next())
        .await
        .expect("terminal frame after 12 Pings must arrive")
        .unwrap()
        .unwrap();
    assert!(terminal.into_text().unwrap().contains("resp_after_pings"));

    let close = timeout(Duration::from_secs(2), local_ws.next())
        .await
        .expect("Close(1009) after 12 Pings must arrive")
        .unwrap()
        .unwrap();
    match close {
        Message::Close(Some(cf)) => assert_eq!(cf.code, CloseCode::Size),
        other => panic!("expected Close(1009 Size), got {other:?}"),
    }
    drop(local_ws);

    let pongs = up_task.await.unwrap();
    assert_eq!(
        pongs.len(),
        12,
        "expected exactly 1 Pong per Ping (no duplicates), got {pongs:?}"
    );

    let _ = stop_tx.send(());
    serve_handle.await.unwrap().unwrap();
}

#[tokio::test]
async fn websocket_bridge_tunnels_through_http_connect_proxy_and_drains_on_shutdown() {
    // 1. Upstream WS server behind a real local HTTP CONNECT proxy (matching mihomo egress).
    let up_ln = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let up_addr = up_ln.local_addr().unwrap();
    let up_task = tokio::spawn(async move {
        let (mut sock, _) = up_ln.accept().await.unwrap();
        let mut buf = Vec::new();
        let mut tmp = [0u8; 4096];
        loop {
            let n = sock.read(&mut tmp).await.unwrap();
            buf.extend_from_slice(&tmp[..n]);
            if buf.windows(4).any(|w| w == b"\r\n\r\n") {
                break;
            }
        }
        let head = String::from_utf8_lossy(&buf);
        let key = head
            .lines()
            .find_map(|l| {
                let (k, v) = l.split_once(':')?;
                k.eq_ignore_ascii_case("sec-websocket-key")
                    .then(|| v.trim().to_owned())
            })
            .unwrap();
        let accept = derive_accept_key(key.as_bytes());
        let resp = format!(
            "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Accept: {accept}\r\nSec-WebSocket-Extensions: permessage-deflate\r\n\r\n"
        );
        sock.write_all(resp.as_bytes()).await.unwrap();
        let mut scfg = WebSocketConfig::default();
        scfg.extensions.permessage_deflate =
            Some(tungstenite::extensions::compression::deflate::DeflateConfig::default());
        let mut ws =
            tokio_tungstenite::WebSocketStream::from_raw_socket(sock, Role::Server, Some(scfg))
                .await;
        let msg = ws.next().await.unwrap().unwrap();
        assert_eq!(msg.into_text().unwrap().as_str(), "hello-via-proxy");
        // Small delay so shutdown drain is exercised while WS is active.
        tokio::time::sleep(Duration::from_millis(80)).await;
        ws.send(Message::Text("reply-via-proxy".into()))
            .await
            .unwrap();
        let _ = ws.close(None).await;
    });

    // 2. Local HTTP CONNECT proxy verifying CONNECT target matches upstream.
    let proxy_ln = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let proxy_addr = proxy_ln.local_addr().unwrap();
    let (connect_tx, connect_rx) = oneshot::channel::<String>();
    let proxy_task = tokio::spawn(async move {
        let (mut client, _) = proxy_ln.accept().await.unwrap();
        let mut buf = Vec::new();
        let mut tmp = [0u8; 2048];
        let header_end;
        loop {
            let n = client.read(&mut tmp).await.unwrap();
            buf.extend_from_slice(&tmp[..n]);
            if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                header_end = pos + 4;
                break;
            }
        }
        let req_line = String::from_utf8_lossy(&buf[..header_end])
            .lines()
            .next()
            .unwrap_or("")
            .to_owned();
        let _ = connect_tx.send(req_line);
        let mut up = tokio::net::TcpStream::connect(up_addr).await.unwrap();
        client
            .write_all(b"HTTP/1.1 200 Connection Established\r\n\r\n")
            .await
            .unwrap();
        if buf.len() > header_end {
            up.write_all(&buf[header_end..]).await.unwrap();
        }
        let _ = tokio::io::copy_bidirectional(&mut client, &mut up).await;
    });

    let dir = tempfile::tempdir().unwrap();
    let sock_path = dir.path().join("ws-proxy.sock");
    let (stop_tx, stop_rx) = oneshot::channel::<()>();
    let state = Arc::new(TransportState::with_connect_timeout(Duration::from_secs(3)));
    let sock_clone = sock_path.clone();
    let serve_handle = tokio::spawn(async move {
        serve_unix(&sock_clone, state, async {
            let _ = stop_rx.await;
        })
        .await
    });
    for _ in 0..50 {
        if sock_path.exists() && UnixStream::connect(&sock_path).await.is_ok() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let unix_stream = UnixStream::connect(&sock_path).await.unwrap();
    let local_req = tungstenite::handshake::client::Request::builder()
        .method("GET")
        .uri("ws://codex-transportd/v1/ws")
        .header("Host", "codex-transportd")
        .header("Connection", "Upgrade")
        .header("Upgrade", "websocket")
        .header("Sec-WebSocket-Version", "13")
        .header("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==")
        .header(
            HDR_TARGET,
            format!("ws://{up_addr}/backend-api/codex/responses"),
        )
        .header(HDR_PROXY, format!("http://{proxy_addr}"))
        .header(HDR_ACCOUNT, "hv-ws-proxy")
        .body(())
        .unwrap();

    let (mut local_ws, _) = client_async_with_config(local_req, unix_stream, None)
        .await
        .unwrap();
    let connect_line = connect_rx.await.unwrap();
    assert!(
        connect_line.starts_with(&format!("CONNECT {up_addr} HTTP/1.1")),
        "unexpected proxy CONNECT line: {connect_line}"
    );

    local_ws
        .send(Message::Text("hello-via-proxy".into()))
        .await
        .unwrap();
    // Trigger graceful shutdown WHILE the WebSocket turn is still in flight; serve_unix must wait.
    let _ = stop_tx.send(());
    let reply = local_ws.next().await.unwrap().unwrap();
    assert_eq!(reply.into_text().unwrap().as_str(), "reply-via-proxy");
    drop(local_ws);

    serve_handle.await.unwrap().unwrap();
    up_task.await.unwrap();
    proxy_task.await.unwrap();
}

#[tokio::test]
async fn websocket_large_text_fragments_over_1mib_and_reassembles_end_to_end() {
    // 1. Unit check: <= 1 MiB stays a single Text message; > 1 MiB splits into Text + Continue frames.
    let small: Vec<Message> = text_frames("small".into()).collect();
    assert_eq!(small.len(), 1);
    assert!(matches!(small[0], Message::Text(_)));

    let big_str = "a".repeat(FRAGMENT_BYTES + 12_345);
    let frames: Vec<Message> = text_frames(big_str.clone().into()).collect();
    assert_eq!(frames.len(), 2);
    match (&frames[0], &frames[1]) {
        (Message::Frame(f0), Message::Frame(f1)) => {
            assert!(!f0.header().is_final);
            assert_eq!(f0.payload().len(), FRAGMENT_BYTES);
            assert!(f1.header().is_final);
            assert_eq!(f1.payload().len(), 12_345);
        }
        other => panic!("expected two fragmented frames, got {other:?}"),
    }

    // 2. End-to-end check: bridge sends > 1 MiB message across permessage-deflate WS and upstream reassembles it cleanly.
    let up_ln = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let up_addr = up_ln.local_addr().unwrap();
    let expected_len = big_str.len();
    let up_task = tokio::spawn(async move {
        let (mut sock, _) = up_ln.accept().await.unwrap();
        let mut buf = Vec::new();
        let mut tmp = [0u8; 4096];
        loop {
            let n = sock.read(&mut tmp).await.unwrap();
            buf.extend_from_slice(&tmp[..n]);
            if buf.windows(4).any(|w| w == b"\r\n\r\n") {
                break;
            }
        }
        let head = String::from_utf8_lossy(&buf).to_string();
        let ws_key = head
            .lines()
            .find_map(|l| {
                let (k, v) = l.split_once(':')?;
                k.eq_ignore_ascii_case("sec-websocket-key")
                    .then(|| v.trim().to_owned())
            })
            .unwrap();
        let accept = derive_accept_key(ws_key.as_bytes());
        let resp = format!(
            "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: {accept}\r\nSec-WebSocket-Extensions: permessage-deflate\r\n\r\n"
        );
        sock.write_all(resp.as_bytes()).await.unwrap();

        let mut scfg = WebSocketConfig::default();
        scfg.max_message_size = None;
        scfg.max_frame_size = None;
        scfg.extensions.permessage_deflate =
            Some(tungstenite::extensions::compression::deflate::DeflateConfig::default());
        let mut ws =
            tokio_tungstenite::WebSocketStream::from_raw_socket(sock, Role::Server, Some(scfg))
                .await;
        let msg = ws.next().await.unwrap().unwrap();
        let received = msg.into_text().unwrap();
        assert_eq!(received.len(), expected_len);
        assert!(received.bytes().all(|b| b == b'a'));
        ws.send(Message::Text(format!("ok:{expected_len}").into()))
            .await
            .unwrap();
        let _ = ws.close(None).await;
    });

    let dir = tempfile::tempdir().unwrap();
    let sock_path = dir.path().join("ws-frag.sock");
    let (stop_tx, stop_rx) = oneshot::channel::<()>();
    let state = Arc::new(TransportState::with_connect_timeout(Duration::from_secs(3)));
    let sock_clone = sock_path.clone();
    let serve_handle = tokio::spawn(async move {
        serve_unix(&sock_clone, state, async {
            let _ = stop_rx.await;
        })
        .await
    });
    for _ in 0..50 {
        if sock_path.exists() && UnixStream::connect(&sock_path).await.is_ok() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let unix_stream = UnixStream::connect(&sock_path).await.unwrap();
    let local_req = tungstenite::handshake::client::Request::builder()
        .method("GET")
        .uri("ws://codex-transportd/v1/ws")
        .header("Host", "codex-transportd")
        .header("Connection", "Upgrade")
        .header("Upgrade", "websocket")
        .header("Sec-WebSocket-Version", "13")
        .header("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==")
        .header(
            HDR_TARGET,
            format!("ws://{up_addr}/backend-api/codex/responses"),
        )
        .header(HDR_ACCOUNT, "hv-ws-frag")
        .body(())
        .unwrap();

    let mut local_cfg = WebSocketConfig::default();
    local_cfg.max_message_size = None;
    local_cfg.max_frame_size = None;
    let (mut local_ws, _) = client_async_with_config(local_req, unix_stream, Some(local_cfg))
        .await
        .unwrap();
    local_ws.send(Message::Text(big_str.into())).await.unwrap();
    let reply = local_ws.next().await.unwrap().unwrap();
    assert_eq!(
        reply.into_text().unwrap().as_str(),
        format!("ok:{expected_len}")
    );
    drop(local_ws);
    let _ = stop_tx.send(());

    serve_handle.await.unwrap().unwrap();
    up_task.await.unwrap();
}

#[tokio::test]
async fn websocket_shutdown_closes_idle_and_drains_active_turn_without_accepting_next() {
    // 1. Idle pooled WS receives Close(1001) promptly on shutdown (does not block 30s).
    let up_ln = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let up_addr = up_ln.local_addr().unwrap();
    let (turn2_started_tx, turn2_started_rx) = oneshot::channel::<()>();
    let (turn2_release_tx, turn2_release_rx) = oneshot::channel::<()>();

    let up_task = tokio::spawn(async move {
        // Conn 1: completes turn 1 and sits idle waiting for a second turn that never comes.
        let (mut sock, _) = up_ln.accept().await.unwrap();
        let conn1_task = tokio::spawn(async move {
            let mut buf = Vec::new();
            let mut tmp = [0u8; 4096];
            loop {
                let n = sock.read(&mut tmp).await.unwrap();
                buf.extend_from_slice(&tmp[..n]);
                if buf.windows(4).any(|w| w == b"\r\n\r\n") {
                    break;
                }
            }
            let head = String::from_utf8_lossy(&buf).to_string();
            let ws_key = head
                .lines()
                .find_map(|l| {
                    let (k, v) = l.split_once(':')?;
                    k.eq_ignore_ascii_case("sec-websocket-key")
                        .then(|| v.trim().to_owned())
                })
                .unwrap();
            let accept = derive_accept_key(ws_key.as_bytes());
            let resp = format!(
                "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: {accept}\r\n\r\n"
            );
            sock.write_all(resp.as_bytes()).await.unwrap();
            let mut ws =
                tokio_tungstenite::WebSocketStream::from_raw_socket(sock, Role::Server, None).await;
            let _ = ws.next().await.unwrap().unwrap();
            ws.send(Message::Text(
                r#"{"type":"response.completed","response":{"id":"r1"}}"#.into(),
            ))
            .await
            .unwrap();
            let _ = ws.next().await;
        });
        // Conn 2: active turn in-flight across shutdown must finish response.completed then close.
        {
            let (mut sock, _) = up_ln.accept().await.unwrap();
            let mut buf = Vec::new();
            let mut tmp = [0u8; 4096];
            loop {
                let n = sock.read(&mut tmp).await.unwrap();
                buf.extend_from_slice(&tmp[..n]);
                if buf.windows(4).any(|w| w == b"\r\n\r\n") {
                    break;
                }
            }
            let head = String::from_utf8_lossy(&buf).to_string();
            let ws_key = head
                .lines()
                .find_map(|l| {
                    let (k, v) = l.split_once(':')?;
                    k.eq_ignore_ascii_case("sec-websocket-key")
                        .then(|| v.trim().to_owned())
                })
                .unwrap();
            let accept = derive_accept_key(ws_key.as_bytes());
            let resp = format!(
                "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: {accept}\r\n\r\n"
            );
            sock.write_all(resp.as_bytes()).await.unwrap();
            let mut ws =
                tokio_tungstenite::WebSocketStream::from_raw_socket(sock, Role::Server, None).await;
            let _ = ws.next().await.unwrap().unwrap();
            ws.send(Message::Text(
                r#"{"type":"response.created","response":{"id":"r2"}}"#.into(),
            ))
            .await
            .unwrap();
            let _ = turn2_started_tx.send(());
            let _ = turn2_release_rx.await;
            ws.send(Message::Text(
                r#"{"type":"response.completed","response":{"id":"r2"}}"#.into(),
            ))
            .await
            .unwrap();
            let _ = ws.next().await;
        }
        conn1_task.await.unwrap();
    });

    let dir = tempfile::tempdir().unwrap();
    let sock_path = dir.path().join("ws-shutdown.sock");
    let (stop_tx, stop_rx) = oneshot::channel::<()>();
    let state = Arc::new(TransportState::with_connect_timeout(Duration::from_secs(3)));
    let state_check = Arc::clone(&state);
    let sock_clone = sock_path.clone();
    let serve_handle = tokio::spawn(async move {
        serve_unix(&sock_clone, state, async {
            let _ = stop_rx.await;
        })
        .await
    });
    for _ in 0..50 {
        if sock_path.exists() && UnixStream::connect(&sock_path).await.is_ok() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let dial_local = |acct: &str| {
        let sock = sock_path.clone();
        let acct = acct.to_owned();
        async move {
            let s = UnixStream::connect(&sock).await.unwrap();
            let req = tungstenite::handshake::client::Request::builder()
                .method("GET")
                .uri("ws://codex-transportd/v1/ws")
                .header("Host", "codex-transportd")
                .header("Connection", "Upgrade")
                .header("Upgrade", "websocket")
                .header("Sec-WebSocket-Version", "13")
                .header("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==")
                .header(
                    HDR_TARGET,
                    format!("ws://{up_addr}/backend-api/codex/responses"),
                )
                .header(HDR_ACCOUNT, acct)
                .body(())
                .unwrap();
            client_async_with_config(req, s, None).await.unwrap().0
        }
    };

    // Conn 1 finishes turn 1 and sits idle.
    let mut idle_ws = dial_local("hv-idle").await;
    idle_ws
        .send(Message::Text(r#"{"type":"response.create"}"#.into()))
        .await
        .unwrap();
    let r1 = idle_ws.next().await.unwrap().unwrap();
    assert!(r1.into_text().unwrap().contains("response.completed"));

    // Conn 2 starts turn 1 and stays active across shutdown.
    let mut active_ws = dial_local("hv-active").await;
    active_ws
        .send(Message::Text(r#"{"type":"response.create"}"#.into()))
        .await
        .unwrap();
    let created = active_ws.next().await.unwrap().unwrap();
    assert!(created.into_text().unwrap().contains("response.created"));
    turn2_started_rx.await.unwrap();

    // Trigger shutdown: idle_ws must receive Close(1001) immediately, while active_ws stays open for its current turn.
    let _ = stop_tx.send(());
    let idle_close = timeout(Duration::from_secs(2), idle_ws.next())
        .await
        .expect("idle WS must close immediately on shutdown");
    match idle_close {
        Some(Ok(Message::Close(Some(cf)))) => assert_eq!(cf.code, CloseCode::Away),
        other => panic!("expected Close(1001 Away) on idle WS, got {other:?}"),
    }

    // Release active turn's terminal event; bridge delivers it then closes immediately with 1001.
    let _ = turn2_release_tx.send(());
    let done = timeout(Duration::from_secs(2), active_ws.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(done.into_text().unwrap().contains("response.completed"));
    let active_close = timeout(Duration::from_secs(2), active_ws.next())
        .await
        .expect("active WS must close right after terminal event on shutdown");
    match active_close {
        Some(Ok(Message::Close(Some(cf)))) => assert_eq!(cf.code, CloseCode::Away),
        other => panic!("expected Close(1001 Away) after active turn, got {other:?}"),
    }

    timeout(Duration::from_secs(2), serve_handle)
        .await
        .expect("serve_unix must exit promptly after WS drain")
        .unwrap()
        .unwrap();
    assert_eq!(state_check.active_ws_count(), 0);
    up_task.await.unwrap();
}

#[tokio::test]
async fn websocket_large_upload_backpressure_delivers_close_1009_and_clears_active_ws() {
    let up_ln = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let up_addr = up_ln.local_addr().unwrap();

    // Raw TCP upstream that completes 101 handshake, reads only 1 KiB, immediately sends
    // Close(1009), and stops reading so an 8 MiB upload hits TCP backpressure.
    let up_task = tokio::spawn(async move {
        let (mut sock, _) = up_ln.accept().await.unwrap();
        let mut buf = Vec::new();
        let mut tmp = [0u8; 4096];
        loop {
            let n = sock.read(&mut tmp).await.unwrap();
            buf.extend_from_slice(&tmp[..n]);
            if buf.windows(4).any(|w| w == b"\r\n\r\n") {
                break;
            }
        }
        let head = String::from_utf8_lossy(&buf).to_string();
        let ws_key = head
            .lines()
            .find_map(|l| {
                let (k, v) = l.split_once(':')?;
                k.eq_ignore_ascii_case("sec-websocket-key")
                    .then(|| v.trim().to_owned())
            })
            .unwrap();
        let accept = derive_accept_key(ws_key.as_bytes());
        let resp = format!(
            "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: {accept}\r\n\r\n"
        );
        sock.write_all(resp.as_bytes()).await.unwrap();

        let mut peek = [0u8; 1024];
        let _ = sock.read(&mut peek).await;
        // RFC 6455 unmasked server Close frame with code 1009 (0x03F1): FIN+Close=0x88, len=2, 0x03, 0xF1.
        sock.write_all(&[0x88, 0x02, 0x03, 0xF1]).await.unwrap();
        let _ = sock.flush().await;
        // Hold socket open without draining to simulate stalled upstream TCP window.
        tokio::time::sleep(Duration::from_secs(2)).await;
    });

    let dir = tempfile::tempdir().unwrap();
    let sock_path = dir.path().join("ws-bp.sock");
    let (stop_tx, stop_rx) = oneshot::channel::<()>();
    let state = Arc::new(TransportState::with_connect_timeout(Duration::from_secs(3)));
    let state_check = Arc::clone(&state);
    let sock_clone = sock_path.clone();
    let serve_handle = tokio::spawn(async move {
        serve_unix(&sock_clone, state, async {
            let _ = stop_rx.await;
        })
        .await
    });
    for _ in 0..50 {
        if sock_path.exists() && UnixStream::connect(&sock_path).await.is_ok() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let unix_stream = UnixStream::connect(&sock_path).await.unwrap();
    let local_req = tungstenite::handshake::client::Request::builder()
        .method("GET")
        .uri("ws://codex-transportd/v1/ws")
        .header("Host", "codex-transportd")
        .header("Connection", "Upgrade")
        .header("Upgrade", "websocket")
        .header("Sec-WebSocket-Version", "13")
        .header("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==")
        .header(
            HDR_TARGET,
            format!("ws://{up_addr}/backend-api/codex/responses"),
        )
        .header(HDR_ACCOUNT, "hv-ws-bp")
        .body(())
        .unwrap();

    let mut local_cfg = WebSocketConfig::default();
    local_cfg.max_message_size = Some(32 * 1024 * 1024);
    local_cfg.max_frame_size = Some(16 * 1024 * 1024);
    let (local_ws, _) = client_async_with_config(local_req, unix_stream, Some(local_cfg))
        .await
        .unwrap();
    let (mut local_tx, mut local_rx) = local_ws.split();

    // Send an 8 MiB incompressible-ish payload asynchronously while concurrently reading Close(1009).
    let payload: String = (0..8 * 1024 * 1024)
        .map(|i| (b'a' + ((i * 31 + (i >> 7)) % 26) as u8) as char)
        .collect();
    let send_task = tokio::spawn(async move {
        let _ = local_tx.send(Message::Text(payload.into())).await;
    });

    let close_msg = timeout(Duration::from_secs(2), local_rx.next())
        .await
        .expect("Close(1009) must arrive promptly even during 8 MiB upload backpressure");
    match close_msg {
        Some(Ok(Message::Close(Some(cf)))) => assert_eq!(cf.code, CloseCode::Size),
        other => panic!("expected Close(1009 Size), got {other:?}"),
    }
    drop(local_rx);
    send_task.abort();

    // active_ws must drop back to 0 promptly without leaking.
    for _ in 0..30 {
        if state_check.active_ws_count() == 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(
        state_check.active_ws_count(),
        0,
        "active_ws leaked after 1009 backpressure close"
    );

    let _ = stop_tx.send(());
    timeout(Duration::from_secs(2), serve_handle)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    up_task.abort();
}
