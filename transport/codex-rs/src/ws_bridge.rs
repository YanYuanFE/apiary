use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};

use base64::{Engine as _, engine::general_purpose::STANDARD};
use bytes::Bytes;
use futures::{SinkExt, StreamExt};
use http::{HeaderMap, HeaderName, HeaderValue, Request, Response, StatusCode};
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper_util::rt::TokioIo;
use tokio::{
    io::BufWriter,
    net::{TcpStream, lookup_host},
    sync::{Notify, watch},
    time::timeout,
};
use tokio_tungstenite::{
    MaybeTlsStream, WebSocketStream, client_async_tls_with_config, proxy::connect_via_proxy,
};
use tungstenite::{
    Message, Utf8Bytes,
    extensions::{ExtensionsConfig, compression::deflate::DeflateConfig},
    handshake::{client::Request as WsRequest, derive_accept_key},
    http::Response as WsResponse,
    protocol::{
        CloseFrame, Role, WebSocketConfig,
        frame::{
            Fragment, Frame,
            coding::{CloseCode, Data},
        },
    },
    proxy::ProxyConfig,
};

use crate::{
    http_forward::{HDR_PROXY, HDR_TARGET, RespBody, header_str, is_hop_by_hop, json_response},
    tls::ensure_rustls_provider,
};

const CONTROL_PREFIX: &str = "x-apiary-transport-";
const WS_CONNECT_TIMEOUT: Duration = Duration::from_secs(15);
const WS_WRITE_TIMEOUT: Duration = Duration::from_secs(15);
const WS_CLOSE_TIMEOUT: Duration = Duration::from_millis(500);
pub const FRAGMENT_BYTES: usize = 1024 * 1024;

/// Splits outgoing text messages larger than 1 MiB into RFC 6455 continuation
/// frames (`Data::Text` + `Data::Continue`), matching official Codex CLI and
/// `codex-proxy-rs`.
pub fn text_frames(text: Utf8Bytes) -> impl Iterator<Item = Message> {
    let (single, mut remaining) = if text.len() <= FRAGMENT_BYTES {
        (Some(Message::Text(text)), Bytes::new())
    } else {
        (None, Bytes::from(text))
    };
    let mut opcode = Data::Text;
    single.into_iter().chain(std::iter::from_fn(move || {
        if remaining.is_empty() {
            return None;
        }
        let payload = remaining.split_to(remaining.len().min(FRAGMENT_BYTES));
        let fragment = if remaining.is_empty() {
            Fragment::Final
        } else {
            Fragment::More
        };
        let frame = Frame::message_fragment(payload, opcode, fragment);
        opcode = Data::Continue;
        Some(Message::Frame(frame))
    }))
}

/// Official Codex CLI header insertion order matching codex-proxy-rs headers.rs.
const OFFICIAL_WS_HEADER_ORDER: &[&str] = &[
    "version",
    "x-codex-exclude",
    "x-codex-exclude-stream-fields",
    "x-codex-beta-features",
    "x-client-request-id",
    "session-id",
    "thread-id",
    "x-codex-window-id",
    "x-codex-turn-metadata",
    "x-codex-routing-hint",
    "openai-beta",
    "x-responsesapi-include-timing-metrics",
    "x-codex-installation-id",
    "originator",
    "user-agent",
    "authorization",
    "chatgpt-account-id",
];

fn ws_header_rank(name: &str) -> usize {
    OFFICIAL_WS_HEADER_ORDER
        .iter()
        .position(|candidate| candidate.eq_ignore_ascii_case(name))
        .unwrap_or(OFFICIAL_WS_HEADER_ORDER.len())
}

pub fn ordered_business_headers(incoming: &HeaderMap) -> Vec<(String, String)> {
    let mut pairs = Vec::new();
    for (name, value) in incoming {
        let lower = name.as_str();
        if lower.starts_with(CONTROL_PREFIX)
            || is_hop_by_hop(lower)
            || lower.starts_with("sec-websocket-")
        {
            continue;
        }
        if let Ok(val) = value.to_str() {
            pairs.push((lower.to_owned(), val.to_owned()));
        }
    }
    pairs.sort_by_key(|(name, _)| ws_header_rank(name));
    pairs
}

fn generate_ws_key() -> String {
    let mut raw = [0u8; 16];
    let _ = aws_lc_rs::rand::fill(&mut raw);
    STANDARD.encode(raw)
}

fn host_header_for_url(u: &url::Url) -> Option<String> {
    let host = u.host_str()?;
    match u.port() {
        Some(port) => Some(format!("{host}:{port}")),
        None => Some(host.to_owned()),
    }
}

pub fn build_upstream_ws_request(
    target_url: &str,
    business_headers: &[(String, String)],
) -> Result<WsRequest, String> {
    let parsed = url::Url::parse(target_url).map_err(|e| format!("invalid ws target url: {e}"))?;
    if !matches!(parsed.scheme(), "ws" | "wss") {
        return Err(format!(
            "unsupported ws target scheme {:?}",
            parsed.scheme()
        ));
    }
    let mut builder = WsRequest::builder().method("GET").uri(target_url);
    if let Some(host) = host_header_for_url(&parsed) {
        builder = builder.header("host", host);
    }
    builder = builder
        .header("connection", "Upgrade")
        .header("upgrade", "websocket")
        .header("sec-websocket-version", "13")
        .header("sec-websocket-key", generate_ws_key());
    for (k, v) in business_headers {
        if k.eq_ignore_ascii_case("sec-websocket-extensions") {
            continue;
        }
        builder = builder.header(k.as_str(), v.as_str());
    }
    builder
        .body(())
        .map_err(|e| format!("build upstream ws request: {e}"))
}

const MAX_WS_MESSAGE_BYTES: usize = 32 * 1024 * 1024;
const MAX_WS_FRAME_BYTES: usize = 16 * 1024 * 1024;

pub fn upstream_ws_config() -> WebSocketConfig {
    let mut extensions = ExtensionsConfig::default();
    extensions.permessage_deflate = Some(DeflateConfig::default());
    let mut cfg = WebSocketConfig::default();
    cfg.max_message_size = Some(MAX_WS_MESSAGE_BYTES);
    cfg.max_frame_size = Some(MAX_WS_FRAME_BYTES);
    cfg.extensions = extensions;
    cfg
}

fn local_unix_ws_config() -> WebSocketConfig {
    let mut cfg = WebSocketConfig::default();
    cfg.max_message_size = Some(MAX_WS_MESSAGE_BYTES);
    cfg.max_frame_size = Some(MAX_WS_FRAME_BYTES);
    cfg
}

type BoxedUpstreamWs = WebSocketStream<MaybeTlsStream<TcpStream>>;

enum UpstreamConnectError {
    HttpRejected(Box<WsResponse<Option<Vec<u8>>>>),
    Transport { class: &'static str, detail: String },
}

async fn dial_upstream_stream(
    target_url: &url::Url,
    proxy_url: Option<&str>,
) -> Result<TcpStream, String> {
    let host = target_url
        .host_str()
        .ok_or_else(|| "missing host in ws target url".to_owned())?;
    let dns_host = match target_url.host() {
        Some(url::Host::Ipv6(ip)) => ip.to_string(),
        _ => host.to_owned(),
    };
    let port = target_url
        .port_or_known_default()
        .ok_or_else(|| "missing port in ws target url".to_owned())?;

    let Some(raw_proxy) = proxy_url.map(str::trim).filter(|s| !s.is_empty()) else {
        let tcp = TcpStream::connect((dns_host.as_str(), port))
            .await
            .map_err(|e| format!("tcp connect {dns_host}:{port}: {e}"))?;
        let _ = tcp.set_nodelay(true);
        return Ok(tcp);
    };

    let parsed_proxy =
        url::Url::parse(raw_proxy).map_err(|e| format!("invalid ws proxy url: {e}"))?;
    let scheme = parsed_proxy.scheme().to_ascii_lowercase();
    if !matches!(scheme.as_str(), "http" | "socks5" | "socks5h") {
        return Err(format!("unsupported ws proxy scheme {scheme:?}"));
    }
    let config = ProxyConfig::parse(parsed_proxy.as_str())
        .map_err(|e| format!("parse ws proxy config: {e}"))?;
    let proxy_host = match parsed_proxy.host() {
        Some(url::Host::Ipv6(ip)) => ip.to_string(),
        _ => config.host.clone(),
    };
    let tcp = TcpStream::connect((proxy_host.as_str(), config.port))
        .await
        .map_err(|e| format!("tcp connect proxy {proxy_host}:{}: {e}", config.port))?;
    let _ = tcp.set_nodelay(true);

    let tunnel_target = if scheme == "socks5" {
        lookup_host((dns_host.as_str(), port))
            .await
            .map_err(|e| format!("resolve {dns_host}:{port} for socks5: {e}"))?
            .next()
            .ok_or_else(|| format!("no address for {dns_host}:{port}"))?
            .ip()
            .to_string()
    } else if scheme == "socks5h" {
        dns_host
    } else {
        host.to_owned()
    };

    let tunneled = connect_via_proxy(BufWriter::new(tcp), &config, &tunnel_target, port)
        .await
        .map_err(|e| format!("proxy tunnel failed: {e}"))?;
    Ok(tunneled.into_inner())
}

async fn connect_upstream_ws(
    target_url: &str,
    proxy_url: Option<&str>,
    business_headers: &[(String, String)],
    connect_timeout: Duration,
) -> Result<(BoxedUpstreamWs, WsResponse<Option<Vec<u8>>>), UpstreamConnectError> {
    ensure_rustls_provider();
    let parsed_target =
        url::Url::parse(target_url).map_err(|e| UpstreamConnectError::Transport {
            class: "invalid_target",
            detail: format!("invalid ws target url: {e}"),
        })?;
    let ws_req = build_upstream_ws_request(target_url, business_headers).map_err(|detail| {
        UpstreamConnectError::Transport {
            class: "request_build_error",
            detail,
        }
    })?;

    let effective_timeout = connect_timeout.min(WS_CONNECT_TIMEOUT);
    let result = timeout(effective_timeout, async {
        let stream = dial_upstream_stream(&parsed_target, proxy_url)
            .await
            .map_err(|e| tungstenite::Error::Io(std::io::Error::other(e)))?;
        client_async_tls_with_config(ws_req, stream, Some(upstream_ws_config()), None).await
    })
    .await;

    match result {
        Err(_) => Err(UpstreamConnectError::Transport {
            class: "timeout",
            detail: format!("upstream ws connect timed out after {effective_timeout:?}"),
        }),
        Ok(Ok(pair)) => Ok(pair),
        Ok(Err(tungstenite::Error::Http(resp))) => Err(UpstreamConnectError::HttpRejected(resp)),
        Ok(Err(e)) => Err(UpstreamConnectError::Transport {
            class: "connect_error",
            detail: e.to_string(),
        }),
    }
}

fn is_chunked_encoding(headers: &tungstenite::http::HeaderMap) -> bool {
    headers
        .get_all(http::header::TRANSFER_ENCODING)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .any(|v| v.to_ascii_lowercase().contains("chunked"))
}

/// Decodes RFC 9112 chunked transfer coding from an in-memory rejection body so
/// downstream JSON parsers receive clean payload bytes after `Transfer-Encoding`
/// is stripped as a hop-by-hop header.
fn decode_chunked_body(raw: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(raw.len());
    let mut rest = raw;
    loop {
        let Some(crlf) = rest.windows(2).position(|w| w == b"\r\n") else {
            return if out.is_empty() { raw.to_vec() } else { out };
        };
        let size_line = std::str::from_utf8(&rest[..crlf]).unwrap_or("");
        let size_hex = size_line.split(';').next().unwrap_or("").trim();
        let Ok(chunk_len) = usize::from_str_radix(size_hex, 16) else {
            return if out.is_empty() { raw.to_vec() } else { out };
        };
        rest = &rest[crlf + 2..];
        if chunk_len == 0 {
            return out;
        }
        if rest.len() < chunk_len {
            out.extend_from_slice(rest);
            return out;
        }
        out.extend_from_slice(&rest[..chunk_len]);
        rest = &rest[chunk_len..];
        if rest.starts_with(b"\r\n") {
            rest = &rest[2..];
        }
    }
}

pub async fn handle_ws_bridge(
    req: Request<Incoming>,
    connect_timeout: Duration,
    active_ws: Arc<AtomicUsize>,
    ws_drained: Arc<Notify>,
    shutdown_rx: watch::Receiver<bool>,
) -> Response<RespBody> {
    if *shutdown_rx.borrow() {
        return json_response(
            StatusCode::SERVICE_UNAVAILABLE,
            Some("shutting_down"),
            serde_json::json!({"error": "sidecar is shutting down"}),
        );
    }
    let Some(client_key) = header_str(req.headers(), "sec-websocket-key").map(str::to_owned) else {
        return json_response(
            StatusCode::BAD_REQUEST,
            Some("missing_ws_key"),
            serde_json::json!({"error": "missing sec-websocket-key header"}),
        );
    };
    let Some(target) = header_str(req.headers(), HDR_TARGET).map(str::to_owned) else {
        return json_response(
            StatusCode::BAD_REQUEST,
            Some("missing_target"),
            serde_json::json!({"error": "missing x-apiary-transport-target header"}),
        );
    };
    let proxy = header_str(req.headers(), HDR_PROXY).map(str::to_owned);
    let business_headers = ordered_business_headers(req.headers());

    let (upstream_ws, upstream_resp) = match connect_upstream_ws(
        &target,
        proxy.as_deref(),
        &business_headers,
        connect_timeout,
    )
    .await
    {
        Ok(pair) => pair,
        Err(UpstreamConnectError::HttpRejected(resp)) => {
            // Forward genuine upstream HTTP rejection status, headers (e.g. X-Should-Retry),
            // and body verbatim without X-Apiary-Transport-Error so Go applies normal policy.
            let status =
                StatusCode::from_u16(resp.status().as_u16()).unwrap_or(StatusCode::BAD_GATEWAY);
            let mut builder = Response::builder().status(status);
            for (name, value) in resp.headers() {
                let lower = name.as_str();
                if is_hop_by_hop(lower) || lower.starts_with(CONTROL_PREFIX) {
                    continue;
                }
                if let (Ok(hn), Ok(hv)) = (
                    HeaderName::from_bytes(lower.as_bytes()),
                    HeaderValue::from_bytes(value.as_bytes()),
                ) {
                    builder = builder.header(hn, hv);
                }
            }
            let body = match resp.body().as_ref() {
                Some(b) if is_chunked_encoding(resp.headers()) => {
                    Bytes::from(decode_chunked_body(b))
                }
                Some(b) => Bytes::copy_from_slice(b),
                None => Bytes::new(),
            };
            return builder
                .body(
                    Full::new(body)
                        .map_err(|never| match never {})
                        .boxed_unsync(),
                )
                .expect("valid upstream ws rejection response");
        }
        Err(UpstreamConnectError::Transport { class, detail }) => {
            return json_response(
                StatusCode::BAD_GATEWAY,
                Some(class),
                serde_json::json!({"error": detail}),
            );
        }
    };

    let accept_key = derive_accept_key(client_key.as_bytes());
    let mut resp_builder = Response::builder()
        .status(StatusCode::SWITCHING_PROTOCOLS)
        .header(http::header::CONNECTION, "Upgrade")
        .header(http::header::UPGRADE, "websocket")
        .header("sec-websocket-accept", accept_key);

    for (name, value) in upstream_resp.headers() {
        let lower = name.as_str();
        if is_hop_by_hop(lower)
            || lower.starts_with("sec-websocket-")
            || lower.starts_with(CONTROL_PREFIX)
        {
            continue;
        }
        if let (Ok(hn), Ok(hv)) = (
            HeaderName::from_bytes(lower.as_bytes()),
            HeaderValue::from_bytes(value.as_bytes()),
        ) {
            resp_builder = resp_builder.header(hn, hv);
        }
    }

    let on_upgrade = hyper::upgrade::on(req);
    active_ws.fetch_add(1, Ordering::Relaxed);
    tokio::spawn(async move {
        let _guard = ActiveWsGuard {
            active: active_ws,
            drained: ws_drained,
        };
        match on_upgrade.await {
            Ok(upgraded) => {
                let local_ws = WebSocketStream::from_raw_socket(
                    TokioIo::new(upgraded),
                    Role::Server,
                    Some(local_unix_ws_config()),
                )
                .await;
                pump_bidirectional(local_ws, upstream_ws, shutdown_rx).await;
            }
            Err(e) => {
                tracing::debug!("local unix ws upgrade failed: {e}");
            }
        }
    });

    resp_builder
        .body(
            Full::new(Bytes::new())
                .map_err(|never| match never {})
                .boxed_unsync(),
        )
        .expect("valid 101 switching protocols response")
}

struct ActiveWsGuard {
    active: Arc<AtomicUsize>,
    drained: Arc<Notify>,
}

impl Drop for ActiveWsGuard {
    fn drop(&mut self) {
        if self.active.fetch_sub(1, Ordering::SeqCst) == 1 {
            self.drained.notify_waiters();
        }
    }
}

fn going_away_frame() -> CloseFrame {
    CloseFrame {
        code: CloseCode::Away,
        reason: "sidecar shutting down".into(),
    }
}

fn is_terminal_ws_event(text: &str) -> bool {
    let Ok(val) = serde_json::from_str::<serde_json::Value>(text) else {
        return false;
    };
    matches!(
        val.get("type").and_then(|v| v.as_str()),
        Some(
            "response.completed"
                | "response.failed"
                | "response.incomplete"
                | "response.cancelled"
                | "error"
        )
    )
}

async fn wait_for_shutdown(rx: &mut watch::Receiver<bool>) {
    while !*rx.borrow_and_update() {
        if rx.changed().await.is_err() {
            std::future::pending::<()>().await;
        }
    }
}

async fn pump_bidirectional(
    local_ws: WebSocketStream<TokioIo<hyper::upgrade::Upgraded>>,
    upstream_ws: BoxedUpstreamWs,
    shutdown_rx: watch::Receiver<bool>,
) {
    let (mut local_tx, mut local_rx) = local_ws.split();
    let (mut up_tx, mut up_rx) = upstream_ws.split();

    // A freshly upgraded WS is dialed specifically to run its first turn, so start
    // with `in_turn = true` (avoiding a 101-to-turn-1 shutdown race). It transitions
    // to `false` once a terminal event completes the turn and enters Go's idle pool.
    let in_turn = Arc::new(AtomicBool::new(true));
    // tungstenite automatically enqueues a Pong whenever read() sees Ping; coalesced
    // Notify wakes the opposite writer to flush it without duplicating Pong frames or
    // risking a bounded-channel overflow under Ping bursts.
    let up_flush = Arc::new(Notify::new());
    let local_flush = Arc::new(Notify::new());
    let local_close = Arc::new(Notify::new());

    let in_turn_up = Arc::clone(&in_turn);
    let up_shutdown = shutdown_rx.clone();
    let up_flush_rx = Arc::clone(&up_flush);
    let local_flush_from_up = Arc::clone(&local_flush);
    let local_close_from_up = Arc::clone(&local_close);

    // Uplink: local Go -> upstream WSS. Runs concurrently with downlink so an 8 MiB
    // backpressured write never prevents downlink from reading upstream Close(1009),
    // and watches local_rx for immediate cancellation during blocked writes.
    let uplink = async move {
        loop {
            tokio::select! {
                _ = up_flush_rx.notified() => {
                    if timeout(WS_WRITE_TIMEOUT, up_tx.flush()).await.is_err() {
                        break;
                    }
                }
                from_local = local_rx.next() => {
                    match from_local {
                        Some(Ok(msg)) => match msg {
                            Message::Close(frame) => {
                                let _ = timeout(WS_CLOSE_TIMEOUT, up_tx.send(Message::Close(frame))).await;
                                break;
                            }
                            Message::Ping(_) => {
                                local_flush_from_up.notify_one();
                            }
                            Message::Pong(_) => {}
                            Message::Text(text) => {
                                if *up_shutdown.borrow() && !in_turn_up.load(Ordering::Acquire) {
                                    local_close_from_up.notify_one();
                                    // Yield briefly so downlink can flush Close(1001) before exiting.
                                    tokio::time::sleep(Duration::from_millis(50)).await;
                                    break;
                                }
                                in_turn_up.store(true, Ordering::Release);
                                let mut failed = false;
                                for frame in text_frames(text) {
                                    let mut send_fut = std::pin::pin!(timeout(WS_WRITE_TIMEOUT, up_tx.send(frame)));
                                    loop {
                                        tokio::select! {
                                            res = &mut send_fut => {
                                                if !matches!(res, Ok(Ok(()))) {
                                                    failed = true;
                                                }
                                                break;
                                            }
                                            cancel_ev = local_rx.next() => match cancel_ev {
                                                Some(Ok(Message::Ping(_))) => {
                                                    local_flush_from_up.notify_one();
                                                }
                                                Some(Ok(Message::Pong(_))) => {}
                                                _ => {
                                                    failed = true;
                                                    break;
                                                }
                                            }
                                        }
                                    }
                                    if failed {
                                        break;
                                    }
                                }
                                if failed {
                                    break;
                                }
                            }
                            other => {
                                if !matches!(timeout(WS_WRITE_TIMEOUT, up_tx.send(other)).await, Ok(Ok(()))) {
                                    break;
                                }
                            }
                        },
                        Some(Err(_)) | None => {
                            let _ = timeout(WS_CLOSE_TIMEOUT, up_tx.send(Message::Close(None))).await;
                            break;
                        }
                    }
                }
            }
        }
    };

    // Downlink: upstream WSS -> local Go. Independently delivers upstream Close(1009)
    // and enforces graceful shutdown: idle sockets close immediately with 1001, while
    // active turns finish their terminal event and close before accepting another turn.
    let in_turn_down = Arc::clone(&in_turn);
    let mut down_shutdown = shutdown_rx;
    let downlink = async move {
        let mut shutting_down = *down_shutdown.borrow();
        if shutting_down && !in_turn_down.load(Ordering::Acquire) {
            let _ = timeout(
                WS_CLOSE_TIMEOUT,
                local_tx.send(Message::Close(Some(going_away_frame()))),
            )
            .await;
            return;
        }
        loop {
            tokio::select! {
                _ = wait_for_shutdown(&mut down_shutdown), if !shutting_down => {
                    shutting_down = true;
                    if !in_turn_down.load(Ordering::Acquire) {
                        let _ = timeout(
                            WS_CLOSE_TIMEOUT,
                            local_tx.send(Message::Close(Some(going_away_frame()))),
                        )
                        .await;
                        break;
                    }
                }
                _ = local_close.notified() => {
                    let _ = timeout(
                        WS_CLOSE_TIMEOUT,
                        local_tx.send(Message::Close(Some(going_away_frame()))),
                    )
                    .await;
                    break;
                }
                _ = local_flush.notified() => {
                    if timeout(WS_WRITE_TIMEOUT, local_tx.flush()).await.is_err() {
                        break;
                    }
                }
                from_up = up_rx.next() => {
                    match from_up {
                        Some(Ok(msg)) => match msg {
                            Message::Close(frame) => {
                                let _ = timeout(WS_CLOSE_TIMEOUT, local_tx.send(Message::Close(frame))).await;
                                break;
                            }
                            Message::Ping(_) => {
                                up_flush.notify_one();
                            }
                            Message::Pong(_) => {}
                            Message::Text(text) => {
                                let terminal = is_terminal_ws_event(&text);
                                if !matches!(timeout(WS_WRITE_TIMEOUT, local_tx.send(Message::Text(text))).await, Ok(Ok(()))) {
                                    break;
                                }
                                if terminal {
                                    in_turn_down.store(false, Ordering::Release);
                                    if shutting_down || *down_shutdown.borrow() {
                                        let _ = timeout(
                                            WS_CLOSE_TIMEOUT,
                                            local_tx.send(Message::Close(Some(going_away_frame()))),
                                        )
                                        .await;
                                        break;
                                    }
                                }
                            }
                            other => {
                                if !matches!(timeout(WS_WRITE_TIMEOUT, local_tx.send(other)).await, Ok(Ok(()))) {
                                    break;
                                }
                            }
                        },
                        Some(Err(_)) | None => {
                            let _ = timeout(WS_CLOSE_TIMEOUT, local_tx.send(Message::Close(None))).await;
                            break;
                        }
                    }
                }
            }
        }
    };

    tokio::select! {
        _ = uplink => {}
        _ = downlink => {}
    }
}
