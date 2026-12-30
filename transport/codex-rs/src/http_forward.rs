use std::{
    collections::HashMap,
    convert::Infallible,
    future::Future,
    io,
    path::Path,
    pin::Pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use async_compression::tokio::bufread::{GzipDecoder, ZstdDecoder};
use bytes::Bytes;
use futures::{Stream, TryStreamExt};
use http::{HeaderMap, HeaderName, HeaderValue, Method, Request, Response, StatusCode};
use http_body_util::{BodyExt, Full, StreamBody, combinators::UnsyncBoxBody};
use hyper::{
    body::{Frame, Incoming},
    service::service_fn,
};
use hyper_util::rt::TokioIo;
use reqwest::{
    Client,
    cookie::{CookieStore as _, Jar},
};
use sha2::{Digest, Sha256};
use tokio::{net::UnixListener, sync::Notify};
use tokio_util::io::{ReaderStream, StreamReader};

use crate::{tls::build_reqwest_client_with_jar, ws_bridge::handle_ws_bridge};

pub const HDR_METHOD: &str = "x-apiary-transport-method";
pub const HDR_TARGET: &str = "x-apiary-transport-target";
pub const HDR_PROXY: &str = "x-apiary-transport-proxy";
pub const HDR_ACCOUNT: &str = "x-apiary-transport-account";
pub const HDR_FRESH_CONN: &str = "x-apiary-transport-fresh-conn";
pub const HDR_COMPRESS: &str = "x-apiary-transport-compress";
pub const HDR_ERROR: &str = "x-apiary-transport-error";

const CONTROL_PREFIX: &str = "x-apiary-transport-";
const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(15);
const MAX_CACHED_CLIENTS: usize = 256;

pub type RespBody = UnsyncBoxBody<Bytes, io::Error>;

#[derive(Clone)]
struct CachedClient {
    client: Client,
    jar: Option<Arc<Jar>>,
}

pub struct TransportState {
    clients: Mutex<HashMap<String, CachedClient>>,
    connect_timeout: Duration,
    active_ws: Arc<AtomicUsize>,
    ws_drained: Arc<Notify>,
}

impl Default for TransportState {
    fn default() -> Self {
        Self::new()
    }
}

impl TransportState {
    pub fn new() -> Self {
        Self {
            clients: Mutex::new(HashMap::new()),
            connect_timeout: DEFAULT_CONNECT_TIMEOUT,
            active_ws: Arc::new(AtomicUsize::new(0)),
            ws_drained: Arc::new(Notify::new()),
        }
    }

    pub fn with_connect_timeout(connect_timeout: Duration) -> Self {
        Self {
            clients: Mutex::new(HashMap::new()),
            connect_timeout,
            active_ws: Arc::new(AtomicUsize::new(0)),
            ws_drained: Arc::new(Notify::new()),
        }
    }

    pub fn cached_client_count(&self) -> usize {
        self.clients.lock().unwrap_or_else(|e| e.into_inner()).len()
    }

    pub fn active_ws_count(&self) -> usize {
        self.active_ws.load(Ordering::Relaxed)
    }

    fn get_or_build_client(
        &self,
        account_id: &str,
        proxy_url: Option<&str>,
        fresh_conn: bool,
    ) -> Result<CachedClient, String> {
        if fresh_conn {
            let (client, jar) =
                build_reqwest_client_with_jar(proxy_url, true, false, self.connect_timeout)?;
            return Ok(CachedClient { client, jar });
        }
        let key = client_cache_key(account_id, proxy_url);
        {
            let guard = self.clients.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(c) = guard.get(&key) {
                return Ok(c.clone());
            }
        }
        // Only enable per-client cookie jars for account-scoped pools so anonymous
        // calls cannot leak cookies across unrelated callers.
        let enable_cookies = !account_id.is_empty();
        let (client, jar) =
            build_reqwest_client_with_jar(proxy_url, false, enable_cookies, self.connect_timeout)?;
        let cached = CachedClient { client, jar };
        let mut guard = self.clients.lock().unwrap_or_else(|e| e.into_inner());
        if guard.len() >= MAX_CACHED_CLIENTS {
            guard.clear();
        }
        Ok(guard.entry(key).or_insert(cached).clone())
    }
}

/// Merges cookies from the client's `Jar` into an explicit incoming `Cookie`
/// header without letting incoming routing pins (e.g. `__oailb`, `__cflb`)
/// cause `reqwest` to skip stored Cloudflare cookies (`__cf_bm`, `_cfuvid`).
/// Explicit incoming cookie values take precedence on name collisions.
fn merge_jar_cookies_into_header(
    jar: &Jar,
    target_url: &reqwest::Url,
    headers: &mut HeaderMap,
) {
    if !headers.contains_key(http::header::COOKIE) {
        return;
    }
    let Some(jar_val) = jar.cookies(target_url) else {
        return;
    };
    let Ok(jar_str) = jar_val.to_str() else {
        return;
    };

    let mut explicit_parts: Vec<String> = Vec::new();
    let mut explicit_names: Vec<String> = Vec::new();
    for val in headers.get_all(http::header::COOKIE) {
        let Ok(s) = val.to_str() else {
            continue;
        };
        for seg in s.split(';') {
            let trimmed = seg.trim();
            if trimmed.is_empty() {
                continue;
            }
            if let Some((name, _)) = trimmed.split_once('=') {
                explicit_names.push(name.trim().to_owned());
            }
            explicit_parts.push(trimmed.to_owned());
        }
    }

    let mut merged: Vec<String> = Vec::new();
    for seg in jar_str.split(';') {
        let trimmed = seg.trim();
        if trimmed.is_empty() {
            continue;
        }
        if let Some((name, _)) = trimmed.split_once('=') {
            let name = name.trim();
            if explicit_names.iter().any(|n| n == name) {
                continue;
            }
        }
        merged.push(trimmed.to_owned());
    }
    merged.extend(explicit_parts);
    if merged.is_empty() {
        return;
    }
    if let Ok(hv) = HeaderValue::from_str(&merged.join("; ")) {
        headers.insert(http::header::COOKIE, hv);
    }
}

fn client_cache_key(account_id: &str, proxy_url: Option<&str>) -> String {
    let mut hasher = Sha256::new();
    hasher.update(account_id.as_bytes());
    hasher.update([0]);
    hasher.update(proxy_url.unwrap_or("").as_bytes());
    hex::encode(hasher.finalize())
}

pub(crate) fn json_response(
    status: StatusCode,
    error_code: Option<&str>,
    body: serde_json::Value,
) -> Response<RespBody> {
    let bytes = Bytes::from(body.to_string());
    let mut builder = Response::builder()
        .status(status)
        .header(http::header::CONTENT_TYPE, "application/json");
    if let Some(code) = error_code {
        builder = builder.header(HDR_ERROR, code);
    }
    builder
        .body(
            Full::new(bytes)
                .map_err(|never| match never {})
                .boxed_unsync(),
        )
        .expect("valid json response")
}

pub(crate) fn is_hop_by_hop(name: &str) -> bool {
    matches!(
        name,
        "connection"
            | "keep-alive"
            | "proxy-authenticate"
            | "proxy-authorization"
            | "proxy-connection"
            | "te"
            | "trailer"
            | "transfer-encoding"
            | "upgrade"
            | "host"
            | "content-length"
    )
}

pub(crate) fn header_str<'a>(headers: &'a HeaderMap, key: &str) -> Option<&'a str> {
    headers
        .get(key)
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
}

fn is_tls_cert_error(err: &reqwest::Error) -> bool {
    let mut cur: Option<&(dyn std::error::Error + 'static)> = Some(err);
    while let Some(e) = cur {
        let lower = e.to_string().to_ascii_lowercase();
        if lower.contains("certificate")
            || lower.contains("unknown issuer")
            || lower.contains("not trusted")
            || lower.contains("self signed")
            || lower.contains("self-signed")
            || lower.contains("x509")
            || lower.contains("hostname mismatch")
        {
            return true;
        }
        cur = e.source();
    }
    false
}

fn classify_reqwest_error(err: &reqwest::Error) -> &'static str {
    if is_tls_cert_error(err) {
        "tls_cert_error"
    } else if err.is_timeout() {
        "timeout"
    } else if err.is_connect() {
        "connect_error"
    } else if err.is_builder() {
        "builder_error"
    } else if err.is_body() {
        "body_error"
    } else {
        "transport_error"
    }
}

pub async fn handle_request(
    state: Arc<TransportState>,
    req: Request<Incoming>,
) -> Result<Response<RespBody>, Infallible> {
    let (_tx, rx) = tokio::sync::watch::channel(false);
    handle_request_with_shutdown(state, req, rx).await
}

async fn handle_request_with_shutdown(
    state: Arc<TransportState>,
    req: Request<Incoming>,
    shutdown_rx: tokio::sync::watch::Receiver<bool>,
) -> Result<Response<RespBody>, Infallible> {
    let resp = match (req.method(), req.uri().path()) {
        (&Method::GET, "/healthz") => json_response(
            StatusCode::OK,
            None,
            serde_json::json!({
                "ok": true,
                "service": "apiary-codex-transportd",
                "http_clients": state.cached_client_count(),
                "active_ws": state.active_ws_count(),
            }),
        ),
        (&Method::POST, "/v1/http") => handle_http_forward(state, req).await,
        (&Method::GET, "/v1/ws") => {
            handle_ws_bridge(
                req,
                state.connect_timeout,
                Arc::clone(&state.active_ws),
                Arc::clone(&state.ws_drained),
                shutdown_rx,
            )
            .await
        }
        _ => json_response(
            StatusCode::NOT_FOUND,
            None,
            serde_json::json!({"error": "not found"}),
        ),
    };
    Ok(resp)
}

async fn handle_http_forward(
    state: Arc<TransportState>,
    req: Request<Incoming>,
) -> Response<RespBody> {
    let (parts, incoming_body) = req.into_parts();

    let method_str = header_str(&parts.headers, HDR_METHOD).unwrap_or("GET");
    let method = match Method::from_bytes(method_str.as_bytes()) {
        Ok(m) => m,
        Err(e) => {
            return json_response(
                StatusCode::BAD_REQUEST,
                Some("invalid_method"),
                serde_json::json!({"error": format!("invalid method {method_str:?}: {e}")}),
            );
        }
    };
    let Some(target) = header_str(&parts.headers, HDR_TARGET) else {
        return json_response(
            StatusCode::BAD_REQUEST,
            Some("missing_target"),
            serde_json::json!({"error": "missing x-apiary-transport-target header"}),
        );
    };
    let target_url = match reqwest::Url::parse(target) {
        Ok(u) if matches!(u.scheme(), "http" | "https") => u,
        Ok(u) => {
            return json_response(
                StatusCode::BAD_REQUEST,
                Some("invalid_target"),
                serde_json::json!({"error": format!("unsupported target scheme {:?}", u.scheme())}),
            );
        }
        Err(e) => {
            return json_response(
                StatusCode::BAD_REQUEST,
                Some("invalid_target"),
                serde_json::json!({"error": format!("invalid target url: {e}")}),
            );
        }
    };

    let proxy = header_str(&parts.headers, HDR_PROXY).map(str::to_owned);
    let account = header_str(&parts.headers, HDR_ACCOUNT)
        .unwrap_or("")
        .to_owned();
    let fresh_conn = header_str(&parts.headers, HDR_FRESH_CONN)
        .is_some_and(|v| v == "1" || v.eq_ignore_ascii_case("true"));
    let compress_zstd =
        header_str(&parts.headers, HDR_COMPRESS).is_some_and(|v| v.eq_ignore_ascii_case("zstd"));

    let cached = match state.get_or_build_client(&account, proxy.as_deref(), fresh_conn) {
        Ok(c) => c,
        Err(e) => {
            return json_response(
                StatusCode::BAD_GATEWAY,
                Some("client_build_error"),
                serde_json::json!({"error": e}),
            );
        }
    };
    let client = cached.client;

    let mut upstream_headers = HeaderMap::new();
    for (name, value) in &parts.headers {
        let lower = name.as_str();
        if lower.starts_with(CONTROL_PREFIX) || is_hop_by_hop(lower) {
            continue;
        }
        upstream_headers.append(name.clone(), value.clone());
    }
    if !upstream_headers.contains_key(http::header::RANGE)
        && !upstream_headers.contains_key(http::header::ACCEPT_ENCODING)
    {
        upstream_headers.insert(
            http::header::ACCEPT_ENCODING,
            HeaderValue::from_static("zstd,gzip"),
        );
    }

    let raw_body = match incoming_body.collect().await {
        Ok(collected) => collected.to_bytes(),
        Err(e) => {
            return json_response(
                StatusCode::BAD_REQUEST,
                Some("read_body_error"),
                serde_json::json!({"error": format!("read incoming body: {e}")}),
            );
        }
    };

    let already_encoded = upstream_headers
        .get(http::header::CONTENT_ENCODING)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| !v.trim().is_empty() && !v.eq_ignore_ascii_case("identity"));

    let final_body = if compress_zstd && !raw_body.is_empty() && !already_encoded {
        match zstd::stream::encode_all(&raw_body[..], 3) {
            Ok(compressed) => {
                upstream_headers.insert(
                    http::header::CONTENT_ENCODING,
                    HeaderValue::from_static("zstd"),
                );
                Bytes::from(compressed)
            }
            Err(e) => {
                return json_response(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Some("zstd_encode_error"),
                    serde_json::json!({"error": format!("zstd encode failed: {e}")}),
                );
            }
        }
    } else {
        raw_body
    };

    if let Some(jar) = cached.jar.as_deref() {
        merge_jar_cookies_into_header(jar, &target_url, &mut upstream_headers);
    }
    let mut req_builder = client.request(method, target_url).headers(upstream_headers);
    if !final_body.is_empty() {
        req_builder = req_builder.body(final_body);
    }
    let upstream_req = match req_builder.build() {
        Ok(r) => r,
        Err(e) => {
            return json_response(
                StatusCode::BAD_GATEWAY,
                Some("request_build_error"),
                serde_json::json!({"error": format!("build upstream request: {e}")}),
            );
        }
    };

    let upstream_resp = match client.execute(upstream_req).await {
        Ok(r) => r,
        Err(e) => {
            let class = classify_reqwest_error(&e);
            return json_response(
                StatusCode::BAD_GATEWAY,
                Some(class),
                serde_json::json!({"error": e.to_string()}),
            );
        }
    };

    let status = upstream_resp.status();
    let content_encoding = upstream_resp
        .headers()
        .get(http::header::CONTENT_ENCODING)
        .and_then(|v| v.to_str().ok())
        .map(|s| s.trim().to_ascii_lowercase());

    let decode_mode = match content_encoding.as_deref() {
        Some("zstd") => Some(DecodeMode::Zstd),
        Some("gzip") => Some(DecodeMode::Gzip),
        _ => None,
    };

    let mut resp_builder = Response::builder().status(status);
    for (name, value) in upstream_resp.headers() {
        let lower = name.as_str();
        if is_hop_by_hop(lower) || lower.starts_with(CONTROL_PREFIX) {
            continue;
        }
        if decode_mode.is_some()
            && (lower == http::header::CONTENT_ENCODING.as_str()
                || lower == http::header::CONTENT_LENGTH.as_str())
        {
            continue;
        }
        if let Ok(hn) = HeaderName::from_bytes(name.as_str().as_bytes()) {
            resp_builder = resp_builder.header(hn, value.clone());
        }
    }

    let raw_stream = upstream_resp.bytes_stream().map_err(io::Error::other);

    let frame_stream: Pin<Box<dyn Stream<Item = Result<Frame<Bytes>, io::Error>> + Send>> =
        match decode_mode {
            Some(DecodeMode::Zstd) => {
                let mut dec = ZstdDecoder::new(StreamReader::new(raw_stream));
                dec.multiple_members(true);
                Box::pin(ReaderStream::new(dec).map_ok(Frame::data))
            }
            Some(DecodeMode::Gzip) => {
                let mut dec = GzipDecoder::new(StreamReader::new(raw_stream));
                dec.multiple_members(true);
                Box::pin(ReaderStream::new(dec).map_ok(Frame::data))
            }
            None => Box::pin(raw_stream.map_ok(Frame::data)),
        };

    resp_builder
        .body(StreamBody::new(frame_stream).boxed_unsync())
        .expect("valid streaming response")
}

#[derive(Copy, Clone)]
enum DecodeMode {
    Zstd,
    Gzip,
}

/// Validates `sock_path` before binding: refuses to touch non-socket paths (regular files,
/// symlinks, directories) or active live sockets, and only unlinks confirmed stale sockets.
#[cfg(unix)]
fn prepare_unix_socket_path(sock_path: &Path) -> io::Result<()> {
    use std::os::unix::fs::FileTypeExt;

    match std::fs::symlink_metadata(sock_path) {
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e),
        Ok(meta) => {
            if !meta.file_type().is_socket() {
                return Err(io::Error::new(
                    io::ErrorKind::AlreadyExists,
                    format!("refusing to remove non-socket path {}", sock_path.display()),
                ));
            }
            match std::os::unix::net::UnixStream::connect(sock_path) {
                Ok(_) => Err(io::Error::new(
                    io::ErrorKind::AddrInUse,
                    format!("unix socket {} is already active", sock_path.display()),
                )),
                Err(e)
                    if matches!(
                        e.kind(),
                        io::ErrorKind::ConnectionRefused | io::ErrorKind::NotFound
                    ) =>
                {
                    std::fs::remove_file(sock_path)
                }
                Err(e) => Err(io::Error::new(
                    io::ErrorKind::AddrInUse,
                    format!(
                        "refusing to replace unix socket {} (probe failed: {e})",
                        sock_path.display()
                    ),
                )),
            }
        }
    }
}

#[cfg(unix)]
fn socket_dev_ino(path: &Path) -> Option<(u64, u64)> {
    use std::os::unix::fs::{FileTypeExt, MetadataExt};
    let meta = std::fs::symlink_metadata(path).ok()?;
    meta.file_type()
        .is_socket()
        .then_some((meta.dev(), meta.ino()))
}

#[cfg(unix)]
fn remove_owned_socket(path: &Path, expected: Option<(u64, u64)>) {
    if let Some(want) = expected
        && socket_dev_ino(path) == Some(want)
    {
        let _ = std::fs::remove_file(path);
    }
}

/// Runs the Unix socket HTTP/1.1 sidecar listener until `shutdown` resolves.
pub async fn serve_unix<F>(
    sock_path: &Path,
    state: Arc<TransportState>,
    shutdown: F,
) -> io::Result<()>
where
    F: Future<Output = ()>,
{
    if let Some(parent) = sock_path.parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent)?;
    }
    #[cfg(unix)]
    prepare_unix_socket_path(sock_path)?;

    let listener = UnixListener::bind(sock_path)?;
    #[cfg(unix)]
    let bound_socket_id = socket_dev_ino(sock_path);
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(sock_path, std::fs::Permissions::from_mode(0o660));
    }

    let mut shutdown = std::pin::pin!(shutdown);
    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    let mut active_tasks = tokio::task::JoinSet::new();

    loop {
        tokio::select! {
            _ = &mut shutdown => {
                break;
            }
            accepted = listener.accept() => {
                match accepted {
                    Ok((stream, _)) => {
                        let st = Arc::clone(&state);
                        let mut conn_shutdown = shutdown_rx.clone();
                        let req_shutdown = shutdown_rx.clone();
                        active_tasks.spawn(async move {
                            let io = TokioIo::new(stream);
                            let svc = service_fn(move |req| {
                                handle_request_with_shutdown(
                                    Arc::clone(&st),
                                    req,
                                    req_shutdown.clone(),
                                )
                            });
                            let conn = hyper::server::conn::http1::Builder::new()
                                .keep_alive(true)
                                .serve_connection(io, svc)
                                .with_upgrades();
                            let mut conn = std::pin::pin!(conn);
                            let res = tokio::select! {
                                r = &mut conn => r,
                                _ = async {
                                    while !*conn_shutdown.borrow_and_update() {
                                        if conn_shutdown.changed().await.is_err() {
                                            break;
                                        }
                                    }
                                } => {
                                    conn.as_mut().graceful_shutdown();
                                    conn.await
                                }
                            };
                            if let Err(err) = res {
                                tracing::debug!("unix http1 connection ended: {err}");
                            }
                        });
                    }
                    Err(e) => {
                        tracing::warn!("accept error on {}: {e}", sock_path.display());
                        tokio::time::sleep(Duration::from_millis(50)).await;
                    }
                }
            }
            Some(_) = active_tasks.join_next(), if !active_tasks.is_empty() => {}
        }
    }

    // Stop accepting new callers immediately so Go falls back to uTLS without blocking,
    // and signal idle keep-alive connections to close while in-flight requests drain.
    drop(listener);
    #[cfg(unix)]
    remove_owned_socket(sock_path, bound_socket_id);
    let _ = shutdown_tx.send(true);

    // Drain both in-flight HTTP handlers and active upgraded WebSocket bridges before exit.
    let _ = tokio::time::timeout(Duration::from_secs(30), async {
        while active_tasks.join_next().await.is_some() {}
        loop {
            let notified = state.ws_drained.notified();
            if state.active_ws_count() == 0 {
                break;
            }
            notified.await;
        }
    })
    .await;
    Ok(())
}
