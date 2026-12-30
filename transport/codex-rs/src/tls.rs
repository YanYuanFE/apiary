use std::{
    sync::{Arc, OnceLock},
    time::Duration,
};

use reqwest::{Client, cookie::Jar};

/// Installs aws-lc-rs as the default rustls CryptoProvider (supporting X25519MLKEM768)
/// for WebSocket handshakes, matching official Codex CLI and codex-proxy-rs.
pub fn ensure_rustls_provider() {
    static INSTALL: OnceLock<()> = OnceLock::new();
    INSTALL.get_or_init(|| {
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    });
}

/// Builds a Codex HTTP/1.1-only reqwest::Client using native-tls
/// (vendored OpenSSL 3.x on Linux, SecureTransport on macOS), with no h2 ALPN.
pub fn build_reqwest_client(
    proxy_url: Option<&str>,
    fresh_conn: bool,
    cookie_store: bool,
    connect_timeout: Duration,
) -> Result<Client, String> {
    let (client, _) =
        build_reqwest_client_with_jar(proxy_url, fresh_conn, cookie_store, connect_timeout)?;
    Ok(client)
}

/// Same as `build_reqwest_client`, also returning the shared `Jar` when
/// `cookie_store` is enabled so callers can merge explicit routing cookies
/// (e.g. `__oailb`/`__cflb`) with stored Cloudflare cookies (`__cf_bm`) without
/// `reqwest` skipping its cookie store.
pub fn build_reqwest_client_with_jar(
    proxy_url: Option<&str>,
    fresh_conn: bool,
    cookie_store: bool,
    connect_timeout: Duration,
) -> Result<(Client, Option<Arc<Jar>>), String> {
    ensure_rustls_provider();

    let mut builder = Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .connect_timeout(connect_timeout);

    let jar = if cookie_store {
        let jar = Arc::new(Jar::default());
        builder = builder.cookie_provider(Arc::clone(&jar));
        Some(jar)
    } else {
        None
    };

    if fresh_conn {
        builder = builder.pool_max_idle_per_host(0);
    } else {
        builder = builder.pool_idle_timeout(Duration::from_secs(30));
    }

    if let Some(proxy) = proxy_url.map(str::trim).filter(|s| !s.is_empty()) {
        let p = reqwest::Proxy::all(proxy).map_err(|e| format!("invalid proxy url: {e}"))?;
        builder = builder.proxy(p);
    }

    let client = builder
        .build()
        .map_err(|e| format!("build reqwest client: {e}"))?;
    Ok((client, jar))
}
