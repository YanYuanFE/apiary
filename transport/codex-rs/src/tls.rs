use std::{sync::OnceLock, time::Duration};

use reqwest::Client;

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
    ensure_rustls_provider();

    let mut builder = Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .connect_timeout(connect_timeout);

    if cookie_store {
        builder = builder.cookie_store(true);
    }

    if fresh_conn {
        builder = builder.pool_max_idle_per_host(0);
    } else {
        builder = builder.pool_idle_timeout(Duration::from_secs(30));
    }

    if let Some(proxy) = proxy_url.map(str::trim).filter(|s| !s.is_empty()) {
        let p = reqwest::Proxy::all(proxy).map_err(|e| format!("invalid proxy url: {e}"))?;
        builder = builder.proxy(p);
    }

    builder
        .build()
        .map_err(|e| format!("build reqwest client: {e}"))
}
