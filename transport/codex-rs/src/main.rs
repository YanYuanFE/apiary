use std::{env, path::PathBuf, sync::Arc};

use apiary_codex_transportd::{
    http_forward::{TransportState, serve_unix},
    tls::ensure_rustls_provider,
};

fn parse_sock_path() -> PathBuf {
    let mut args = env::args().skip(1);
    while let Some(arg) = args.next() {
        if arg == "--sock"
            && let Some(val) = args.next()
        {
            return PathBuf::from(val);
        }
        if let Some(val) = arg.strip_prefix("--sock=") {
            return PathBuf::from(val);
        }
    }
    if let Ok(val) = env::var("APIARY_CODEX_TRANSPORT_SOCK")
        && !val.trim().is_empty()
    {
        return PathBuf::from(val);
    }
    PathBuf::from("/var/lib/apiary/codex-transportd.sock")
}

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    ensure_rustls_provider();
    let sock_path = parse_sock_path();
    let state = Arc::new(TransportState::new());
    tracing::info!(
        "apiary-codex-transportd listening on {}",
        sock_path.display()
    );

    let shutdown = async {
        let ctrl_c = async {
            let _ = tokio::signal::ctrl_c().await;
        };
        #[cfg(unix)]
        let terminate = async {
            use tokio::signal::unix::{SignalKind, signal};
            if let Ok(mut sig) = signal(SignalKind::terminate()) {
                sig.recv().await;
            }
        };
        #[cfg(not(unix))]
        let terminate = std::future::pending::<()>();

        tokio::select! {
            _ = ctrl_c => {},
            _ = terminate => {},
        }
        tracing::info!("apiary-codex-transportd shutting down...");
    };

    if let Err(e) = serve_unix(&sock_path, state, shutdown).await {
        tracing::error!("server exited with error: {e}");
        std::process::exit(1);
    }
}
