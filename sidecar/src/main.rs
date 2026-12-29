//! Strawberry Signal sidecar entrypoint.
//!
//! Transports (Wave 1 contract):
//! - `STRAWBERRY_TRANSPORT=stdio` -> NDJSON on stdin/stdout (primary,
//!   desktop). Stdout is pure protocol; all logs go to stderr.
//! - otherwise HTTP on 127.0.0.1:`PORT` (default 8792) with SSE `/events`.
//!
//! Session dir: `STRAWBERRY_SESSION_DIR` ?? `SIGNAL_SESSION_DIR` ?? `./session`.
//! Shutdown (stdin EOF, SIGINT/SIGTERM) saves the store and exits clean.

// Wave 1 skeleton + Wave 3 presage backend (cargo feature `presage`):
// the presage ingestion path (normalizeEnvelope, typing / receipt /
// remote ops in the store, backend request structs) is wired to the real
// presage backend in `backend_presage.rs` when the feature is on; without
// it the honest `UnlinkedBackend` placeholder serves imported history.
#![allow(dead_code)]

mod backend;
#[cfg(feature = "presage")]
mod backend_presage;
mod format;
mod normalize;
mod server;
mod store;

use std::path::PathBuf;
use std::sync::Arc;

#[cfg(not(feature = "presage"))]
use backend::UnlinkedBackend;
use server::{media_inline_max_bytes_from, App};

fn session_dir() -> PathBuf {
    if let Some(dir) = std::env::var_os("STRAWBERRY_SESSION_DIR") {
        if !dir.is_empty() {
            return PathBuf::from(dir);
        }
    }
    if let Some(dir) = std::env::var_os("SIGNAL_SESSION_DIR") {
        if !dir.is_empty() {
            return PathBuf::from(dir);
        }
    }
    PathBuf::from("session")
}

fn bridge_token() -> Option<String> {
    std::env::var("STRAWBERRY_BRIDGE_TOKEN")
        .ok()
        .filter(|s| !s.is_empty())
}

fn http_port() -> u16 {
    std::env::var("PORT")
        .ok()
        .and_then(|s| s.trim().parse::<u16>().ok())
        .unwrap_or(8792)
}

#[tokio::main(flavor = "multi_thread")]
async fn main() {
    if let Err(err) = run().await {
        eprintln!("[signal-sidecar] erro fatal: {err}");
        std::process::exit(1);
    }
}

async fn run() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let dir = session_dir();
    let token = bridge_token();
    let inline_max = media_inline_max_bytes_from(
        std::env::var("STRAWBERRY_MEDIA_INLINE_MAX_BYTES")
            .ok()
            .as_deref(),
    );
    let store = store::Store::load(dir.clone());
    #[cfg(feature = "presage")]
    let app = {
        let backend = backend_presage::PresageBackend::open(dir.clone()).await;
        let app = Arc::new(App::new(store, backend, dir.clone(), token, inline_max));
        // Hand the receive loop the store/broadcast/save handles and start
        // ingestion + receiving when a registration is loaded.
        app.backend().attach(app.sink()).await;
        app
    };
    #[cfg(not(feature = "presage"))]
    let app: Arc<App<UnlinkedBackend>> = Arc::new(App::new(
        store,
        UnlinkedBackend::new(),
        dir.clone(),
        token,
        inline_max,
    ));

    let use_stdio = std::env::var("STRAWBERRY_TRANSPORT").ok().as_deref() == Some("stdio");

    if use_stdio {
        eprintln!(
            "[signal] transporte stdio ativo (porta ignorada); sessão em {}",
            dir.display()
        );
        let app_stdio = Arc::clone(&app);
        tokio::select! {
            result = server::run_stdio(app_stdio) => {
                result?;
            }
            _ = server::wait_for_shutdown_signal() => {
                eprintln!("[signal] sinal de paragem recebido");
            }
        }
    } else {
        let port = http_port();
        eprintln!(
            "[signal] bridge Rust em http://127.0.0.1:{port} (sessão em {}; pid={})",
            dir.display(),
            std::process::id()
        );
        server::run_http(Arc::clone(&app), port).await?;
    }

    #[cfg(feature = "presage")]
    app.backend().shutdown();
    app.shutdown().await;
    eprintln!("[signal] store guardada; a terminar");
    Ok(())
}
