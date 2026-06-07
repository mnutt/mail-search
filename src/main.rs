mod models;
mod search;
#[cfg(feature = "sandstorm")]
mod sandstorm;
mod state;
mod web;

use anyhow::{Context, Result};
use search::MailIndex;
use std::{env, net::SocketAddr, path::PathBuf, sync::Arc};
use state::StateStore;

pub struct AppContext {
    pub index: MailIndex,
    pub state: StateStore,
    #[cfg(feature = "sandstorm")]
    pub sandstorm_api_socket: PathBuf,
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "mail_search=info,tower_http=warn".into()),
        )
        .init();

    let data_dir = PathBuf::from(env::var("MAIL_SEARCH_DATA_DIR").unwrap_or_else(|_| "/tmp/mail-search".into()));
    std::fs::create_dir_all(&data_dir)
        .with_context(|| format!("create {}", data_dir.display()))?;

    let context = Arc::new(AppContext {
        index: MailIndex::open(&data_dir.join("tantivy"))?,
        state: StateStore::new(data_dir.join("state.json")),
        #[cfg(feature = "sandstorm")]
        sandstorm_api_socket: PathBuf::from(
            env::var("MAIL_SEARCH_SANDSTORM_API").unwrap_or_else(|_| "/tmp/sandstorm-api".into()),
        ),
    });

    let port: u16 = env::var("PORT")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(8000);
    let addr = SocketAddr::from(([127, 0, 0, 1], port));
    let listener = tokio::net::TcpListener::bind(addr)
        .await
        .with_context(|| format!("bind {addr}"))?;

    tracing::info!(%addr, data_dir = %data_dir.display(), "mail-search listening");
    axum::serve(listener, web::router(context))
        .with_graceful_shutdown(shutdown_signal())
        .await
        .context("serve http")?;

    Ok(())
}

async fn shutdown_signal() {
    let _ = tokio::signal::ctrl_c().await;
}

