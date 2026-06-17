mod models;
#[cfg(feature = "sandstorm")]
mod sandstorm;
mod search;
mod state;
mod web;

#[cfg(feature = "sandstorm")]
pub mod activity_capnp {
    include!(concat!(
        env!("OUT_DIR"),
        "/opt/sandstorm/latest/usr/include/sandstorm/activity_capnp.rs"
    ));
}
#[cfg(feature = "sandstorm")]
pub mod grain_capnp {
    include!(concat!(env!("OUT_DIR"), "/sandstorm/grain_capnp.rs"));
}
#[cfg(feature = "sandstorm")]
pub mod identity_capnp {
    include!(concat!(
        env!("OUT_DIR"),
        "/opt/sandstorm/latest/usr/include/sandstorm/identity_capnp.rs"
    ));
}
#[cfg(feature = "sandstorm")]
pub mod mail_feed_capnp {
    include!(concat!(env!("OUT_DIR"), "/capnp/mail_feed_capnp.rs"));
}
#[cfg(feature = "sandstorm")]
pub mod powerbox_capnp {
    include!(concat!(env!("OUT_DIR"), "/sandstorm/powerbox_capnp.rs"));
}
#[cfg(feature = "sandstorm")]
pub mod sandstorm_http_bridge_capnp {
    include!(concat!(
        env!("OUT_DIR"),
        "/opt/sandstorm/latest/usr/include/sandstorm/sandstorm_http_bridge_capnp.rs"
    ));
}
#[cfg(feature = "sandstorm")]
pub mod util_capnp {
    include!(concat!(env!("OUT_DIR"), "/sandstorm/util_capnp.rs"));
}

use anyhow::{Context, Result};
use search::MailIndex;
use state::StateStore;
use std::{
    env,
    net::SocketAddr,
    path::PathBuf,
    sync::{Arc, atomic::AtomicBool},
    time::Duration,
};
use tokio::time::MissedTickBehavior;

pub struct AppContext {
    pub index: MailIndex,
    pub state: StateStore,
    pub subscription_active: AtomicBool,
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

    let data_dir = PathBuf::from(
        env::var("MAIL_SEARCH_DATA_DIR").unwrap_or_else(|_| "/tmp/mail-search".into()),
    );
    std::fs::create_dir_all(&data_dir).with_context(|| format!("create {}", data_dir.display()))?;

    let context = Arc::new(AppContext {
        index: MailIndex::open(&data_dir.join("tantivy"))?,
        state: StateStore::new(data_dir.join("state.json")),
        subscription_active: AtomicBool::new(false),
        #[cfg(feature = "sandstorm")]
        sandstorm_api_socket: PathBuf::from(
            env::var("MAIL_SEARCH_SANDSTORM_API").unwrap_or_else(|_| "/tmp/sandstorm-api".into()),
        ),
    });

    tokio::spawn(index_commit_loop(context.index.clone()));

    #[cfg(feature = "sandstorm")]
    match sandstorm::start_app_hooks(context.clone()).await {
        Ok(()) => tracing::info!("exported Sandstorm AppHooks"),
        Err(error) => tracing::warn!(%error, "could not export Sandstorm AppHooks"),
    }

    #[cfg(feature = "sandstorm")]
    match sandstorm::restore_saved_subscription(context.clone()).await {
        Ok(true) => tracing::info!("restored saved Mail Bridge subscription"),
        Ok(false) => {}
        Err(error) => tracing::warn!(%error, "could not restore saved Mail Bridge subscription"),
    }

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

async fn index_commit_loop(index: MailIndex) {
    let mut interval = tokio::time::interval(Duration::from_secs(5));
    interval.set_missed_tick_behavior(MissedTickBehavior::Skip);

    loop {
        interval.tick().await;
        match index.commit_if_pending() {
            Ok(true) => tracing::debug!("committed pending mail index documents"),
            Ok(false) => {}
            Err(error) => tracing::warn!(%error, "could not commit pending mail index documents"),
        }
    }
}
