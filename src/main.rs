mod api;
mod cluster;
mod config;
mod crawl;
mod db;
mod discord;
mod duolingo;
mod export;
mod gephi;
mod json_util;
mod model;
mod state;

use anyhow::Result;
use clap::Parser;
use std::net::SocketAddr;
use tracing_subscriber::EnvFilter;

use crate::config::Config;
use crate::state::AppState;

#[derive(Parser, Debug, Clone)]
#[command(name = "duo-crawler", about = "Fast Duolingo follower/following network crawler")]
struct Args {
    /// Bind host (default: 0.0.0.0, env DUO_HOST)
    #[arg(long, env = "DUO_HOST")]
    host: Option<String>,
    /// Bind port (default: 8000, env DUO_PORT)
    #[arg(long, env = "DUO_PORT")]
    port: Option<u16>,
    /// Data directory for DB and settings (env DUO_DATA_DIR)
    #[arg(long, env = "DUO_DATA_DIR", default_value = ".")]
    data_dir: String,
    /// Run without web UI (headless). Uses settings/env for crawl config.
    #[arg(long, env = "DUO_HEADLESS", default_value_t = false, value_parser = clap::builder::BoolishValueParser::new())]
    headless: bool,
    /// Auto-start a crawl on boot (useful for headless/docker)
    #[arg(long, env = "DUO_AUTOSTART", default_value_t = false, value_parser = clap::builder::BoolishValueParser::new())]
    autostart: bool,
    /// Starting username (overrides settings on boot when autostarting)
    #[arg(long, env = "DUO_START_USERNAME")]
    start_username: Option<String>,
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info,duo_crawler=info")),
        )
        .with_target(false)
        .init();

    let args = Args::parse();
    let mut config = Config::load(&args.data_dir)?;
    if let Some(h) = args.host {
        config.host = h;
    }
    if let Some(p) = args.port {
        config.port = p;
    }
    config.data_dir = args.data_dir.clone();
    config.headless = args.headless;
    if let Some(u) = args.start_username {
        if !u.trim().is_empty() {
            config.settings.start_username = u.trim().to_string();
        }
    }
    config.ensure_dirs()?;

    let state = AppState::new(config.clone()).await?;
    crate::discord::spawn_discord_tasks(state.clone());

    if args.autostart {
        let s = state.clone();
        tokio::spawn(async move {
            // small delay so server/logging comes up
            tokio::time::sleep(std::time::Duration::from_millis(500)).await;
            let mode = s.0.config.read().await.settings.cluster_mode.clone();
            if mode == "worker" {
                tracing::info!("Autostart: worker mode, starting worker loop");
                s.start_worker().await;
            } else {
                match s.start_crawl(false).await {
                    Ok(msg) => tracing::info!("Autostart: {}", msg),
                    Err(e) => tracing::error!("Autostart failed: {}", e),
                }
            }
        });
    } else {
        // In worker mode, always keep worker loop ready to be woken by primary
        let mode = state.0.config.read().await.settings.cluster_mode.clone();
        if mode == "worker" {
            state.start_worker().await;
        }
    }

    if args.headless {
        tracing::info!("Running in headless mode (no web UI). Press Ctrl+C to stop.");
        // In headless mode we still run the API server for cluster/webhook/health use
        // unless DUO_NO_API=1; but simpler to always serve - it's lightweight.
        let serve = std::env::var("DUO_NO_API").ok().as_deref() != Some("1");
        if serve {
            let addr: SocketAddr = format!("{}:{}", config.host, config.port).parse()?;
            tracing::info!("API server listening on http://{}", addr);
            let app = api::router(state.clone());
            let listener = tokio::net::TcpListener::bind(addr).await?;
            axum::serve(listener, app.into_make_service_with_connect_info::<SocketAddr>())
                .with_graceful_shutdown(shutdown_signal())
                .await?;
        } else {
            shutdown_signal().await;
        }
    } else {
        let addr: SocketAddr = format!("{}:{}", config.host, config.port).parse()?;
        tracing::info!("Web UI listening on http://{}", addr);
        let app = api::router(state.clone());
        let listener = tokio::net::TcpListener::bind(addr).await?;
        axum::serve(listener, app.into_make_service_with_connect_info::<SocketAddr>())
            .with_graceful_shutdown(shutdown_signal())
            .await?;
    }

    state.shutdown().await;
    Ok(())
}

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut sig) = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            sig.recv().await;
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();
    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }
    tracing::info!("Shutdown signal received");
}
