mod bridge;
mod config;
mod logging;
mod mqtt_link;
mod persistence;
mod protocol;
mod serial_link;

use anyhow::Result;
use clap::Parser;
use tokio::sync::watch;
use tracing::{error, info};

use crate::bridge::run_port_bridge;
use crate::config::{AppConfig, CliArgs};
use crate::logging::init_logging;

#[tokio::main]
async fn main() -> Result<()> {
    #[cfg(feature = "tls")]
    {
        #[allow(deprecated)]
        let _ = rustls::crypto::ring::default_provider().install_default();
    }
    let args = CliArgs::parse();
    let cfg = AppConfig::load(&args)?;
    let proto_logger = init_logging(&cfg.log);

    info!(
        "serial2mqtt v{} started (cwd: {})",
        env!("CARGO_PKG_VERSION"),
        std::env::current_dir()
            .map(|p| p.display().to_string())
            .unwrap_or_else(|_| "<unknown>".to_string())
    );

    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    let mut handles = Vec::with_capacity(cfg.serial.ports.len());
    for port in cfg.serial.ports.clone() {
        info!("configuring port : {port}");
        let cfg_clone = cfg.clone();
        let logger_clone = proto_logger.clone();
        let rx_clone = shutdown_rx.clone();
        handles.push(tokio::spawn(async move {
            if let Err(err) = run_port_bridge(port.clone(), cfg_clone, logger_clone, rx_clone).await
            {
                error!("port bridge '{port}' terminated with error: {err}");
            }
        }));
    }

    wait_for_shutdown_signal().await;
    info!("shutdown signal received, stopping bridges...");
    let _ = shutdown_tx.send(true);

    for handle in handles {
        let _ = handle.await;
    }
    Ok(())
}

async fn wait_for_shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        let mut sigterm = signal(SignalKind::terminate()).ok();
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = async {
                if let Some(ref mut s) = sigterm {
                    s.recv().await;
                } else {
                    std::future::pending::<()>().await;
                }
            } => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}
