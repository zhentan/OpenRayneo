// Copyright 2026 OpenRayneo Contributors
// SPDX-License-Identifier: Apache-2.0

//! `openrayneo-linux` daemon: BlueZ pure-BLE transport + single plug-and-play
//! PipeWire virtual microphone behind the hardened `127.0.0.1` HTTP bridge.

use clap::Parser;
use openrayneo_linux::audio::PipeWireAudioEngine;
use openrayneo_linux::http::auth::load_or_create_token;
use openrayneo_linux::http::server::bind_and_serve;
use openrayneo_linux::session::{SessionCoordinator, SHUTDOWN_BUDGET};
use openrayneo_linux::transport::BleTransport;
use openrayneo_linux::types::{
    AudioEngine, BleTransportConfig, BridgeError, DemandMode, GlassesTransport, MicModeConfig,
    PipeWireAudioConfig, SourceMode,
};
use std::net::{Ipv4Addr, SocketAddr};
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::signal::unix::{signal, SignalKind};
use tokio::sync::watch;

#[derive(Debug, Parser)]
#[command(name = "openrayneo-linux", version, about = "Native headless Linux bridge for RayNeo iO smart glasses")]
struct Cli {
    /// Loopback HTTP port (always bound on 127.0.0.1).
    #[arg(long, default_value_t = 8765)]
    port: u16,
    /// Only connect to glasses with this BLE MAC address.
    #[arg(long)]
    mac: Option<String>,
    /// BlueZ adapter name (e.g. hci0).
    #[arg(long)]
    adapter: Option<String>,
    /// Bearer token file (default: $XDG_CONFIG_HOME/openrayneo/token or ~/.config/openrayneo/token).
    #[arg(long)]
    token_file: Option<PathBuf>,
    /// Virtual-mic demand activation mode: auto, on, or off.
    #[arg(long, env = "OPENRAYNEO_MIC_MODE", default_value = "auto")]
    mic_mode: DemandMode,
    /// Virtual-mic audio source routing: wearer, ambient, or mix.
    #[arg(long, env = "OPENRAYNEO_MIC_SOURCE", default_value = "wearer")]
    mic_source: SourceMode,
    /// Opt-in: also create the legacy secondary ambient channel-2 virtual microphone.
    #[arg(long, overrides_with = "disable_ch2")]
    enable_ch2: bool,
    /// Do not create the ambient channel-2 virtual microphone (default).
    #[arg(long, overrides_with = "enable_ch2")]
    disable_ch2: bool,
    /// Path to libopus.so.0.
    #[arg(long, env = "OPENRAYNEO_OPUS_LIBRARY")]
    opus_library: Option<String>,
    /// Do not attempt a glasses connection at startup.
    #[arg(long)]
    no_connect_on_start: bool,
}

impl Cli {
    fn resolve_enable_ch2(&self) -> bool {
        self.enable_ch2 && !self.disable_ch2
    }
}

#[tokio::main]
async fn main() -> ExitCode {
    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info"));
    tracing_subscriber::fmt().with_env_filter(filter).init();
    match run(Cli::parse()).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            tracing::error!("{err}");
            ExitCode::FAILURE
        }
    }
}

async fn run(cli: Cli) -> Result<(), BridgeError> {
    let token = load_or_create_token(cli.token_file.as_deref())?;
    let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
    let shutdown_cancel = Arc::new(AtomicBool::new(false));
    install_shutdown_signals(shutdown_tx, Arc::clone(&shutdown_cancel))?;

    let ble_config = BleTransportConfig {
        mac_filter: cli.mac.clone(),
        adapter_name: cli.adapter.clone(),
        ..BleTransportConfig::default()
    };
    let audio_config = PipeWireAudioConfig {
        enable_ch2: cli.resolve_enable_ch2(),
        opus_library_path: cli.opus_library.clone(),
    };
    let mic_config = MicModeConfig {
        demand_mode: cli.mic_mode,
        source_mode: cli.mic_source,
        ..MicModeConfig::default()
    };

    let transport: Arc<dyn GlassesTransport> = Arc::new(BleTransport::new(ble_config));
    let audio: Arc<dyn AudioEngine> = match PipeWireAudioEngine::new_async(
        audio_config,
        shutdown_rx.clone(),
        Arc::clone(&shutdown_cancel),
    )
    .await
    {
        Ok(engine) => Arc::new(engine),
        Err(_) if *shutdown_rx.borrow() => {
            tracing::info!("shutdown requested during PipeWire initialization");
            return Ok(());
        }
        Err(err) => return Err(err),
    };
    if *shutdown_rx.borrow() {
        let deadline = tokio::time::Instant::now() + SHUTDOWN_BUDGET;
        transport.begin_shutdown_admission();
        audio.begin_shutdown();
        transport.finish_shutdown(deadline).await;
        return Ok(());
    }

    let coordinator = Arc::new(
        SessionCoordinator::with_default_timeout(transport.clone(), audio.clone())
            .with_mic_config(mic_config),
    );
    let inbound = coordinator.spawn_inbound_loop();
    let demand = coordinator.spawn_mic_demand_loop();
    let addr = SocketAddr::from((Ipv4Addr::LOCALHOST, cli.port));
    let server = bind_and_serve(addr, coordinator.clone(), token).await?;
    tracing::info!("OpenRayneo Linux bridge listening at http://{}", server.addr);

    if !cli.no_connect_on_start && !*shutdown_rx.borrow() {
        let transport = transport.clone();
        tokio::spawn(async move {
            match transport.connect().await {
                Ok(d) => tracing::info!("glasses connected (dataChannelReady={})", d.data_channel_ready),
                Err(err) => tracing::warn!("startup connect failed (non-fatal): {err}"),
            }
        });
    }

    let _ = shutdown_rx.wait_for(|&stopped| stopped).await;
    tracing::info!("shutting down");
    let shutdown_deadline = tokio::time::Instant::now() + SHUTDOWN_BUDGET;
    transport.begin_shutdown_admission();
    audio.begin_shutdown();
    coordinator.shutdown_with_deadline(shutdown_deadline).await;
    transport.finish_shutdown(shutdown_deadline).await;
    let _ = server.shutdown.send(());
    let server_budget = shutdown_deadline
        .saturating_duration_since(tokio::time::Instant::now())
        .min(Duration::from_secs(1));
    if !server_budget.is_zero() {
        match tokio::time::timeout(server_budget, server.task).await {
            Ok(Ok(result)) => result?,
            Ok(Err(err)) => tracing::warn!("HTTP server task ended abnormally: {err}"),
            Err(_) => tracing::warn!("HTTP server task timed out during shutdown"),
        }
    }
    demand.abort();
    inbound.abort();
    Ok(())
}

fn install_shutdown_signals(
    shutdown_tx: watch::Sender<bool>,
    shutdown_cancel: Arc<AtomicBool>,
) -> Result<(), BridgeError> {
    let install = |kind: SignalKind| {
        signal(kind).map_err(|e| BridgeError::internal(format!("signal handler: {e}")))
    };
    let mut interrupt = install(SignalKind::interrupt())?;
    let mut terminate = install(SignalKind::terminate())?;
    tokio::spawn(async move {
        tokio::select! {
            _ = interrupt.recv() => {}
            _ = terminate.recv() => {}
        }
        shutdown_cancel.store(true, Ordering::SeqCst);
        let _ = shutdown_tx.send(true);
    });
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cli_defaults_single_mic_and_parses_mode_flags() {
        let def = Cli::parse_from(["openrayneo-linux"]);
        assert!(!def.resolve_enable_ch2());
        assert_eq!(def.mic_mode, DemandMode::Auto);
        assert_eq!(def.mic_source, SourceMode::Wearer);

        let opt_in = Cli::parse_from([
            "openrayneo-linux",
            "--enable-ch2",
            "--mic-mode",
            "on",
            "--mic-source",
            "mix",
        ]);
        assert!(opt_in.resolve_enable_ch2());
        assert_eq!(opt_in.mic_mode, DemandMode::On);
        assert_eq!(opt_in.mic_source, SourceMode::Mix);

        let overridden = Cli::parse_from(["openrayneo-linux", "--enable-ch2", "--disable-ch2"]);
        assert!(!overridden.resolve_enable_ch2());

        let re_enabled = Cli::parse_from(["openrayneo-linux", "--disable-ch2", "--enable-ch2"]);
        assert!(re_enabled.resolve_enable_ch2());
    }
}
