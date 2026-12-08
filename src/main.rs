// Project:   dfe-transform-vector
// File:      src/main.rs
// Purpose:   CLI entry point and orchestrator
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! CLI entry point for dfe-transform-vector.
//!
//! Uses scalo CLI module for standard arguments and subcommands.
//! Implements the [`ServiceApp`] trait for the standard DFE service lifecycle.

#[cfg(feature = "jemalloc")]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

// A build at the x86-64-v3 floor refuses an older CPU with a message instead of SIGILL.
scalo::require_cpu_floor!();

use std::path::PathBuf;
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex};
use std::time::Instant;

use clap::{Parser, Subcommand};
use scalo::cli::{CliError, CommonArgs, ServiceApp, StandardCommand, VersionInfo};
use scalo::deployment::generate_compose_fragment;
use scalo::logger::security::{self, SecurityEvent, SecurityOutcome};
use scalo::tls::{ClientTlsConfig, TlsException};
use scalo::version_check::VersionCheckConfig;
use tokio::sync::mpsc::error::TrySendError;
use tracing::{debug, error, info, warn};

use dfe_transform_vector::bridge::{self, BridgeRuntime};
use dfe_transform_vector::config::Config;
use dfe_transform_vector::config::assembler;
use dfe_transform_vector::config::loader::ENV_PREFIX;
use dfe_transform_vector::config::reload::{ReloadTrigger, run_reload_loop};
use dfe_transform_vector::config::validate::{
    check_vector_version, vector_validate, warn_if_disk_buffer_is_ephemeral,
};
use dfe_transform_vector::deployment;
use dfe_transform_vector::health;
use dfe_transform_vector::metrics::scrape::spawn_vector_scrape_task;
use dfe_transform_vector::metrics::{
    WrapperMetrics, spawn_circuit_gate_task, spawn_lifecycle_gauge_task, spawn_uptime_tick_task,
};
use tokio_util::sync::CancellationToken;

/// Git commit hash for build info metric.
const COMMIT: &str = match option_env!("GIT_COMMIT") {
    Some(c) => c,
    None => "unknown",
};

/// Longest the bridge may drain after Vector exits: scalo's retry window for a
/// refused block after shutdown, with room for the last send.
const BRIDGE_DRAIN_LIMIT: std::time::Duration = std::time::Duration::from_secs(15);
use dfe_transform_vector::vector::lifecycle::State;
use dfe_transform_vector::vector::{BackoffConfig, Lifecycle, run_lifecycle, write_openssl_floor};

/// dfe-transform-vector: Kafka-to-Kafka transform pipelines powered by Vector.dev.
#[derive(Parser, Debug)]
#[command(name = "dfe-transform-vector")]
#[command(version, about, long_about = None)]
struct App {
    /// Standard CLI arguments (config, log-level, log-format, metrics-addr, verbose, quiet).
    #[command(flatten)]
    common: CommonArgs,

    /// Subcommand (defaults to `run` if omitted).
    #[command(subcommand)]
    command: Option<AppCommand>,
}

/// Application subcommands.
///
/// Standard commands (`run`, `version`, `config-check`, `generate-artefacts`,
/// `metrics-manifest`) are flattened from scalo's [`StandardCommand`].
/// Local extensions cover Vector-specific assembly and the legacy emit-* shortcuts.
#[derive(Subcommand, Clone, Debug)]
enum AppCommand {
    /// Standard scalo commands (run, version, config-check, generate-artefacts, metrics-manifest).
    #[command(flatten)]
    Standard(StandardCommand),

    /// Assemble Vector config directory and exit.
    #[command(name = "assemble")]
    Assemble {
        /// Output directory for assembled Vector config.
        ///
        /// Defaults to `vector.config_dir`, so assembling by hand lands where
        /// `run` would have put it rather than somewhere else.
        dir: Option<String>,
    },

    /// Generate Dockerfile to stdout (legacy shortcut, prefer `generate-artefacts`).
    #[command(name = "emit-dockerfile")]
    EmitDockerfile,

    /// Generate Docker Compose fragment to stdout (legacy shortcut, prefer `generate-artefacts`).
    #[command(name = "emit-compose")]
    EmitCompose,

    /// Print deployment contract as JSON to stdout (legacy shortcut, prefer `generate-artefacts`).
    #[command(name = "emit-contract")]
    EmitContract,
}

impl ServiceApp for App {
    type Config = Config;

    #[allow(clippy::unnecessary_literal_bound)]
    fn name(&self) -> &str {
        "dfe-transform-vector"
    }

    #[allow(clippy::unnecessary_literal_bound)]
    fn env_prefix(&self) -> &str {
        ENV_PREFIX
    }

    fn version_info(&self) -> VersionInfo {
        VersionInfo::new("dfe-transform-vector", env!("CARGO_PKG_VERSION"))
    }

    fn common_args(&self) -> &CommonArgs {
        &self.common
    }

    fn command(&self) -> Option<&StandardCommand> {
        match &self.command {
            Some(AppCommand::Standard(cmd)) => Some(cmd),
            _ => None,
        }
    }

    fn load_config(&self, path: Option<&str>) -> Result<Config, CliError> {
        let config =
            Config::load(path).map_err(|e| CliError::Config(format!("failed to load: {e}")))?;
        config
            .validate()
            .map_err(|e| CliError::Config(format!("validation failed: {e}")))?;
        Ok(config)
    }

    fn work_state(&self, config: &Config) -> scalo::lifecycle::WorkState {
        config.work_state()
    }

    async fn run_service(
        &self,
        config: Config,
        runtime: scalo::cli::ServiceRuntime,
    ) -> Result<(), CliError> {
        run_transform_service(&self.common, config, runtime)
            .await
            .map_err(|e| CliError::Service(e.to_string()))
    }

    fn register_metrics(&self, manager: &scalo::metrics::MetricsManager) {
        // `metrics-manifest` and `generate-artefacts` read the registry without
        // starting the service, so the catalogue is empty until the wrapper's
        // own metrics are built against their manager.
        let _ = WrapperMetrics::register(manager, COMMIT);
    }

    fn deployment_contract(&self) -> Option<scalo::deployment::DeploymentContract> {
        Some(crate::deployment::contract())
    }

    fn version_check_defaults(&self) -> VersionCheckConfig {
        // The runtime overlays the version_check cascade keys on this, so a
        // deployment's explicit enabled: false always wins.
        VersionCheckConfig {
            api_url: "https://releases.hyperi.io/api/v1/check".into(),
            tls: ClientTlsConfig {
                exception: Some(
                    TlsException::new(
                        "releases",
                        "the releases endpoint serves a public CA chain on ECDSA P-256",
                    )
                    .signatures(["public_pki"]),
                ),
                ..Default::default()
            },
            ..Default::default()
        }
    }
}

#[tokio::main]
async fn main() {
    let mut app = App::parse();

    // Handle deployment artefact and assemble commands before entering the
    // ServiceApp lifecycle (these don't need the full logging/config/run pipeline)
    if let Some(ref cmd) = app.command {
        match cmd {
            AppCommand::EmitDockerfile => {
                match deployment::emit_dockerfile() {
                    Ok(dockerfile) => println!("{dockerfile}"),
                    Err(e) => {
                        eprintln!("error: the deployment contract is invalid: {e}");
                        std::process::exit(1);
                    }
                }
                return;
            }
            AppCommand::EmitCompose => {
                let contract = deployment::contract();
                match generate_compose_fragment(&contract) {
                    Ok(compose) => println!("{compose}"),
                    Err(e) => {
                        eprintln!("error: the deployment contract is invalid: {e}");
                        std::process::exit(1);
                    }
                }
                return;
            }
            AppCommand::EmitContract => {
                match deployment::contract().to_json() {
                    Ok(json) => println!("{json}"),
                    Err(e) => {
                        eprintln!("error: failed to serialise the deployment contract: {e}");
                        std::process::exit(1);
                    }
                }
                return;
            }
            AppCommand::Assemble { dir } => {
                let config = match Config::load(app.common.config.as_deref()) {
                    Ok(c) => c,
                    Err(e) => {
                        eprintln!("error: failed to load configuration: {e}");
                        std::process::exit(1);
                    }
                };
                if let Err(e) = config.validate() {
                    eprintln!("error: configuration validation failed: {e}");
                    std::process::exit(1);
                }
                let config_dir = PathBuf::from(dir.as_deref().unwrap_or(&config.vector.config_dir));
                if let Err(e) = assembler::assemble(&config, &config_dir) {
                    eprintln!("error: failed to assemble Vector config: {e}");
                    std::process::exit(1);
                }
                eprintln!("Vector config assembled in {}", config_dir.display());
                return;
            }
            AppCommand::Standard(_) => {
                // fall through to run_app
            }
        }
    }

    // `run_app` binds the metrics listener on `CommonArgs::effective_metrics_addr()`
    // and builds the logger from `effective_log_level()`/`effective_log_format()`.
    // Unset, those fall through to scalo's config cascade, which reads `logger.*`
    // rather than this app's `logging.*` and none of the flat `DFE_TRANSFORM_VECTOR_*`
    // overrides. Fill the args from the loaded config first. The flags and
    // their env vars are already set by then, so they still win.
    //
    // A load error is swallowed here on purpose: `run_app` loads the same config
    // again and reports the failure with its own message.
    if let Ok(config) = Config::load(app.common.config.as_deref()) {
        config.fill_common_args(&mut app.common);
    }

    // Delegate to standard ServiceApp lifecycle (logging -> config -> run_service)
    if let Err(e) = Box::pin(scalo::cli::run_app(app)).await {
        eprintln!("fatal: {e}");
        std::process::exit(1);
    }
}

/// Main service loop -- called by the `ServiceApp` lifecycle after logging and config.
async fn run_transform_service(
    common: &CommonArgs,
    config: Config,
    runtime: scalo::cli::ServiceRuntime,
) -> anyhow::Result<()> {
    info!(
        pipeline = %config.pipeline.name,
        version = env!("CARGO_PKG_VERSION"),
        "starting dfe-transform-vector"
    );

    let backoff = BackoffConfig::default();
    debug!(
        vector_binary = %config.vector.binary,
        vector_data_dir = %config.vector.data_dir,
        vector_api_enabled = config.vector.api_enabled,
        vector_api_address = %config.vector.api_address,
        vector_log_level = %config.vector.log_level,
        reload_enabled = config.reload.enabled,
        restart_initial_secs = backoff.initial.as_secs_f64(),
        restart_max_secs = backoff.max.as_secs_f64(),
        restart_backoff_multiplier = backoff.multiplier,
        restart_reset_after_secs = backoff.reset_after.as_secs_f64(),
        "startup config"
    );

    // Lifecycle state machine
    let lifecycle = Lifecycle::new();
    lifecycle.set(State::Initialising);

    // Publish readiness before anything can fail, so a probe arriving during
    // startup reads the real state rather than the unconditional 200 an
    // unreported service answers with.
    health::register_readiness(&lifecycle);

    // Check Vector binary version
    let version = check_vector_version(&config.vector).await?;
    if !version.is_empty() {
        info!(vector_version = %version, "Vector binary version detected");
    }

    // Assemble Vector config directory
    lifecycle.set(State::Validating);
    let config_dir = PathBuf::from(&config.vector.config_dir);
    assembler::assemble(&config, &config_dir)?;

    // Run vector validate on assembled config
    vector_validate(&config.vector, &config_dir).await?;
    info!("Vector config validation passed");

    let openssl_conf = write_openssl_floor(&config, &config_dir)?;

    // After assembly, so it sees the operator's transforms and sinks too -- the
    // Helm-time guard only knows about our own sink.buffer.
    warn_if_disk_buffer_is_ephemeral(&config_dir, &config.vector);

    // Wrapper metrics register on the runtime's MetricsManager -- the
    // runtime already owns the global recorder and the /metrics HTTP
    // server. We do NOT create a second MetricsManager or HTTP server
    // here (previous double-init bound the same port twice and split
    // metrics across two registries).
    let metrics = Arc::new(WrapperMetrics::register(&runtime.metrics, COMMIT));
    let started_at = Instant::now();

    // Drive the lifecycle-state gauge from lifecycle transitions
    // (the runtime's server has no pre-scrape hook, so we push).
    spawn_lifecycle_gauge_task(metrics.clone(), &lifecycle);

    // Drive scalo's ScalingPressure circuit gate from lifecycle
    // transitions. A dead Vector subprocess opens the circuit so
    // scaling_pressure pins to 0 -- more pods cannot help a down subprocess.
    // This is the one local scale signal a Vector supervisor genuinely owns;
    // Vector itself owns the Kafka consumer, so the engine's inbound
    // transport is `other` (CPU-driven default). See `scaling:` in config.
    // (crashes_total / restarts_total are counted at the source inside
    // run_lifecycle, not here -- the watch channel coalesces fast restarts.)
    // `runtime.scaling` is `None` when the scaling engine is disabled/absent;
    // the gate task skips itself in that case.
    spawn_circuit_gate_task(&lifecycle, runtime.scaling.clone());

    // Merge Vector's loopback exporter into this registry on scalo's own
    // metrics interval, so vector_* rides /metrics and the OTLP push. The same
    // scrape tells readiness whether the sink is still delivering.
    let sink_stalled = Arc::new(AtomicBool::new(false));
    health::register_sink_progress(sink_stalled.clone());

    // Shared Vector PID: the reload loop signals it, and the scrape reads a
    // change in it as a restarted Vector.
    let vector_pid: Arc<Mutex<Option<u32>>> = Arc::new(Mutex::new(None));
    spawn_vector_scrape_task(
        metrics.clone(),
        config.metrics.vector_metrics_address.clone(),
        scalo::metrics::MetricsConfig::default().update_interval,
        config.metrics.vector_metrics_expiry_ticks,
        std::time::Duration::from_secs(config.metrics.sink_stall_secs),
        sink_stalled,
        vector_pid.clone(),
    );

    // Keep uptime_seconds fresh between scrapes.
    spawn_uptime_tick_task(
        metrics.clone(),
        started_at,
        std::time::Duration::from_secs(5),
    );

    // Shutdown signal channel
    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);

    // Reload channel: SIGHUP handler and file watcher send triggers
    let (reload_tx, reload_rx) = tokio::sync::mpsc::channel::<ReloadTrigger>(4);

    // scalo cancels `runtime.shutdown` on SIGTERM or SIGINT once its Kubernetes
    // pre-stop delay has passed, so the pod leaves its Service endpoints before
    // intake stops. SIGHUP is a manual reload.
    let shutdown_tx_signal = shutdown_tx.clone();
    let reload_tx_signal = reload_tx.clone();
    let stop = runtime.shutdown.clone();
    #[allow(clippy::unwrap_used)]
    tokio::spawn(async move {
        let mut sighup =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::hangup()).unwrap();

        loop {
            tokio::select! {
                () = stop.cancelled() => {
                    info!("shutdown requested");
                    SecurityEvent::new("process.shutdown", "signal", SecurityOutcome::Success)
                        .actor("system")
                        .detail("graceful shutdown initiated")
                        .emit();
                    let _ = shutdown_tx_signal.send(true);
                    return;
                }
                // Never awaits: a send blocked on a full or unread channel would
                // stop this loop reading SIGTERM.
                _ = sighup.recv() => match reload_tx_signal.try_send(ReloadTrigger::Manual) {
                    Ok(()) => {
                        info!("received SIGHUP, triggering manual config reload");
                        security::config_changed("signal", "system", "SIGHUP received, manual config reload");
                    }
                    Err(TrySendError::Full(_)) => {
                        info!("received SIGHUP while a reload is already pending; folded into it");
                    }
                    Err(TrySendError::Closed(_)) => {
                        warn!("received SIGHUP, but reload.enabled is false; nothing reloaded");
                    }
                }
            }
        }
    });

    // Spawn config reload loop (if enabled)
    if config.reload.enabled {
        let reload_config = config.clone();
        let reload_config_path = common.config.clone();
        let reload_config_dir = config_dir.clone();
        let reload_lifecycle = lifecycle.clone();
        let reload_metrics = metrics.clone();
        let reload_pid = vector_pid.clone();
        let reload_shutdown = shutdown_tx.subscribe();
        tokio::spawn(async move {
            run_reload_loop(
                reload_config,
                reload_config_path,
                reload_config_dir,
                reload_lifecycle,
                reload_metrics,
                reload_pid,
                reload_rx,
                reload_shutdown,
            )
            .await;
        });
    } else {
        // Closed, so a SIGHUP is reported as ignored rather than queued.
        drop(reload_rx);
    }

    // Direct transport: carry records between DFE's Push protocol and Vector's.
    // Bound before Vector is spawned, so a port that cannot be taken fails
    // startup rather than surfacing once the pod is already Ready.
    let inbound_stop = CancellationToken::new();
    let outbound_stop = CancellationToken::new();
    // On its own token, so it outlives the bridge and takes the dead letters
    // of what the legs drain at shutdown.
    let dlq = if bridge::is_enabled(&config) {
        Some(
            scalo::dlq::Dlq::spawn(
                &config.dlq.0,
                "dfe-transform-vector",
                None,
                CancellationToken::new(),
            )
            .map_err(|e| anyhow::anyhow!("dlq: {e}"))?,
        )
    } else {
        None
    };
    let bridge_task = if bridge::is_enabled(&config) {
        let lent = BridgeRuntime {
            pool: runtime.worker_pool.clone(),
            pressure: runtime
                .governor
                .as_ref()
                .map(scalo::SelfRegulationGovernor::pressure),
            memory_guard: Some(Arc::clone(&runtime.memory_guard)),
            dlq: dlq.clone().map(Arc::new),
        };
        let bridge = bridge::Bridge::build(&config, lent).await?;
        // Intake stops with the shutdown signal. The leg back from Vector stays
        // up until Vector has flushed and exited.
        let mut signal = shutdown_tx.subscribe();
        let stop = inbound_stop.clone();
        tokio::spawn(async move {
            while !*signal.borrow() {
                if signal.changed().await.is_err() {
                    break;
                }
            }
            stop.cancel();
        });
        // A failed leg shuts the service down as SIGTERM would, so the process
        // exits non-zero and the pod restarts.
        let failed = CancellationToken::new();
        let on_failure = failed.clone();
        let shutdown_on_failure = shutdown_tx.clone();
        tokio::spawn(async move {
            on_failure.cancelled().await;
            let _ = shutdown_on_failure.send(true);
        });
        Some(tokio::spawn(bridge.run(
            inbound_stop.clone(),
            outbound_stop.clone(),
            failed,
        )))
    } else {
        None
    };

    // Run Vector subprocess lifecycle loop
    let result = run_lifecycle(
        &config.vector,
        &config_dir,
        openssl_conf.as_deref(),
        &lifecycle,
        &backoff,
        vector_pid.clone(),
        metrics.crashes_total.clone(),
        metrics.restarts_total.clone(),
        shutdown_rx,
    )
    .await;

    if let Err(e) = &result {
        error!(error = %e, "Vector lifecycle exited with error");
    }

    // Vector is gone, so nothing more comes back from it: let both legs drain
    // what they hold before the process exits.
    inbound_stop.cancel();
    outbound_stop.cancel();
    let bridged = match bridge_task {
        Some(task) => match tokio::time::timeout(BRIDGE_DRAIN_LIMIT, task).await {
            Ok(Ok(ended)) => ended.map_err(anyhow::Error::from),
            Ok(Err(join)) => Err(anyhow::anyhow!("bridge task ended abnormally: {join}")),
            Err(_) => {
                error!(
                    limit_secs = BRIDGE_DRAIN_LIMIT.as_secs(),
                    "bridge did not finish draining; what it still holds is answered \
                     unavailable and retried by its senders"
                );
                Ok(())
            }
        },
        None => Ok(()),
    };
    if let Some(dlq) = dlq
        && let Err(e) = dlq.shutdown().await
    {
        error!(error = %e, "the DLQ drain did not stop cleanly");
    }

    // Update final metrics
    let final_state = lifecycle.state();
    metrics.set_lifecycle_state(final_state);

    result?;
    bridged?;
    info!("shutdown complete");
    Ok(())
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;

    /// The env opt-out the charts render under the app's prefix.
    const ENABLED_VAR: &str = "DFE_TRANSFORM_VECTOR_VERSION_CHECK__ENABLED";

    /// Serialises the tests that set process-wide env vars.
    static ENV_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

    /// A config that passes `validate`, plus `extra` top-level YAML.
    fn config_yaml(extra: &str) -> String {
        let fixture = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/configs/minimal.yaml"
        );
        let base = std::fs::read_to_string(fixture).expect("read fixture");
        format!("{base}{extra}")
    }

    /// The version check `ServiceRuntime::build` resolves after `load_config`
    /// reads `yaml` as the `--config` file, with the env opt-out at `enabled`.
    ///
    /// The cascade is a process-global `OnceLock`, so each caller needs its own
    /// process, which nextest gives every test.
    #[allow(unsafe_code)]
    fn resolved_version_check(yaml: &str, enabled: Option<&str>) -> VersionCheckConfig {
        let _guard = ENV_LOCK
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("transform.yaml");
        std::fs::write(&path, yaml).expect("write config");
        let path = path.to_str().expect("utf-8 path");

        // SAFETY: test-only, serialised by ENV_LOCK
        unsafe {
            match enabled {
                Some(v) => std::env::set_var(ENABLED_VAR, v),
                None => std::env::remove_var(ENABLED_VAR),
            }
        }
        let app = App::parse_from(["dfe-transform-vector", "--config", path]);
        app.load_config(Some(path)).expect("config loads");
        let resolved =
            VersionCheckConfig::from_cascade_or(app.name(), "0.0.0", app.version_check_defaults());
        // SAFETY: test-only, serialised by ENV_LOCK
        unsafe { std::env::remove_var(ENABLED_VAR) };
        resolved
    }

    #[test]
    fn version_check_env_opt_out_stops_the_check() {
        let resolved = resolved_version_check(&config_yaml(""), Some("false"));
        assert!(
            !resolved.enabled,
            "{ENABLED_VAR}=false must stop the check under --config"
        );
    }

    #[test]
    fn version_check_config_file_opt_out_stops_the_check() {
        let yaml = config_yaml("\nversion_check:\n  enabled: false\n");
        let resolved = resolved_version_check(&yaml, None);
        assert!(
            !resolved.enabled,
            "version_check.enabled: false in the --config file must stop the check"
        );
    }

    #[test]
    fn version_check_stays_on_by_default() {
        let resolved = resolved_version_check(&config_yaml(""), None);
        assert!(resolved.enabled, "phone-home is on unless opted out");
        assert_eq!(resolved.api_url, "https://releases.hyperi.io/api/v1/check");
        let exception = resolved
            .tls
            .exception
            .expect("the releases endpoint's public CA chain needs an exception on cnsa2");
        assert_eq!(
            exception.names(scalo::tls::ExceptionAxis::Signatures),
            ["public_pki"]
        );
    }
}
