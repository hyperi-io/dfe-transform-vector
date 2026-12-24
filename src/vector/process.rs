// Project:   dfe-transform-vector
// File:      src/vector/process.rs
// Purpose:   Vector subprocess spawning and management
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Vector subprocess spawning and management.
//!
//! Spawns Vector as a child process with `--config-dir`, inherits
//! stdout/stderr for log pass-through, and provides signal forwarding
//! and crash recovery with exponential backoff.

use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, AtomicU64};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use metrics::Counter;
use nix::sys::signal::{self, Signal};
use nix::unistd::Pid;
use scalo::backoff::Backoff;
use scalo::logger::security::{SecurityEvent, SecurityOutcome};
use scalo::logger::{log_debounced, log_state_change};
use tokio::process::{Child, Command};
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, info, warn};

/// Log spam protection: only log crash events at most once per 10 seconds.
static CRASH_LOG_DEBOUNCE: AtomicU64 = AtomicU64::new(0);

/// Log spam protection: only log state transitions, not every check cycle.
static VECTOR_RUNNING: AtomicBool = AtomicBool::new(false);

/// How long a freshly spawned Vector must survive before it counts as running.
///
/// A successful spawn only means fork/exec worked. A bad argv or an unreadable
/// config exits within milliseconds, and without this window every such crash
/// is advertised as a healthy start.
pub const SPAWN_SETTLE: Duration = Duration::from_millis(500);

use super::lifecycle::{Lifecycle, State};
use crate::Result;
use crate::config::{Config, VectorConfig};

/// The wait before Vector is respawned: 1 s, doubling per consecutive crash to
/// 60 s, each wait spread by 20% either way.
pub const RESTART_BACKOFF: Backoff = Backoff::new(Duration::from_secs(1), Duration::from_secs(60));

/// How long Vector must run before the crash that ends it counts as the first of
/// a new run of failures.
const HEALTHY_RESET: Duration = Duration::from_secs(300);

/// The argv Vector is started with.
///
/// No `--watch-config`: the reload loop is the only thing that changes what
/// Vector runs. It validates a staged directory, swaps it in whole and sends
/// SIGHUP, and a watcher of Vector's own would load the directory on its own
/// schedule, ahead of that validation.
///
/// Never `--dangerously-allow-env-var-interpolation`: it would expand `${VAR}`
/// in operator transforms from the pod environment, credentials included.
#[must_use]
pub fn vector_args(config_dir: &Path) -> Vec<std::ffi::OsString> {
    vec!["--config-dir".into(), config_dir.as_os_str().to_owned()]
}

/// A command for the Vector binary at `binary`, without this process's own
/// `DFE_TRANSFORM_VECTOR_*` variables.
///
/// Those carry the Kafka credentials, and VRL's `get_env_var` hands Vector's
/// environment to any transform. Vector reads the credentials from its secret
/// backend instead.
#[must_use]
pub fn vector_command(binary: &str) -> Command {
    let own_prefix = format!("{}_", crate::config::loader::ENV_PREFIX);
    let mut cmd = Command::new(binary);
    for (name, _) in std::env::vars_os() {
        if name.as_encoded_bytes().starts_with(own_prefix.as_bytes()) {
            cmd.env_remove(name);
        }
    }
    cmd
}

/// Sleep for `wait`, cut short by a shutdown request, which the caller's next
/// shutdown check then sees.
async fn sleep_unless_shutdown(wait: Duration, shutdown: &CancellationToken) {
    tokio::select! {
        () = tokio::time::sleep(wait) => {}
        () = shutdown.cancelled() => {}
    }
}

/// The OpenSSL floor file for Vector: `<config_dir>.openssl.cnf`, beside the
/// assembled config on the same writable path.
///
/// # Errors
///
/// [`crate::Error::Config`] when `config_dir` names no directory to write beside.
pub fn openssl_floor_path(config_dir: &Path) -> Result<PathBuf> {
    let name = config_dir.file_name().ok_or_else(|| {
        crate::Error::Config(format!(
            "vector.config_dir {} names no directory to write the OpenSSL floor beside",
            config_dir.display()
        ))
    })?;
    let mut floor = name.to_os_string();
    floor.push(".openssl.cnf");
    Ok(config_dir.with_file_name(floor))
}

/// Write the OpenSSL floor Vector's Kafka clients run on, and return its path
/// for Vector's `OPENSSL_CONF`, or `None` when no Kafka side has TLS on or an
/// exception adds TLS 1.2.
///
/// Vector runs its own librdkafka, so scalo never writes this floor for it.
///
/// # Errors
///
/// A side's TLS exception is invalid, or the file can't be written.
pub fn write_openssl_floor(config: &Config, config_dir: &Path) -> Result<Option<PathBuf>> {
    let floor = crate::config::generate::kafka_openssl_floor(&config.source, &config.sink)
        .map_err(crate::Error::Validation)?;
    let Some(profile) = floor else {
        return Ok(None);
    };
    let path = openssl_floor_path(config_dir)?;
    scalo::transport::kafka::write_openssl_floor(profile, Some(&path))
        .map(Some)
        .map_err(|e| {
            crate::Error::Vector(format!(
                "failed to write Vector's OpenSSL floor {}: {e}",
                path.display()
            ))
        })
}

/// Spawn Vector as a child process.
///
/// stdout/stderr are inherited, so Vector's logs pass through to pod stdout.
/// Vector takes `openssl_conf` as its `OPENSSL_CONF`.
///
/// # Errors
///
/// Returns [`crate::Error::Vector`] when the process cannot be spawned.
pub fn spawn_vector(
    vector_config: &VectorConfig,
    config_dir: &Path,
    openssl_conf: Option<&Path>,
) -> Result<Child> {
    info!(
        binary = %vector_config.binary,
        config_dir = %config_dir.display(),
        log_level = %vector_config.log_level,
        "spawning Vector subprocess"
    );

    let mut cmd = vector_command(&vector_config.binary);
    cmd.args(vector_args(config_dir));

    // Pass through Vector-specific log level
    if !vector_config.log_level.is_empty() {
        cmd.env("VECTOR_LOG", &vector_config.log_level);
    }

    // Data directory (Vector has no --data-dir CLI flag, only the env var)
    if !vector_config.data_dir.is_empty() {
        cmd.env("VECTOR_DATA_DIR", &vector_config.data_dir);
    }

    if let Some(conf) = openssl_conf {
        cmd.env("OPENSSL_CONF", conf);
    }

    cmd.stdout(Stdio::inherit())
        .stderr(Stdio::inherit())
        .kill_on_drop(true);

    let child = cmd
        .spawn()
        .map_err(|e| crate::Error::Vector(format!("failed to spawn Vector: {e}")))?;

    debug!(pid = child.id().unwrap_or(0), "Vector process spawned");
    Ok(child)
}

/// Send a signal to the Vector process with this PID.
///
/// # Errors
///
/// Returns [`crate::Error::Vector`] when the PID does not fit a signal target or the signal cannot be delivered.
pub fn signal_pid(pid: u32, sig: Signal) -> Result<()> {
    let raw = i32::try_from(pid).map_err(|_| {
        crate::Error::Vector(format!("Vector PID {pid} does not fit a signal target"))
    })?;
    signal::kill(Pid::from_raw(raw), sig).map_err(|e| {
        crate::Error::Vector(format!("failed to send {sig} to Vector PID {pid}: {e}"))
    })?;

    debug!(pid, signal = %sig, "sent signal to Vector");
    Ok(())
}

/// Send a signal to the Vector child process.
///
/// # Errors
///
/// Returns [`crate::Error::Vector`] when the child has no PID or the signal cannot be delivered.
pub fn send_signal(child: &Child, sig: Signal) -> Result<()> {
    let pid = child
        .id()
        .ok_or_else(|| crate::Error::Vector("Vector process has no PID".into()))?;
    signal_pid(pid, sig)
}

/// Run the Vector subprocess lifecycle loop.
///
/// Spawns Vector, monitors for crashes, and restarts it after `backoff`'s wait for
/// the crash count. Exits when shutdown is requested via the cancellation token.
///
/// The `vector_pid` holder is updated with the current Vector PID whenever
/// a new child is spawned, and cleared when the child exits. The reload
/// loop uses this to send SIGHUP for config hot-reload.
///
/// `crashes_total` / `restarts_total` are the authoritative Prometheus
/// counters for Vector subprocess health: incremented HERE, at the source,
/// every time the subprocess crashes and every time it is re-spawned. They
/// are counted here rather than off the lifecycle watch channel because a
/// fast Crashed->Starting->Running transition would be coalesced and lose a
/// restart. (The scaling circuit gate, which only cares about the LATEST
/// state, drives off the watch channel -- see `spawn_circuit_gate_task`.)
///
/// Uses `std::sync::Mutex` intentionally -- the lock is held for sub-microsecond
/// reads/writes of a `u32` and is never held across an `.await` point.
/// `tokio::sync::Mutex` is unnecessary overhead for this pattern.
///
/// # Errors
///
/// None in practice: a spawn failure is logged and retried after backoff, and the loop returns `Ok(())` once shutdown is requested.
#[allow(clippy::too_many_arguments)]
pub async fn run_lifecycle(
    vector_config: &VectorConfig,
    config_dir: &Path,
    openssl_conf: Option<&Path>,
    lifecycle: &Lifecycle,
    backoff: Backoff,
    vector_pid: Arc<Mutex<Option<u32>>>,
    crashes_total: Counter,
    restarts_total: Counter,
    shutdown: CancellationToken,
) -> Result<()> {
    // Consecutive failures: the index into the backoff schedule.
    let mut failures: u32 = 0;
    let mut crash_count: u64 = 0;
    // True once Vector has been spawned at least once, so the FIRST spawn is
    // the initial launch and each subsequent spawn is a restart.
    let mut spawned_once = false;

    loop {
        // Check for shutdown before (re)starting
        if shutdown.is_cancelled() {
            lifecycle.set(State::ShuttingDown);
            info!("shutdown requested, not restarting Vector");
            return Ok(());
        }

        // A (re)spawn after the first launch is a restart.
        if spawned_once {
            restarts_total.increment(1);
        }
        spawned_once = true;

        lifecycle.set(State::Starting);
        let mut child = match spawn_vector(vector_config, config_dir, openssl_conf) {
            Ok(c) => c,
            Err(e) => {
                error!(error = %e, "failed to spawn Vector");
                lifecycle.set(State::Crashed);
                crashes_total.increment(1);
                failures = failures.saturating_add(1);
                sleep_unless_shutdown(backoff.delay(failures), &shutdown).await;
                crash_count += 1;
                continue;
            }
        };

        // Publish PID for the reload loop
        *vector_pid
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = child.id();

        let started_at = Instant::now();

        // Promote to Running only once the child has survived the settle
        // window. A child that is already gone stays Starting and falls
        // through to the single crash path below.
        tokio::time::sleep(SPAWN_SETTLE).await;
        match child.try_wait() {
            // Still there: the only case that earns `Running`.
            Ok(None) => {
                lifecycle.set(State::Running);
                if log_state_change(&VECTOR_RUNNING, true) {
                    info!("Vector subprocess is running");
                }
            }
            // Already gone -- a crash-on-start, handled by the crash path below.
            Ok(Some(status)) => {
                warn!(
                    settle_ms = SPAWN_SETTLE.as_millis(),
                    exit_code = status.code().unwrap_or(-1),
                    "Vector did not survive the settle window, not reporting running"
                );
            }
            // Whether the child is alive is unknown, so it does not earn
            // `Running`; the `child.wait()` below decides.
            Err(e) => {
                error!(
                    error = %e,
                    settle_ms = SPAWN_SETTLE.as_millis(),
                    "could not tell whether Vector survived the settle window"
                );
            }
        }

        // Wait for either: child exit or shutdown signal
        let exit_status = tokio::select! {
            status = child.wait() => {
                *vector_pid.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = None;
                match status {
                    Ok(s) => s,
                    Err(e) => {
                        error!(error = %e, "error waiting for Vector process");
                        lifecycle.set(State::Crashed);
                        crashes_total.increment(1);
                        crash_count += 1;
                        failures = failures.saturating_add(1);
                        sleep_unless_shutdown(backoff.delay(failures), &shutdown).await;
                        continue;
                    }
                }
            }
            () = shutdown.cancelled() => {
                // Shutdown requested -- forward SIGTERM to Vector
                *vector_pid.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = None;
                lifecycle.set(State::ShuttingDown);
                log_state_change(&VECTOR_RUNNING, false);
                info!("shutdown requested, sending SIGTERM to Vector");
                SecurityEvent::new("process.shutdown", "SIGTERM_forward", SecurityOutcome::Success)
                    .actor("system")
                    .detail("graceful shutdown initiated")
                    .emit();
                if let Err(e) = send_signal(&child, Signal::SIGTERM) {
                    warn!(error = %e, "failed to send SIGTERM to Vector");
                }

                // Wait for child to exit with timeout
                let timeout = Duration::from_secs(55);
                match tokio::time::timeout(timeout, child.wait()).await {
                    Ok(Ok(status)) => {
                        info!(exit_code = status.code().unwrap_or(-1), "Vector exited after SIGTERM");
                    }
                    Ok(Err(e)) => {
                        error!(error = %e, "error waiting for Vector shutdown");
                    }
                    Err(_) => {
                        warn!("Vector did not exit within {timeout:?}, sending SIGKILL");
                        let _ = child.kill().await;
                    }
                }
                return Ok(());
            }
        };

        // Vector exited unexpectedly
        let uptime = started_at.elapsed();
        let exit_code = exit_status.code().unwrap_or(-1);
        crashes_total.increment(1);
        crash_count += 1;

        // Log spam protection: debounce crash logs in tight restart loops
        if log_debounced(&CRASH_LOG_DEBOUNCE, 10_000) {
            error!(
                exit_code,
                uptime_secs = uptime.as_secs(),
                crash_count,
                "Vector exited unexpectedly"
            );
        }

        // Security audit trail: deliberately NOT debounced -- every crash
        // is a security-relevant event for the audit log
        SecurityEvent::new("process.crash", "vector_subprocess", SecurityOutcome::Error)
            .reason(&format!("exit_code={exit_code}"))
            .detail(&format!(
                "crash_count={crash_count}, uptime_secs={}",
                uptime.as_secs()
            ))
            .emit();

        log_state_change(&VECTOR_RUNNING, false);
        lifecycle.set(State::Crashed);

        failures = failures_after_crash(failures, uptime);
        let wait = backoff.delay(failures);
        info!(
            backoff_secs = wait.as_secs_f64(),
            crash_count, "restarting Vector after backoff"
        );
        sleep_unless_shutdown(wait, &shutdown).await;
    }
}

/// The consecutive failures after a crash that ended a run of `uptime`: one more
/// than `failures`, or the first of a new run when Vector had been healthy for
/// [`HEALTHY_RESET`].
fn failures_after_crash(failures: u32, uptime: Duration) -> u32 {
    if uptime >= HEALTHY_RESET {
        1
    } else {
        failures.saturating_add(1)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A watcher in Vector reloads the directory whenever it changes, ahead of
    /// the reload loop's validation and without a SIGHUP the loop can answer for.
    #[test]
    fn vector_watches_no_config_of_its_own() {
        let args: Vec<String> = vector_args(Path::new("/tmp/assembled"))
            .iter()
            .map(|a| a.to_string_lossy().into_owned())
            .collect();
        assert_eq!(args, ["--config-dir", "/tmp/assembled"], "{args:?}");
    }

    /// VRL's `get_env_var` reads Vector's environment, so the supervisor's own
    /// variables, the Kafka credentials among them, reach no Vector process:
    /// not the `--version` check, not `validate`, not the running one.
    #[tokio::test]
    #[allow(unsafe_code)]
    async fn no_vector_process_sees_the_supervisors_own_variables() {
        use std::os::unix::fs::PermissionsExt;

        // SAFETY: nextest runs each test in its own process, and nothing else
        // in this one touches the environment.
        unsafe {
            std::env::set_var(
                "DFE_TRANSFORM_VECTOR_SINK_SASL_PASSWORD",
                "probe-credential",
            );
            std::env::set_var("DFE_TRANSFORM_VECTOR_PROBE_OTHER", "probe-other");
            std::env::set_var("PROBE_OPERATOR_VARIABLE", "kept");
        }
        let dir = tempfile::tempdir().unwrap();
        let config_dir = dir.path().join("config");
        std::fs::create_dir(&config_dir).unwrap();
        let script = dir.path().join("vector");
        std::fs::write(
            &script,
            format!(
                "#!/bin/sh\nenv > \"{}/env-$1.txt\"\necho 'vector 0.0.0 (stand-in)'\n",
                dir.path().display()
            ),
        )
        .unwrap();
        std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
        let config = VectorConfig {
            binary: script.to_string_lossy().into_owned(),
            version: "0.0.0".into(),
            version_check: "strict".into(),
            ..VectorConfig::default()
        };

        crate::config::validate::check_vector_version(&config)
            .await
            .unwrap();
        crate::config::validate::vector_validate(&config, &config_dir)
            .await
            .unwrap();
        spawn_vector(&config, &config_dir, None)
            .unwrap()
            .wait()
            .await
            .unwrap();

        for argv0 in ["--version", "validate", "--config-dir"] {
            let seen = std::fs::read_to_string(dir.path().join(format!("env-{argv0}.txt")))
                .unwrap_or_else(|e| panic!("the {argv0} run wrote no environment: {e}"));
            assert!(
                !seen.contains("probe-credential") && !seen.contains("probe-other"),
                "the {argv0} run saw a DFE_TRANSFORM_VECTOR_ variable"
            );
            assert!(
                seen.contains("PROBE_OPERATOR_VARIABLE=kept"),
                "the {argv0} run lost the rest of the environment"
            );
        }
    }

    /// A Kafka side on TLS gets its profile's OpenSSL floor written beside the
    /// assembled config, and with none on TLS no file is written.
    #[test]
    fn the_openssl_floor_is_written_beside_the_config_for_kafka_tls() {
        let dir = tempfile::tempdir().unwrap();
        let config_dir = dir.path().join("config");
        let mut config = Config::default();
        assert_eq!(write_openssl_floor(&config, &config_dir).unwrap(), None);
        assert!(!openssl_floor_path(&config_dir).unwrap().exists());

        config.sink.tls.enabled = true;
        config.sink.tls.profile = scalo::tls::CryptoProfile::Cnsa2;
        let floor = write_openssl_floor(&config, &config_dir)
            .unwrap()
            .expect("a floor with TLS on");
        assert_eq!(floor, dir.path().join("config.openssl.cnf"));
        let text = std::fs::read_to_string(&floor).unwrap();
        for line in [
            "MinProtocol = TLSv1.3",
            "Ciphersuites = TLS_AES_256_GCM_SHA384",
            "Groups = MLKEM1024:SecP384r1MLKEM1024:secp384r1",
        ] {
            assert!(text.contains(line), "{line}: {text}");
        }

        std::fs::remove_file(&floor).unwrap();
        config.sink.tls.exception = Some(
            scalo::tls::TlsException::new("broker", "a TLS 1.2 broker")
                .signatures(["public_pki"])
                .versions(["tls12"]),
        );
        assert_eq!(write_openssl_floor(&config, &config_dir).unwrap(), None);
        assert!(!floor.exists());
    }

    /// Vector runs with the floor file as its `OPENSSL_CONF`, and with no floor
    /// keeps the one it inherits.
    #[tokio::test]
    async fn vector_takes_the_openssl_floor_as_its_openssl_conf() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().unwrap();
        let config_dir = dir.path().join("config");
        std::fs::create_dir(&config_dir).unwrap();
        let seen = dir.path().join("env.txt");
        let script = dir.path().join("vector");
        std::fs::write(
            &script,
            format!("#!/bin/sh\nenv > \"{}\"\n", seen.display()),
        )
        .unwrap();
        std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
        let config = VectorConfig {
            binary: script.to_string_lossy().into_owned(),
            ..VectorConfig::default()
        };
        let floor = openssl_floor_path(&config_dir).unwrap();
        let inherited = std::env::var("OPENSSL_CONF").ok();

        for (given, want) in [
            (Some(floor.as_path()), Some(floor.display().to_string())),
            (None, inherited),
        ] {
            spawn_vector(&config, &config_dir, given)
                .unwrap()
                .wait()
                .await
                .unwrap();
            let env = std::fs::read_to_string(&seen).unwrap();
            let conf = env
                .lines()
                .find_map(|line| line.strip_prefix("OPENSSL_CONF="))
                .map(String::from);
            assert_eq!(conf, want, "given {given:?}");
        }
    }

    /// Each wait sits within 20% of 1 s doubled per consecutive crash, and
    /// never passes 60 s.
    #[test]
    fn restart_waits_double_from_a_second_to_a_minute() {
        for (failures, low_ms, high_ms) in [
            (1, 800, 1_200),
            (2, 1_600, 2_400),
            (3, 3_200, 4_800),
            (6, 25_600, 38_400),
            (7, 48_000, 60_000),
            (8, 48_000, 60_000),
            (u32::MAX, 48_000, 60_000),
        ] {
            for _ in 0..50 {
                let wait = RESTART_BACKOFF.delay(failures);
                assert!(
                    (Duration::from_millis(low_ms)..=Duration::from_millis(high_ms))
                        .contains(&wait),
                    "{failures} failures waited {wait:?}"
                );
            }
        }
    }

    /// A run of five minutes or more is healthy, so the crash that ends it
    /// starts the schedule again, and a shorter one carries on from the last.
    #[test]
    fn a_healthy_run_resets_the_failure_count() {
        for (failures, uptime_secs, want) in [
            (4, 299, 5),
            (4, 300, 1),
            (4, 3_600, 1),
            (0, 1, 1),
            (u32::MAX, 1, u32::MAX),
        ] {
            assert_eq!(
                failures_after_crash(failures, Duration::from_secs(uptime_secs)),
                want,
                "{failures} failures, then a run of {uptime_secs} s"
            );
        }
    }
}
