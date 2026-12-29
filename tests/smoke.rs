#![allow(clippy::unwrap_used, clippy::expect_used)]
// Project:   dfe-transform-vector
// File:      tests/smoke.rs
// Purpose:   Startup smoke tests and CLI binary tests -- fast, no servers
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Smoke tests that catch init panics and CLI regressions before they
//! reach production. These run on every push and require no external
//! dependencies (no servers, no network).

use std::io::{BufRead as _, BufReader};
use std::process::Stdio;
use std::sync::{Mutex, MutexGuard, PoisonError};

use dfe_transform_vector::config::Config;
use dfe_transform_vector::metrics::WrapperMetrics;
use dfe_transform_vector::vector::lifecycle::State;
use dfe_transform_vector::vector::{Lifecycle, RESTART_BACKOFF};

use crate::metrics_fixture::metrics_manager;

// Only the metrics helper, not the whole of `tests/common` -- the smoke
// binary is meant to link no Kafka or broker-container machinery.
#[path = "common/metrics_fixture.rs"]
mod metrics_fixture;

/// Serialises the tests that care about the process working directory.
///
/// `config_load_no_explicit_path_is_lenient` has to `set_current_dir` into an
/// empty temp dir to prove the implicit config search finds nothing there, and
/// the working directory is per-PROCESS. Under `cargo test` -- one process per
/// test binary, a thread per test -- that move is visible to any test resolving
/// a relative fixture path at the same instant, and two below do exactly that.
/// `cargo nextest` gives every test its own process and never sees it.
static CWD: Mutex<()> = Mutex::new(());

/// Take the working-directory lock, ignoring poisoning.
///
/// A panic in one of these tests must not cascade into unrelated failures in
/// the others -- nothing here leaves shared state half-written on unwind.
fn cwd_guard() -> MutexGuard<'static, ()> {
    CWD.lock().unwrap_or_else(PoisonError::into_inner)
}

// ---------------------------------------------------------------------------
// Startup smoke tests -- catch init panics
// ---------------------------------------------------------------------------

#[test]
fn smoke_metrics_initialisation_does_not_panic() {
    // WrapperMetrics::register() registers metrics against a shared
    // MetricsManager (in production, that's the one owned by
    // scalo's ServiceRuntime). If any metric name/description is
    // invalid the registration panics. This test catches that.
    let _metrics = WrapperMetrics::register(metrics_manager(), "smoke-test-commit");
}

#[test]
fn smoke_lifecycle_initialisation_does_not_panic() {
    let lifecycle = Lifecycle::new();
    assert_eq!(lifecycle.state(), State::Initialising);

    // Walk through all state transitions
    for state in [
        State::Validating,
        State::Starting,
        State::Running,
        State::Reloading,
        State::Running,
        State::ShuttingDown,
        State::Crashed,
    ] {
        lifecycle.set(state);
        assert_eq!(lifecycle.state(), state);
    }
}

#[test]
fn smoke_config_load_from_fixture_does_not_panic() {
    // Relative fixture path -- hold the working directory still.
    let _cwd = cwd_guard();
    let config = Config::load(Some("tests/fixtures/configs/minimal.yaml"))
        .expect("fixture minimal.yaml should load");
    config.validate().expect("fixture should pass validation");
}

#[test]
fn smoke_restart_backoff_is_sane() {
    assert!(
        !RESTART_BACKOFF.base().is_zero(),
        "initial backoff must be positive"
    );
    assert!(
        RESTART_BACKOFF.max() >= RESTART_BACKOFF.base(),
        "max backoff must be >= initial"
    );
}

#[test]
fn smoke_metrics_render_after_state_transitions() {
    let manager = metrics_manager();
    let metrics = WrapperMetrics::register(manager, "smoke-render");

    // Simulate a full lifecycle
    metrics.crashes_total.increment(1);
    metrics.restarts_total.increment(2);
    metrics.record_config_reload("success");
    metrics.record_config_reload("failure");
    metrics.record_config_validation_error();
    metrics.set_lifecycle_state(State::Running);

    // Render via the shared manager (the runtime renders the same way in prod)
    let output = manager.render();

    // Must produce non-empty output
    assert!(
        !output.is_empty(),
        "metrics render produced empty output after state transitions"
    );
}

// ---------------------------------------------------------------------------
// Config validation error paths -- meaningful errors, not panics
// ---------------------------------------------------------------------------

#[test]
fn config_load_missing_explicit_path_errors_clearly() {
    // Explicit --config <path> with a missing file must error loudly with
    // the actual path. Silent fallback to defaults sends users on a wild
    // goose chase debugging the wrong validation error downstream.
    // Issue #12.
    let err = Config::load(Some("/nonexistent/config.yaml"))
        .expect_err("missing explicit --config path must error");
    let msg = err.to_string();
    assert!(
        msg.contains("/nonexistent/config.yaml"),
        "error must include the missing path, got: {msg}"
    );
}

#[test]
fn config_load_no_explicit_path_is_lenient() {
    // Implicit search (settings.yaml in CWD and scalo's other standard
    // locations) is optional by design -- missing is fine, defaults take over.
    // Only --config <path> is strict. Issue #12.
    //
    // Moves the process working directory -- exclusive for the duration.
    let _cwd = cwd_guard();
    let tmpdir = tempfile::tempdir().unwrap();
    let original = std::env::current_dir().unwrap();
    std::env::set_current_dir(tmpdir.path()).unwrap();
    let result = Config::load(None);
    std::env::set_current_dir(original).unwrap();
    assert!(
        result.is_ok(),
        "implicit search with no files present should fall back to defaults"
    );
}

#[test]
fn config_validate_empty_pipeline_name_fails() {
    let yaml = r#"
pipeline:
  name: ""
source:
  brokers:
    - "localhost:9092"
  topics:
    - "test"
  group_id: "test-group"
sink:
  brokers:
    - "localhost:9092"
  topic: "output"
"#;
    let tmpdir = tempfile::tempdir().unwrap();
    let path = tmpdir.path().join("config.yaml");
    std::fs::write(&path, yaml).unwrap();

    let config = Config::load(Some(path.to_str().unwrap()));
    // Either load fails or validate fails -- both are acceptable
    if let Ok(config) = config {
        let result = config.validate();
        assert!(
            result.is_err(),
            "empty pipeline name should fail validation"
        );
    }
}

#[test]
fn config_validate_missing_sink_topic_fails() {
    let yaml = r#"
pipeline:
  name: "test"
source:
  brokers:
    - "localhost:9092"
  topics:
    - "test"
  group_id: "test-group"
sink:
  brokers:
    - "localhost:9092"
  topic: ""
"#;
    let tmpdir = tempfile::tempdir().unwrap();
    let path = tmpdir.path().join("config.yaml");
    std::fs::write(&path, yaml).unwrap();

    let config = Config::load(Some(path.to_str().unwrap())).unwrap();
    let result = config.validate();
    assert!(result.is_err(), "empty sink topic should fail validation");
}

// ---------------------------------------------------------------------------
// CLI binary invocation -- test subcommands via cargo
// ---------------------------------------------------------------------------

#[test]
fn cli_version_prints_version() {
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_dfe-transform-vector"))
        .arg("version")
        .output()
        .expect("failed to run binary");

    assert!(output.status.success(), "version command failed");
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        stdout.contains(env!("CARGO_PKG_VERSION")),
        "version output should contain package version, got: {stdout}"
    );
}

#[test]
fn cli_config_check_with_valid_fixture() {
    // Relative fixture path, and the child inherits our working directory.
    let _cwd = cwd_guard();
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_dfe-transform-vector"))
        .args([
            "--config",
            "tests/fixtures/configs/minimal.yaml",
            "config-check",
        ])
        .output()
        .expect("failed to run binary");

    assert!(
        output.status.success(),
        "config-check should pass for valid fixture. stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}

/// The whole path, through the real binary: a config file names a metrics
/// address and a log level, and the process reports the ones it will use.
///
/// `main` has to hand those keys to `CommonArgs` before `run_app` reads them.
/// Miss that and the listener binds `0.0.0.0:9090` and the logger runs at
/// `info`, silently, no matter what the ConfigMap says. The unit tests cover `fill_common_args`. This covers the call.
#[test]
fn cli_config_check_reports_the_config_files_metrics_and_log_settings() {
    let dir = tempfile::TempDir::new().expect("tempdir");
    let path = dir.path().join("config.yaml");
    std::fs::write(
        &path,
        "pipeline:\n  name: smoke\ndfe_source: smoke_source\n\
         vector:\n  version_check: disabled\n\
         metrics:\n  address: \"0.0.0.0:19099\"\n\
         logging:\n  level: warn\n  format: text\n",
    )
    .expect("write config");

    let mut by_flag = std::process::Command::new(env!("CARGO_BIN_EXE_dfe-transform-vector"));
    by_flag.arg("--config").arg(&path);
    let mut by_env = std::process::Command::new(env!("CARGO_BIN_EXE_dfe-transform-vector"));
    by_env.env("DFE_TRANSFORM_VECTOR_CONFIG", &path);

    for (named_by, mut command) in [("--config", by_flag), ("the env var", by_env)] {
        let output = command
            .arg("config-check")
            .output()
            .expect("failed to run binary");

        assert!(
            output.status.success(),
            "config-check failed with the file named by {named_by}. stderr: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        // Match the REPORTED key, not the string anywhere in the output:
        // config-check also dumps the parsed struct, so a substring search finds
        // `address: "0.0.0.0:19099"` there and passes while the resolver still
        // says 9090.
        let stderr = String::from_utf8_lossy(&output.stderr);
        let reported = |key: &str| -> String {
            stderr
                .lines()
                .map(str::trim)
                .find(|l| l.starts_with(key))
                .unwrap_or_else(|| panic!("config-check reported no `{key}`:\n{stderr}"))
                .trim_start_matches(key)
                .trim()
                .to_string()
        };

        assert_eq!(
            ["metrics_addr", "log_level", "log_format"].map(reported),
            ["0.0.0.0:19099", "warn", "text"],
            "the file named by {named_by} never reached the listener and the logger"
        );
    }
}

/// `assemble` reads the file `DFE_TRANSFORM_VECTOR_CONFIG` names, as `run` does.
#[test]
fn cli_assemble_reads_the_file_the_env_var_names() {
    let dir = tempfile::TempDir::new().expect("tempdir");
    let path = dir.path().join("config.yaml");
    std::fs::write(
        &path,
        "pipeline:\n  name: smoke\ndfe_source: smoke_source\n\
         vector:\n  version_check: disabled\n",
    )
    .expect("write config");
    let assembled = dir.path().join("vector");

    let output = std::process::Command::new(env!("CARGO_BIN_EXE_dfe-transform-vector"))
        .env("DFE_TRANSFORM_VECTOR_CONFIG", &path)
        .arg("assemble")
        .arg(&assembled)
        .output()
        .expect("failed to run binary");

    assert!(
        output.status.success(),
        "assemble failed. stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let source =
        std::fs::read_to_string(assembled.join("00_source.yaml")).expect("read 00_source.yaml");
    assert!(source.contains("smoke_source_land"), "{source}");
}

#[test]
fn cli_emit_dockerfile_produces_output() {
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_dfe-transform-vector"))
        .arg("emit-dockerfile")
        .output()
        .expect("failed to run binary");

    assert!(output.status.success(), "emit-dockerfile failed");
    let stdout = String::from_utf8_lossy(&output.stdout);
    // Don't pin a distro -- the base image is cascade-resolved
    // (debian:trixie-slim by default). Assert a tagged FROM line exists.
    let has_tagged_from = stdout
        .lines()
        .any(|l| l.starts_with("FROM ") && l.contains(':'));
    assert!(
        has_tagged_from,
        "emit-dockerfile should produce a Dockerfile with a tagged FROM line"
    );
    // The CLI answers scalo's `emit-dockerfile` with the Vector layer spliced in.
    let committed = std::fs::read_to_string(
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("Dockerfile"),
    )
    .expect("read Dockerfile");
    assert_eq!(
        stdout.trim(),
        committed.trim(),
        "emit-dockerfile must print the committed Dockerfile, Vector layer included"
    );
}

#[test]
fn cli_generate_artefacts_writes_the_contract() {
    let out = tempfile::tempdir().expect("output dir");
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_dfe-transform-vector"))
        .args(["generate-artefacts", "--output-dir"])
        .arg(out.path())
        .output()
        .expect("failed to run binary");

    assert!(
        output.status.success(),
        "generate-artefacts failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let contract = std::fs::read_to_string(out.path().join("deployment-contract.json"))
        .expect("generate-artefacts should write the deployment contract");
    assert!(
        contract.contains("dfe-transform-vector"),
        "the contract should name the app"
    );
}

#[test]
fn cli_emit_compose_produces_output() {
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_dfe-transform-vector"))
        .arg("emit-compose")
        .output()
        .expect("failed to run binary");

    assert!(output.status.success(), "emit-compose failed");
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        stdout.contains("dfe-transform-vector"),
        "emit-compose should produce compose fragment"
    );
}

/// One worker is what a CPU limit under one core gives Tokio.
#[test]
fn the_runtime_has_at_least_two_workers() {
    let dir = tempfile::tempdir().expect("run dir");
    let config = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/configs/minimal.yaml");
    let mut child = std::process::Command::new(env!("CARGO_BIN_EXE_dfe-transform-vector"))
        .arg("--config")
        .arg(config)
        .args(["--log-format", "json", "--log-level", "info"])
        .args(["--metrics-addr", "127.0.0.1:0", "run"])
        .env("TOKIO_WORKER_THREADS", "1")
        .env("DFE_TRANSFORM_VECTOR_VERSION_CHECK__ENABLED", "false")
        .current_dir(dir.path())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .expect("start dfe-transform-vector");

    // Reading ends at the start line, or when the process exits without one.
    let log = BufReader::new(child.stderr.take().expect("piped stderr"));
    let started = log
        .lines()
        .map_while(Result::ok)
        .find(|line| line.contains("starting dfe-transform-vector"));
    let _ = child.kill();
    let _ = child.wait();

    let started = started.expect("a start line");
    assert!(started.contains(r#""workers":2"#), "{started}");
}
