// Project:   dfe-transform-vector
// File:      src/config/reload.rs
// Purpose:   Hot-reload: what is watched, change classification, reload workflow
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Hot-reload support for transform config changes.
//!
//! scalo's [`ConfigWatch`] polls the main config file and every transform file,
//! and takes SIGHUP. A change is classified as safe (transforms only) or unsafe
//! (source/sink changes), then triggers the appropriate reload.
//!
//! It polls rather than using inotify because S3-backed mounts (s3fs, goofys,
//! Mountpoint for S3) do not generate filesystem notification events.
//!
//! A change is assembled and validated beside the directory Vector reads, and
//! swapped in only once it passes. See [`super::staging`].
//!
//! Vector refuses a reload it cannot apply and carries on with the config it
//! was running, so the SIGHUP succeeding says nothing about the outcome. The
//! outcome is read from Vector's own reload counters, and a refused reload
//! swaps back the directory Vector is running.

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use nix::sys::signal::Signal;
use scalo::config::watch::{ConfigTrigger, ConfigWatch, WatchSource};
use scalo::logger::security;
use tokio_util::sync::CancellationToken;
use tracing::{error, info, warn};

use super::loader::{Config, TransformConfig};
use super::staging::{Published, Staged};
use super::validate::vector_validate;
use crate::metrics::scrape::{ReloadCounts, fetch_exposition};
use crate::vector::lifecycle::{Lifecycle, State};
use crate::vector::process::signal_pid;

/// How long Vector has to report a reload: it rebuilds and health-checks every
/// changed component before counting it.
const RELOAD_CONFIRM_TIMEOUT: Duration = Duration::from_secs(60);

/// How often Vector's exporter is read while a reload is pending.
const RELOAD_CONFIRM_POLL: Duration = Duration::from_secs(1);

/// Result of classifying what changed between two configs.
#[derive(Debug, PartialEq)]
pub enum ChangeKind {
    /// No changes detected.
    None,
    /// Only transform files changed -- safe for hot-reload via SIGHUP.
    TransformsOnly,
    /// Source, sink, or other infrastructure changed -- requires full restart.
    Unsafe,
}

/// Classify the difference between old and new config.
///
/// Only `transforms` changes are safe for hot-reload. Everything else is bound
/// at startup (servers, connections, labels) and needs a pod restart.
///
/// Compares the whole config with `transforms` swapped for the old one, so a
/// field added to [`Config`] joins the comparison without an edit here.
pub fn classify_change(old: &Config, new: &Config) -> ChangeKind {
    if old == new {
        return ChangeKind::None;
    }

    let mut without_transforms = new.clone();
    without_transforms.transforms = old.transforms.clone();

    if *old == without_transforms {
        ChangeKind::TransformsOnly
    } else {
        ChangeKind::Unsafe
    }
}

/// What starts a reload: an edit to the main config file or a transform file,
/// or SIGHUP. With `reload.enabled` false no file is watched, and SIGHUP is
/// still taken so that it doesn't end the process.
///
/// The files as they are now count as applied, so call it before they are
/// assembled: an edit made during startup is then a change. So is one made to
/// the main config since `config` was loaded from it.
///
/// # Panics
///
/// Outside a tokio runtime, or when no SIGHUP handler can be registered.
#[must_use]
pub async fn config_watch(config: &Config, config_path: Option<&str>) -> ConfigWatch {
    if !config.reload.enabled {
        return ConfigWatch::new(None, Duration::ZERO).with_sighup(true);
    }
    // Without `--config`, `Config::load` reads the working directory's `settings.yaml`.
    let main = PathBuf::from(config_path.unwrap_or("settings.yaml"));
    let poll = Duration::from_secs(config.reload.poll_interval_secs);
    let unprimed = || {
        ConfigWatch::new(Some(main.clone()), poll)
            .with_sources(transform_sources(&config.transforms))
            .with_sighup(true)
    };
    let mut watch = unprimed();
    watch.prime().await;
    let path = config_path.map(str::to_owned);
    let now = off_runtime("reading the config", move || Config::load(path.as_deref())).await;
    if now.is_ok_and(|now| now == *config) {
        watch
    } else {
        unprimed()
    }
}

/// The transform files `transforms` names.
fn transform_sources(transforms: &TransformConfig) -> Vec<WatchSource> {
    let dir = transforms
        .dir
        .iter()
        .map(|dir| WatchSource::dir(dir, &["yaml", "yml"]));
    let files = transforms.files.iter().flatten();
    dir.chain(files.map(|file| WatchSource::File(file.into())))
        .collect()
}

/// Hand `Running` back at the end of a reload, but only while this loop still
/// owns the `Reloading` it set.
///
/// `owns_reloading` is false when the reload never entered `Reloading` at all
/// (the subprocess was not running when the change landed), and the
/// compare-and-set fails when the supervisor has recorded a crash mid-reload.
/// Either way the state is left as the supervisor last reported it.
fn end_reload(lifecycle: &Lifecycle, owns_reloading: bool) {
    if owns_reloading {
        lifecycle.set_if(State::Reloading, State::Running);
    }
}

/// How Vector answered a reload it was signalled for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum VectorReload {
    /// Vector counted the reload as applied.
    Applied,
    /// Vector did not apply it and kept its running config, for these reasons.
    Refused(Vec<String>),
    /// Vector reported neither before the deadline, for this reason.
    Unconfirmed(String),
}

/// Read Vector's reload counters from its exporter at `address`.
///
/// # Errors
///
/// The exporter could not be read, or its exposition does not parse.
pub async fn read_reload_counts(address: &str) -> Result<ReloadCounts, String> {
    let body = fetch_exposition(address).await?;
    ReloadCounts::parse(&body)
        .ok_or_else(|| format!("{address} returned an exposition that does not parse"))
}

/// Wait for Vector to report the reload it was signalled for, reading its
/// exporter every `poll` until `timeout`.
///
/// `before` is the reading taken before the signal. A refusal counted in the
/// same reading as an applied reload wins: putting back the running config is
/// the side of the tie that cannot leave the directory ahead of Vector.
pub async fn await_vector_reload(
    address: &str,
    before: &ReloadCounts,
    timeout: Duration,
    poll: Duration,
) -> VectorReload {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        let unread = match read_reload_counts(address).await {
            Ok(now) => {
                let refused = now.refused_since(before);
                if !refused.is_empty() {
                    return VectorReload::Refused(refused);
                }
                if now.applied > before.applied {
                    return VectorReload::Applied;
                }
                None
            }
            Err(e) => Some(e),
        };
        if tokio::time::Instant::now() >= deadline {
            return VectorReload::Unconfirmed(unread.unwrap_or_else(|| {
                format!("Vector counted no reload applied or refused within {timeout:?}")
            }));
        }
        tokio::time::sleep(poll).await;
    }
}

/// Swap back the config directory Vector is running.
async fn roll_back(published: Published, config_dir: &Path) {
    if let Err(e) = off_runtime("putting back the running config", move || {
        published.roll_back()
    })
    .await
    {
        error!(
            error = %e,
            dir = %config_dir.display(),
            "could not put back the config directory Vector is running"
        );
    }
}

/// Drop a staged change on the blocking pool.
async fn discard(staged: Staged) {
    if let Err(e) = off_runtime("dropping the staged change", move || {
        staged.discard();
        Ok(())
    })
    .await
    {
        error!(error = %e, "could not drop the staged change");
    }
}

/// Keep a published change, dropping the config it replaced, on the blocking
/// pool.
async fn commit(published: Published) {
    if let Err(e) = off_runtime("dropping the replaced config", move || {
        published.commit();
        Ok(())
    })
    .await
    {
        error!(error = %e, "could not drop the replaced config");
    }
}

/// Run filesystem work on the blocking pool: on an S3-backed mount one read,
/// walk or rename can take seconds, which on a runtime worker stalls the
/// bridge, the supervisor and shutdown with it.
async fn off_runtime<T: Send + 'static>(
    what: &'static str,
    work: impl FnOnce() -> crate::Result<T> + Send + 'static,
) -> crate::Result<T> {
    tokio::task::spawn_blocking(work)
        .await
        .map_err(|e| crate::Error::Config(format!("{what} did not finish: {e}")))?
}

/// What one reload attempt came to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Attempt {
    /// The directory Vector reads holds the change.
    Done,
    /// The change needs a pod restart, which no retry gives it.
    NeedsRestart,
    /// The attempt failed, and the same files may reload once the cause clears.
    Failed,
}

/// What a reload attempt needs from the process around it.
struct Reloader {
    config_path: Option<String>,
    config_dir: PathBuf,
    lifecycle: Lifecycle,
    metrics: Arc<crate::metrics::WrapperMetrics>,
    vector_pid: Arc<Mutex<Option<u32>>>,
}

impl Reloader {
    /// Re-load the config and, for a transform change, assemble, validate,
    /// publish and signal it, from `current`, the config Vector runs.
    ///
    /// Returns the config the directory now holds when the attempt is
    /// [`Attempt::Done`].
    async fn attempt(&self, current: &Config) -> (Attempt, Option<Config>) {
        let metrics = &self.metrics;

        // Re-load config from file, and validate it: both read files.
        let path = self.config_path.clone();
        let loaded = off_runtime("re-loading the config", move || {
            Config::load(path.as_deref()).map(|config| {
                let valid = config.validate();
                (config, valid)
            })
        })
        .await;
        let (new_config, valid) = match loaded {
            Ok(loaded) => loaded,
            Err(e) => {
                error!(error = %e, "failed to re-load config during reload");
                metrics.record_config_reload("error");
                metrics.record_config_validation_error();
                return (Attempt::Failed, None);
            }
        };

        // Validate new config
        if let Err(e) = valid {
            error!(error = %e, "new config validation failed during reload");
            metrics.record_config_reload("error");
            metrics.record_config_validation_error();
            security::input_validation_failure("config_reload", &e.to_string(), None);
            return (Attempt::Failed, None);
        }

        // Transform files are read at assembly, not held in `Config`, so an
        // unchanged config still re-assembles: the file edit is the change.
        match classify_change(current, &new_config) {
            ChangeKind::Unsafe => {
                warn!(
                    "non-transform config changed -- requires pod restart. \
                     Only transform YAML file changes can be hot-reloaded."
                );
                metrics.record_config_reload("rejected");
                return (Attempt::NeedsRestart, None);
            }
            change @ (ChangeKind::None | ChangeKind::TransformsOnly) => {
                info!(
                    ?change,
                    "transform change detected, proceeding with hot-reload"
                );
            }
        }

        // `Reloading` counts as ready, so it is only ever entered from
        // `Running`. A config change landing mid crash-backoff must not flip
        // /readyz to 200 for a subprocess that is not there. Every exit path
        // below hands the state back through `end_reload`.
        let owns_reloading = self.lifecycle.set_if(State::Running, State::Reloading);
        let attempt = self.publish(current, &new_config).await;
        end_reload(&self.lifecycle, owns_reloading);
        match attempt {
            Attempt::Done => (Attempt::Done, Some(new_config)),
            Attempt::NeedsRestart | Attempt::Failed => (attempt, None),
        }
    }

    /// Assemble, validate and publish `new_config`, then signal Vector and
    /// read how it answered.
    async fn publish(&self, current: &Config, new_config: &Config) -> Attempt {
        let metrics = &self.metrics;
        let config_dir = &self.config_dir;

        let (assembling, into) = (new_config.clone(), config_dir.clone());
        let assembled = off_runtime("assembling the change", move || {
            Staged::assemble(&assembling, &into)
        })
        .await;
        let staged = match assembled {
            Ok(staged) => staged,
            Err(e) => {
                error!(error = %e, "failed to re-assemble config during reload");
                metrics.record_config_reload("error");
                return Attempt::Failed;
            }
        };

        if let Err(e) = vector_validate(&new_config.vector, staged.dir()).await {
            error!(error = %e, "vector validate failed during reload");
            metrics.record_config_reload("error");
            metrics.record_config_validation_error();
            discard(staged).await;
            return Attempt::Failed;
        }

        let published = match off_runtime("publishing the change", move || staged.publish()).await {
            Ok(published) => published,
            Err(e) => {
                error!(error = %e, "failed to publish the validated config during reload");
                metrics.record_config_reload("error");
                return Attempt::Failed;
            }
        };

        // A Vector started from here on reads the new config, so it stays
        // published whether or not this one can be signalled.
        let pid = self
            .vector_pid
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .as_ref()
            .copied();
        let Some(pid) = pid else {
            warn!("Vector process not running, skipping SIGHUP");
            metrics.record_config_reload("error");
            commit(published).await;
            return Attempt::Done;
        };
        let exporter = &current.metrics.vector_metrics_address;
        let before = read_reload_counts(exporter).await;
        if let Err(e) = signal_pid(pid, Signal::SIGHUP) {
            // Published, so a restarted Vector reads it, but this one has not
            // been told: the retry signals it again.
            error!(error = %e, "failed to send SIGHUP to Vector");
            metrics.record_config_reload("error");
            commit(published).await;
            return Attempt::Failed;
        }
        let outcome = match before {
            Ok(before) => {
                await_vector_reload(
                    exporter,
                    &before,
                    RELOAD_CONFIRM_TIMEOUT,
                    RELOAD_CONFIRM_POLL,
                )
                .await
            }
            Err(e) => VectorReload::Unconfirmed(format!("no reading before the SIGHUP: {e}")),
        };

        match outcome {
            VectorReload::Applied => {
                info!("config hot-reload completed successfully");
                metrics.record_config_reload("success");
                security::config_changed(
                    "config_reload",
                    "system",
                    "transform config reloaded via SIGHUP",
                );
            }
            VectorReload::Refused(reasons) => {
                error!(
                    ?reasons,
                    "Vector refused the reload and kept the config it was running; \
                     putting that config back"
                );
                metrics.record_config_reload("error");
                roll_back(published, config_dir).await;
                return Attempt::Failed;
            }
            VectorReload::Unconfirmed(reason) => {
                warn!(
                    %reason,
                    "Vector did not report the reload; whether it runs the new \
                     transforms is unknown"
                );
                metrics.record_config_reload("unconfirmed");
            }
        }

        // Vector runs the new config, or may: the directory now holds it.
        commit(published).await;
        Attempt::Done
    }
}

/// Run the config reload loop over `watch`, from [`config_watch`].
///
/// On a file change or a SIGHUP:
///
/// 1. Re-load config (if big-dial config changed)
/// 2. Classify the change (safe vs unsafe)
/// 3. If safe: assemble and validate beside the config dir, swap it in, SIGHUP
///    Vector, and read Vector's reload counters for whether it applied the
///    change
/// 4. If unsafe: log warning (full restart requires pod recreation)
///
/// A change that fails assembly or validation never reaches the config
/// directory, and one Vector refuses is swapped back out. A failed file change
/// is retried on the same files, from twice the poll interval to one minute,
/// until it succeeds or the files change again. With `reload.enabled` false a
/// SIGHUP is logged and nothing is reloaded.
#[allow(clippy::too_many_arguments)]
pub async fn run_reload_loop(
    config: Config,
    config_path: Option<String>,
    config_dir: PathBuf,
    lifecycle: Lifecycle,
    metrics: Arc<crate::metrics::WrapperMetrics>,
    vector_pid: Arc<Mutex<Option<u32>>>,
    mut watch: ConfigWatch,
    shutdown: CancellationToken,
) {
    let mut current_config = config;
    let reloader = Reloader {
        config_path,
        config_dir,
        lifecycle,
        metrics,
        vector_pid,
    };

    info!(
        enabled = current_config.reload.enabled,
        poll_interval_secs = current_config.reload.poll_interval_secs,
        "config reload loop started"
    );

    loop {
        let trigger = tokio::select! {
            trigger = watch.next_trigger() => trigger,
            () = shutdown.cancelled() => {
                info!("reload loop shutting down");
                return;
            }
        };

        if trigger == ConfigTrigger::Sighup {
            if !current_config.reload.enabled {
                warn!("received SIGHUP, but reload.enabled is false; nothing reloaded");
                continue;
            }
            security::config_changed("signal", "system", "SIGHUP received, manual config reload");
        }
        info!(trigger = ?trigger, "reload triggered");

        let (attempt, applied) = reloader.attempt(&current_config).await;
        if let Some(applied) = applied {
            let moved = applied.transforms != current_config.transforms;
            current_config = applied;
            if moved {
                // Not primed, so the move fires once more and an edit made
                // while Vector was confirming this reload is picked up.
                watch.set_sources(transform_sources(&current_config.transforms));
            }
        }
        // An unapplied change stays pending, and the watch hands it out again.
        if attempt != Attempt::Failed {
            watch.applied();
        }
    }
}

#[cfg(test)]
mod tests {
    use std::os::unix::fs::MetadataExt;

    use super::*;
    use crate::config::loader::*;

    fn base_config() -> Config {
        Config {
            pipeline: PipelineConfig {
                name: "test".into(),
            },
            source: SourceConfig {
                brokers: vec!["kafka:9092".into()],
                topics: vec!["input".into()],
                group_id: "test-group".into(),
                ..Default::default()
            },
            sink: SinkConfig {
                brokers: vec!["kafka:9092".into()],
                topic: "output".into(),
                ..Default::default()
            },
            ..Default::default()
        }
    }

    #[test]
    fn classify_no_change() {
        let config = base_config();
        assert_eq!(classify_change(&config, &config.clone()), ChangeKind::None);
    }

    #[test]
    fn classify_transforms_only() {
        let old = base_config();
        let mut new = old.clone();
        new.transforms.dir = Some("/new/transforms".into());
        assert_eq!(classify_change(&old, &new), ChangeKind::TransformsOnly);
    }

    #[test]
    fn classify_source_change_is_unsafe() {
        let old = base_config();
        let mut new = old.clone();
        new.source.brokers = vec!["different-kafka:9092".into()];
        assert_eq!(classify_change(&old, &new), ChangeKind::Unsafe);
    }

    #[test]
    fn classify_sink_change_is_unsafe() {
        let old = base_config();
        let mut new = old.clone();
        new.sink.topic = "different-topic".into();
        assert_eq!(classify_change(&old, &new), ChangeKind::Unsafe);
    }

    #[test]
    fn classify_pipeline_change_is_unsafe() {
        let old = base_config();
        let mut new = old.clone();
        new.pipeline.name = "different-pipeline".into();
        assert_eq!(classify_change(&old, &new), ChangeKind::Unsafe);
    }

    #[test]
    fn classify_logging_change_requires_restart() {
        let old = base_config();
        let mut new = old.clone();
        new.logging.level = "debug".into();
        assert_eq!(classify_change(&old, &new), ChangeKind::Unsafe);
    }

    #[test]
    fn classify_metrics_change_requires_restart() {
        let old = base_config();
        let mut new = old.clone();
        new.metrics.address = "0.0.0.0:9999".into();
        assert_eq!(classify_change(&old, &new), ChangeKind::Unsafe);
    }

    #[test]
    fn classify_reload_change_requires_restart() {
        let old = base_config();
        let mut new = old.clone();
        new.reload.poll_interval_secs = 60;
        assert_eq!(classify_change(&old, &new), ChangeKind::Unsafe);
    }

    #[test]
    fn classify_vector_change_requires_restart() {
        let old = base_config();
        let mut new = old.clone();
        new.vector.log_level = "debug".into();
        assert_eq!(classify_change(&old, &new), ChangeKind::Unsafe);
    }

    /// `dfe_source` is a top-level field, which the old sibling-by-sibling
    /// allowlist never compared. It derives the topics and the consumer group,
    /// all of which Vector binds at startup.
    #[test]
    fn classify_dfe_source_change_requires_restart() {
        let old = base_config();
        let mut new = old.clone();
        new.dfe_source = Some("syslog".into());
        assert_eq!(classify_change(&old, &new), ChangeKind::Unsafe);
    }

    /// Whether the watcher `config` builds reports a change within `wait` of
    /// `edit`.
    async fn sees(config: &Config, main: &Path, edit: impl FnOnce(), wait: Duration) -> bool {
        let mut watch = config_watch(config, main.to_str()).await;
        edit();
        let trigger = tokio::time::timeout(wait, watch.next_trigger()).await;
        trigger.is_ok_and(|trigger| trigger == ConfigTrigger::FileChanged)
    }

    /// Set a file's mtime, so only what the test changes tells two files apart.
    fn set_mtime(path: &Path) {
        let file = std::fs::File::options().write(true).open(path).unwrap();
        let mtime = std::time::SystemTime::UNIX_EPOCH + Duration::from_secs(1_000_000);
        file.set_modified(mtime).unwrap();
    }

    /// The main config file, a file added to `transforms.dir`, a listed file
    /// and a kubelet ConfigMap update are all changes. A ConfigMap update
    /// repoints `..data`, leaving the file names themselves untouched.
    #[tokio::test]
    async fn the_watch_sees_every_way_the_watched_files_change() {
        let root = tempfile::TempDir::new().unwrap();
        let at = |name: &str| root.path().join(name);
        let (main, listed, dir) = (at("config.yaml"), at("listed.yaml"), at("mounted"));
        std::fs::write(&main, "a: 1\n").unwrap();
        std::fs::write(&listed, "a: 1\n").unwrap();
        for version in ["..v1", "..v2"] {
            let file = dir.join(version).join("01.yaml");
            std::fs::create_dir_all(dir.join(version)).unwrap();
            std::fs::write(&file, "a: 1\n").unwrap();
            set_mtime(&file);
        }
        std::os::unix::fs::symlink("..v1", dir.join("..data")).unwrap();
        std::os::unix::fs::symlink("..data/01.yaml", dir.join("01.yaml")).unwrap();

        // The watch takes a main file that no longer reads as the config it is
        // given for an edit, so each case starts from the file as loaded.
        let loaded = |path: &Path| {
            let mut config = Config::load(path.to_str()).unwrap();
            config.reload.poll_interval_secs = 1;
            config
        };
        std::fs::write(&main, "reload:\n  poll_interval_secs: 1\n").unwrap();
        let wait = Duration::from_secs(10);
        let brief = Duration::from_millis(1500);

        let config = loaded(&main);
        assert!(!sees(&config, &main, || (), brief).await, "no edit");
        let edit = || {
            let edited = "reload:\n  poll_interval_secs: 1\npipeline:\n  name: edited\n";
            std::fs::write(&main, edited).unwrap();
        };
        assert!(sees(&config, &main, edit, wait).await, "main config edit");
        assert!(
            sees(&config, &main, || (), wait).await,
            "an edit made after the config was loaded and before the watch"
        );

        let yaml = format!(
            "reload:\n  poll_interval_secs: 1\ntransforms:\n  dir: {}\n  files: [{}]\n",
            dir.display(),
            listed.display()
        );
        std::fs::write(&main, yaml).unwrap();
        let config = loaded(&main);
        assert!(!sees(&config, &main, || (), brief).await, "no edit");
        let edit = || std::fs::write(&listed, "a: 22\n").unwrap();
        assert!(sees(&config, &main, edit, wait).await, "listed file edit");
        let edit = || std::fs::write(dir.join("02.yml"), "b: 1\n").unwrap();
        assert!(sees(&config, &main, edit, wait).await, "file added");
        let repoint = |version: &str| {
            std::os::unix::fs::symlink(version, dir.join("..data_tmp")).unwrap();
            std::fs::rename(dir.join("..data_tmp"), dir.join("..data")).unwrap();
        };
        let linked = dir.join("01.yaml");
        let entry = || {
            let meta = std::fs::symlink_metadata(&linked).unwrap();
            (meta.ino(), meta.modified().unwrap())
        };
        let before = entry();
        let swap = || repoint("..v2");
        assert!(sees(&config, &main, swap, wait).await, "ConfigMap swap");
        let mut config = loaded(&linked);
        let swap = || repoint("..v1");
        assert!(sees(&config, &linked, swap, wait).await, "main file swap");
        assert_eq!(entry(), before, "a swap leaves the file's own entry alone");

        config.reload.enabled = false;
        let edit = || std::fs::write(&main, "a: 333\n").unwrap();
        assert!(!sees(&config, &main, edit, brief).await, "reload disabled");
    }

    /// Serve `bodies` in turn as Vector's exporter, one per connection, the
    /// last repeated once they run out.
    async fn exporter(bodies: Vec<String>) -> (String, tokio::task::JoinHandle<()>) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let handle = tokio::spawn(async move {
            let mut served = 0;
            while let Ok((mut sock, _)) = listener.accept().await {
                let body = &bodies[served.min(bodies.len() - 1)];
                served += 1;
                let mut req = [0u8; 1024];
                let _ = sock.read(&mut req).await;
                let response = format!("HTTP/1.1 200 OK\r\nConnection: close\r\n\r\n{body}");
                let _ = sock.write_all(response.as_bytes()).await;
                let _ = sock.shutdown().await;
            }
        });
        (addr, handle)
    }

    const NOT_RELOADED: &str = "# TYPE vector_started_total counter\nvector_started_total 1\n";

    const APPLIED: &str = "# TYPE vector_reloaded_total counter\nvector_reloaded_total 1\n";

    const REFUSED: &str = "# TYPE vector_component_errors_total counter\n\
        vector_component_errors_total{error_code=\"reload\",error_type=\"configuration_failed\",\
        reason=\"topology_build_failed\",stage=\"processing\"} 1\n";

    const FAST: Duration = Duration::from_millis(10);

    #[tokio::test]
    async fn an_applied_reload_is_reported_applied() {
        let (addr, server) = exporter(vec![NOT_RELOADED.into(), APPLIED.into()]).await;
        let before = read_reload_counts(&addr).await.unwrap();
        let outcome = await_vector_reload(&addr, &before, Duration::from_secs(5), FAST).await;
        server.abort();
        assert_eq!(outcome, VectorReload::Applied);
    }

    #[tokio::test]
    async fn a_refused_reload_is_reported_with_vectors_reason() {
        let (addr, server) = exporter(vec![
            NOT_RELOADED.into(),
            NOT_RELOADED.into(),
            REFUSED.into(),
        ])
        .await;
        let before = read_reload_counts(&addr).await.unwrap();
        let outcome = await_vector_reload(&addr, &before, Duration::from_secs(5), FAST).await;
        server.abort();
        assert_eq!(
            outcome,
            VectorReload::Refused(vec!["reload/topology_build_failed".into()])
        );
    }

    /// Both in one reading: putting the running config back is the side that
    /// cannot leave the directory ahead of Vector.
    #[tokio::test]
    async fn a_refusal_counted_beside_an_applied_reload_wins() {
        let (addr, server) =
            exporter(vec![NOT_RELOADED.into(), format!("{APPLIED}{REFUSED}")]).await;
        let before = read_reload_counts(&addr).await.unwrap();
        let outcome = await_vector_reload(&addr, &before, Duration::from_secs(5), FAST).await;
        server.abort();
        assert!(matches!(outcome, VectorReload::Refused(_)), "{outcome:?}");
    }

    #[tokio::test]
    async fn a_vector_that_reports_nothing_leaves_the_reload_unconfirmed() {
        let (addr, server) = exporter(vec![NOT_RELOADED.into()]).await;
        let before = read_reload_counts(&addr).await.unwrap();
        let outcome = await_vector_reload(&addr, &before, Duration::from_millis(100), FAST).await;
        server.abort();
        assert!(
            matches!(&outcome, VectorReload::Unconfirmed(why) if why.contains("no reload")),
            "{outcome:?}"
        );
    }

    #[tokio::test]
    async fn an_exporter_that_cannot_be_read_leaves_the_reload_unconfirmed() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let dead = listener.local_addr().unwrap().to_string();
        drop(listener);
        let outcome = await_vector_reload(
            &dead,
            &ReloadCounts::default(),
            Duration::from_millis(100),
            FAST,
        )
        .await;
        assert!(
            matches!(&outcome, VectorReload::Unconfirmed(why) if why.contains(&dead)),
            "{outcome:?}"
        );
    }
}
