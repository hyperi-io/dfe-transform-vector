// Project:   dfe-transform-vector
// File:      tests/e2e/kafka.rs
// Purpose:   E2E Kafka pipeline test (dual-mode: docker or remote)
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! End-to-end Kafka pipeline test.
//!
//! Produces a message, lets Vector process it through our assembled config
//! with a remap transform, consumes from the sink topic, and verifies the
//! transform was applied. Validates the full generated Vector YAML against
//! a real Kafka broker -- including librdkafka options, security protocol
//! auto-injection, and DAG wiring.
//!
//! **Backend selection** (automatic -- see `tests/common/mod.rs`):
//! 1. The cluster `KAFKA_BROKERS` names, which fails the test when it refuses.
//! 2. With none named, the run's shared Apache Kafka broker.
//! 3. Skipped entirely if neither is available.
//!
//! Requires Vector binary. Skips gracefully if not found.
//!
//! **Cleanup:** Vector subprocess uses `kill_on_drop(true)` -- guaranteed
//! termination on any exit path. scalo removes the broker containers when the
//! run ends.
//! Topics have unique nanosecond suffixes so residuals do not affect repeat
//! runs. Explicit delete runs on the happy path.
//!
//! Run with: `cargo nextest run --test e2e --run-ignored all`

use std::fs;
use std::process::Stdio;
use std::sync::Arc;
use std::time::{Duration, Instant};

use dfe_transform_vector::config::assembler;
use dfe_transform_vector::config::generate::dead_letter_payload_cap;
use dfe_transform_vector::config::loader::{
    Config, DecodingConfig, MetricsConfig, PipelineConfig, SaslConfig, SinkConfig, SourceConfig,
    TlsConfig, TransformConfig, VectorConfig,
};
use dfe_transform_vector::config::validate::vector_validate;
use dfe_transform_vector::metrics::scrape::DeadLetterDrops;
use dfe_transform_vector::metrics::{DEAD_LETTERS_DROPPED, TOO_LARGE};
use scalo::transport::kafka::{KafkaAdmin, KafkaConfig, KafkaTransport};
use scalo::transport::{TransportBase, TransportReceiver, TransportSender};
use tempfile::TempDir;
use tokio::process::Command;
use tokio::time::sleep;
use tokio_util::sync::CancellationToken;

use super::bounded::{BROKER, Reader, off_thread, within, within_limit};
use crate::common::{CERTIFICATE_VERIFICATION_KEY, KafkaFixture, vector_binary_path};

/// Generate a unique topic suffix per test run to avoid collisions.
fn unique_suffix() -> String {
    use std::time::SystemTime;
    let nanos = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    format!("{nanos:x}")
}

/// Write a simple remap transform that adds an `enriched` field.
fn write_enrich_transform(dir: &std::path::Path) {
    fs::create_dir_all(dir).expect("create transforms dir");
    fs::write(
        dir.join("01_enrich.yaml"),
        r#"transforms:
  enrich:
    type: remap
    inputs:
      - dfe_source
    source: |
      .enriched = true
      .processed_at = to_string(now())
"#,
    )
    .expect("write enrich transform");
}

/// Claim an ephemeral loopback address for Vector's `prometheus_exporter`.
///
/// The default 9598 collides with anything else running on the host.
fn free_loopback_addr() -> String {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
    let addr = listener.local_addr().expect("local addr");
    format!("127.0.0.1:{}", addr.port())
}

/// Build a `dfe-transform-vector` Config that mirrors a scalo `KafkaConfig`.
fn config_from_kafka_test_config(
    kf: &KafkaConfig,
    source_topic: &str,
    sink_topic: &str,
    group_id: &str,
    transforms_dir: &str,
    data_dir: &str,
    vector_metrics_address: &str,
) -> Config {
    let protocol = kf.security_protocol.to_lowercase();
    let sasl_enabled = protocol.starts_with("sasl");
    let tls_enabled = protocol.contains("ssl");

    let sasl = if sasl_enabled {
        SaslConfig {
            enabled: true,
            // scalo uses "SCRAM-SHA-512" style, ours uses lowercase_underscore
            mechanism: kf
                .sasl_mechanism
                .clone()
                .unwrap_or_else(|| "scram_sha_512".into())
                .to_lowercase()
                .replace('-', "_"),
            username: kf.sasl_username.clone().unwrap_or_default(),
            password: kf.sasl_password.clone().unwrap_or_default(),
            secret_dir: None,
        }
    } else {
        SaslConfig::default()
    };

    let tls = TlsConfig {
        enabled: tls_enabled,
        skip_verify: kf
            .librdkafka_overrides
            .get(CERTIFICATE_VERIFICATION_KEY)
            .is_some_and(|v| v == "false"),
        ..Default::default()
    };

    Config {
        pipeline: PipelineConfig {
            name: "e2e-pipeline".into(),
        },
        source: SourceConfig {
            brokers: kf.brokers.clone(),
            topics: vec![source_topic.into()],
            group_id: group_id.into(),
            decoding: DecodingConfig {
                codec: "json".into(),
            },
            sasl: sasl.clone(),
            tls: tls.clone(),
            auto_offset_reset: "smallest".into(),
            ..Default::default()
        },
        sink: SinkConfig {
            brokers: kf.brokers.clone(),
            topic: sink_topic.into(),
            encoding: "json".into(),
            compression: "none".into(),
            sasl,
            tls,
            ..Default::default()
        },
        transforms: TransformConfig {
            dir: Some(transforms_dir.into()),
            files: None,
            ..Default::default()
        },
        vector: VectorConfig {
            binary: "vector".into(),
            data_dir: data_dir.into(),
            api_address: "127.0.0.1:0".into(),
            log_level: "warn".into(),
            version: String::new(),
            version_check: "disabled".into(),
            ..Default::default()
        },
        metrics: MetricsConfig {
            vector_metrics_address: vector_metrics_address.into(),
            ..Default::default()
        },
        ..Default::default()
    }
}

/// A named cluster is never swapped for a container.
#[tokio::test]
#[should_panic(expected = "refuses the connection")]
async fn a_named_cluster_that_refuses_fails_the_test() {
    let named = KafkaConfig {
        brokers: vec!["127.0.0.1:1".into()],
        ..Default::default()
    };
    KafkaFixture::named_or_shared(Some(named), "refused").await;
}

#[tokio::test]
#[ignore] // requires Vector binary + Kafka (live or Docker)
async fn e2e_kafka_pipeline_produces_consumes_with_transform() {
    crate::common::skip_if_no_vector!();

    let Some(fixture) = within_limit(
        "starting the broker",
        BROKER,
        KafkaFixture::acquire("kafka-pipeline-produces-consumes"),
    )
    .await
    else {
        crate::common::require_service_in_ci("Kafka", "live unreachable and no Docker");
        eprintln!("Skipping: no Kafka backend available (live unreachable AND no Docker)");
        return;
    };
    let kf_base = fixture.config.clone();

    let vector_bin = vector_binary_path().expect("vector binary");

    // Unique topic names per run -- residuals on panic are harmless.
    let suffix = unique_suffix();
    let source_topic = format!("dfe_e2e_src_{suffix}");
    let sink_topic = format!("dfe_e2e_sink_{suffix}");
    let group_id = format!("dfe-e2e-{suffix}");

    let mut admin_cfg = kf_base.clone();
    admin_cfg.group = group_id.clone();
    admin_cfg.topics = vec![source_topic.clone()];
    let admin = KafkaAdmin::new(&admin_cfg).expect("admin");

    within(
        "creating the topics",
        admin.create_topics(&[(&source_topic, 1, 1), (&sink_topic, 1, 1)]),
    )
    .await
    .expect("create topics");

    // Assemble dfe-transform-vector config
    let work = TempDir::new().expect("work dir");
    let data_dir = work.path().join("data");
    fs::create_dir_all(&data_dir).expect("data dir");
    let transforms_dir = work.path().join("transforms");
    write_enrich_transform(&transforms_dir);

    let config_dir = work.path().join("cfg");
    let exporter_addr = free_loopback_addr();
    let dfe_config = config_from_kafka_test_config(
        &kf_base,
        &source_topic,
        &sink_topic,
        &group_id,
        &transforms_dir.to_string_lossy(),
        &data_dir.to_string_lossy(),
        &exporter_addr,
    );
    dfe_config.validate().expect("config validates");
    assembler::assemble(&dfe_config, &config_dir).expect("assemble config");

    // Spawn Vector against real Kafka. kill_on_drop(true) ensures the
    // subprocess is SIGKILLed on any exit path -- panic, assertion failure,
    // or normal return -- so we never leak Vector processes.
    let mut vector_cmd = Command::new(vector_bin);
    vector_cmd
        .arg("--config-dir")
        .arg(&config_dir)
        .env("VECTOR_LOG", "warn")
        .env("VECTOR_DATA_DIR", &data_dir)
        .stdout(Stdio::null())
        .stderr(Stdio::inherit())
        .kill_on_drop(true);

    let mut vector_child = vector_cmd.spawn().expect("spawn vector");

    // Run the test body, capturing the result so we can clean up topics
    // before reporting the failure (Vector cleanup is automatic via
    // kill_on_drop).
    let test_outcome = run_pipeline_assertions(
        &kf_base,
        &source_topic,
        &sink_topic,
        &group_id,
        &suffix,
        &config_dir,
        &exporter_addr,
    )
    .await;

    // Ensure Vector is reaped before topic cleanup -- avoids races where
    // Vector is still holding consumer group membership.
    let _ = vector_child.start_kill();
    let _ = tokio::time::timeout(Duration::from_secs(3), vector_child.wait()).await;

    // Explicit topic cleanup on the happy path.
    let _ = within(
        "deleting the topics",
        admin.delete_topics(&[source_topic.as_str(), sink_topic.as_str()]),
    )
    .await;

    // Surface test failure AFTER cleanup.
    if let Err(msg) = test_outcome {
        panic!("pipeline test failed: {msg}");
    }
}

/// Against a broker that only accepts SCRAM-SHA-512, as every DFE tier's does,
/// the supervisor's startup `vector validate` passes and the running Vector
/// authenticates from the secret backend and delivers.
///
/// Owns its broker, so it runs by default rather than opt-in.
#[tokio::test]
async fn e2e_a_scram_broker_passes_startup_validation_and_delivers() {
    let Some(vector_bin) = vector_binary_path() else {
        crate::common::require_service_in_ci(
            "Vector binary",
            "scripts/fetch-vector.sh found nothing",
        );
        eprintln!("Skipping: Vector binary not available (run scripts/fetch-vector.sh)");
        return;
    };
    let Some(fixture) = within_limit(
        "starting the SCRAM broker",
        BROKER,
        KafkaFixture::scram("kafka-scram-startup-validation"),
    )
    .await
    else {
        crate::common::require_service_in_ci("Docker", "the SCRAM broker container did not start");
        eprintln!("Skipping: no SCRAM broker (Docker unavailable)");
        return;
    };
    let kf_base = fixture.config.clone();

    let suffix = unique_suffix();
    let source_topic = format!("dfe_e2e_scram_src_{suffix}");
    let sink_topic = format!("dfe_e2e_scram_sink_{suffix}");
    let group_id = format!("dfe-e2e-scram-{suffix}");

    // Also the control: the fixture's own credentials authenticate.
    let mut admin_cfg = kf_base.clone();
    admin_cfg.group = group_id.clone();
    let admin = KafkaAdmin::new(&admin_cfg).expect("admin");
    within(
        "creating the topics",
        admin.create_topics(&[(&source_topic, 1, 1), (&sink_topic, 1, 1)]),
    )
    .await
    .expect("create topics over SCRAM");

    let work = TempDir::new().expect("work dir");
    let data_dir = work.path().join("data");
    fs::create_dir_all(&data_dir).expect("data dir");
    let transforms_dir = work.path().join("transforms");
    write_enrich_transform(&transforms_dir);
    let config_dir = work.path().join("cfg");
    let exporter_addr = free_loopback_addr();
    let mut dfe_config = config_from_kafka_test_config(
        &kf_base,
        &source_topic,
        &sink_topic,
        &group_id,
        &transforms_dir.to_string_lossy(),
        &data_dir.to_string_lossy(),
        &exporter_addr,
    );
    dfe_config.vector.binary = vector_bin.to_string_lossy().into_owned();
    assert!(dfe_config.source.sasl.enabled && dfe_config.sink.sasl.enabled);
    dfe_config.validate().expect("config validates");
    assembler::assemble(&dfe_config, &config_dir).expect("assemble config");

    // The gate the supervisor runs before it spawns Vector.
    within(
        "vector validate",
        vector_validate(&dfe_config.vector, &config_dir),
    )
    .await
    .expect("startup vector validate must pass against a SCRAM broker");

    let mut vector_child = Command::new(vector_bin)
        .arg("--config-dir")
        .arg(&config_dir)
        .env("VECTOR_LOG", "warn")
        .env("VECTOR_DATA_DIR", &data_dir)
        .stdout(Stdio::null())
        .stderr(Stdio::inherit())
        .kill_on_drop(true)
        .spawn()
        .expect("spawn vector");

    let outcome = run_pipeline_assertions(
        &kf_base,
        &source_topic,
        &sink_topic,
        &group_id,
        &suffix,
        &config_dir,
        &exporter_addr,
    )
    .await;

    let _ = vector_child.start_kill();
    let _ = tokio::time::timeout(Duration::from_secs(3), vector_child.wait()).await;

    if let Err(msg) = outcome {
        panic!("SCRAM pipeline test failed: {msg}");
    }
}

/// The record a default sink must carry: twice librdkafka's own
/// `message.max.bytes` default of 1,000,000 bytes.
const TWO_MIB: usize = 2 * 1024 * 1024;

/// The dead letter on `dlq_topic` whose copied `_org_id` is `org`, waiting up to
/// `wait` for it, and every entry's `_org_id` read on the way.
async fn dead_letter_for(
    kf_base: &KafkaConfig,
    dlq_topic: &str,
    group_id: &str,
    org: &str,
    wait: Duration,
) -> Result<serde_json::Value, String> {
    let mut consumer_cfg = kf_base.clone();
    consumer_cfg.group = format!("{group_id}-dlq-consumer");
    consumer_cfg.topics = vec![dlq_topic.to_string()];
    consumer_cfg.auto_offset_reset = "earliest".into();
    let consumer = Reader::open(&consumer_cfg)
        .await
        .map_err(|e| format!("dlq consumer transport: {e}"))?;
    let deadline = Instant::now() + wait;
    let mut seen: Vec<String> = Vec::new();
    while Instant::now() < deadline {
        match within("receiving from a topic", consumer.recv(10)).await {
            Ok(batch) => {
                for record in &batch.records {
                    let Ok(entry) = serde_json::from_slice::<serde_json::Value>(&record.payload)
                    else {
                        return Err(format!(
                            "a dead letter that is not JSON: {} bytes",
                            record.payload.len()
                        ));
                    };
                    let found = entry["_org_id"].as_str().unwrap_or_default().to_string();
                    if found == org {
                        consumer.close("closing the DLQ consumer").await;
                        return Ok(entry);
                    }
                    seen.push(found);
                }
            }
            Err(_) => sleep(Duration::from_millis(500)).await,
        }
    }
    consumer.close("closing the DLQ consumer").await;
    Err(format!(
        "no dead letter for {org} on {dlq_topic} within {wait:?}; saw {seen:?}"
    ))
}

/// What a dead letter for a record whose size is in `original` must carry:
/// scalo's DLQ envelope, truncated to `cap` bytes of payload and copied header.
fn check_dead_letter(
    entry: &serde_json::Value,
    original: std::ops::RangeInclusive<usize>,
    org: &str,
    destination: &str,
    cap: u64,
) -> Result<(), String> {
    let original = entry["original_bytes"]
        .as_u64()
        .and_then(|n| usize::try_from(n).ok())
        .filter(|n| original.contains(n))
        .ok_or_else(|| {
            format!(
                "original_bytes should be in {original:?}, got {}",
                entry["original_bytes"]
            )
        })?;
    let expect = |field: &str, want: serde_json::Value| {
        if entry[field] == want {
            Ok(())
        } else {
            Err(format!("{field}: wanted {want}, got {}", entry[field]))
        }
    };
    expect("service", "dfe-transform-vector".into())?;
    expect("attempts", 0.into())?;
    expect("truncated", true.into())?;
    expect("original_bytes", original.into())?;
    expect("destination", destination.into())?;
    expect("_raw_encoding", "base64".into())?;
    let reason = entry["reason"].as_str().unwrap_or_default();
    if !reason.starts_with(&format!("record of {original} bytes is over the sink's ")) {
        return Err(format!("reason does not name the record's size: {reason}"));
    }
    if entry["timestamp"].as_i64().unwrap_or_default() <= 0 {
        return Err(format!(
            "timestamp is not epoch milliseconds: {}",
            entry["timestamp"]
        ));
    }
    // The copied header takes its bytes from the cap, then the payload's head
    // takes the rest, base64 encoded.
    let header_bytes = serde_json::to_string(org).map(|t| t.len()).unwrap_or(0) as u64;
    let head_bytes = cap - header_bytes;
    let raw = entry["_raw"].as_str().unwrap_or_default();
    if raw.len() as u64 != head_bytes.div_ceil(3) * 4 {
        return Err(format!(
            "_raw holds {} base64 characters, a {head_bytes}-byte head is {}",
            raw.len(),
            head_bytes.div_ceil(3) * 4
        ));
    }
    if !raw.starts_with("eyJ") {
        return Err(format!(
            "_raw does not start with a JSON object: {}",
            &raw[..8.min(raw.len())]
        ));
    }
    Ok(())
}

/// The record the transform triples past the pipeline's 16 MiB ceiling. Under
/// that ceiling itself, so the topic and the test producer both take it.
const SIX_MIB: usize = 6 * 1024 * 1024;

/// Write a remap transform that triples a record marked `grow`, the way an
/// enrichment pass that copies a large field grows it.
fn write_growth_transform(dir: &std::path::Path) {
    fs::create_dir_all(dir).expect("create transforms dir");
    fs::write(
        dir.join("01_grow.yaml"),
        r#"transforms:
  grow:
    type: remap
    inputs:
      - dfe_source
    source: |
      .enriched = true
      if .grow == true {
        .copy_a = .blob
        .copy_b = .blob
      }
"#,
    )
    .expect("write growth transform");
}

/// A sink no deployment has tuned carries a 2 MiB record to the next topic,
/// and a record the transform grows past the pipeline's ceiling is held back
/// from it and dead-lettered once, to the DLQ topic, as scalo's envelope.
///
/// Owns its broker, so it runs by default rather than opt-in.
#[tokio::test]
async fn e2e_a_default_sink_carries_2_mib_and_counts_a_record_grown_past_the_ceiling() {
    let Some(vector_bin) = vector_binary_path() else {
        crate::common::require_service_in_ci(
            "Vector binary",
            "scripts/fetch-vector.sh found nothing",
        );
        eprintln!("Skipping: Vector binary not available (run scripts/fetch-vector.sh)");
        return;
    };
    let Some(fixture) = within_limit(
        "starting the broker",
        BROKER,
        KafkaFixture::hermetic("kafka-record-ceiling"),
    )
    .await
    else {
        crate::common::require_service_in_ci("Docker", "the Kafka container did not start");
        eprintln!("Skipping: no Kafka container (Docker unavailable)");
        return;
    };
    let kf_base = fixture.config.clone();

    let suffix = unique_suffix();
    let source_topic = format!("dfe_e2e_ceiling_src_{suffix}");
    let sink_topic = format!("dfe_e2e_ceiling_sink_{suffix}");
    let dlq_topic = format!("dfe_e2e_ceiling_dlq_{suffix}");
    let group_id = format!("dfe-e2e-ceiling-{suffix}");

    // scalo creates each topic with the pipeline's record ceiling, as a DFE
    // deployment's topics carry it.
    let mut admin_cfg = kf_base.clone();
    admin_cfg.group = group_id.clone();
    let admin = KafkaAdmin::new(&admin_cfg).expect("admin");
    within(
        "creating the topics",
        admin.create_topics(&[
            (&source_topic, 1, 1),
            (&sink_topic, 1, 1),
            (&dlq_topic, 1, 1),
        ]),
    )
    .await
    .expect("create topics");

    let work = TempDir::new().expect("work dir");
    let data_dir = work.path().join("data");
    fs::create_dir_all(&data_dir).expect("data dir");
    let transforms_dir = work.path().join("transforms");
    write_growth_transform(&transforms_dir);
    let config_dir = work.path().join("cfg");
    let exporter_addr = free_loopback_addr();
    let mut dfe_config = config_from_kafka_test_config(
        &kf_base,
        &source_topic,
        &sink_topic,
        &group_id,
        &transforms_dir.to_string_lossy(),
        &data_dir.to_string_lossy(),
        &exporter_addr,
    );
    dfe_config.vector.binary = vector_bin.to_string_lossy().into_owned();
    dfe_config.sink.dlq_topic = dlq_topic.clone();
    assert!(
        dfe_config.sink.librdkafka_options.is_empty(),
        "the case is a sink no deployment has tuned"
    );
    let cap = dead_letter_payload_cap(&dfe_config.sink, &dfe_config.dlq.0);
    dfe_config.validate().expect("config validates");
    assembler::assemble(&dfe_config, &config_dir).expect("assemble config");

    let mut vector_child = Command::new(vector_bin)
        .arg("--config-dir")
        .arg(&config_dir)
        .env("VECTOR_LOG", "warn")
        .env("VECTOR_DATA_DIR", &data_dir)
        .stdout(Stdio::null())
        .stderr(Stdio::inherit())
        .kill_on_drop(true)
        .spawn()
        .expect("spawn vector");

    let outcome = Box::pin(run_ceiling_assertions(
        &kf_base,
        &CeilingTopics {
            source: &source_topic,
            sink: &sink_topic,
            dlq: &dlq_topic,
        },
        &group_id,
        &suffix,
        &exporter_addr,
        cap,
    ))
    .await;

    let _ = vector_child.start_kill();
    let _ = tokio::time::timeout(Duration::from_secs(3), vector_child.wait()).await;
    let _ = within(
        "deleting the topics",
        admin.delete_topics(&[
            source_topic.as_str(),
            sink_topic.as_str(),
            dlq_topic.as_str(),
        ]),
    )
    .await;

    if let Err(msg) = outcome {
        panic!("record ceiling test failed: {msg}");
    }
}

/// The topics the record ceiling test reads and writes.
struct CeilingTopics<'a> {
    source: &'a str,
    sink: &'a str,
    dlq: &'a str,
}

/// Send a record the transform grows past the ceiling, then a 2 MiB one. Wait
/// for the 2 MiB record downstream, then check the grown one was kept off the
/// sink topic and written once to the DLQ topic as scalo's envelope.
async fn run_ceiling_assertions(
    kf_base: &KafkaConfig,
    topics: &CeilingTopics<'_>,
    group_id: &str,
    suffix: &str,
    exporter_addr: &str,
    cap: u64,
) -> Result<(), String> {
    let (source_topic, sink_topic) = (topics.source, topics.sink);
    sleep(Duration::from_secs(3)).await;

    let producer = within("building the producer", KafkaTransport::sender(kf_base))
        .await
        .map_err(|e| format!("producer transport: {e}"))?;
    let org = format!("{suffix}-grow");
    let grown = format!(
        r#"{{"_org_id":"{org}","id":"{suffix}-grow","grow":true,"blob":"{}"}}"#,
        "g".repeat(SIX_MIB)
    );
    let two_mib = format!(
        r#"{{"id":"{suffix}-2mib","blob":"{}"}}"#,
        "y".repeat(TWO_MIB)
    );
    // The transform adds `enriched` and two copies of `blob`.
    let grown_after_transform =
        grown.len() + r#","enriched":true"#.len() + 2 * (SIX_MIB + r#","copy_a":"""#.len());
    for payload in [grown, two_mib] {
        let send = producer.send(source_topic, bytes::Bytes::from(payload.into_bytes()));
        let sent = within("sending to the source topic", send).await;
        if !matches!(sent, scalo::transport::SendResult::Ok) {
            let _ = producer.close().await;
            return Err(format!("producer send failed: {sent:?}"));
        }
    }
    let _ = producer.close().await;

    let mut consumer_cfg = kf_base.clone();
    consumer_cfg.group = format!("{group_id}-consumer");
    consumer_cfg.topics = vec![sink_topic.to_string()];
    consumer_cfg.auto_offset_reset = "earliest".into();
    let consumer = Reader::open(&consumer_cfg)
        .await
        .map_err(|e| format!("consumer transport: {e}"))?;
    let deadline = Instant::now() + Duration::from_secs(60);
    let (mut delivered_len, mut grown_seen) = (None, false);
    while delivered_len.is_none() && Instant::now() < deadline {
        match within("receiving from a topic", consumer.recv(10)).await {
            Ok(batch) => {
                for record in &batch.records {
                    let body = String::from_utf8_lossy(&record.payload);
                    if body.contains(&format!("{suffix}-2mib")) {
                        delivered_len = Some(record.payload.len());
                    }
                    grown_seen |= body.contains(&format!("{suffix}-grow"));
                }
            }
            Err(_) => sleep(Duration::from_millis(500)).await,
        }
    }
    consumer.close("closing the sink consumer").await;
    let Some(delivered_len) = delivered_len else {
        let totals =
            match dfe_transform_vector::metrics::scrape::fetch_exposition(exporter_addr).await {
                Ok(body) => format!(
                    "{:?}",
                    dfe_transform_vector::metrics::scrape::ExpositionMerger::default().merge(&body)
                ),
                Err(e) => e,
            };
        return Err(format!(
            "the 2 MiB record did not reach the sink topic within 60s; Vector's totals: {totals}"
        ));
    };
    if delivered_len <= TWO_MIB {
        return Err(format!(
            "the 2 MiB record arrived cut down to {delivered_len} bytes"
        ));
    }
    if grown_seen {
        return Err("the record grown past the ceiling reached the sink topic".into());
    }

    let entry =
        dead_letter_for(kf_base, topics.dlq, group_id, &org, Duration::from_secs(60)).await?;
    check_dead_letter(
        &entry,
        grown_after_transform..=grown_after_transform + KAFKA_SOURCE_FIELDS_MAX,
        &org,
        sink_topic,
        cap,
    )?;

    // Vector publishes internal metrics on its own flush interval.
    let mut merger = dfe_transform_vector::metrics::scrape::ExpositionMerger::default();
    let mut derived = dfe_transform_vector::metrics::scrape::Derived::default();
    let deadline = Instant::now() + Duration::from_secs(20);
    while derived.dead_lettered < 1.0 && Instant::now() < deadline {
        if let Ok(body) =
            dfe_transform_vector::metrics::scrape::fetch_exposition(exporter_addr).await
        {
            derived = merger.merge(&body);
        }
        if derived.dead_lettered < 1.0 {
            sleep(Duration::from_millis(500)).await;
        }
    }
    if derived.dead_lettered != 1.0 || derived.rejected() != 0.0 {
        return Err(format!(
            "the DLQ sink should hold exactly the grown record and nothing be lost: {derived:?}"
        ));
    }

    let recorder = metrics_util::debugging::DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let mut drops = DeadLetterDrops::too_large();
    metrics::with_local_recorder(&recorder, || drops.record(&derived));
    let counted = too_large_since(&snapshotter);
    if counted != 0 {
        return Err(format!(
            "a dead-lettered record is not a drop, counted {counted} as too large"
        ));
    }
    Ok(())
}

/// The sink's `message.max.bytes` in the size-cap test: small enough that an
/// oversize record is far under the broker's and the test producer's limits.
const SMALL_MESSAGE_MAX_BYTES: &str = "200000";

/// A record on the bus over the sink's ceiling is dead-lettered once, to the
/// DLQ topic, with the reason and its first bytes, however many times the
/// exporter is scraped afterwards, and counts as no drop.
#[tokio::test]
#[ignore] // requires Vector binary + Kafka (live or Docker)
async fn e2e_an_oversize_record_on_the_bus_is_dead_lettered_once() {
    crate::common::skip_if_no_vector!();

    let Some(fixture) = within_limit(
        "starting the broker",
        BROKER,
        KafkaFixture::acquire("kafka-oversize-dead-letters"),
    )
    .await
    else {
        crate::common::require_service_in_ci("Kafka", "live unreachable and no Docker");
        eprintln!("Skipping: no Kafka backend available (live unreachable AND no Docker)");
        return;
    };
    let kf_base = fixture.config.clone();
    let vector_bin = vector_binary_path().expect("vector binary");

    let suffix = unique_suffix();
    let source_topic = format!("dfe_e2e_big_src_{suffix}");
    let sink_topic = format!("dfe_e2e_big_sink_{suffix}");
    let dlq_topic = format!("dfe_e2e_big_dlq_{suffix}");
    let group_id = format!("dfe-e2e-big-{suffix}");

    let mut admin_cfg = kf_base.clone();
    admin_cfg.group = group_id.clone();
    admin_cfg.topics = vec![source_topic.clone()];
    let admin = KafkaAdmin::new(&admin_cfg).expect("admin");
    within(
        "creating the topics",
        admin.create_topics(&[
            (&source_topic, 1, 1),
            (&sink_topic, 1, 1),
            (&dlq_topic, 1, 1),
        ]),
    )
    .await
    .expect("create topics");

    let work = TempDir::new().expect("work dir");
    let data_dir = work.path().join("data");
    fs::create_dir_all(&data_dir).expect("data dir");
    let transforms_dir = work.path().join("transforms");
    write_enrich_transform(&transforms_dir);
    let config_dir = work.path().join("cfg");
    let exporter_addr = free_loopback_addr();
    let mut dfe_config = config_from_kafka_test_config(
        &kf_base,
        &source_topic,
        &sink_topic,
        &group_id,
        &transforms_dir.to_string_lossy(),
        &data_dir.to_string_lossy(),
        &exporter_addr,
    );
    dfe_config.sink.dlq_topic = dlq_topic.clone();
    dfe_config
        .sink
        .librdkafka_options
        .insert("message.max.bytes".into(), SMALL_MESSAGE_MAX_BYTES.into());
    let cap = dead_letter_payload_cap(&dfe_config.sink, &dfe_config.dlq.0);
    dfe_config.validate().expect("config validates");
    assembler::assemble(&dfe_config, &config_dir).expect("assemble config");

    let mut vector_child = Command::new(vector_bin)
        .arg("--config-dir")
        .arg(&config_dir)
        .env("VECTOR_LOG", "warn")
        .env("VECTOR_DATA_DIR", &data_dir)
        .stdout(Stdio::null())
        .stderr(Stdio::inherit())
        .kill_on_drop(true)
        .spawn()
        .expect("spawn vector");

    let outcome = run_oversize_assertions(
        &kf_base,
        &CeilingTopics {
            source: &source_topic,
            sink: &sink_topic,
            dlq: &dlq_topic,
        },
        &group_id,
        &suffix,
        &exporter_addr,
        cap,
    )
    .await;

    let _ = vector_child.start_kill();
    let _ = tokio::time::timeout(Duration::from_secs(3), vector_child.wait()).await;
    let _ = within(
        "deleting the topics",
        admin.delete_topics(&[
            source_topic.as_str(),
            sink_topic.as_str(),
            dlq_topic.as_str(),
        ]),
    )
    .await;

    if let Err(msg) = outcome {
        panic!("oversize test failed: {msg}");
    }
}

/// What `pipeline_dead_letters_dropped_total{reason="too_large"}` gained since
/// `snapshotter`'s last snapshot.
fn too_large_since(snapshotter: &metrics_util::debugging::Snapshotter) -> u64 {
    snapshotter
        .snapshot()
        .into_vec()
        .into_iter()
        .filter(|(key, ..)| {
            key.key().name() == DEAD_LETTERS_DROPPED
                && key
                    .key()
                    .labels()
                    .any(|l| l.key() == "reason" && l.value() == TOO_LARGE)
        })
        .map(|(.., value)| match value {
            metrics_util::debugging::DebugValue::Counter(n) => n,
            _ => 0,
        })
        .sum()
}

/// Bytes of the fields Vector's Kafka source adds to an event (`topic`,
/// `partition`, `offset`, `timestamp`, `source_type`, `message_key`), which
/// the transforms and the sink then carry, and an upper bound for the
/// transform's own additions.
const KAFKA_SOURCE_FIELDS_MAX: usize = 512;

/// The `blob` of the record the oversize test sends, which puts it over
/// `SMALL_MESSAGE_MAX_BYTES`.
const OVERSIZE_BLOB_BYTES: usize = 300_000;

/// Send one oversize record then one marker, wait for the marker downstream,
/// then check the oversize record is on the DLQ topic as scalo's envelope, and
/// that the exporter counts it once as a dead letter and never as a drop.
async fn run_oversize_assertions(
    kf_base: &KafkaConfig,
    topics: &CeilingTopics<'_>,
    group_id: &str,
    suffix: &str,
    exporter_addr: &str,
    cap: u64,
) -> Result<(), String> {
    let (source_topic, sink_topic) = (topics.source, topics.sink);
    sleep(Duration::from_secs(3)).await;

    let producer = within("building the producer", KafkaTransport::sender(kf_base))
        .await
        .map_err(|e| format!("producer transport: {e}"))?;
    // One partition, so the marker reaches the size cap after the oversize one.
    let org = format!("{suffix}-big");
    let oversize = format!(
        r#"{{"_org_id":"{org}","id":"{org}","blob":"{}"}}"#,
        "x".repeat(OVERSIZE_BLOB_BYTES)
    );
    let sent_bytes = oversize.len();
    let marker = format!(r#"{{"id":"{suffix}-marker"}}"#);
    for payload in [oversize, marker] {
        let send = producer.send(source_topic, bytes::Bytes::from(payload.into_bytes()));
        let sent = within("sending to the source topic", send).await;
        if !matches!(
            sent,
            scalo::transport::SendResult::Ok | scalo::transport::SendResult::Backpressured
        ) {
            let _ = producer.close().await;
            return Err(format!("producer send failed: {sent:?}"));
        }
    }
    let _ = producer.close().await;

    let mut consumer_cfg = kf_base.clone();
    consumer_cfg.group = format!("{group_id}-consumer");
    consumer_cfg.topics = vec![sink_topic.to_string()];
    consumer_cfg.auto_offset_reset = "earliest".into();
    let consumer = Reader::open(&consumer_cfg)
        .await
        .map_err(|e| format!("consumer transport: {e}"))?;
    let deadline = Instant::now() + Duration::from_secs(30);
    let (mut marker_seen, mut oversize_seen) = (false, false);
    while !marker_seen && Instant::now() < deadline {
        match within("receiving from a topic", consumer.recv(10)).await {
            Ok(batch) => {
                for record in &batch.records {
                    let body = String::from_utf8_lossy(&record.payload);
                    marker_seen |= body.contains(&format!("{suffix}-marker"));
                    oversize_seen |= body.contains(&format!("{suffix}-big"));
                }
            }
            Err(_) => sleep(Duration::from_millis(500)).await,
        }
    }
    consumer.close("closing the sink consumer").await;
    if !marker_seen {
        return Err("the marker did not reach the sink topic within 30s".into());
    }
    if oversize_seen {
        return Err("the oversize record reached the sink topic past the size cap".into());
    }

    let entry =
        dead_letter_for(kf_base, topics.dlq, group_id, &org, Duration::from_secs(30)).await?;
    // The enrich transform adds `enriched` and a timestamp, and the Kafka
    // source its own fields.
    check_dead_letter(
        &entry,
        sent_bytes + 64..=sent_bytes + KAFKA_SOURCE_FIELDS_MAX,
        &org,
        sink_topic,
        cap,
    )?;

    // Vector publishes internal metrics on its own flush interval.
    let mut merger = dfe_transform_vector::metrics::scrape::ExpositionMerger::default();
    let mut derived = dfe_transform_vector::metrics::scrape::Derived::default();
    let deadline = Instant::now() + Duration::from_secs(20);
    while derived.dead_lettered < 1.0 && Instant::now() < deadline {
        if let Ok(body) =
            dfe_transform_vector::metrics::scrape::fetch_exposition(exporter_addr).await
        {
            derived = merger.merge(&body);
        }
        if derived.dead_lettered < 1.0 {
            sleep(Duration::from_millis(500)).await;
        }
    }
    if derived.dead_lettered != 1.0 || derived.rejected() != 0.0 {
        return Err(format!(
            "the DLQ sink should hold exactly one dead letter and nothing be lost: {derived:?}"
        ));
    }

    let recorder = metrics_util::debugging::DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let mut drops = DeadLetterDrops::too_large();
    metrics::with_local_recorder(&recorder, || drops.record(&derived));
    // A second scrape of the same totals must change nothing.
    let body = dfe_transform_vector::metrics::scrape::fetch_exposition(exporter_addr)
        .await
        .map_err(|e| format!("second scrape: {e}"))?;
    let again = merger.merge(&body);
    metrics::with_local_recorder(&recorder, || drops.record(&again));
    let counted = too_large_since(&snapshotter);
    if counted != 0 || again.dead_lettered != 1.0 {
        return Err(format!(
            "a dead letter is not a drop and a rescrape adds none: counted {counted} as too \
             large, {} dead-lettered after the second scrape",
            again.dead_lettered
        ));
    }
    Ok(())
}

/// Returns `Ok(())` if the pipeline delivered the transformed message.
/// Returns `Err(msg)` with context on any assertion failure -- this is so
/// the caller can run cleanup before panicking.
async fn run_pipeline_assertions(
    kf_base: &KafkaConfig,
    source_topic: &str,
    sink_topic: &str,
    group_id: &str,
    suffix: &str,
    config_dir: &std::path::Path,
    exporter_addr: &str,
) -> Result<(), String> {
    // Give Vector time to wire up consumer group / join partitions.
    sleep(Duration::from_secs(3)).await;

    // Producer: send a test message to the source topic.
    let producer = within("building the producer", KafkaTransport::sender(kf_base))
        .await
        .map_err(|e| format!("producer transport: {e}"))?;

    // The first argument is the destination topic, not a record key.
    let test_payload = format!(r#"{{"id":"{suffix}","value":"hello"}}"#);
    let send = producer.send(source_topic, bytes::Bytes::from(test_payload.into_bytes()));
    let send_result = within("sending to the source topic", send).await;
    let send_ok = matches!(
        send_result,
        scalo::transport::SendResult::Ok | scalo::transport::SendResult::Backpressured
    );
    let _ = producer.close().await;
    if !send_ok {
        return Err(format!("producer send failed: {send_result:?}"));
    }

    // Consumer: read from sink topic until we see the enriched message.
    let mut consumer_cfg = kf_base.clone();
    consumer_cfg.group = format!("{group_id}-consumer");
    consumer_cfg.topics = vec![sink_topic.to_string()];
    consumer_cfg.auto_offset_reset = "earliest".into();
    let consumer = Reader::open(&consumer_cfg)
        .await
        .map_err(|e| format!("consumer transport: {e}"))?;

    let deadline = Instant::now() + Duration::from_secs(30);
    let mut seen_payload: Option<String> = None;
    while Instant::now() < deadline {
        let batch = match within("receiving from a topic", consumer.recv(10)).await {
            Ok(b) => b,
            Err(_) => {
                sleep(Duration::from_millis(500)).await;
                continue;
            }
        };
        for record in &batch.records {
            let body = String::from_utf8_lossy(&record.payload).to_string();
            if body.contains(suffix) {
                seen_payload = Some(body);
                break;
            }
        }
        if seen_payload.is_some() {
            // Commit tokens live on the batch, not per-record (WorkBatch spine).
            let commit = consumer.commit(&batch.commit_tokens);
            let _ = within("committing on the sink topic", commit).await;
            break;
        }
        sleep(Duration::from_millis(500)).await;
    }
    consumer.close("closing the sink consumer").await;

    let payload = seen_payload.ok_or_else(|| {
        "did not receive enriched message on sink topic within 30s \
         -- pipeline did not deliver"
            .to_string()
    })?;

    // Verify the transform was actually applied.
    if !payload.contains("\"enriched\":true") && !payload.contains("enriched\":true") {
        return Err(format!(
            "transform did not apply -- payload missing `enriched`: {payload}"
        ));
    }
    if !payload.contains("processed_at") {
        return Err(format!(
            "transform did not apply `processed_at` field: {payload}"
        ));
    }
    if !payload.contains(suffix) {
        return Err(format!(
            "payload id does not match -- received wrong message: {payload}"
        ));
    }

    // Vector publishes internal metrics on its own flush interval, so poll
    // until the exposition carries the delivered events.
    let deadline = Instant::now() + Duration::from_secs(20);
    let mut derived = dfe_transform_vector::metrics::scrape::Derived::default();
    let mut merger = dfe_transform_vector::metrics::scrape::ExpositionMerger::default();
    let mut last_err = String::new();
    while Instant::now() < deadline {
        match dfe_transform_vector::metrics::scrape::fetch_exposition(exporter_addr).await {
            Ok(body) => {
                derived = merger.merge(&body);
                if derived.received >= 1.0 && derived.sent >= 1.0 {
                    break;
                }
                last_err = format!("exposition carried {derived:?}");
            }
            Err(e) => last_err = e,
        }
        sleep(Duration::from_millis(500)).await;
    }
    if derived.received < 1.0 || derived.sent < 1.0 {
        return Err(format!(
            "Vector metrics did not merge into throughput counters ({derived:?}): {last_err}"
        ));
    }

    // In SASL mode, verify the security protocol was injected into source YAML,
    // and that Vector authenticated from the secret backend alone.
    if let Some(ref username) = kf_base.sasl_username {
        let source_yaml = fs::read_to_string(config_dir.join("00_source.yaml"))
            .map_err(|e| format!("read source YAML: {e}"))?;
        if !source_yaml.contains("security.protocol:") {
            return Err("SASL mode but generated source YAML missing security.protocol".into());
        }
        if source_yaml.contains(username.as_str()) {
            return Err("SASL mode but the username is written into the source YAML".into());
        }
    }

    Ok(())
}

// ---- records that fail their transform ----

/// Aborts a record marked `drop`, and fails one whose `n` is not a number.
const FAILING_TRANSFORM: &str = r#"transforms:
  typed:
    type: remap
    inputs:
      - dfe_source
    source: |
      if .drop == true { abort }
      .n = to_int!(.n)
"#;

/// How long a record gets to reach a topic or move the committed offset.
const SETTLE: Duration = Duration::from_secs(60);

/// The assembled pipeline over three one-partition topics, with Vector running.
struct FailingRun {
    fixture: KafkaFixture,
    source: String,
    sink: String,
    dlq: String,
    group: String,
    admin: KafkaAdmin,
    produced: i64,
    exporter_addr: String,
    vector: tokio::process::Child,
    vector_bin: std::path::PathBuf,
    work: TempDir,
}

/// Run Vector on the config assembled under `work`.
fn spawn_assembled(vector_bin: &std::path::Path, work: &std::path::Path) -> tokio::process::Child {
    Command::new(vector_bin)
        .arg("--config-dir")
        .arg(work.join("cfg"))
        .env("VECTOR_LOG", "warn")
        .env("VECTOR_DATA_DIR", work.join("data"))
        .stdout(Stdio::null())
        .stderr(Stdio::inherit())
        .kill_on_drop(true)
        .spawn()
        .expect("spawn vector")
}

impl FailingRun {
    /// `None` where a developer's machine has no Vector binary or no Docker.
    async fn start(name: &str) -> Option<Self> {
        let Some(vector_bin) = vector_binary_path() else {
            crate::common::require_service_in_ci(
                "Vector binary",
                "scripts/fetch-vector.sh found nothing",
            );
            eprintln!("Skipping: Vector binary not available (run scripts/fetch-vector.sh)");
            return None;
        };
        let Some(fixture) =
            within_limit("starting the broker", BROKER, KafkaFixture::hermetic(name)).await
        else {
            crate::common::require_service_in_ci("Docker", "the Kafka container did not start");
            eprintln!("Skipping: no Kafka container (Docker unavailable)");
            return None;
        };

        let suffix = unique_suffix();
        let source = format!("dfe_e2e_{name}_src_{suffix}");
        let sink = format!("dfe_e2e_{name}_sink_{suffix}");
        let dlq = format!("dfe_e2e_{name}_dlq_{suffix}");
        let group = format!("dfe-e2e-{name}-{suffix}");

        let mut admin_cfg = fixture.config.clone();
        admin_cfg.group = group.clone();
        let admin = KafkaAdmin::new(&admin_cfg).expect("admin");
        within(
            "creating the topics",
            admin.create_topics(&[(&source, 1, 1), (&sink, 1, 1), (&dlq, 1, 1)]),
        )
        .await
        .expect("create topics");

        let work = TempDir::new().expect("work dir");
        let data_dir = work.path().join("data");
        fs::create_dir_all(&data_dir).expect("data dir");
        let transforms_dir = work.path().join("transforms");
        fs::create_dir_all(&transforms_dir).expect("transforms dir");
        fs::write(transforms_dir.join("01_typed.yaml"), FAILING_TRANSFORM)
            .expect("write the transform");
        let config_dir = work.path().join("cfg");
        let exporter_addr = free_loopback_addr();
        let mut config = config_from_kafka_test_config(
            &fixture.config,
            &source,
            &sink,
            &group,
            &transforms_dir.to_string_lossy(),
            &data_dir.to_string_lossy(),
            &exporter_addr,
        );
        config.vector.binary = vector_bin.to_string_lossy().into_owned();
        config.sink.dlq_topic = dlq.clone();
        config.validate().expect("config validates");
        assembler::assemble(&config, &config_dir).expect("assemble config");
        within(
            "vector validate",
            vector_validate(&config.vector, &config_dir),
        )
        .await
        .expect("vector validate");

        let vector = spawn_assembled(vector_bin, work.path());

        Some(Self {
            fixture,
            source,
            sink,
            dlq,
            group,
            admin,
            produced: 0,
            exporter_addr,
            vector,
            vector_bin: vector_bin.clone(),
            work,
        })
    }

    /// Restart Vector with the dead letter sink on `brokers`, and return the
    /// ones it had.
    async fn restart_with_dlq_brokers(&mut self, brokers: &str) -> String {
        let _ = within("killing Vector", self.vector.kill()).await;
        let path = self.work.path().join("cfg").join("90_sink.yaml");
        let text = fs::read_to_string(&path).expect("sink config");
        let mut yaml: serde_json::Value =
            scalo::yaml::from_str(&text, "90_sink.yaml", scalo::yaml::Profile::Config)
                .expect("parse the sink config");
        let key = &mut yaml["sinks"]["dfe_dlq_sink"]["bootstrap_servers"];
        let had = key.as_str().expect("the DLQ sink's brokers").to_string();
        *key = brokers.into();
        fs::write(&path, scalo::yaml::to_string(&yaml).expect("yaml")).expect("write");
        self.vector = spawn_assembled(&self.vector_bin, self.work.path());
        had
    }

    async fn send(&mut self, payloads: &[String]) {
        let producer = KafkaTransport::sender(&self.fixture.config);
        let producer = within("building the producer", producer)
            .await
            .expect("producer");
        for payload in payloads {
            let send = producer.send(&self.source, bytes::Bytes::from(payload.clone()));
            let sent = within("sending to the source topic", send).await;
            assert!(sent.is_ok(), "seeding {payload} failed: {sent:?}");
            self.produced += 1;
        }
        let _ = producer.close().await;
    }

    /// Wait until `topic` refuses a record with no key. A busy broker takes the
    /// change some time after `kafka-configs.sh` returns.
    async fn until_refused(&self, topic: &str) {
        let producer = KafkaTransport::sender(&self.fixture.config);
        let producer = within("building the probe producer", producer)
            .await
            .expect("producer");
        let deadline = Instant::now() + SETTLE;
        while within(
            "sending the probe",
            producer.send(topic, bytes::Bytes::from_static(b"probe")),
        )
        .await
        .is_ok()
        {
            assert!(Instant::now() < deadline, "{topic} still takes the record");
            sleep(Duration::from_millis(10)).await;
        }
        let _ = producer.close().await;
    }

    /// The offset the pipeline's group has committed on the source.
    async fn committed(&self) -> i64 {
        let deadline = Instant::now() + SETTLE;
        loop {
            // The broker has no lag to give for a group it hasn't heard from.
            let lag = self.admin.get_consumer_lag(&self.group, &self.source);
            match within("reading the consumer lag", lag).await {
                Ok(lag) => return self.produced - lag[&0],
                Err(e) => assert!(Instant::now() < deadline, "consumer lag: {e}"),
            }
            sleep(Duration::from_millis(250)).await;
        }
    }

    /// Whether the committed offset reaches `want` within [`SETTLE`].
    async fn commits(&self, want: i64) -> bool {
        let deadline = Instant::now() + SETTLE;
        while self.committed().await < want {
            if Instant::now() >= deadline {
                return false;
            }
            sleep(Duration::from_millis(250)).await;
        }
        true
    }

    /// Every record on `topic`, once it holds `want` and nothing more arrives.
    async fn records(&self, topic: &str, want: usize) -> Vec<Vec<u8>> {
        let mut config = self.fixture.config.clone();
        config.group = format!("{}-{topic}-{}", self.group, unique_suffix());
        config.topics = vec![topic.to_string()];
        config.auto_offset_reset = "earliest".into();
        let consumer = Reader::open(&config).await.expect("consumer");
        let started = Instant::now();
        let mut last = Instant::now();
        let mut records = Vec::new();
        while started.elapsed() < SETTLE
            && (records.len() < want || last.elapsed() < Duration::from_secs(3))
        {
            // A topic that stays empty is read for this long before it counts.
            if records.is_empty() && want > 0 && started.elapsed() > Duration::from_secs(15) {
                break;
            }
            if let Ok(batch) = within("receiving from a topic", consumer.recv(10)).await
                && !batch.records.is_empty()
            {
                records.extend(batch.records.iter().map(|r| r.payload.to_vec()));
                last = Instant::now();
            } else {
                sleep(Duration::from_millis(100)).await;
            }
        }
        consumer.close("closing the consumer").await;
        records
    }

    /// The sum of Vector's `metric` series carrying every one of `labels`, once
    /// the exporter shows any.
    async fn counted(&self, metric: &str, labels: &[&str]) -> f64 {
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let body = dfe_transform_vector::metrics::scrape::fetch_exposition(&self.exporter_addr)
                .await
                .unwrap_or_default();
            let total: f64 = body
                .lines()
                .filter(|l| {
                    l.strip_prefix(metric)
                        .is_some_and(|rest| rest.starts_with('{'))
                })
                .filter(|l| labels.iter().all(|label| l.contains(label)))
                .filter_map(|l| l.split_whitespace().nth(1)?.parse::<f64>().ok())
                .sum();
            if total > 0.0 || Instant::now() >= deadline {
                return total;
            }
            sleep(Duration::from_millis(500)).await;
        }
    }

    async fn set_topic_config(&self, topic: &str, change: &[&str]) {
        let broker = self.fixture.broker().expect("a broker container").clone();
        let argv: Vec<String> = [
            "/opt/kafka/bin/kafka-configs.sh",
            "--bootstrap-server",
            "localhost:9093",
            "--alter",
            "--entity-type",
            "topics",
            "--entity-name",
            topic,
        ]
        .iter()
        .chain(change)
        .map(|arg| (*arg).to_string())
        .collect();
        off_thread("changing the topic config", BROKER, move || {
            let argv: Vec<&str> = argv.iter().map(String::as_str).collect();
            let _ = broker.exec(&argv);
        })
        .await;
    }

    async fn stop(mut self) {
        let _ = self.vector.start_kill();
        let _ = tokio::time::timeout(Duration::from_secs(3), self.vector.wait()).await;
        let topics = [&*self.source, &*self.sink, &*self.dlq];
        let _ = within("deleting the topics", self.admin.delete_topics(&topics)).await;
    }
}

fn as_text(records: &[Vec<u8>]) -> Vec<String> {
    records
        .iter()
        .map(|r| String::from_utf8_lossy(r).into_owned())
        .collect()
}

/// A record that fails its transform is in the DLQ topic with its reason by the
/// time its offset is committed. One that isn't JSON never leaves Vector's
/// source, and it and an aborted one are only counted.
#[tokio::test]
async fn e2e_a_record_that_fails_its_transform_is_dead_lettered() {
    let Some(mut run) = FailingRun::start("failed").await else {
        return;
    };
    let good = r#"{"id":"good","n":"1"}"#.to_string();
    let vrl_error = r#"{"id":"vrl","_org_id":"acme","n":"x"}"#.to_string();
    let not_json = "{oops not json".to_string();
    let abort = r#"{"id":"abort","drop":true,"n":"1"}"#.to_string();
    run.send(&[good, vrl_error, not_json, abort]).await;

    let committed_all = run.commits(4).await;
    let sink = as_text(&run.records(&run.sink, 1).await);
    let dead = run.records(&run.dlq, 1).await;
    let dropped = run
        .counted(
            "vector_component_discarded_events_total",
            &[r#"intentional="true""#],
        )
        .await;
    let undecoded = run
        .counted(
            "vector_component_errors_total",
            &[
                r#"component_id="dfe_source""#,
                r#"error_code="decoder_deserialize""#,
            ],
        )
        .await;
    let landed = format!(
        "committed {}, sink {sink:?}, dlq {:?}, dropped on purpose {dropped}, \
         undecoded {undecoded}",
        run.committed().await,
        as_text(&dead)
    );
    let source = run.source.clone();
    run.stop().await;

    assert!(committed_all, "the offset never reached 4: {landed}");
    assert_eq!(sink.len(), 1, "only the good record is delivered: {landed}");
    assert!(sink[0].contains(r#""n":1"#), "the transform ran: {landed}");
    assert_eq!(
        dead.len(),
        1,
        "the failed record is dead-lettered: {landed}"
    );
    assert_eq!(dropped, 1.0, "the abort is counted: {landed}");
    assert_eq!(
        undecoded, 1.0,
        "the record that isn't JSON is counted: {landed}"
    );

    let entry: scalo::dlq::DlqEntry = serde_json::from_slice(&dead[0]).expect("scalo's DLQ entry");
    assert_eq!(entry.service, "dfe-transform-vector", "{landed}");
    assert_eq!(
        entry.destination.as_deref(),
        Some(source.as_str()),
        "{landed}"
    );
    assert!(!entry.truncated, "{landed}");
    assert!(entry.reason.contains("VRL runtime error"), "{landed}");
    let payload: serde_json::Value =
        serde_json::from_slice(&entry.payload).expect("the failed record is JSON");
    assert_eq!(payload["id"], "vrl", "{landed}");
    assert_eq!(payload["n"], "x", "untransformed: {landed}");
    assert!(
        payload.get("metadata").is_none(),
        "no Vector annotation: {landed}"
    );
    let wire: serde_json::Value = serde_json::from_slice(&dead[0]).expect("JSON");
    assert_eq!(
        wire["_json"]["id"], "vrl",
        "the record is under _json: {landed}"
    );
    assert_eq!(wire["_org_id"], "acme", "the header is copied: {landed}");
}

/// While the dead letter can't be written, the source offset stays at the
/// record that failed, though later records are delivered.
#[tokio::test]
async fn e2e_the_offset_holds_while_the_dead_letter_cannot_be_written() {
    let Some(mut run) = FailingRun::start("holding").await else {
        return;
    };
    // Nothing listens on port 1, so the write is retried and never lands.
    let brokers = run.restart_with_dlq_brokers("127.0.0.1:1").await;
    run.send(&[r#"{"id":"first","n":"1"}"#.to_string()]).await;
    assert!(
        run.commits(1).await,
        "the pipeline never committed its first record"
    );

    run.send(&[
        r#"{"id":"held","n":"x"}"#.to_string(),
        r#"{"id":"after","n":"2"}"#.to_string(),
    ])
    .await;
    let delivered = as_text(&run.records(&run.sink, 2).await);
    // Past two commit intervals of the source.
    let watched = Instant::now() + Duration::from_secs(12);
    let mut highest = run.committed().await;
    while Instant::now() < watched {
        highest = highest.max(run.committed().await);
        sleep(Duration::from_millis(250)).await;
    }

    let held_back = as_text(&run.records(&run.dlq, 0).await);
    run.restart_with_dlq_brokers(&brokers).await;
    let released = run.commits(3).await;
    let dead = as_text(&run.records(&run.dlq, 1).await);
    let committed = run.committed().await;
    run.stop().await;

    assert!(
        held_back.is_empty(),
        "the dead letter was written: {held_back:?}"
    );
    assert_eq!(
        highest, 1,
        "committed past a record the DLQ does not hold: sink {delivered:?}, dlq {dead:?}"
    );
    assert_eq!(
        delivered.len(),
        2,
        "later records are delivered: {delivered:?}"
    );
    assert!(
        released,
        "the offset stayed at {committed} once the DLQ was back"
    );
    assert!(!dead.is_empty(), "nothing reached the DLQ");
    assert!(dead.iter().all(|d| d.contains("held")), "{dead:?}");
}

/// A record a broker refuses for good, on the sink or the DLQ topic, is lost
/// with its offset committed past it, and is counted as rejected.
#[tokio::test]
async fn e2e_a_record_a_broker_refuses_for_good_is_counted_as_rejected() {
    // A compacted topic refuses a record with no key.
    for (on_dlq, refused) in [
        (false, r#"{"id":"refused","n":"1"}"#),
        (true, r#"{"id":"refused","n":"x"}"#),
    ] {
        let name = if on_dlq { "nodlq" } else { "nosink" };
        let Some(mut run) = FailingRun::start(name).await else {
            return;
        };
        let topic = if on_dlq { &run.dlq } else { &run.sink };
        run.set_topic_config(topic, &["--add-config", "cleanup.policy=compact"])
            .await;
        run.until_refused(topic).await;
        run.send(&[refused.to_string()]).await;
        // Filtered by the transform, so nothing but its offset moves.
        run.send(&[r#"{"drop":true}"#.to_string()]).await;
        let committed = run.commits(2).await;

        let mut drops = DeadLetterDrops::rejected();
        let mut merger = dfe_transform_vector::metrics::scrape::ExpositionMerger::default();
        let deadline = Instant::now() + Duration::from_secs(10);
        let mut counted = 0;
        while counted == 0 && Instant::now() < deadline {
            let body = dfe_transform_vector::metrics::scrape::fetch_exposition(&run.exporter_addr)
                .await
                .unwrap_or_default();
            counted = drops.record(&merger.merge(&body));
            sleep(Duration::from_millis(500)).await;
        }
        run.stop().await;

        assert!(committed, "{name}: the offset did not move past the record");
        assert_eq!(counted, 1, "{name}: the refusal is not counted");
    }
}

/// How long the pressure is watched: the lag is fed from the second scrape, 30 s
/// in, so this takes five readings of it.
const WATCH: Duration = Duration::from_secs(90);

/// Records waiting on the pipeline that can't deliver, at the lag saturation.
const BACKLOG: i64 = 100_000;

/// The shipped binary running a pass-through transform on its own topics.
struct Supervised {
    source: String,
    group: String,
    admin: KafkaAdmin,
    ops_addr: String,
    child: tokio::process::Child,
    _work: TempDir,
}

impl Supervised {
    /// `backlog` records wait on the source before the pipeline starts, and
    /// `sink_brokers` replaces the brokers it delivers to.
    async fn start(
        fixture: &KafkaFixture,
        vector_bin: &std::path::Path,
        name: &str,
        sink_brokers: Option<&str>,
        backlog: i64,
    ) -> Self {
        let suffix = unique_suffix();
        let source = format!("dfe_e2e_{name}_src_{suffix}");
        let sink = format!("dfe_e2e_{name}_sink_{suffix}");
        let group = format!("dfe-e2e-{name}-{suffix}");
        let mut admin_cfg = fixture.config.clone();
        admin_cfg.group = group.clone();
        let admin = KafkaAdmin::new(&admin_cfg).expect("admin");
        within(
            "creating the topics",
            admin.create_topics(&[(&source, 1, 1), (&sink, 1, 1)]),
        )
        .await
        .expect("create topics");

        if backlog > 0 {
            let broker = fixture.broker().expect("a broker container").clone();
            let produce = format!(
                "seq 1 {backlog} | sed 's/.*/{{\"id\":\"&\"}}/' | \
                 /opt/kafka/bin/kafka-console-producer.sh \
                 --bootstrap-server localhost:9093 --topic {source}"
            );
            let (group, source) = (group.clone(), source.clone());
            off_thread("seeding the backlog", BROKER, move || {
                let _ = broker.exec(&["sh", "-c", &produce]);
                // A group with no committed offset has no lag to report.
                let _ = broker.exec(&[
                    "/opt/kafka/bin/kafka-consumer-groups.sh",
                    "--bootstrap-server",
                    "localhost:9093",
                    "--group",
                    &group,
                    "--topic",
                    &source,
                    "--reset-offsets",
                    "--to-earliest",
                    "--execute",
                ]);
            })
            .await;
        }

        let work = TempDir::new().expect("work dir");
        let data_dir = work.path().join("data");
        fs::create_dir_all(&data_dir).expect("data dir");
        let transforms_dir = work.path().join("transforms");
        fs::create_dir_all(&transforms_dir).expect("transforms dir");
        fs::write(
            transforms_dir.join("00_pass.yaml"),
            "transforms:\n  pass:\n    type: remap\n    inputs:\n      - dfe_source\n    source: \".\"\n",
        )
        .expect("write the transform");

        let ops_addr = free_loopback_addr();
        let brokers = fixture.config.brokers.join(",");
        let path = work.path().join("config.yaml");
        // An unready pipeline reads 0, so the stall gate is off.
        let config = format!(
            r#"pipeline:
  name: "pressure-{name}"
source:
  brokers: ["{brokers}"]
  topics: ["{source}"]
  group_id: "{group}"
  auto_offset_reset: "smallest"
sink:
  brokers: ["{sink_brokers}"]
  topic: "{sink}"
transforms:
  dir: "{transforms}"
vector:
  binary: "{vector}"
  data_dir: "{data}"
  config_dir: "{vector_config}"
  version: ""
  version_check: "disabled"
metrics:
  address: "{ops_addr}"
  vector_metrics_address: "{exporter_addr}"
  sink_stall_secs: 0
logging:
  level: "warn"
reload:
  enabled: false
"#,
            sink_brokers = sink_brokers.unwrap_or(&brokers),
            transforms = transforms_dir.display(),
            vector = vector_bin.display(),
            data = data_dir.display(),
            vector_config = work.path().join("cfg").display(),
            exporter_addr = free_loopback_addr(),
        );
        fs::write(&path, config).expect("write config");

        let child = Command::new(env!("CARGO_BIN_EXE_dfe-transform-vector"))
            .arg("--config")
            .arg(&path)
            .arg("--metrics-addr")
            .arg(&ops_addr)
            .arg("run")
            // No phone-home from a test run, and no .env from the checkout.
            .env("DFE_TRANSFORM_VECTOR_VERSION_CHECK__ENABLED", "false")
            // Vector gives up on what it can't deliver as soon as it is told to stop.
            .env("VECTOR_GRACEFUL_SHUTDOWN_LIMIT_SECS", "1")
            .current_dir(work.path())
            .stdout(Stdio::null())
            .stderr(Stdio::inherit())
            .kill_on_drop(true)
            .spawn()
            .expect("start dfe-transform-vector");

        Self {
            source,
            group,
            admin,
            ops_addr,
            child,
            _work: work,
        }
    }

    /// What `/scaling/pressure` serves, `None` until the ops port answers.
    async fn pressure(&self) -> Option<f64> {
        let connect = tokio::net::TcpStream::connect(&self.ops_addr);
        if within("connecting to the ops port", connect).await.is_err() {
            return None;
        }
        let url = format!("http://{}/scaling/pressure", self.ops_addr);
        let get = crate::common::reqwest_lite(&url);
        let (status, body) = within("reading the pressure", get).await;
        (status == 200).then(|| body.trim().parse().expect("a number"))
    }

    /// The group's committed lag on the source.
    async fn lag(&self) -> i64 {
        let lag = self.admin.get_consumer_lag(&self.group, &self.source);
        within("reading the consumer lag", lag)
            .await
            .expect("consumer lag")[&0]
    }

    /// SIGTERM, so the supervisor stops Vector before it exits.
    async fn stop(mut self) {
        let pid = self.child.id().and_then(|id| i32::try_from(id).ok());
        if let Some(pid) = pid {
            let _ = nix::sys::signal::kill(
                nix::unistd::Pid::from_raw(pid),
                nix::sys::signal::Signal::SIGTERM,
            );
        }
        let exited = tokio::time::timeout(Duration::from_secs(20), self.child.wait()).await;
        if exited.is_err() {
            let _ = within("killing the app", self.child.kill()).await;
        }
    }
}

/// A pipeline with records waiting reads above the target of 70. One keeping up
/// with a steady load, and an idle one, read below it.
#[tokio::test]
async fn e2e_scaling_pressure_rises_on_a_backlog_and_not_on_a_load_it_keeps_up_with() {
    let Some(vector_bin) = vector_binary_path() else {
        crate::common::require_service_in_ci(
            "Vector binary",
            "scripts/fetch-vector.sh found nothing",
        );
        return;
    };
    let Some(fixture) = within_limit(
        "starting the broker",
        BROKER,
        KafkaFixture::hermetic("scaling-pressure"),
    )
    .await
    else {
        crate::common::require_service_in_ci("Docker", "the Kafka container did not start");
        return;
    };

    let stuck =
        Supervised::start(&fixture, vector_bin, "stuck", Some("127.0.0.1:1"), BACKLOG).await;
    let busy = Supervised::start(&fixture, vector_bin, "busy", None, 0).await;
    let idle = Supervised::start(&fixture, vector_bin, "idle", None, 0).await;

    let producer = KafkaTransport::sender(&fixture.config);
    let producer = Arc::new(
        within("building the producer", producer)
            .await
            .expect("producer"),
    );
    let topic = busy.source.clone();
    let producing = CancellationToken::new();
    let stop_producing = producing.clone();
    // 200 records every 100 ms, so about 2000 a second.
    let load = tokio::spawn(async move {
        let mut tick = tokio::time::interval(Duration::from_millis(100));
        let mut sent = 0_i64;
        while !stop_producing.is_cancelled() {
            tick.tick().await;
            let mut burst = tokio::task::JoinSet::new();
            for n in 0..200 {
                let (producer, topic) = (Arc::clone(&producer), topic.clone());
                burst.spawn(async move {
                    let payload = bytes::Bytes::from(format!(r#"{{"id":"{n}"}}"#));
                    producer.send(&topic, payload).await.is_ok()
                });
            }
            sent += burst
                .join_all()
                .await
                .into_iter()
                .map(i64::from)
                .sum::<i64>();
        }
        sent
    });

    let pipelines = [&stuck, &busy, &idle];
    let mut highest = [0.0_f64; 3];
    let mut read = [0_u32; 3];
    let watched = Instant::now() + WATCH;
    while Instant::now() < watched {
        for (i, pipeline) in pipelines.iter().enumerate() {
            if let Some(pressure) = pipeline.pressure().await {
                highest[i] = highest[i].max(pressure);
                read[i] += 1;
            }
        }
        sleep(Duration::from_secs(2)).await;
    }

    producing.cancel();
    let sent = within("stopping the load", load)
        .await
        .expect("producer task");
    let busy_delivered = sent - busy.lag().await;
    let stuck_lag = stuck.lag().await;
    let landed = format!(
        "highest stuck/busy/idle {highest:?} over {read:?} readings, stuck lag {stuck_lag}, \
         busy sent {sent} and committed {busy_delivered}"
    );
    for pipeline in [stuck, busy, idle] {
        pipeline.stop().await;
    }
    assert!(
        read.iter().all(|&n| n > 0),
        "a pipeline never answered: {landed}"
    );
    assert_eq!(stuck_lag, BACKLOG, "nothing was delivered: {landed}");
    assert!(
        busy_delivered > sent / 2,
        "most of the load was committed: {landed}"
    );
    assert!(
        highest[0] > 70.0,
        "the backlog is above the target: {landed}"
    );
    assert!(
        highest[1] < 70.0,
        "keeping up is below the target: {landed}"
    );
    assert!(highest[2] < 10.0, "idle reads near 0: {landed}");
}
