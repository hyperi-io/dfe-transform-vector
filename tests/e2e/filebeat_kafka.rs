// Project:   dfe-transform-vector
// File:      tests/e2e/filebeat_kafka.rs
// Purpose:   Parity: the filebeat cases through the app, Vector and a broker
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! The transform hop of the filebeat chain, with Vector doing the transforming.
//!
//! ```text
//! filebeat cases -> filebeat_land -> dfe-transform-vector -> filebeat_load
//! ```
//!
//! This is the parity half of the acceptance case: the same cases, the same
//! bundled filebeat VRL, and the same assertions as
//! `dfe-transform-vrl/tests/e2e/filebeat_kafka.rs`. Only the transform app
//! differs, which is what makes the chain a test of the transform LAYER rather
//! than of one app.
//!
//! What it exercises that a config test cannot:
//!
//! - The instance is bound to its source by NAME. `dfe_source: filebeat` is
//!   the only topic setting in the config; `filebeat_land`, `filebeat_load`
//!   and the consumer group are all derived from it.
//! - The VRL arrives as an authored transform file, wrapped in a `remap`,
//!   with its lookup table declared alongside it -- so a top-level
//!   `enrichment_tables:` reaching Vector through the assembler is proved,
//!   not assumed.
//! - The app runs `vector validate` before starting, so a pipeline Vector's
//!   VRL cannot compile fails here rather than silently passing nothing on.
//!
//! The cases and the pipeline belong to dfe-transform-vrl. Without that
//! checkout there is nothing to run against and the test says so.
//!
//! NOT covered here, because it needs a cluster: the receiver hop that picks
//! the source, and the loader hop that lands rows in `ClickHouse`.

use std::time::{Duration, Instant};

use scalo::transport::kafka::{KafkaAdmin, KafkaConfig, KafkaTransport};
use scalo::transport::{TransportBase, TransportReceiver, TransportSender};

use super::bounded::{BROKER, Reader, within, within_limit};
use crate::common::{self, KafkaFixture};
use crate::filebeat_cases as fb;

/// The source this instance is bound to, and the topics that follow from it.
const SOURCE: &str = "filebeat";
const LAND_TOPIC: &str = "filebeat_land";
const LOAD_TOPIC: &str = "filebeat_load";

/// A line no filebeat module claims, carried through to prove the
/// shape-unmatched catch-all still passes an event on rather than dropping it.
const UNMATCHED_PROBE: &str = "ws21 probe: a line no filebeat module claims";

/// How long the app gets to assemble the config, run `vector validate` over
/// the 5.5K-line pipeline, and start Vector.
const READY_TIMEOUT: Duration = Duration::from_secs(240);

/// How long the cases get to arrive on the sink topic once the app is ready.
const DRAIN_TIMEOUT: Duration = Duration::from_secs(180);

/// Every case as Vector will read it off `filebeat_land`, plus the
/// shape-unmatched probe.
///
/// Each case event carries its name in a root `_case` field. The pipeline keeps
/// root fields on every branch, so the name comes out the far side and pairs
/// an output with its case whatever order the broker returns them in.
fn workload() -> Vec<serde_json::Value> {
    let mut inputs: Vec<serde_json::Value> = fb::cases()
        .iter()
        .map(|case| {
            let mut event = fb::case_event(case);
            event["_case"] = serde_json::json!(case.name);
            event
        })
        .collect();
    inputs.push(fb::input_event(UNMATCHED_PROBE, None));
    inputs
}

fn client_config(base: &KafkaConfig, topics: &[&str], group: &str) -> KafkaConfig {
    KafkaConfig {
        group: group.to_string(),
        topics: topics.iter().map(|t| (*t).to_string()).collect(),
        auto_offset_reset: "earliest".to_string(),
        ..base.clone()
    }
}

/// A port the OS has just confirmed free.
fn free_port() -> u16 {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind an ephemeral port");
    let port = listener
        .local_addr()
        .expect("read the bound address")
        .port();
    drop(listener);
    port
}

/// The bundled filebeat VRL as a Vector `remap` transform, with the lookup
/// table it needs declared in the same file.
///
/// The top-level `enrichment_tables` key is the point: the assembler writes
/// this file into Vector's config dir verbatim, so Vector merges the
/// declaration and the VRL's `get_enrichment_table_record` calls resolve.
fn write_transform(dir: &std::path::Path) {
    let vrl = std::fs::read_to_string(fb::pipeline_vrl().expect("the bundled pipeline"))
        .expect("read the bundled filebeat.vrl");
    let timezones = fb::timezones_csv().expect("the bundled timezones table");

    let doc = serde_json::json!({
        "enrichment_tables": {
            "timezones": {
                "type": "file",
                "file": {
                    "path": timezones.to_string_lossy(),
                    "encoding": { "type": "csv" },
                },
                "schema": { "abbreviation": "string" },
            },
        },
        "transforms": {
            "filebeat": {
                "type": "remap",
                "inputs": ["dfe_source"],
                "source": vrl,
            },
        },
    });

    std::fs::create_dir_all(dir).expect("create the transforms dir");
    std::fs::write(
        dir.join("01_filebeat.yaml"),
        scalo::yaml::to_string(&doc).expect("transform serialises"),
    )
    .expect("write the transform file");
}

/// The config file the app runs from.
///
/// `dfe_source` is the ONLY topic setting: leaving `source.topics`,
/// `sink.topic` and `source.group_id` at their defaults is what lets the app
/// derive them, which is the binding under test.
fn write_config(
    dir: &std::path::Path,
    brokers: &[String],
    transforms_dir: &std::path::Path,
    data_dir: &std::path::Path,
    assembled_dir: &std::path::Path,
    vector_binary: &std::path::Path,
) -> std::path::PathBuf {
    // JSON is valid YAML 1.2, so serialising sidesteps quoting the paths.
    let config = serde_json::json!({
        "dfe_source": SOURCE,
        "pipeline": { "name": SOURCE },
        "source": {
            "brokers": brokers,
            "decoding": { "codec": "json" },
            "auto_offset_reset": "smallest",
        },
        "sink": {
            "brokers": brokers,
            "encoding": "json",
            "compression": "none",
        },
        "transforms": {
            "dir": transforms_dir.to_string_lossy(),
            "data_dir": fb::timezones_csv()
                .and_then(|table| table.parent().map(std::path::Path::to_path_buf))
                .expect("the bundled timezones table")
                .to_string_lossy(),
        },
        "vector": {
            "binary": vector_binary.to_string_lossy(),
            "data_dir": data_dir.to_string_lossy(),
            // The default is the container's /var/run path, which no test host
            // can write to.
            "config_dir": assembled_dir.to_string_lossy(),
            "api_address": "127.0.0.1:0",
            "log_level": "warn",
            // The binary under test is whatever the fetch script cached or the
            // host provides, which need not be the pinned one.
            "version_check": "disabled",
        },
        "logging": { "level": "info", "format": "text" },
        "scaling": { "enabled": false },
    });
    let path = dir.join("config.yaml");
    std::fs::write(
        &path,
        serde_json::to_string_pretty(&config).expect("config serialises"),
    )
    .expect("write config");
    path
}

/// GET a URL and return its status, or `None` if the request did not answer
/// within a couple of seconds.
async fn http_status(host_port: &str, path: &str) -> Option<u16> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let request = async {
        let mut stream = tokio::net::TcpStream::connect(host_port).await.ok()?;
        let head = format!("GET {path} HTTP/1.1\r\nHost: {host_port}\r\nConnection: close\r\n\r\n");
        stream.write_all(head.as_bytes()).await.ok()?;
        let mut response = String::new();
        stream.read_to_string(&mut response).await.ok()?;
        response
            .lines()
            .next()?
            .split_whitespace()
            .nth(1)?
            .parse()
            .ok()
    };
    tokio::time::timeout(Duration::from_secs(3), request)
        .await
        .ok()
        .flatten()
}

/// Stop the app the way Kubernetes does, so it reaps Vector on the way out.
///
/// SIGKILL would orphan the Vector grandchild, which keeps this test's stderr
/// pipe open and shows up as a leaked process.
async fn stop(app: &mut tokio::process::Child) {
    let _ =
        dfe_transform_vector::vector::process::send_signal(app, nix::sys::signal::Signal::SIGTERM);
    if tokio::time::timeout(Duration::from_secs(15), app.wait())
        .await
        .is_err()
    {
        let _ = app.start_kill();
        let _ = within("killing the app", app.wait()).await;
    }
}

/// Read up to `want` JSON events off `topic`, stopping early once they arrive.
async fn drain(
    base: &KafkaConfig,
    topic: &str,
    group: &str,
    want: usize,
    timeout: Duration,
) -> Vec<serde_json::Value> {
    let consumer = Reader::open(&client_config(base, &[topic], group))
        .await
        .unwrap_or_else(|e| panic!("consumer on {topic}: {e}"));
    let mut out = Vec::with_capacity(want);
    let deadline = Instant::now() + timeout;
    let mut last_err = None;
    while out.len() < want && Instant::now() < deadline {
        match within("receiving from a topic", consumer.recv(want)).await {
            Ok(batch) => {
                for record in &batch.records {
                    match serde_json::from_slice(&record.payload) {
                        Ok(value) => out.push(value),
                        Err(e) => panic!("payload on {topic} is not JSON: {e}"),
                    }
                }
                let commit = consumer.commit(&batch.commit_tokens);
                let _ = within("committing", commit).await;
            }
            // A broker the client is still reconnecting to answers with a
            // transport error, which the deadline is already there to bound.
            // Failing on the first one turns a loaded host into a red suite.
            Err(e) => {
                last_err = Some(e.to_string());
                tokio::time::sleep(Duration::from_millis(250)).await;
            }
        }
    }
    assert!(
        out.len() >= want || last_err.is_none(),
        "recv on {topic} never succeeded within {timeout:?}: {}",
        last_err.unwrap_or_default()
    );
    consumer.close("closing the consumer").await;
    out
}

/// Grade every case against the output event that carries its name.
/// Returns one line per case that has no output or whose output disagrees.
fn grade_cases(outputs: &[serde_json::Value]) -> Vec<String> {
    let mut failures = Vec::new();
    for case in fb::cases() {
        let found = outputs
            .iter()
            .find(|e| e.get("_case").and_then(serde_json::Value::as_str) == Some(&case.name));
        match found {
            None => failures.push(format!("{}: no output event carried its name", case.name)),
            Some(event) if fb::is_unmatched(event) => {
                failures.push(format!("{}: routed to filebeat_unmatched", case.name));
            }
            Some(event) => {
                let problems = fb::problems_for(case, event);
                if !problems.is_empty() {
                    failures.push(format!("{}: {}", case.name, problems.join("; ")));
                }
            }
        }
    }
    failures
}

#[tokio::test]
async fn filebeat_cases_round_trip_through_vector() {
    if fb::vrl_repo().is_none() {
        common::require_service_in_ci(
            "dfe-transform-vrl checkout",
            "the cases and the bundled pipeline grade this test, and CI clones the repo beside this one",
        );
        eprintln!(
            "SKIP: the cases and the bundled pipeline live in dfe-transform-vrl. \
             Point DFE_TRANSFORM_VRL_DIR at a checkout to run this."
        );
        return;
    }
    if fb::cases_yaml().is_none() {
        common::require_service_in_ci(
            "dfe-transform-vrl tests/fixtures/filebeat/cases.yaml",
            "the cases grade this test, and CI clones the repo beside this one",
        );
        eprintln!(
            "SKIP: the dfe-transform-vrl checkout has no tests/fixtures/filebeat/cases.yaml. \
             Update it, or point DFE_TRANSFORM_VRL_DIR at one that has it."
        );
        return;
    }
    let Some(vector_binary) = common::vector_binary_path() else {
        common::require_service_in_ci("Vector binary", "scripts/fetch-vector.sh found nothing");
        eprintln!("SKIP: no Vector binary (run scripts/fetch-vector.sh)");
        return;
    };
    let Some(fixture) = within_limit(
        "starting the broker",
        BROKER,
        KafkaFixture::hermetic("filebeat-cases-round-trip"),
    )
    .await
    else {
        common::require_service_in_ci("Kafka", "no Docker to start a broker container");
        eprintln!("SKIP: no Docker, so this test cannot own a broker.");
        return;
    };
    let base = fixture.config.clone();

    let inputs = workload();
    eprintln!(
        "WS21: replaying {} events through {LAND_TOPIC} -> {LOAD_TOPIC}",
        inputs.len()
    );

    let admin =
        KafkaAdmin::new(&client_config(&base, &[LAND_TOPIC], "ws21-admin")).expect("admin client");
    let topics = [(LAND_TOPIC, 1, 1), (LOAD_TOPIC, 1, 1)];
    within("creating the topics", admin.create_topics(&topics))
        .await
        .expect("create the source-bound topics");

    let producer = within("building the producer", KafkaTransport::sender(&base))
        .await
        .expect("seed producer");
    // `send`'s first argument is the DESTINATION, which for Kafka is the topic
    // name rather than a partition key.
    for (i, event) in inputs.iter().enumerate() {
        let payload = serde_json::to_vec(event).expect("event serialises");
        let send = producer.send(LAND_TOPIC, bytes::Bytes::from(payload));
        let sent = within("seeding the land topic", send).await;
        assert!(
            matches!(
                sent,
                scalo::transport::SendResult::Ok | scalo::transport::SendResult::Backpressured
            ),
            "seeding {LAND_TOPIC} failed at event {i}: {sent:?}"
        );
    }
    let _ = producer.close().await;

    // The seed has to be on the topic before the app is asked to read it, or a
    // later empty sink says nothing about the transform.
    let seeded = drain(
        &base,
        LAND_TOPIC,
        "ws21-seed-check",
        inputs.len(),
        Duration::from_secs(60),
    )
    .await;
    assert_eq!(
        seeded.len(),
        inputs.len(),
        "seeding {LAND_TOPIC} put {} of {} events on the topic",
        seeded.len(),
        inputs.len()
    );

    let work = tempfile::TempDir::new().expect("work dir");
    let transforms_dir = work.path().join("transforms");
    write_transform(&transforms_dir);
    let data_dir = work.path().join("data");
    std::fs::create_dir_all(&data_dir).expect("create the vector data dir");
    let config_path = write_config(
        work.path(),
        &base.brokers,
        &transforms_dir,
        &data_dir,
        &work.path().join("assembled"),
        vector_binary,
    );

    // The port the generated probes target: /metrics, /livez and /readyz are
    // all served here, and it is the only health surface the app has.
    let probe_port = free_port();

    // kill_on_drop is the backstop for an assertion failure. The happy path
    // stops the app with SIGTERM instead, because SIGKILL leaves the Vector
    // grandchild orphaned and still holding this test's stderr.
    let mut app = tokio::process::Command::new(env!("CARGO_BIN_EXE_dfe-transform-vector"))
        .arg("--config")
        .arg(&config_path)
        .arg("--metrics-addr")
        .arg(format!("127.0.0.1:{probe_port}"))
        .arg("run")
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::inherit())
        .kill_on_drop(true)
        .spawn()
        .expect("spawn dfe-transform-vector");

    let probes = format!("127.0.0.1:{probe_port}");
    let deadline = Instant::now() + READY_TIMEOUT;
    let mut ready = false;
    while Instant::now() < deadline {
        if let Ok(Some(status)) = app.try_wait() {
            panic!("dfe-transform-vector exited before becoming ready: {status}");
        }
        if http_status(&probes, "/readyz").await == Some(200) {
            ready = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    assert!(
        ready,
        "dfe-transform-vector did not report ready on {probes} within {READY_TIMEOUT:?}"
    );

    let outputs = drain(
        &base,
        LOAD_TOPIC,
        "ws21-verify",
        inputs.len(),
        DRAIN_TIMEOUT,
    )
    .await;
    stop(&mut app).await;

    // Assertion 1 -- everything that went in came out.
    assert_eq!(
        outputs.len(),
        inputs.len(),
        "seeded {} events on {LAND_TOPIC} but {LOAD_TOPIC} carried {}",
        inputs.len(),
        outputs.len()
    );

    // Assertion 2 -- the shape-unmatched catch-all passes an event through
    // tagged, rather than dropping it.
    let probe_at = outputs
        .iter()
        .position(|e| e.get("message").and_then(serde_json::Value::as_str) == Some(UNMATCHED_PROBE))
        .expect("the unmatched probe must arrive on the sink topic");
    assert!(
        fb::is_unmatched(&outputs[probe_at]),
        "an unclaimed line must carry filebeat_unmatched: {}",
        outputs[probe_at]
    );

    // Assertion 3 -- every case agrees with the fields it names.
    let failures = grade_cases(&outputs);
    assert!(
        failures.is_empty(),
        "{} of {} cases did not match:\n{}",
        failures.len(),
        fb::cases().len(),
        failures.join("\n")
    );

    // Assertion 4 -- all three module branches actually ran. A pipeline that
    // detected nothing would still satisfy the count above by passing
    // everything through unmatched.
    let branch_ran = |module: &str, probe: &dyn Fn(&serde_json::Value) -> bool| {
        assert!(
            outputs.iter().any(probe),
            "no output event came from the {module} branch"
        );
    };
    let product_is = |event: &serde_json::Value, want: &str| {
        event
            .get("observer")
            .and_then(|o| o.get("product"))
            .and_then(serde_json::Value::as_str)
            == Some(want)
    };
    branch_ran("umbrella", &|e| product_is(e, "Umbrella"));
    branch_ran("ios", &|e| product_is(e, "IOS"));
    branch_ran("meraki", &|e| e.get("cisco_meraki").is_some());
}
