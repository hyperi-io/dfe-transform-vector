// Project:   dfe-transform-vector
// File:      tests/integration/direct_transport.rs
// Purpose:   Push listener in, Vector in the middle, gRPC sink out, no broker anywhere
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! The transform on the direct transport.
//!
//! A record pushed at the supervisor's Push listener comes out the other side
//! transformed, with no Kafka in the path. A second scalo Push listener stands
//! in for the loader.
//!
//! This runs the real Vector binary, because the whole point of the direct
//! transport is that the record makes it THROUGH Vector: the two loopback legs
//! either speak Vector's protocol or they do not, and only Vector can say.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use dfe_transform_vector::bridge::{
    Bridge, BridgeRuntime, dead_letter_queue, intake_hold, return_hold, send_timeout_ms,
};
use dfe_transform_vector::config::assembler;
use dfe_transform_vector::config::failed;
use dfe_transform_vector::config::loader::{
    BridgeConfig, BufferConfig, Config, MetricsConfig, PipelineConfig, SinkConfig, SourceConfig,
    TransformConfig, Transport, VectorConfig,
};
use dfe_transform_vector::config::validate::{validate_args, vector_validate};
use dfe_transform_vector::vector::spawn_vector;
use prost::Message;
use scalo::compression::Compression;
use scalo::governor::{Hysteresis, MemoryPressureSource, PressureSource, UnifiedPressure};
use scalo::memory::{MemoryGuard, MemoryGuardConfig, UsageSource};
use scalo::transport::grpc::{GrpcConfig, GrpcTransport};
use scalo::transport::vector_compat::VectorCompatClient;
use scalo::transport::vector_compat::proto::vector::vector_server::{
    Vector as VectorService, VectorServer,
};
use scalo::transport::vector_compat::proto::vector::{
    HealthCheckRequest, HealthCheckResponse, PushEventsRequest, PushEventsResponse, ServingStatus,
};
use scalo::transport::{PayloadFormat, Record, RecordMeta, TransportReceiver, TransportSender};
use scalo::worker::BatchEngine;
use scalo::worker::engine::BatchProcessingConfig;
use tempfile::TempDir;
use tokio_util::sync::CancellationToken;
use tonic::transport::server::TcpIncoming;

use crate::common;

/// The transform this test runs: a Vector no-op that stamps a field, so the
/// assertion can tell a record that went THROUGH Vector from one that did not.
const NO_OP_TRANSFORM: &str = "transforms:\n  \
     dfe_transform:\n    \
     type: remap\n    \
     inputs:\n      - dfe_source\n    \
     source: |\n      \
     .transformed = true\n";

/// Allocate a free loopback port.
fn free_port() -> u16 {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
    let port = listener.local_addr().expect("local addr").port();
    drop(listener);
    port
}

/// Poll until the port accepts a TCP connection, or fail after 30s.
async fn wait_for_port(addr: &str) {
    for _ in 0..600 {
        if tokio::net::TcpStream::connect(addr).await.is_ok() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("nothing listening on {addr} within 30s");
}

/// What the service runtime lends the bridge, moving 10 records a hop.
fn lent() -> BridgeRuntime {
    let engine = BatchEngine::new(BatchProcessingConfig {
        max_chunk_size: 10,
        ..BatchProcessingConfig::default()
    });
    BridgeRuntime {
        engine: Some(Arc::new(engine)),
        ..BridgeRuntime::default()
    }
}

/// A config on the direct transport, with every address on a free loopback port.
fn direct_config(work: &TempDir, vector_binary: &str) -> Config {
    let transforms = work.path().join("transforms");
    std::fs::create_dir_all(&transforms).expect("transforms dir");
    std::fs::write(transforms.join("00_no_op.yaml"), NO_OP_TRANSFORM).expect("transform file");

    Config {
        pipeline: PipelineConfig {
            name: "direct-transport-test".into(),
        },
        source: SourceConfig {
            transport: Transport::Direct,
            listen: format!("127.0.0.1:{}", free_port()),
            ..Default::default()
        },
        sink: SinkConfig {
            transport: Transport::Direct,
            // Filled in by the caller once the stand-in loader is listening.
            endpoint: String::new(),
            topic: "orders_load".into(),
            ..Default::default()
        },
        bridge: BridgeConfig {
            to_vector: format!("127.0.0.1:{}", free_port()),
            from_vector: format!("127.0.0.1:{}", free_port()),
        },
        transforms: TransformConfig {
            dir: Some(transforms.to_string_lossy().into_owned()),
            files: None,
            ..Default::default()
        },
        vector: VectorConfig {
            binary: vector_binary.into(),
            data_dir: work.path().join("data").to_string_lossy().into_owned(),
            config_dir: work.path().join("config").to_string_lossy().into_owned(),
            // Vector's own API adds nothing here and would claim a fixed port.
            api_address: String::new(),
            version: String::new(),
            version_check: "disabled".into(),
            ..Default::default()
        },
        // Vector's exporter would otherwise claim the fixed 9598 in every test
        // that runs Vector, and all but one of them would fail to start.
        metrics: MetricsConfig {
            vector_metrics_address: format!("127.0.0.1:{}", free_port()),
            ..Default::default()
        },
        ..Default::default()
    }
}

#[tokio::test]
async fn a_record_pushed_at_the_listener_comes_out_the_sink_transformed() {
    let Some(vector_binary) = common::vector_binary_path() else {
        common::require_service_in_ci("Vector binary", "scripts/fetch-vector.sh found nothing");
        eprintln!("Skipping: Vector binary not available (run scripts/fetch-vector.sh)");
        return;
    };

    let work = TempDir::new().expect("work dir");
    std::fs::create_dir_all(work.path().join("data")).expect("data dir");
    let mut config = direct_config(&work, &vector_binary.to_string_lossy());

    // The next stage, which on a real deployment is the loader.
    let loader_port = free_port();
    let loader = GrpcTransport::new(&GrpcConfig::server(&format!("127.0.0.1:{loader_port}")))
        .await
        .expect("stand-in loader listener");
    config.sink.endpoint = format!("http://127.0.0.1:{loader_port}");

    config.validate().expect("the direct config must validate");

    // Assemble and start Vector on the generated config.
    let config_dir = std::path::PathBuf::from(&config.vector.config_dir);
    assembler::assemble(&config, &config_dir).expect("assemble");
    let mut vector = spawn_vector(&config.vector, &config_dir, None).expect("spawn Vector");

    // The bridge binds both listeners. Vector binds the middle one.
    let bridge = Bridge::build(&config, lent()).await.expect("bridge");
    let stop = CancellationToken::new();
    let bridge_task =
        tokio::spawn(bridge.run(stop.clone(), stop.clone(), CancellationToken::new()));

    wait_for_port(&config.bridge.to_vector).await;
    wait_for_port(&config.source.listen).await;

    // Push at the transform's own listener, exactly as the receiver would.
    let pusher = GrpcTransport::new(&GrpcConfig::client(&format!(
        "http://{}",
        config.source.listen
    )))
    .await
    .expect("push client");
    for id in 0..3 {
        let result = pusher
            .send(
                "orders_land",
                Bytes::from(format!(r#"{{"id":"e{id}","level":"info"}}"#)),
            )
            .await;
        assert!(result.is_ok(), "push {id} failed: {result:?}");
    }

    // Collect what reached the stand-in loader.
    let mut received = Vec::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    while received.len() < 3 && tokio::time::Instant::now() < deadline {
        if let Ok(batch) = loader.recv(10).await {
            received.extend(batch.records);
        }
    }

    stop.cancel();
    let _ = vector.kill().await;
    let _ = bridge_task.await;

    assert_eq!(
        received.len(),
        3,
        "every pushed record must reach the next stage"
    );
    for record in &received {
        let value: serde_json::Value =
            serde_json::from_slice(&record.payload).expect("valid JSON out of the sink");
        assert_eq!(value["transformed"], true, "the Vector transform ran");
        assert_eq!(value["level"], "info", "the original fields survived");
        assert_eq!(
            record.key.as_deref(),
            Some("orders_load"),
            "the next stage routes on sink.topic, so the bridge must stamp it"
        );
    }
}

/// The bridge is what the direct transport IS, so a config that names it must
/// bind both legs and neither may collide with the Push listener.
#[tokio::test]
async fn the_bridge_binds_both_loopback_legs() {
    let work = TempDir::new().expect("work dir");
    let mut config = direct_config(&work, "/nonexistent/vector");
    config.sink.endpoint = "http://127.0.0.1:1".into();

    let bridge = Bridge::build(&config, lent()).await.expect("bridge binds");
    let stop = CancellationToken::new();
    let task = tokio::spawn(bridge.run(stop.clone(), stop.clone(), CancellationToken::new()));

    wait_for_port(&config.source.listen).await;
    wait_for_port(&config.bridge.from_vector).await;

    stop.cancel();
    let _ = task.await;
}

/// A stage can bridge one end only -- a topic in, a push out -- and then the
/// other leg must not be bound. A leg with no Vector component at the far end
/// would retry forever against nothing.
#[tokio::test]
async fn only_the_direct_end_binds_a_leg() {
    let work = TempDir::new().expect("work dir");
    let mut config = direct_config(&work, "/nonexistent/vector");
    config.sink.endpoint = "http://127.0.0.1:1".into();
    // Consume a topic, push the result onward.
    config.source.transport = Transport::Bus;
    config.source.topics = vec!["orders_land".into()];

    config
        .validate()
        .expect("a bus source with a direct sink is a legitimate stage");

    let listen = config.source.listen.clone();
    let bridge = Bridge::build(&config, lent()).await.expect("bridge binds");
    let stop = CancellationToken::new();
    let task = tokio::spawn(bridge.run(stop.clone(), stop.clone(), CancellationToken::new()));

    wait_for_port(&config.bridge.from_vector).await;
    assert!(
        tokio::net::TcpStream::connect(&listen).await.is_err(),
        "the Push listener must not be bound when the source is on the bus"
    );

    stop.cancel();
    let _ = task.await;
}

/// A DLQ on files under `dir` alone.
fn file_dlq(dir: &std::path::Path) -> scalo::dlq::DlqConfig {
    scalo::dlq::DlqConfig {
        mode: scalo::dlq::DlqMode::FileOnly,
        file: scalo::dlq::FileDlqConfig {
            path: dir.to_path_buf(),
            ..Default::default()
        },
        ..Default::default()
    }
}

/// A push client that gives up after `timeout_ms`.
async fn pusher_with_timeout(listen: &str, timeout_ms: u64) -> GrpcTransport {
    let mut config = GrpcConfig::client(&format!("http://{listen}"));
    config.send_timeout_ms = timeout_ms;
    GrpcTransport::new(&config).await.expect("push client")
}

/// A Vector `vector` source that answers a push it can decode with one status
/// code (`Ok` takes it), and records how many events each held.
struct StandInVector {
    code: tonic::Code,
    /// Answer `code` only to a push that holds this text, and take the rest.
    only: Option<&'static str>,
    pushes: Arc<Mutex<Vec<usize>>>,
}

#[tonic::async_trait]
impl VectorService for StandInVector {
    async fn push_events(
        &self,
        request: tonic::Request<PushEventsRequest>,
    ) -> Result<tonic::Response<PushEventsResponse>, tonic::Status> {
        let events = request.get_ref().events.len();
        self.pushes.lock().expect("push log").push(events);
        let taken = self.only.is_some_and(|text| {
            let body = request.get_ref().encode_to_vec();
            !body.windows(text.len()).any(|at| at == text.as_bytes())
        });
        if taken || self.code == tonic::Code::Ok {
            return Ok(tonic::Response::new(PushEventsResponse {}));
        }
        Err(tonic::Status::new(self.code, "stand-in"))
    }

    async fn health_check(
        &self,
        _request: tonic::Request<HealthCheckRequest>,
    ) -> Result<tonic::Response<HealthCheckResponse>, tonic::Status> {
        Ok(tonic::Response::new(HealthCheckResponse {
            status: ServingStatus::Serving.into(),
        }))
    }
}

/// Serve a [`StandInVector`] answering `code`, and return its address and push
/// log.
async fn stand_in_vector(code: tonic::Code) -> (String, Arc<Mutex<Vec<usize>>>) {
    stand_in_vector_for(code, None).await
}

/// [`stand_in_vector`], with `code` only for a push that holds `only`.
async fn stand_in_vector_for(
    code: tonic::Code,
    only: Option<&'static str>,
) -> (String, Arc<Mutex<Vec<usize>>>) {
    let pushes = Arc::new(Mutex::new(Vec::new()));
    // It reads no codec, so a compressed push fails.
    let service = VectorServer::new(StandInVector {
        code,
        only,
        pushes: Arc::clone(&pushes),
    });
    let incoming = TcpIncoming::bind("127.0.0.1:0".parse().expect("loopback address"))
        .expect("bind the stand-in");
    let addr = incoming.local_addr().expect("local addr").to_string();
    tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(service)
            .serve_with_incoming(incoming),
    );
    wait_for_port(&addr).await;
    (addr, pushes)
}

/// Vector's `vector` source answers `DataLoss` when a sink it feeds rejected the
/// events, and `InvalidArgument` or `OutOfRange` for a request it cannot use.
/// None clears on a resend, so the push's records go to the DLQ with the code
/// and the push is answered at once. Anything else, `Internal` for a
/// transient sink failure included, is held and sent again.
#[tokio::test]
async fn a_push_vector_rejects_for_good_is_dead_lettered_and_one_that_can_clear_is_held() {
    for (code, permanent) in [
        (tonic::Code::DataLoss, true),
        (tonic::Code::InvalidArgument, true),
        (tonic::Code::OutOfRange, true),
        (tonic::Code::Internal, false),
        (tonic::Code::Unavailable, false),
    ] {
        let work = TempDir::new().expect("work dir");
        let mut config = direct_config(&work, "/nonexistent/vector");
        // Inbound only: the far end of the push is the stand-in.
        config.sink.transport = Transport::Bus;
        config.sink.topic = "orders_load".into();
        let (to_vector, pushes) = stand_in_vector(code).await;
        config.bridge.to_vector = to_vector;

        let dlq_dir = work.path().join("dlq");
        let dlq_config = file_dlq(&dlq_dir);
        let dlq = scalo::dlq::Dlq::spawn(&dlq_config, DLQ_SERVICE, None, CancellationToken::new())
            .expect("file DLQ");
        let runtime = BridgeRuntime {
            dlq: Some(Arc::new(dlq)),
            ..lent()
        };
        let bridge = Bridge::build(&config, runtime).await.expect("bridge binds");
        let stop = CancellationToken::new();
        let task = tokio::spawn(bridge.run(stop.clone(), stop.clone(), CancellationToken::new()));
        wait_for_port(&config.source.listen).await;

        // A held push is answered at its 2 s budget, a dead-lettered one at once.
        let pusher = pusher_with_timeout(&config.source.listen, 3_000).await;
        let started = tokio::time::Instant::now();
        let result = pusher
            .send("orders_land", Bytes::from_static(br#"{"id":"stand-in"}"#))
            .await;
        let answered_after = started.elapsed();
        let written = dead_letters_written(&dlq_dir, usize::from(permanent)).await;
        stop.cancel();
        let _ = task.await;
        let pushes = pushes.lock().expect("push log").len();

        if permanent {
            assert!(
                result.is_ok() && answered_after < Duration::from_secs(1),
                "{code:?} is a rejection for good: the push must be answered at once, \
                 got {result:?} after {answered_after:?}"
            );
            assert_eq!(pushes, 1, "{code:?} must not be sent to Vector again");
            assert_eq!(written.len(), 1, "{code:?} must reach the DLQ: {written:?}");
            let reason = written[0]["reason"].as_str().unwrap_or_default();
            assert!(
                reason.contains(&format!("{code:?}")),
                "{code:?} must name its code in the dead letter: {reason}"
            );
        } else {
            assert!(
                written.is_empty(),
                "{code:?} can clear, so nothing is dead-lettered: {written:?}"
            );
            assert!(
                !result.is_ok(),
                "{code:?} can clear: the push must be held, not acknowledged: {result:?}"
            );
            assert!(
                pushes >= 2,
                "{code:?} can clear: the batch must be sent again, it went {pushes} time(s)"
            );
        }
    }
}

/// A request over Vector's size limit goes again in halves, so the records
/// beside the one that is too large reach Vector and only that one is a dead
/// letter.
#[tokio::test]
async fn a_record_vector_finds_too_large_is_dead_lettered_alone() {
    let work = TempDir::new().expect("work dir");
    let mut config = direct_config(&work, "/nonexistent/vector");
    config.sink.transport = Transport::Bus;
    config.sink.topic = "orders_load".into();
    let (to_vector, pushes) = stand_in_vector_for(tonic::Code::OutOfRange, Some("oversize")).await;
    config.bridge.to_vector = to_vector;
    let dlq_dir = work.path().join("dlq");
    let dlq = scalo::dlq::Dlq::spawn(
        &file_dlq(&dlq_dir),
        DLQ_SERVICE,
        None,
        CancellationToken::new(),
    )
    .expect("file DLQ");
    let runtime = BridgeRuntime {
        dlq: Some(Arc::new(dlq)),
        ..lent()
    };
    let bridge = Bridge::build(&config, runtime).await.expect("bridge binds");
    let stop = CancellationToken::new();
    let task = tokio::spawn(bridge.run(stop.clone(), stop.clone(), CancellationToken::new()));
    wait_for_port(&config.source.listen).await;

    let batch = ["first", "second", "oversize", "fourth"].map(|id| Record {
        payload: Bytes::from(format!(r#"{{"id":"{id}"}}"#)),
        key: Some("orders_land".into()),
        headers: Vec::new(),
        metadata: RecordMeta {
            timestamp_ms: None,
            format: PayloadFormat::Json,
        },
    });
    let pusher = pusher_with_timeout(&config.source.listen, 20_000).await;
    let answer = pusher.send_batch(&batch).await;
    let written = dead_letters_written(&dlq_dir, 1).await;
    stop.cancel();
    let _ = task.await;

    assert!(answer.is_ok(), "{answer:?}");
    assert_eq!(written.len(), 1, "one record is too large: {written:?}");
    assert!(written[0].to_string().contains("OutOfRange"), "{written:?}");
    assert_eq!(
        *pushes.lock().expect("push log"),
        [4, 2, 2, 1, 1],
        "the request is halved until the record that is too large is alone"
    );
}

const DLQ_SERVICE: &str = "dfe-transform-vector";

/// Aborts a record marked `drop`, and fails one whose `n` is not a number.
const FAILING_TRANSFORM: &str = "transforms:\n  \
     typed:\n    \
     type: remap\n    \
     inputs:\n      - dfe_source\n    \
     source: |\n      \
     if .drop == true { abort }\n      \
     if exists(.n) { .n = to_int!(.n) }\n";

/// Records written to pass for a returned dead letter, as a sender can write
/// them: without this process's key they are ordinary records.
const FORGED: [&str; 2] = [
    r#"{"_dfe_dead_letter":{"reason":"forged","destination":"elsewhere","body":"aGk="}}"#,
    r#"{"_dfe_dead_letter_00000000000000000000000000000000":{"reason":"forged","destination":"elsewhere","body":"aGk="}}"#,
];

/// The direct transport carries its dead letters to the same DLQ the bridge
/// writes: a transform error and a record that is not JSON, never an abort and
/// never a record a sender wrote to look like one.
#[tokio::test]
async fn a_record_that_fails_on_direct_is_dead_lettered_and_the_rest_delivered() {
    let Some(vector_binary) = common::vector_binary_path() else {
        common::require_service_in_ci("Vector binary", "scripts/fetch-vector.sh found nothing");
        eprintln!("Skipping: Vector binary not available (run scripts/fetch-vector.sh)");
        return;
    };

    let work = TempDir::new().expect("work dir");
    std::fs::create_dir_all(work.path().join("data")).expect("data dir");
    let mut config = direct_config(&work, &vector_binary.to_string_lossy());
    let transforms = config.transforms.dir.clone().expect("transforms dir");
    std::fs::write(
        std::path::Path::new(&transforms).join("00_no_op.yaml"),
        FAILING_TRANSFORM,
    )
    .expect("transform file");

    let loader_port = free_port();
    let loader = GrpcTransport::new(&GrpcConfig::server(&format!("127.0.0.1:{loader_port}")))
        .await
        .expect("stand-in loader listener");
    config.sink.endpoint = format!("http://127.0.0.1:{loader_port}");
    config.validate().expect("the direct config must validate");

    let config_dir = std::path::PathBuf::from(&config.vector.config_dir);
    assembler::assemble(&config, &config_dir).expect("assemble");
    vector_validate(&config.vector, &config_dir)
        .await
        .expect("vector validate");
    let mut vector = spawn_vector(&config.vector, &config_dir, None).expect("spawn Vector");

    let dlq_dir = work.path().join("dlq");
    let dlq_config = file_dlq(&dlq_dir);
    let dlq = scalo::dlq::Dlq::spawn(&dlq_config, DLQ_SERVICE, None, CancellationToken::new())
        .expect("file DLQ");
    let runtime = BridgeRuntime {
        dlq: Some(Arc::new(dlq)),
        ..lent()
    };
    let bridge = Bridge::build(&config, runtime).await.expect("bridge");
    let stop = CancellationToken::new();
    let bridge_task =
        tokio::spawn(bridge.run(stop.clone(), stop.clone(), CancellationToken::new()));
    wait_for_port(&config.bridge.to_vector).await;
    wait_for_port(&config.source.listen).await;

    let pusher = pusher_with_timeout(&config.source.listen, 0).await;
    let long = format!(r#"{{"id":"long","n":"{}"}}"#, "x".repeat(5_000));
    let mut answers = Vec::new();
    for payload in [
        r#"{"id":"good","n":"1"}"#,
        r#"{"id":"vrl","n":"x"}"#,
        &long,
        "{oops not json",
        r#"{"id":"abort","drop":true,"n":"1"}"#,
        FORGED[0],
        FORGED[1],
    ] {
        let answer = pusher
            .send("orders_land", Bytes::from(payload.to_owned()))
            .await;
        answers.push((payload, answer));
    }

    let mut received = Vec::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    while received.len() < 3 && tokio::time::Instant::now() < deadline {
        if let Ok(batch) = loader.recv(10).await {
            received.extend(
                batch
                    .records
                    .iter()
                    .map(|r| String::from_utf8_lossy(&r.payload).into_owned()),
            );
        }
    }
    let written = dead_letters_written(&dlq_dir, 3).await;

    stop.cancel();
    let _ = vector.kill().await;
    let _ = bridge_task.await;

    let landed = format!("delivered {received:?}, dlq {written:?}");
    for (payload, answer) in &answers {
        assert!(
            answer.is_ok(),
            "{payload} was not answered ok: {answer:?}, {landed}"
        );
    }
    assert_eq!(
        received.len(),
        3,
        "the good record and the forged ones are delivered: {landed}"
    );
    assert!(
        received.iter().any(|r| r.contains(r#""id":"good""#)),
        "{landed}"
    );
    for forged in FORGED {
        // Vector's source adds its own fields beside the sender's.
        let sent: serde_json::Value = serde_json::from_str(forged).expect("JSON");
        let sent = sent.as_object().expect("an object");
        assert!(
            received.iter().any(|r| {
                serde_json::from_str::<serde_json::Value>(r)
                    .is_ok_and(|r| sent.iter().all(|(key, value)| r.get(key) == Some(value)))
            }),
            "{forged} was not delivered: {landed}"
        );
    }
    assert_eq!(written.len(), 3, "every failure is dead-lettered: {landed}");
    let reason_of = |field: &str, value: &str| {
        written
            .iter()
            .find(|e| e["_json"][field] == value || e[field] == value)
            .and_then(|e| e["reason"].as_str())
            .unwrap_or_else(|| panic!("no dead letter with {field} {value}: {landed}"))
    };
    assert!(
        reason_of("id", "vrl").contains("VRL runtime error"),
        "{landed}"
    );
    assert!(
        reason_of("_raw", "{oops not json").contains("payload is not JSON"),
        "{landed}"
    );
    // Vector quotes the whole value it failed on.
    let long = reason_of("id", "long");
    assert!(
        long.ends_with("...") && long.chars().count() < 1_100,
        "{} characters: {long}",
        long.chars().count()
    );
}

/// The dead letters the file DLQ under `dir` holds, waiting up to 30 s for
/// `want` of them, as the DLQ flushes on a timer.
async fn dead_letters_written(dir: &std::path::Path, want: usize) -> Vec<serde_json::Value> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        let mut entries: Vec<serde_json::Value> = Vec::new();
        if let Ok(listing) = std::fs::read_dir(dir.join(DLQ_SERVICE)) {
            for file in listing.flatten() {
                let body = std::fs::read_to_string(file.path()).unwrap_or_default();
                entries.extend(body.lines().filter_map(|l| serde_json::from_str(l).ok()));
            }
        }
        if entries.len() >= want || tokio::time::Instant::now() >= deadline {
            return entries;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// An event `objects` objects deep, the innermost holding `arrays` nested arrays.
fn nested_event(objects: usize, arrays: usize) -> String {
    format!(
        "{}{}1{}{}",
        r#"{"k":"#.repeat(objects),
        "[".repeat(arrays),
        "]".repeat(arrays),
        "}".repeat(objects)
    )
}

/// (objects, arrays, Vector decodes it): an object costs three of prost's
/// recursion levels and an array two, so each shape has its own edge.
const DEPTH_EDGES: [(usize, usize, bool); 4] =
    [(32, 0, true), (33, 0, false), (1, 47, true), (1, 48, false)];

/// Vector decodes a push under prost's recursion limit and answers a deeper
/// one `Internal`, which reads as retryable. The bridge dead-letters an event
/// Vector cannot decode rather than hold its batch on that answer, and still
/// sends one at the edge.
#[tokio::test]
async fn an_event_too_deep_for_vector_is_dead_lettered_rather_than_held() {
    // The stand-in decodes with the same prost limit, so it measures each edge.
    let (addr, _) = stand_in_vector(tonic::Code::Ok).await;
    let client = VectorCompatClient::connect_lazy_within(&format!("http://{addr}"), 5_000)
        .and_then(|client| client.with_compression(Compression::NONE))
        .expect("client to the stand-in");
    for (objects, arrays, decodes) in DEPTH_EDGES {
        let event: serde_json::Value =
            serde_json::from_str(&nested_event(objects, arrays)).expect("nested event");
        let status = client.send_events_status(&[event]).await;
        assert_eq!(
            status.is_ok(),
            decodes,
            "{objects}x{{}} {arrays}x[]: {status:?}"
        );
    }

    let work = TempDir::new().expect("work dir");
    let mut config = direct_config(&work, "/nonexistent/vector");
    // Inbound only: the far end of the push is the stand-in.
    config.sink.transport = Transport::Bus;
    config.sink.topic = "orders_load".into();
    let (to_vector, pushes) = stand_in_vector(tonic::Code::Ok).await;
    config.bridge.to_vector = to_vector;
    let bridge = Bridge::build(&config, lent()).await.expect("bridge binds");
    let stop = CancellationToken::new();
    let task = tokio::spawn(bridge.run(stop.clone(), stop.clone(), CancellationToken::new()));
    wait_for_port(&config.source.listen).await;

    let pusher = pusher_with_timeout(&config.source.listen, 3_000).await;
    let mut taken = 0;
    for (objects, arrays, decodes) in DEPTH_EDGES {
        let started = tokio::time::Instant::now();
        let result = pusher
            .send("orders_land", Bytes::from(nested_event(objects, arrays)))
            .await;
        assert!(
            result.is_ok() && started.elapsed() < Duration::from_secs(1),
            "{objects}x{{}} {arrays}x[] must be answered at once, got {result:?} after {:?}",
            started.elapsed()
        );
        taken += usize::from(decodes);
        assert_eq!(
            pushes.lock().expect("push log").len(),
            taken,
            "{objects}x{{}} {arrays}x[] reaches Vector only if it decodes"
        );
    }
    stop.cancel();
    let _ = task.await;
}

/// The bridge sizes a run by the runtime's memory guard: a batch goes to Vector
/// in pushes that fit the pod's memory once parsed, and a record that never
/// will is dead-lettered without being parsed.
#[tokio::test]
async fn a_push_is_split_to_fit_the_pods_memory_and_a_record_that_cannot_is_dead_lettered() {
    let work = TempDir::new().expect("work dir");
    let mut config = direct_config(&work, "/nonexistent/vector");
    config.sink.transport = Transport::Bus;
    config.sink.topic = "orders_load".into();
    let (to_vector, pushes) = stand_in_vector(tonic::Code::Ok).await;
    config.bridge.to_vector = to_vector;

    let dlq_dir = work.path().join("dlq");
    let dlq = scalo::dlq::Dlq::spawn(
        &file_dlq(&dlq_dir),
        DLQ_SERVICE,
        None,
        CancellationToken::new(),
    )
    .expect("file DLQ");
    // A seventh of it holds 133,000 parsed values.
    let guard = MemoryGuard::with_usage_source(
        MemoryGuardConfig {
            limit_bytes: 64 * 1024 * 1024,
            ..Default::default()
        },
        UsageSource::Reservations,
    );
    let runtime = BridgeRuntime {
        dlq: Some(Arc::new(dlq)),
        memory_guard: Some(Arc::new(guard)),
        ..lent()
    };
    let bridge = Bridge::build(&config, runtime).await.expect("bridge binds");
    let stop = CancellationToken::new();
    let task = tokio::spawn(bridge.run(stop.clone(), stop.clone(), CancellationToken::new()));
    wait_for_port(&config.source.listen).await;

    let holding = |values: usize| Record {
        payload: Bytes::from(format!(r#"{{"x":[{}0]}}"#, "0,".repeat(values))),
        key: Some("orders_land".into()),
        headers: Vec::new(),
        metadata: RecordMeta {
            timestamp_ms: None,
            format: PayloadFormat::Json,
        },
    };
    let batch = [60_000, 60_000, 60_000, 200_000, 10].map(holding);
    let pusher = pusher_with_timeout(&config.source.listen, 20_000).await;
    let answer = pusher.send_batch(&batch).await;
    let written = dead_letters_written(&dlq_dir, 1).await;
    stop.cancel();
    let _ = task.await;

    assert!(answer.is_ok(), "{answer:?}");
    assert_eq!(*pushes.lock().expect("push log"), [2, 1, 1]);
    assert_eq!(written.len(), 1, "{written:?}");
    let reason = written[0]["reason"].as_str().unwrap_or_default();
    assert!(reason.contains("memory limit"), "{reason}");
}

/// The inbound listener is built armed: a push is answered only once Vector
/// has taken its records. With nothing listening where Vector should be, the
/// sender must never be told OK, since an OK here is a record lost on a kill.
#[tokio::test]
async fn a_push_is_not_answered_ok_before_vector_takes_it() {
    let work = TempDir::new().expect("work dir");
    let mut config = direct_config(&work, "/nonexistent/vector");
    // Inbound only: the far end of the push is Vector, which is not running.
    config.sink.transport = Transport::Bus;
    config.sink.topic = "orders_load".into();

    let bridge = Bridge::build(&config, lent()).await.expect("bridge binds");
    let stop = CancellationToken::new();
    let task = tokio::spawn(bridge.run(stop.clone(), stop.clone(), CancellationToken::new()));
    wait_for_port(&config.source.listen).await;

    let pusher = pusher_with_timeout(&config.source.listen, 3_000).await;
    let result = pusher
        .send("orders_land", Bytes::from_static(br#"{"id":"held"}"#))
        .await;

    stop.cancel();
    let _ = task.await;
    assert!(
        !result.is_ok(),
        "a push Vector never took must not be acknowledged: {result:?}"
    );
}

/// Production refuses a plaintext upstream listener off loopback unless
/// `source.allow_insecure_transport` opts in.
#[test]
fn a_production_plaintext_listener_binds_only_with_the_opt_in() {
    use crate::integration::config_env::with_vars;

    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime");
    for allow_insecure_transport in [false, true] {
        let work = TempDir::new().expect("work dir");
        let mut config = direct_config(&work, "/nonexistent/vector");
        config.source.listen = "0.0.0.0:0".into();
        config.source.allow_insecure_transport = allow_insecure_transport;
        config.sink.transport = Transport::Bus;

        let built = with_vars(
            &[
                ("APP_ENV", Some("production")),
                ("ENVIRONMENT", None),
                ("ENV", None),
            ],
            || runtime.block_on(Bridge::build(&config, lent())),
        );
        match built {
            Ok(bridge) => {
                assert!(
                    allow_insecure_transport,
                    "production bound a plaintext listener"
                );
                drop(bridge);
            }
            Err(e) => {
                assert!(!allow_insecure_transport, "the opt-in did not bind: {e}");
                assert!(e.to_string().contains("allow_insecure_transport"), "{e}");
            }
        }
    }
}

/// The runtime builds no engine without a worker pool, and the bridge builds
/// none of its own.
#[tokio::test]
async fn a_start_with_no_batch_engine_is_refused() {
    let work = TempDir::new().expect("work dir");
    let config = direct_config(&work, "/nonexistent/vector");
    let Err(e) = Bridge::build(&config, BridgeRuntime::default()).await else {
        panic!("built a bridge with nothing to run it");
    };
    assert!(e.to_string().contains("worker_pool"), "{e}");
}

/// A direct run whose dead letters have nowhere to go never starts.
#[tokio::test]
async fn a_start_that_cannot_write_its_dead_letters_is_refused() {
    // What sits in the way: a file where the directory goes, or a directory
    // where the file goes. The last case leaves no backend on.
    for (in_the_way, enabled, file_on, refused) in [
        (None, true, true, false),
        (Some("file"), true, true, true),
        (Some("directory"), true, true, true),
        (Some("file"), false, true, false),
        (None, true, false, true),
    ] {
        let work = TempDir::new().expect("work dir");
        let dir = work.path().join("dlq");
        match in_the_way {
            Some("file") => std::fs::write(&dir, "").expect("a file in the way"),
            Some(_) => std::fs::create_dir_all(dir.join(DLQ_SERVICE).join("dlq.ndjson"))
                .expect("a directory in the way"),
            None => {}
        }
        let mut config = direct_config(&work, "/nonexistent/vector");
        config.dlq.0 = file_dlq(&dir);
        config.dlq.0.enabled = enabled;
        config.dlq.0.file.enabled = file_on;

        let started = dead_letter_queue(&config).map(drop);
        assert_eq!(
            started.is_err(),
            refused,
            "{in_the_way:?} in the way, dlq {enabled}, file {file_on}: {started:?}"
        );
        if let Err(e) = started {
            assert!(e.to_string().contains("dlq"), "{e}");
        }
    }
}

/// Start the binary on `config`, with a bridge hop of 7 records and its dead
/// letters under `work`'s `dlq`. Returns it with its ops address.
async fn start_binary(work: &TempDir, config: &Config) -> (tokio::process::Child, String) {
    let buffer = &config.sink.buffer;
    let max_size = buffer
        .max_size
        .map_or_else(String::new, |size| format!("    max_size: {size}\n"));
    let file = format!(
        r#"source:
  transport: direct
  listen: {listen}
sink:
  transport: direct
  endpoint: {endpoint}
  topic: orders_load
  buffer:
    type: {buffer_type}
{max_size}bridge:
  to_vector: {to_vector}
  from_vector: {from_vector}
batch_processing:
  max_chunk_size: 7
dlq:
  file:
    path: {dlq}
transforms:
  dir: {transforms}
vector:
  binary: {binary}
  data_dir: {data}
  config_dir: {config_dir}
  api_address: ""
  version_check: disabled
metrics:
  vector_metrics_address: {exporter}
reload:
  enabled: false
"#,
        listen = config.source.listen,
        endpoint = config.sink.endpoint,
        buffer_type = buffer.buffer_type,
        to_vector = config.bridge.to_vector,
        from_vector = config.bridge.from_vector,
        dlq = work.path().join("dlq").display(),
        transforms = config.transforms.dir.as_deref().expect("transforms dir"),
        binary = config.vector.binary,
        data = config.vector.data_dir,
        config_dir = config.vector.config_dir,
        exporter = config.metrics.vector_metrics_address,
    );
    let path = work.path().join("config.yaml");
    std::fs::write(&path, file).expect("write config");
    let ops = format!("127.0.0.1:{}", free_port());
    let app = tokio::process::Command::new(env!("CARGO_BIN_EXE_dfe-transform-vector"))
        .arg("--config")
        .arg(&path)
        .arg("--metrics-addr")
        .arg(&ops)
        .arg("run")
        .env("DFE_TRANSFORM_VECTOR_VERSION_CHECK__ENABLED", "false")
        .env("VECTOR_GRACEFUL_SHUTDOWN_LIMIT_SECS", "1")
        .current_dir(work.path())
        .stdout(std::process::Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .expect("start dfe-transform-vector");
    wait_for_port(&ops).await;
    wait_for_port(&config.source.listen).await;
    (app, ops)
}

/// The binary lends the bridge the runtime's engine and its DLQ, so
/// `batch_processing` sizes the hops and a record that isn't JSON is kept.
#[tokio::test]
async fn the_binary_runs_the_bridge_on_the_runtime_engine_and_dlq() {
    let work = TempDir::new().expect("work dir");
    std::fs::create_dir_all(work.path().join("data")).expect("data dir");
    let vector = super::scaling::write_stand_in(work.path());
    let mut config = direct_config(&work, &vector.to_string_lossy());
    config.sink.endpoint = format!("http://127.0.0.1:{}", free_port());
    // That process binds nothing, so this one takes Vector's source address.
    let (to_vector, pushes) = stand_in_vector(tonic::Code::Ok).await;
    config.bridge.to_vector = to_vector;
    let (app, ops) = start_binary(&work, &config).await;

    let (_, body) = common::reqwest_lite(&format!("http://{ops}/metrics")).await;
    let pusher = pusher_with_timeout(&config.source.listen, 20_000).await;
    let batch: Vec<Record> = (0..20)
        .map(|id| Record {
            payload: Bytes::from(format!(r#"{{"id":"e{id}"}}"#)),
            key: Some("orders_land".into()),
            headers: Vec::new(),
            metadata: RecordMeta {
                timestamp_ms: None,
                format: PayloadFormat::Json,
            },
        })
        .collect();
    let batched = pusher.send_batch(&batch).await;
    let hops = pushes.lock().expect("push log").clone();
    let rejected = pusher
        .send("orders_land", Bytes::from_static(b"{oops not json"))
        .await;
    let written = dead_letters_written(&work.path().join("dlq"), 1).await;
    super::scaling::stop(app).await;

    assert!(
        body.lines().any(|line| !line.starts_with('#')
            && line.contains("batch_engine_max_chunk_size")
            && line.ends_with(" 7")),
        "no batch_engine_max_chunk_size 7 in:\n{body}"
    );
    assert!(batched.is_ok(), "the batch was not taken: {batched:?}");
    assert_eq!(hops.iter().sum::<usize>(), 20, "{hops:?}");
    assert!(
        hops.iter().all(|&hop| hop <= 7),
        "a hop is over 7: {hops:?}"
    );
    assert!(rejected.is_ok(), "{rejected:?}");
    assert_eq!(written.len(), 1, "{written:?}");
    assert_eq!(written[0]["_raw"], "{oops not json");
}

/// A failed record still in Vector's disk buffer when the pod's process ends is
/// a dead letter to the next one, not a record to deliver.
#[tokio::test]
async fn a_failed_record_left_in_a_disk_buffer_is_dead_lettered_after_a_restart() {
    let Some(vector_binary) = common::vector_binary_path() else {
        common::require_service_in_ci("Vector binary", "scripts/fetch-vector.sh found nothing");
        eprintln!("Skipping: Vector binary not available (run scripts/fetch-vector.sh)");
        return;
    };
    let work = TempDir::new().expect("work dir");
    std::fs::create_dir_all(work.path().join("data")).expect("data dir");
    let mut config = direct_config(&work, &vector_binary.to_string_lossy());
    let transforms = config.transforms.dir.clone().expect("transforms dir");
    std::fs::write(
        std::path::Path::new(&transforms).join("00_no_op.yaml"),
        FAILING_TRANSFORM,
    )
    .expect("transform file");
    config.sink.buffer = BufferConfig {
        buffer_type: "disk".into(),
        max_size: Some(268_435_488),
        ..BufferConfig::default()
    };
    let loader_port = free_port();
    let loader = GrpcTransport::new(&GrpcConfig::server(&format!("127.0.0.1:{loader_port}")))
        .await
        .expect("stand-in loader listener");
    config.sink.endpoint = format!("http://127.0.0.1:{loader_port}");
    config.validate().expect("the direct config must validate");

    // The first process, with nothing on the return leg to empty the buffer.
    failed::keep_key(std::path::Path::new(&config.vector.data_dir)).expect("keep the key");
    let config_dir = std::path::PathBuf::from(&config.vector.config_dir);
    assembler::assemble(&config, &config_dir).expect("assemble");
    let mut vector = spawn_vector(&config.vector, &config_dir, None).expect("spawn Vector");
    wait_for_port(&config.bridge.to_vector).await;
    VectorCompatClient::connect_lazy_within(&format!("http://{}", config.bridge.to_vector), 30_000)
        .expect("client to Vector")
        .send_events(&[serde_json::json!({"id": "vrl", "n": "x"})])
        .await
        .expect("Vector buffers the failed record");
    // Vector answers before it writes the buffer file, and a kill between the
    // two loses the record.
    let buffered = work
        .path()
        .join("data/buffer/v2/dfe_sink/buffer-data-0.dat");
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while std::fs::metadata(&buffered).map_or(0, |file| file.len()) == 0 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "nothing reached {}",
            buffered.display()
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    vector.kill().await.expect("kill Vector");

    let (app, _) = start_binary(&work, &config).await;
    let good = pusher_with_timeout(&config.source.listen, 30_000)
        .await
        .send(
            "orders_land",
            Bytes::from_static(br#"{"id":"good","n":"1"}"#),
        )
        .await;
    let written = dead_letters_written(&work.path().join("dlq"), 1).await;
    // The buffer is first in, first out, so the failed record went ahead of it.
    let mut received = Vec::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    while !received.iter().any(|r: &String| r.contains("good"))
        && tokio::time::Instant::now() < deadline
    {
        if let Ok(batch) = loader.recv(10).await {
            received.extend(
                batch
                    .records
                    .iter()
                    .map(|r| String::from_utf8_lossy(&r.payload).into_owned()),
            );
        }
    }
    super::scaling::stop(app).await;

    let landed = format!("delivered {received:?}, dlq {written:?}");
    assert!(good.is_ok(), "{good:?}, {landed}");
    assert_eq!(written.len(), 1, "{landed}");
    assert_eq!(written[0]["_json"]["id"], "vrl", "{landed}");
    assert_eq!(received.len(), 1, "{landed}");
}

/// Armed from the moment it binds, not from when the pipeline first runs: a
/// push that lands between the two is held too, where an unarmed listener
/// would answer it at enqueue with nothing yet reading its queue.
#[tokio::test]
async fn a_push_before_the_bridge_runs_is_held_too() {
    let work = TempDir::new().expect("work dir");
    let mut config = direct_config(&work, "/nonexistent/vector");
    config.sink.transport = Transport::Bus;
    config.sink.topic = "orders_load".into();

    // Bound, and deliberately never run.
    let bridge = Bridge::build(&config, lent()).await.expect("bridge binds");

    let pusher = pusher_with_timeout(&config.source.listen, 3_000).await;
    let result = pusher
        .send("orders_land", Bytes::from_static(br#"{"id":"early"}"#))
        .await;
    drop(bridge);

    assert!(
        !result.is_ok(),
        "a push that arrived before the pipeline ran must not be acknowledged: {result:?}"
    );
}

/// Shutdown answers what the bridge still holds instead of dropping it: the
/// sender hears back (and retries) rather than hanging on a push nobody will
/// deliver, and the bridge itself stops.
#[tokio::test]
async fn shutdown_answers_a_held_push_rather_than_dropping_it() {
    let work = TempDir::new().expect("work dir");
    let mut config = direct_config(&work, "/nonexistent/vector");
    config.sink.transport = Transport::Bus;
    config.sink.topic = "orders_load".into();

    let bridge = Bridge::build(&config, lent()).await.expect("bridge binds");
    let stop = CancellationToken::new();
    let task = tokio::spawn(bridge.run(stop.clone(), stop.clone(), CancellationToken::new()));
    wait_for_port(&config.source.listen).await;

    // Long enough that only the shutdown can answer it.
    let pusher = pusher_with_timeout(&config.source.listen, 60_000).await;
    let push = tokio::spawn(async move {
        pusher
            .send("orders_land", Bytes::from_static(br#"{"id":"in-flight"}"#))
            .await
    });
    tokio::time::sleep(Duration::from_millis(500)).await;
    stop.cancel();

    let answered = tokio::time::timeout(Duration::from_secs(40), push)
        .await
        .expect("the held push must be answered once the bridge shuts down")
        .expect("push task");
    assert!(
        !answered.is_ok(),
        "a push nothing delivered must not be acknowledged at shutdown: {answered:?}"
    );
    tokio::time::timeout(Duration::from_secs(40), task)
        .await
        .expect("the bridge stops after draining")
        .expect("bridge task")
        .expect("a shutdown is not a leg failure");
}

/// The outbound listener is built armed too: Vector's `PushEvents` is answered
/// only once the next stage has the records, so Vector's own source is never
/// released for a record the loader did not get.
#[tokio::test]
async fn vectors_push_is_not_answered_ok_before_the_next_stage_takes_it() {
    let work = TempDir::new().expect("work dir");
    let mut config = direct_config(&work, "/nonexistent/vector");
    // Outbound only, towards a next stage that is not there.
    config.source.transport = Transport::Bus;
    config.source.topics = vec!["orders_land".into()];
    config.sink.endpoint = format!("http://127.0.0.1:{}", free_port());

    let bridge = Bridge::build(&config, lent()).await.expect("bridge binds");
    let stop = CancellationToken::new();
    let task = tokio::spawn(bridge.run(stop.clone(), stop.clone(), CancellationToken::new()));
    wait_for_port(&config.bridge.from_vector).await;

    // What Vector's `vector` sink does: PushEvents at the from_vector leg.
    let vector_sink = scalo::transport::vector_compat::VectorCompatClient::connect_lazy(&format!(
        "http://{}",
        config.bridge.from_vector
    ))
    .expect("vector-protocol client");
    let sent = tokio::time::timeout(
        Duration::from_secs(60),
        vector_sink.send_events(&[serde_json::json!({"id": "held"})]),
    )
    .await
    .expect("the hold budget answers the push");

    stop.cancel();
    let _ = task.await;
    assert!(
        sent.is_err(),
        "PushEvents must not be answered OK while the next stage is down"
    );
}

/// The outbound leg keeps the stage's deadlines: Vector's push is given up at
/// `return_hold`, inside the intake's hold, and inside that a next stage that
/// never answers is abandoned at `send_timeout_ms` and tried again. On scalo's
/// defaults, a 25 s hold and a 30 s send, the push is held to 25 s and the next
/// stage is tried once.
#[tokio::test]
async fn the_outbound_leg_gives_a_hung_next_stage_up_inside_the_hold() {
    let (intake_hold, return_hold, send_timeout_ms) =
        (intake_hold(), return_hold(), send_timeout_ms());
    let work = TempDir::new().expect("work dir");
    let mut config = direct_config(&work, "/nonexistent/vector");
    config.source.transport = Transport::Bus;
    config.source.topics = vec!["orders_land".into()];

    // Takes every push and never releases its records, so each is answered
    // only when its hold runs out.
    let loader_port = free_port();
    let loader = GrpcTransport::builder(&GrpcConfig::server(&format!("127.0.0.1:{loader_port}")))
        .armed(true)
        .start()
        .await
        .expect("stand-in loader listener");
    config.sink.endpoint = format!("http://127.0.0.1:{loader_port}");

    let bridge = Bridge::build(&config, lent()).await.expect("bridge binds");
    let stop = CancellationToken::new();
    let task = tokio::spawn(bridge.run(stop.clone(), stop.clone(), CancellationToken::new()));
    wait_for_port(&config.bridge.from_vector).await;

    let vector_sink = scalo::transport::vector_compat::VectorCompatClient::connect_lazy(&format!(
        "http://{}",
        config.bridge.from_vector
    ))
    .expect("vector-protocol client");
    let events = [serde_json::json!({"id": "hung"})];
    let started = tokio::time::Instant::now();
    let push = vector_sink.send_events(&events);
    tokio::pin!(push);

    // Kept unreleased until the end, so the loader never answers one early.
    let mut taken = Vec::new();
    let sent = tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            tokio::select! {
                sent = &mut push => break sent,
                batch = loader.recv(10) => {
                    if let Ok(batch) = batch
                        && !batch.records.is_empty()
                    {
                        taken.push(batch);
                    }
                }
            }
        }
    })
    .await
    .expect("the hold answers the push");
    let held_for = started.elapsed();
    let attempts: usize = taken.iter().map(|b| b.records.len()).sum();

    stop.cancel();
    let _ = task.await;
    drop(taken);

    assert!(
        sent.is_err(),
        "PushEvents must not be answered OK while the next stage never answers"
    );
    // The upper bound sits below where the intake's hold would have answered.
    assert!(
        held_for >= return_hold - Duration::from_secs(1)
            && held_for < return_hold + Duration::from_secs(1),
        "Vector's push must be held for the {return_hold:?} return hold, not the intake's \
         {intake_hold:?} or scalo's 25 s default; it was held {held_for:?}"
    );
    assert!(
        attempts >= 2,
        "a next stage that never answers must be given up after {send_timeout_ms} ms and tried \
         again inside the hold; it saw {attempts} attempt(s)"
    );
}

/// The intake holds a push for the outer hold, longer than the leg back from
/// Vector holds its own, so on direct to direct the inner answer lands first.
#[tokio::test]
async fn the_intake_holds_a_push_for_the_outer_hold() {
    let intake_hold = intake_hold();
    let work = TempDir::new().expect("work dir");
    let mut config = direct_config(&work, "/nonexistent/vector");
    // Inbound only, towards a Vector that is not running.
    config.sink.transport = Transport::Bus;
    config.sink.topic = "orders_load".into();

    let bridge = Bridge::build(&config, lent()).await.expect("bridge binds");
    let stop = CancellationToken::new();
    let task = tokio::spawn(bridge.run(stop.clone(), stop.clone(), CancellationToken::new()));
    wait_for_port(&config.source.listen).await;

    // No deadline of its own, so the listener's hold is the whole budget.
    let pusher = pusher_with_timeout(&config.source.listen, 0).await;
    let started = tokio::time::Instant::now();
    let result = tokio::time::timeout(
        Duration::from_secs(60),
        pusher.send("orders_land", Bytes::from_static(br#"{"id":"outer"}"#)),
    )
    .await
    .expect("the hold answers the push");
    let held_for = started.elapsed();

    stop.cancel();
    let _ = task.await;
    assert!(
        !result.is_ok(),
        "a push Vector never took must not be acknowledged: {result:?}"
    );
    assert!(
        held_for >= intake_hold - Duration::from_secs(1)
            && held_for < intake_hold + Duration::from_secs(1),
        "the intake must hold a push for its {intake_hold:?} hold; it was held {held_for:?}"
    );
}

/// A memory guard whose pressure the governor reads, pinned over its hold
/// threshold, and the pressure latch built on it.
fn pinned_pressure() -> Arc<UnifiedPressure> {
    let guard = Arc::new(MemoryGuard::with_usage_source(
        MemoryGuardConfig {
            limit_bytes: 1000,
            pressure_threshold: 0.80,
            ..Default::default()
        },
        UsageSource::Reservations,
    ));
    guard.add_bytes(950);
    let pressure = Arc::new(UnifiedPressure::new(
        vec![Arc::new(MemoryPressureSource::new(guard)) as Arc<dyn PressureSource>],
        Hysteresis::new(0.80, 0.65).expect("valid band"),
    ));
    assert!(pressure.should_hold(), "pinned-high pressure must hold");
    pressure
}

/// Under pressure the intake sheds new pushes, but the leg back from Vector
/// keeps draining: it is the only way out for everything the intake holds.
#[tokio::test]
async fn pressure_sheds_the_intake_but_never_the_return_leg() {
    let work = TempDir::new().expect("work dir");
    let mut config = direct_config(&work, "/nonexistent/vector");
    let loader_port = free_port();
    let loader = GrpcTransport::new(&GrpcConfig::server(&format!("127.0.0.1:{loader_port}")))
        .await
        .expect("stand-in loader listener");
    config.sink.endpoint = format!("http://127.0.0.1:{loader_port}");

    let runtime = BridgeRuntime {
        pressure: Some(pinned_pressure()),
        ..lent()
    };
    let bridge = Bridge::build(&config, runtime).await.expect("bridge binds");
    let stop = CancellationToken::new();
    let task = tokio::spawn(bridge.run(stop.clone(), stop.clone(), CancellationToken::new()));
    wait_for_port(&config.source.listen).await;
    wait_for_port(&config.bridge.from_vector).await;

    // A held push would be answered at its 2 s budget, a shed one at once.
    let pusher = pusher_with_timeout(&config.source.listen, 3_000).await;
    let started = tokio::time::Instant::now();
    let shed = pusher
        .send("orders_land", Bytes::from_static(br#"{"id":"shed"}"#))
        .await;
    let shed_after = started.elapsed();

    let vector_sink = scalo::transport::vector_compat::VectorCompatClient::connect_lazy(&format!(
        "http://{}",
        config.bridge.from_vector
    ))
    .expect("vector-protocol client");
    let drained = tokio::time::timeout(
        Duration::from_secs(30),
        vector_sink.send_events(&[serde_json::json!({"id": "drained"})]),
    )
    .await
    .expect("the return leg answers");
    let mut received = Vec::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while received.is_empty() && tokio::time::Instant::now() < deadline {
        if let Ok(batch) = loader.recv(10).await {
            received.extend(batch.records);
        }
    }

    stop.cancel();
    let _ = task.await;
    assert!(
        !shed.is_ok() && shed_after < Duration::from_secs(1),
        "the intake must shed a push under pressure at once; got {shed:?} after {shed_after:?}"
    );
    assert!(
        drained.is_ok(),
        "the return leg must keep draining under pressure: {drained:?}"
    );
    assert_eq!(
        received.len(),
        1,
        "the drained record reached the next stage"
    );
}

/// Both listeners lease what they hold on the runtime's memory guard, and hand
/// it back once the push is answered.
#[tokio::test]
async fn both_listeners_lease_what_they_hold_on_the_memory_guard() {
    let work = TempDir::new().expect("work dir");
    let mut config = direct_config(&work, "/nonexistent/vector");
    // Nothing downstream and no Vector, so both legs hold what they take.
    config.sink.endpoint = format!("http://127.0.0.1:{}", free_port());

    let guard = Arc::new(MemoryGuard::with_usage_source(
        MemoryGuardConfig {
            limit_bytes: 1 << 30,
            ..Default::default()
        },
        UsageSource::Reservations,
    ));
    let runtime = BridgeRuntime {
        memory_guard: Some(Arc::clone(&guard)),
        ..lent()
    };
    let bridge = Bridge::build(&config, runtime).await.expect("bridge binds");
    let stop = CancellationToken::new();
    let task = tokio::spawn(bridge.run(stop.clone(), stop.clone(), CancellationToken::new()));
    wait_for_port(&config.source.listen).await;
    wait_for_port(&config.bridge.from_vector).await;

    let pusher = pusher_with_timeout(&config.source.listen, 60_000).await;
    let intake_push = tokio::spawn(async move {
        pusher
            .send("orders_land", Bytes::from_static(br#"{"id":"intake"}"#))
            .await
    });
    let after_intake = leased_above(&guard, 0).await;

    let vector_sink = scalo::transport::vector_compat::VectorCompatClient::connect_lazy(&format!(
        "http://{}",
        config.bridge.from_vector
    ))
    .expect("vector-protocol client");
    let return_push = tokio::spawn(async move {
        vector_sink
            .send_events(&[serde_json::json!({"id": "return"})])
            .await
    });
    let after_return = leased_above(&guard, after_intake).await;

    stop.cancel();
    for push in [
        tokio::time::timeout(Duration::from_secs(40), intake_push)
            .await
            .map(|r| r.map(|_| ())),
        tokio::time::timeout(Duration::from_secs(40), return_push)
            .await
            .map(|r| r.map(|_| ())),
    ] {
        push.expect("a held push is answered at shutdown")
            .expect("push task");
    }
    let _ = tokio::time::timeout(Duration::from_secs(40), task).await;

    assert!(after_intake > 0, "the intake leased nothing");
    assert!(after_return > after_intake, "the return leg leased nothing");
    assert_eq!(
        guard.reserved_bytes(),
        0,
        "every lease is handed back once its push is answered"
    );
}

/// Wait up to 10 s for the guard's leases to rise above `floor`, and return
/// them.
async fn leased_above(guard: &MemoryGuard, floor: u64) -> u64 {
    for _ in 0..200 {
        let leased = guard.reserved_bytes();
        if leased > floor {
            return leased;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    guard.reserved_bytes()
}

/// One address cannot be both ends of the loop through Vector.
#[test]
fn the_two_bridge_legs_must_differ() {
    let work = TempDir::new().expect("work dir");
    let mut config = direct_config(&work, "/nonexistent/vector");
    config.sink.endpoint = "http://127.0.0.1:1".into();
    config.bridge.from_vector = config.bridge.to_vector.clone();

    let err = config
        .validate()
        .expect_err("identical legs must be refused");
    assert!(
        err.to_string().contains("must differ"),
        "unexpected error: {err}"
    );
}

/// A hostname is not a bind address: it would fail at socket-bind time, after
/// readiness had already been published.
#[test]
fn a_listen_address_that_is_not_bindable_is_refused_up_front() {
    let work = TempDir::new().expect("work dir");
    let mut config = direct_config(&work, "/nonexistent/vector");
    config.sink.endpoint = "http://127.0.0.1:1".into();
    config.source.listen = "dfe-transform-vector:6000".into();

    let err = config.validate().expect_err("a hostname must be refused");
    assert!(
        err.to_string().contains("source.listen"),
        "unexpected error: {err}"
    );
}

/// The bus keeps its own rules: brokers and a group are still required, and the
/// direct-only addresses are not consulted.
#[test]
fn the_bus_still_demands_brokers_and_a_group() {
    let mut config = Config {
        sink: SinkConfig {
            topic: "out".into(),
            ..Default::default()
        },
        ..Default::default()
    };
    config.validate().expect("the default bus config validates");

    config.source.brokers.clear();
    let err = config.validate().expect_err("no brokers must be refused");
    assert!(
        err.to_string().contains("source.brokers"),
        "unexpected error: {err}"
    );
}

/// An empty topic list is a source nobody has written yet, not a broken config:
/// the app starts, stays Ready and waits.
#[test]
fn a_bus_transform_with_no_topics_idles_rather_than_refusing() {
    let mut config = Config {
        sink: SinkConfig {
            topic: "out".into(),
            ..Default::default()
        },
        ..Default::default()
    };
    config.source.topics.clear();

    config
        .validate()
        .expect("no topics is valid -- it is empty of work, not malformed");
    assert!(config.work_state().is_idle());

    config.source.topics = vec!["orders_land".into()];
    assert!(!config.work_state().is_idle());
}

/// On direct the listener IS the work, so an empty topic list means nothing.
#[test]
fn a_direct_transform_is_never_idle() {
    let work = TempDir::new().expect("work dir");
    let mut config = direct_config(&work, "/nonexistent/vector");
    config.sink.endpoint = "http://127.0.0.1:1".into();
    config.source.topics.clear();

    assert!(!config.work_state().is_idle());
}

/// A transform file authored against `dfe_source` must wire to the same labels
/// on both transports, or moving a deployment between them rewrites every file.
#[test]
fn both_transports_assemble_the_same_component_labels() {
    let work = TempDir::new().expect("work dir");
    let mut direct = direct_config(&work, "/nonexistent/vector");
    direct.sink.endpoint = "http://127.0.0.1:1".into();

    let direct_dir = work.path().join("direct-config");
    assembler::assemble(&direct, &direct_dir).expect("assemble direct");
    let direct_source = std::fs::read_to_string(direct_dir.join("00_source.yaml")).unwrap();
    let direct_sink = std::fs::read_to_string(direct_dir.join("90_sink.yaml")).unwrap();

    let mut bus = direct.clone();
    bus.source.transport = Transport::Bus;
    bus.sink.transport = Transport::Bus;
    bus.sink.topic = "orders_load".into();
    let bus_dir = work.path().join("bus-config");
    assembler::assemble(&bus, &bus_dir).expect("assemble bus");
    let bus_source = std::fs::read_to_string(bus_dir.join("00_source.yaml")).unwrap();
    let bus_sink = std::fs::read_to_string(bus_dir.join("90_sink.yaml")).unwrap();

    for text in [&direct_source, &bus_source] {
        assert!(text.contains("dfe_source"), "source label changed: {text}");
    }
    for text in [&direct_sink, &bus_sink] {
        assert!(text.contains("dfe_sink"), "sink label changed: {text}");
        assert!(
            text.contains("dfe_transform"),
            "the wired transform is missing: {text}"
        );
    }

    assert!(direct_source.contains("type: vector"));
    assert!(bus_source.contains("type: kafka"));
    assert!(
        direct_sink.contains(&format!("http://{}", direct.bridge.from_vector)),
        "the direct sink must dial the supervisor: {direct_sink}"
    );
}

/// The generated components must be the ones Vector actually accepts, not the
/// ones we believe it accepts.
#[tokio::test]
async fn the_assembled_direct_config_passes_vector_validate() {
    let Some(vector_binary) = common::vector_binary_path() else {
        common::require_service_in_ci("Vector binary", "scripts/fetch-vector.sh found nothing");
        eprintln!("Skipping: Vector binary not available (run scripts/fetch-vector.sh)");
        return;
    };

    let work = TempDir::new().expect("work dir");
    std::fs::create_dir_all(work.path().join("data")).expect("data dir");
    let mut config = direct_config(&work, &vector_binary.to_string_lossy());
    config.sink.endpoint = "http://127.0.0.1:1".into();

    let config_dir = std::path::PathBuf::from(&config.vector.config_dir);
    assembler::assemble(&config, &config_dir).expect("assemble");

    let output = std::process::Command::new(vector_binary)
        .args(validate_args(&config_dir))
        .env("VECTOR_DATA_DIR", &config.vector.data_dir)
        .output()
        .expect("run vector validate");

    assert!(
        output.status.success(),
        "vector validate rejected the direct config:\nstdout: {}\nstderr: {}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

/// Startup runs `vector validate` before the bridge binds. A direct config must
/// pass it, and Vector must start and run its own health checks, with nothing
/// listening where its sink dials back.
#[tokio::test]
async fn a_direct_config_validates_and_starts_with_nothing_on_the_bridge() {
    let Some(vector_binary) = common::vector_binary_path() else {
        common::require_service_in_ci("Vector binary", "scripts/fetch-vector.sh found nothing");
        eprintln!("Skipping: Vector binary not available (run scripts/fetch-vector.sh)");
        return;
    };

    let work = TempDir::new().expect("work dir");
    std::fs::create_dir_all(work.path().join("data")).expect("data dir");
    let mut config = direct_config(&work, &vector_binary.to_string_lossy());
    config.sink.endpoint = format!("http://127.0.0.1:{}", free_port());
    let config_dir = std::path::PathBuf::from(&config.vector.config_dir);
    assembler::assemble(&config, &config_dir).expect("assemble");

    vector_validate(&config.vector, &config_dir)
        .await
        .expect("the startup vector validate must pass before the bridge is bound");

    let mut vector = spawn_vector(&config.vector, &config_dir, None).expect("spawn Vector");
    wait_for_port(&config.bridge.to_vector).await;
    // Vector runs its sinks' health checks as it starts.
    tokio::time::sleep(Duration::from_secs(2)).await;
    let running = vector.try_wait().expect("child status").is_none();
    let _ = vector.kill().await;
    assert!(
        running,
        "Vector must keep running with nothing on the bridge yet"
    );
}

/// The shipped templates are what an operator copies, so a template Vector will
/// not load is worse than none.
#[test]
fn the_shipped_templates_pass_vector_validate() {
    let Some(vector_binary) = common::vector_binary_path() else {
        common::require_service_in_ci("Vector binary", "scripts/fetch-vector.sh found nothing");
        eprintln!("Skipping: Vector binary not available (run scripts/fetch-vector.sh)");
        return;
    };

    let data_dir = TempDir::new().expect("data dir");
    let templates = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("templates");

    for name in ["bus.yaml", "direct.yaml"] {
        let path = templates.join(name);
        assert!(path.is_file(), "{name} is missing from templates/");

        let output = std::process::Command::new(vector_binary)
            .arg("validate")
            .arg("--no-environment")
            .arg(&path)
            .env("VECTOR_DATA_DIR", data_dir.path())
            .output()
            .expect("run vector validate");

        assert!(
            output.status.success(),
            "vector validate rejected templates/{name}:\nstdout: {}\nstderr: {}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
    }
}

/// The templates document the topology the supervisor generates, so a template
/// that names different components than the generator is a lie in the docs.
#[test]
fn the_templates_name_the_components_the_generator_emits() {
    let templates = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("templates");
    let bus = std::fs::read_to_string(templates.join("bus.yaml")).expect("bus.yaml");
    let direct = std::fs::read_to_string(templates.join("direct.yaml")).expect("direct.yaml");

    for text in [&bus, &direct] {
        assert!(text.contains("dfe_source:"), "source label missing");
        assert!(text.contains("dfe_sink:"), "sink label missing");
        assert!(text.contains("timezone: UTC"), "the UTC pin is missing");
    }

    assert!(
        bus.contains("{source}_land"),
        "bus template lost the input topic"
    );
    assert!(
        bus.contains("{source}_load"),
        "bus template lost the output topic"
    );
    assert!(
        bus.contains(&format!(
            "condition: length(encode_json(.)) <= {}",
            dfe_transform_vector::config::generate::max_record_bytes(&SinkConfig::default())
        )),
        "bus template's size cap differs from the one a default sink is generated with"
    );
    assert!(
        bus.contains(&format!(
            "message.max.bytes: \"{}\"",
            scalo::transport::kafka::MESSAGE_MAX_BYTES
        )),
        "bus template's record ceiling differs from scalo's"
    );
    let source =
        dfe_transform_vector::config::generate::source_librdkafka_layers(&SourceConfig::default());
    for key in [
        "fetch.max.bytes",
        "message.max.bytes",
        "queued.max.messages.kbytes",
        "fetch.queue.backoff.ms",
    ] {
        assert!(
            bus.contains(&format!("{key}: \"{}\"", source[key])),
            "bus template's {key} differs from the one a default source is generated with"
        );
    }
    assert!(
        direct.contains(&BridgeConfig::default().to_vector),
        "direct template must use the default bridge.to_vector address"
    );
    assert!(
        direct.contains(&format!("http://{}", BridgeConfig::default().from_vector)),
        "direct template must dial the default bridge.from_vector address"
    );
}
