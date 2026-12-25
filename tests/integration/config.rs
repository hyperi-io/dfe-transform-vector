// Project:   dfe-transform-vector
// File:      tests/integration/config.rs
// Purpose:   Integration tests for config assembly pipeline
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Integration tests for the full config assembly pipeline.
//!
//! Tests the end-to-end flow: big-dial config -> YAML generation ->
//! transform loading -> DAG wiring -> config directory assembly.

use std::fs;

use dfe_transform_vector::config::assembler;
use dfe_transform_vector::config::generate::{
    SINK_LABEL, SOURCE_LABEL, generate_sink_yaml, generate_source_yaml,
};
use dfe_transform_vector::config::loader::*;
use scalo::SensitiveString;
use tempfile::TempDir;

use crate::integration::config_env::{env_write_guard, load_config, with_vars};

/// Build a complete test config with realistic values.
fn full_config(transforms_dir: Option<String>) -> Config {
    Config {
        dfe_source: None,
        pipeline: PipelineConfig {
            name: "syslog-enrichment".into(),
        },
        source: SourceConfig {
            brokers: vec!["kafka-1:9092".into(), "kafka-2:9092".into()],
            topics: vec!["raw_syslog_land".into()],
            group_id: "dfe-transform-vector-syslog-enrichment".into(),
            decoding: DecodingConfig {
                codec: "json".into(),
            },
            sasl: SaslConfig {
                enabled: true,
                mechanism: "scram_sha_512".into(),
                username: "kafka-user".into(),
                password: "kafka-pass".into(),
                secret_dir: None,
            },
            tls: TlsConfig {
                enabled: true,
                ..Default::default()
            },
            ..Default::default()
        },
        sink: SinkConfig {
            brokers: vec!["kafka-1:9092".into(), "kafka-2:9092".into()],
            topic: "enriched_syslog_land".into(),
            key_field: ".org_id".into(),
            encoding: "json".into(),
            compression: "zstd".into(),
            sasl: SaslConfig {
                enabled: true,
                mechanism: "scram_sha_512".into(),
                username: "kafka-user".into(),
                password: "kafka-pass".into(),
                secret_dir: None,
            },
            tls: TlsConfig {
                enabled: true,
                ..Default::default()
            },
            ..Default::default()
        },
        bridge: BridgeConfig::default(),
        transforms: TransformConfig {
            dir: transforms_dir,
            files: None,
            ..Default::default()
        },
        vector: VectorConfig::default(),
        metrics: MetricsConfig::default(),
        logging: LoggingConfig::default(),
        reload: ReloadConfig::default(),
        dlq: DeadLetterConfig::default(),
    }
}

/// Create sample transform YAML files in a temp directory.
fn create_transform_files(dir: &std::path::Path) {
    fs::write(
        dir.join("01_parse.yaml"),
        r#"transforms:
  parse:
    type: remap
    inputs:
      - dfe_source
    source: |
      . = parse_json!(.message)
"#,
    )
    .unwrap();

    fs::write(
        dir.join("02_enrich.yaml"),
        r#"transforms:
  enrich:
    type: remap
    inputs:
      - parse
    source: |
      .environment = "production"
      .timestamp = now()
"#,
    )
    .unwrap();

    fs::write(
        dir.join("03_filter.yaml"),
        r#"transforms:
  filter:
    type: filter
    inputs:
      - enrich
    condition: '.level != "debug"'
"#,
    )
    .unwrap();
}

#[test]
fn end_to_end_assembly_with_transforms() {
    let transforms_dir = TempDir::new().unwrap();
    create_transform_files(transforms_dir.path());

    let output_dir = TempDir::new().unwrap();
    let config = full_config(Some(transforms_dir.path().to_string_lossy().into_owned()));

    // Assemble should succeed
    assembler::assemble(&config, output_dir.path()).unwrap();

    // Verify directory structure
    assert!(output_dir.path().join("00_source.yaml").exists());
    assert!(output_dir.path().join("90_sink.yaml").exists());
    assert!(output_dir.path().join("99_observability.yaml").exists());

    // Verify source YAML content
    let source = fs::read_to_string(output_dir.path().join("00_source.yaml")).unwrap();
    assert!(source.contains("dfe_source"));
    assert!(source.contains("type: kafka"));
    assert!(source.contains("kafka-1:9092,kafka-2:9092"));
    assert!(source.contains("raw_syslog_land"));
    assert!(source.contains("SCRAM-SHA-512"));
    assert!(source.contains("SECRET[dfe_credentials.source_sasl_username]"));
    assert!(source.contains("cooperative-sticky"));

    // Verify sink YAML content -- the size cap reads the last transform, the
    // sink reads what fits, and the dead letter sink reads what does not
    let sink = fs::read_to_string(output_dir.path().join("90_sink.yaml")).unwrap();
    let sink_yaml: serde_json::Value =
        scalo::yaml::from_str(&sink, "config.yaml", scalo::yaml::Profile::Config).unwrap();
    assert_eq!(
        sink_yaml["transforms"]["dfe_size_cap"]["inputs"][0].as_str(),
        Some("filter"),
        "the size cap must be auto-wired to the last transform: {sink}"
    );
    assert_eq!(
        sink_yaml["sinks"]["dfe_sink"]["inputs"][0].as_str(),
        Some("dfe_size_cap.within_cap")
    );
    assert_eq!(
        sink_yaml["transforms"]["dfe_size_cap_dlq"]["inputs"][0].as_str(),
        Some("dfe_size_cap._unmatched")
    );
    assert_eq!(
        sink_yaml["sinks"]["dfe_dlq_sink"]["topic"].as_str(),
        Some("dfe_transform_dlq")
    );
    assert!(sink.contains("enriched_syslog_land"));

    // No credential in any config file Vector loads
    for entry in fs::read_dir(output_dir.path()).unwrap() {
        let path = entry.unwrap().path();
        if path.is_file() {
            let text = fs::read_to_string(&path).unwrap();
            assert!(
                !text.contains("kafka-pass") && !text.contains("kafka-user"),
                "{} carries a credential",
                path.display()
            );
        }
    }
    assert!(sink.contains(".org_id"));
    assert!(sink.contains("compression: zstd"));
    assert!(sink.contains("acknowledgements"));

    // Verify observability YAML
    let obs = fs::read_to_string(output_dir.path().join("99_observability.yaml")).unwrap();
    assert!(obs.contains("internal_metrics"));
    assert!(obs.contains("prometheus_exporter"));
    // The exporter binds where metrics.vector_metrics_address says, on
    // loopback, because the wrapper is its only reader.
    assert!(obs.contains("127.0.0.1:9598"));

    // Verify transform files were written flat (3 files, prefixed with 50_)
    let mut files: Vec<String> = fs::read_dir(output_dir.path())
        .unwrap()
        .filter_map(|e| e.ok())
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .filter(|n| n.starts_with("50_"))
        .collect();
    files.sort();
    assert_eq!(files.len(), 3);
    assert!(files[0].contains("01_parse"));
    assert!(files[1].contains("02_enrich"));
    assert!(files[2].contains("03_filter"));
}

#[test]
fn end_to_end_assembly_no_transforms_wires_source_to_sink() {
    let output_dir = TempDir::new().unwrap();
    let config = full_config(None);

    assembler::assemble(&config, output_dir.path()).unwrap();

    // Sink should wire directly to dfe_source
    let sink = fs::read_to_string(output_dir.path().join("90_sink.yaml")).unwrap();
    assert!(sink.contains("dfe_source"));

    // No transform files
    let transform_files: Vec<_> = fs::read_dir(output_dir.path())
        .unwrap()
        .filter_map(|e| e.ok())
        .filter(|e| e.file_name().to_string_lossy().starts_with("50_"))
        .collect();
    assert!(transform_files.is_empty());
}

#[test]
fn assembly_rejects_broken_dag() {
    let transforms_dir = TempDir::new().unwrap();

    // Create a transform that references a nonexistent input
    fs::write(
        transforms_dir.path().join("01_broken.yaml"),
        r#"transforms:
  broken:
    type: remap
    inputs:
      - nonexistent_component
    source: |
      .x = 1
"#,
    )
    .unwrap();

    let output_dir = TempDir::new().unwrap();
    let config = full_config(Some(transforms_dir.path().to_string_lossy().into_owned()));

    let err = assembler::assemble(&config, output_dir.path()).unwrap_err();
    assert!(err.to_string().contains("undefined input"));
}

#[test]
fn assembly_rejects_cyclic_dag() {
    let transforms_dir = TempDir::new().unwrap();

    // a depends on dfe_source + b, b depends on a -> cycle
    fs::write(
        transforms_dir.path().join("01_cycle.yaml"),
        r#"transforms:
  a:
    type: remap
    inputs:
      - dfe_source
      - b
    source: |
      .x = 1
  b:
    type: remap
    inputs:
      - a
    source: |
      .y = 1
"#,
    )
    .unwrap();

    let output_dir = TempDir::new().unwrap();
    let config = full_config(Some(transforms_dir.path().to_string_lossy().into_owned()));

    let err = assembler::assemble(&config, output_dir.path()).unwrap_err();
    assert!(err.to_string().contains("cycle"));
}

#[test]
fn config_load_from_yaml_file() {
    let dir = TempDir::new().unwrap();
    let config_path = dir.path().join("config.yaml");

    fs::write(
        &config_path,
        r#"
pipeline:
  name: yaml-loaded-pipeline
source:
  brokers:
    - kafka:9092
  topics:
    - test-topic
  group_id: test-group
sink:
  brokers:
    - kafka:9092
  topic: output-topic
"#,
    )
    .unwrap();

    let config = load_config(Some(config_path.to_str().unwrap())).unwrap();
    // Check fields not affected by env var leakage from other tests
    assert_eq!(config.source.topics, vec!["test-topic"]);
    assert_eq!(config.sink.topic, "output-topic");
    assert_eq!(config.source.group_id, "test-group");
}

#[test]
fn config_validation_catches_missing_sink_topic() {
    let config = Config::default();
    let err = config.validate().unwrap_err();
    assert!(err.to_string().contains("sink.topic"));
}

/// A record over the ceiling needs a topic to go to while the DLQ is on, and
/// needs none once it is off or the sink is direct.
#[test]
fn config_validation_needs_a_dlq_topic_only_where_one_is_written() {
    for (dlq_enabled, direct, empty_topic_refused) in [
        (true, false, true),
        (false, false, false),
        (true, true, false),
    ] {
        let mut config = full_config(None);
        config.sink.dlq_topic = String::new();
        config.dlq.0.enabled = dlq_enabled;
        if direct {
            config.sink.transport = Transport::Direct;
        }
        let verdict = config.validate();
        assert_eq!(
            verdict.is_err(),
            empty_topic_refused,
            "dlq.enabled {dlq_enabled}, direct {direct}: {verdict:?}"
        );
        if let Err(e) = verdict {
            assert!(e.to_string().contains("sink.dlq_topic"), "{e}");
        }
    }
}

/// With the commit timer armed, handing offset-storing back to librdkafka
/// turns an unclean pod death into skipped records rather than replayed ones.
///
/// librdkafka reads `true` and `t` in any case, and `1`, as true. `false` is
/// what Vector sets anyway, so pinning it stays legal.
#[test]
fn config_validation_catches_offset_store_handed_back_to_librdkafka() {
    for (value, refused) in [
        ("true", true),
        ("TRUE", true),
        ("t", true),
        ("1", true),
        ("false", false),
        ("0", false),
    ] {
        let mut config = full_config(None);
        config
            .source
            .librdkafka_options
            .insert("enable.auto.offset.store".into(), value.into());
        match (config.validate(), refused) {
            (Err(e), true) => assert!(
                e.to_string().contains("enable.auto.offset.store"),
                "{value}: refused for the wrong reason: {e}"
            ),
            (Ok(()), false) => {}
            (Ok(()), true) => panic!("{value}: librdkafka reads it as true, and it passed"),
            (Err(e), false) => {
                panic!("{value}: librdkafka reads it as false, and it was refused: {e}")
            }
        }
    }
}

/// The shared librdkafka profile under `DFE_CONFIG_DIR` is a layer of the
/// consumer options as much as `source.librdkafka_options` is.
#[test]
fn config_validation_catches_offset_store_in_the_shared_profile() {
    let dir = shared_profiles("consumer:\n  production:\n    enable.auto.offset.store: true\n");

    let validated = with_vars(&[("DFE_CONFIG_DIR", dir.path().to_str())], || {
        full_config(None).validate()
    });
    let err = validated.expect_err("the shared profile hands offset-storing to librdkafka");
    assert!(
        err.to_string().contains("enable.auto.offset.store"),
        "refused for the wrong reason: {err}"
    );

    let direct_source = with_vars(&[("DFE_CONFIG_DIR", dir.path().to_str())], || {
        let mut config = full_config(None);
        config.source.transport = Transport::Direct;
        config.validate()
    });
    direct_source.expect("no consumer stores an offset on a direct source");
}

/// A central librdkafka file that is there and won't parse stops startup.
#[test]
fn config_validation_refuses_a_shared_profile_that_wont_parse() {
    refuses_shared_profiles("consumer: [");
}

/// So does a section or a profile that isn't a mapping, which held settings
/// nobody would see dropped.
#[test]
fn config_validation_refuses_a_shared_section_that_isnt_a_mapping() {
    refuses_shared_profiles("consumer: 5\n");
}

#[test]
fn config_validation_refuses_a_shared_profile_that_isnt_a_mapping() {
    refuses_shared_profiles("producer:\n  production: 5\n");
}

/// With both ends direct nothing reads it, so it stops nothing.
#[test]
fn a_shared_profile_that_wont_parse_is_no_matter_with_no_kafka_end() {
    let dir = shared_profiles("consumer: [");

    with_vars(&[("DFE_CONFIG_DIR", dir.path().to_str())], || {
        let mut config = full_config(None);
        config.source.transport = Transport::Direct;
        config.sink.transport = Transport::Direct;
        config.sink.endpoint = "http://loader:6000".into();
        config.validate()
    })
    .expect("no Kafka client to configure");
}

/// The central file is read once a process, so each caller is its own test.
fn refuses_shared_profiles(file: &str) {
    let dir = shared_profiles(file);

    let validated = with_vars(&[("DFE_CONFIG_DIR", dir.path().to_str())], || {
        full_config(None).validate()
    });
    let err = validated.expect_err("a shared file that can't be used");
    assert!(
        err.to_string().contains("librdkafka.yaml"),
        "refused for the wrong reason: {err}"
    );
}

/// A config directory holding `file` as its shared librdkafka profiles.
fn shared_profiles(file: &str) -> TempDir {
    let dir = TempDir::new().unwrap();
    fs::create_dir_all(dir.path().join("shared")).unwrap();
    fs::write(dir.path().join("shared/librdkafka.yaml"), file).unwrap();
    dir
}

/// Validate `config` over the shared profiles in `dir`, in the environment
/// `app_env` names. The shared file is read once a process, so a test has one.
fn validate_over(dir: &TempDir, config: &Config, app_env: &str) -> Result<(), String> {
    let vars = [
        ("DFE_CONFIG_DIR", dir.path().to_str()),
        ("APP_ENV", Some(app_env)),
        ("ENVIRONMENT", None),
        ("ENV", None),
    ];
    with_vars(&vars, || config.validate()).map_err(|e| e.to_string())
}

/// `config` with a source that reads no Kafka, so its sink alone is judged.
fn sink_alone(mut config: Config) -> Config {
    config.source.transport = Transport::Direct;
    config.source.listen = "127.0.0.1:6000".into();
    config
}

/// The shared profile reaches Vector as text, as `librdkafka_options` does.
#[test]
fn config_validation_refuses_a_credential_in_the_shared_profile() {
    let dir = shared_profiles(
        "consumer:\n  production:\n    sasl.password: placeholder\n\
         producer:\n  production:\n    ssl.key.pem: placeholder\n",
    );
    for (config, key) in [
        (full_config(None), "sasl.password"),
        (sink_alone(full_config(None)), "ssl.key.pem"),
    ] {
        let err = validate_over(&dir, &config, "development").expect_err(key);
        assert!(err.contains(key) && err.contains("shared"), "{err}");
        assert!(!err.contains("placeholder"), "{err}");
    }
}

/// The shared profile is held to the same security floor as
/// `librdkafka_options`.
#[test]
fn config_validation_holds_the_shared_profile_to_the_kafka_floor() {
    let dir = shared_profiles(
        "consumer:\n  production:\n    enable.ssl.certificate.verification: false\n\
         producer:\n  production:\n    ssl.endpoint.identification.algorithm: none\n",
    );
    for (config, key) in [
        (full_config(None), "enable.ssl.certificate.verification"),
        (
            sink_alone(full_config(None)),
            "ssl.endpoint.identification.algorithm",
        ),
    ] {
        validate_over(&dir, &config, "development").expect("allowed in development");
        let err = validate_over(&dir, &config, "production").expect_err(key);
        assert!(err.contains(key), "{err}");
    }
}

/// The big dials own these keys, so what the shared profile sets them to is
/// overwritten, and refuses nothing.
#[test]
fn a_shared_profile_loses_to_the_dials_that_own_its_keys() {
    let owned = "    security.protocol: plaintext\n    sasl.mechanisms: PLAIN\n    \
                 ssl.cipher.suites: NONE\n";
    let dir = shared_profiles(&format!(
        "consumer:\n  production:\n{owned}producer:\n  production:\n{owned}    \
         compression.type: lz4\n"
    ));
    let config = full_config(None);
    validate_over(&dir, &config, "production").expect("every key is overwritten");

    let source = generate_source_yaml(&config.source, &config.bridge);
    let sink = generate_sink_yaml(
        &config.sink,
        &config.bridge,
        &["last".into()],
        true,
        &config.dlq.0,
    );
    for component in [&source["sources"][SOURCE_LABEL], &sink["sinks"][SINK_LABEL]] {
        let options = &component["librdkafka_options"];
        assert_eq!(options["security.protocol"], "SASL_SSL", "{options}");
        assert_eq!(options["sasl.mechanism"], "SCRAM-SHA-512", "{options}");
        assert_ne!(options["ssl.cipher.suites"], "NONE", "{options}");
        for gone in ["sasl.mechanisms", "compression.type"] {
            assert!(options.get(gone).is_none(), "{gone}: {options}");
        }
    }
}

#[test]
fn config_validation_passes_with_no_shared_profile() {
    let dir = TempDir::new().unwrap();
    with_vars(&[("DFE_CONFIG_DIR", dir.path().to_str())], || {
        full_config(None).validate()
    })
    .expect("a config directory with no shared file");
}

/// A bus source that reads the topic the bus sink dead-letters to feeds each
/// dead letter back to itself.
#[test]
fn config_validation_refuses_a_dlq_topic_the_source_reads() {
    for (topics, direct_in, dlq, refused) in [
        (vec!["raw_input"], false, true, false),
        (vec!["raw_input", "dead"], false, true, true),
        (vec!["dead"], false, false, false),
        (vec!["dead"], true, true, false),
        (vec!["^de.*"], false, true, true),
        (vec!["^raw_.*"], false, true, false),
    ] {
        let mut config = full_config(None);
        config.source.topics = topics.iter().map(ToString::to_string).collect();
        config.sink.dlq_topic = "dead".into();
        config.dlq.0.enabled = dlq;
        if direct_in {
            config.source.transport = Transport::Direct;
            config.source.listen = "0.0.0.0:6000".into();
        }
        let validated = config.validate();
        assert_eq!(
            validated
                .as_ref()
                .is_err_and(|e| e.to_string().contains("sink.dlq_topic")),
            refused,
            "{topics:?}, direct in {direct_in}, dlq {dlq}: {validated:?}"
        );
    }
}

/// Each bridge leg takes unauthenticated pushes, so only loopback may bind it,
/// and only on a direct end of the pipeline.
#[test]
fn config_validation_keeps_the_bridge_legs_on_loopback() {
    for (direct_in, direct_out, to_vector, from_vector, refused) in [
        (true, true, "127.0.0.1:6100", "127.0.0.1:6101", None),
        (true, true, "[::1]:6100", "[::1]:6101", None),
        (
            true,
            true,
            "0.0.0.0:6100",
            "127.0.0.1:6101",
            Some("bridge.to_vector"),
        ),
        (
            true,
            true,
            "127.0.0.1:6100",
            "10.0.0.5:6101",
            Some("bridge.from_vector"),
        ),
        (
            true,
            false,
            "[::]:6100",
            "127.0.0.1:6101",
            Some("bridge.to_vector"),
        ),
        (
            false,
            true,
            "127.0.0.1:6100",
            "0.0.0.0:6101",
            Some("bridge.from_vector"),
        ),
        (false, true, "0.0.0.0:6100", "127.0.0.1:6101", None),
        (false, false, "0.0.0.0:6100", "0.0.0.0:6101", None),
    ] {
        let mut config = full_config(None);
        if direct_in {
            config.source.transport = Transport::Direct;
            config.source.listen = "0.0.0.0:6000".into();
        }
        if direct_out {
            config.sink.transport = Transport::Direct;
            config.sink.endpoint = "http://dfe-loader:6000".into();
        }
        config.bridge.to_vector = to_vector.into();
        config.bridge.from_vector = from_vector.into();
        let case = format!("in={direct_in} out={direct_out} {to_vector} {from_vector}");
        match (config.validate(), refused) {
            (Ok(()), None) => {}
            (Err(e), Some(field)) => assert!(
                e.to_string().contains(field) && e.to_string().contains("loopback"),
                "{case}: refused for the wrong reason: {e}"
            ),
            (Ok(()), Some(field)) => panic!("{case}: {field} binds off loopback, and it passed"),
            (Err(e), None) => panic!("{case}: refused: {e}"),
        }
    }
}

/// Vector's exporter binds `metrics.vector_metrics_address` and the wrapper
/// scrapes it, so only a loopback `host:port` is accepted.
#[test]
fn config_validation_keeps_vector_exporter_on_loopback() {
    for (address, accepted) in [
        ("127.0.0.1:9598", true),
        ("[::1]:9598", true),
        ("0.0.0.0:9598", false),
        ("[::]:9598", false),
        ("10.0.0.5:9598", false),
        ("localhost:9598", false),
        ("vector.example.com:9598", false),
        ("127.0.0.1", false),
        ("", false),
    ] {
        let mut config = full_config(None);
        config.metrics.vector_metrics_address = address.into();
        match (config.validate(), accepted) {
            (Ok(()), true) | (Err(_), false) => {}
            (Ok(()), false) => panic!("'{address}' is not loopback, and it passed"),
            (Err(e), true) => panic!("'{address}' is loopback, and it was refused: {e}"),
        }
        if !accepted && !address.is_empty() {
            let err = config.validate().expect_err("refused above");
            assert!(
                err.to_string().contains("metrics.vector_metrics_address"),
                "'{address}' refused for the wrong reason: {err}"
            );
        }
    }
}

/// The Kafka sink reads `sink.topic` as a Vector template and the wrapper
/// writes both topics into a VRL string, so each must be a legal Kafka topic
/// name: 1 to 249 bytes of letters, digits, `.`, `_` and `-`, other than `.`
/// and `..`.
#[test]
fn config_validation_accepts_only_legal_kafka_topic_names() {
    let longest = "a".repeat(249);
    let too_long = "a".repeat(250);
    for (topic, accepted) in [
        ("events", true),
        ("a.b-c_9", true),
        ("...", true),
        (longest.as_str(), true),
        ("", false),
        (".", false),
        ("..", false),
        (too_long.as_str(), false),
        ("a{{ .x }}", false),
        ("{{ .tenant }}", false),
        ("a b", false),
        ("a/b", false),
        ("a\"b", false),
        ("a\nb", false),
        ("a\u{7}b", false),
        ("caf\u{e9}", false),
    ] {
        for field in ["sink.topic", "sink.dlq_topic"] {
            let mut config = full_config(None);
            config.sink.transport = Transport::Bus;
            config.dlq.0.enabled = true;
            config.sink.topic = "events".into();
            config.sink.dlq_topic = "events_dlq".into();
            if field == "sink.topic" {
                config.sink.topic = topic.into();
            } else {
                config.sink.dlq_topic = topic.into();
            }
            let case = format!("{field} = {topic:?}");
            match (config.validate(), accepted) {
                (Ok(()), true) | (Err(_), false) => {}
                (Ok(()), false) => panic!("{case}: not a legal topic name, and it passed"),
                (Err(e), true) => panic!("{case}: a legal topic name, and it was refused: {e}"),
            }
        }
    }
}

/// On the direct transport Vector's sink batching sits inside the bridge's
/// nested hold deadlines, which leave it one second, and each push must fit
/// what the return listener decodes.
#[test]
fn config_validation_bounds_the_direct_sink_batch() {
    for (direct_out, timeout_secs, max_bytes, refused) in [
        (true, 1, None, None),
        (true, 1, Some(16 * 1024 * 1024), None),
        (true, 2, None, Some("sink.batch.timeout_secs")),
        (
            true,
            1,
            Some(16 * 1024 * 1024 + 1),
            Some("sink.batch.max_bytes"),
        ),
        (false, 5, Some(64 * 1024 * 1024), None),
    ] {
        let mut config = full_config(None);
        if direct_out {
            config.sink.transport = Transport::Direct;
            config.sink.endpoint = "http://dfe-loader:6000".into();
        }
        config.sink.batch.timeout_secs = timeout_secs;
        config.sink.batch.max_bytes = max_bytes;
        let case = format!("direct={direct_out} timeout={timeout_secs} max_bytes={max_bytes:?}");
        match (config.validate(), refused) {
            (Ok(()), None) => {}
            (Err(e), Some(field)) => {
                assert!(
                    e.to_string().contains(field),
                    "{case}: refused for the wrong reason: {e}"
                );
            }
            (Ok(()), Some(field)) => panic!("{case}: {field} passed"),
            (Err(e), None) => panic!("{case}: refused: {e}"),
        }
    }
}

#[test]
fn config_validation_catches_invalid_sasl_mechanism() {
    let mut config = full_config(None);
    config.source.sasl.mechanism = "invalid_mech".into();
    let err = config.validate().unwrap_err();
    assert!(err.to_string().contains("mechanism"));
}

#[test]
fn config_validation_catches_invalid_version_check() {
    let mut config = full_config(None);
    config.vector.version_check = "invalid_mode".into();
    let err = config.validate().unwrap_err();
    assert!(err.to_string().contains("version_check"));
}

/// `version_check: strict` with an empty `version` must be rejected.
///
/// `check_vector_version` compares only `if !vector_config.version.is_empty()`,
/// so an empty pin makes strict mode a check that cannot fire. The default pin
/// is the shipped `VECTOR_VERSION`, but `vector: { version: "" }` in YAML and
/// `DFE_TRANSFORM_VECTOR_VECTOR_VERSION=""` in the environment both land an
/// empty string on a strict config, which would then accept any Vector binary
/// on PATH. The mode and the pin have to be validated together.
#[test]
fn config_validation_catches_strict_version_check_with_empty_version() {
    let mut config = full_config(None);
    config.vector.version_check = "strict".into();
    config.vector.version = String::new();

    let err = config.validate().expect_err(
        "strict version_check with an empty version pin is a check that can \
         never fire and must not validate",
    );
    let msg = err.to_string();
    assert!(
        msg.contains("version"),
        "error should name the version pin, got: {msg}"
    );
}

/// Same rule for `warn`: a warn-mode check with no pin never warns.
#[test]
fn config_validation_catches_warn_version_check_with_empty_version() {
    let mut config = full_config(None);
    config.vector.version_check = "warn".into();
    config.vector.version = String::new();

    assert!(
        config.validate().is_err(),
        "warn version_check with an empty version pin can never warn"
    );
}

/// `disabled` is the one mode where an empty pin is legitimate -- nothing is
/// compared, so there is nothing to pin. Guards the fix against over-reach.
#[test]
fn config_validation_allows_disabled_version_check_with_empty_version() {
    let mut config = full_config(None);
    config.vector.version_check = "disabled".into();
    config.vector.version = String::new();

    config
        .validate()
        .expect("disabled version_check needs no version pin");
}

#[test]
fn config_validation_catches_invalid_buffer_type() {
    let mut config = full_config(None);
    config.sink.buffer.buffer_type = "invalid".into();
    let err = config.validate().unwrap_err();
    assert!(err.to_string().contains("sink.buffer.type"));
}

#[test]
fn config_validation_catches_invalid_when_full() {
    let mut config = full_config(None);
    config.sink.buffer.when_full = "ignore".into();
    let err = config.validate().unwrap_err();
    assert!(err.to_string().contains("sink.buffer.when_full"));
}

#[test]
fn config_validation_catches_disk_buffer_missing_max_size() {
    let mut config = full_config(None);
    config.sink.buffer.buffer_type = "disk".into();
    config.sink.buffer.max_size = None;
    let err = config.validate().unwrap_err();
    assert!(err.to_string().contains("max_size is required"));
}

#[test]
fn config_validation_catches_disk_buffer_too_small() {
    let mut config = full_config(None);
    config.sink.buffer.buffer_type = "disk".into();
    config.sink.buffer.max_size = Some(1000);
    let err = config.validate().unwrap_err();
    assert!(err.to_string().contains("at least 268435488"));
}

#[test]
fn config_validation_accepts_memory_buffer() {
    let mut config = full_config(None);
    config.sink.buffer = BufferConfig {
        buffer_type: "memory".into(),
        max_events: Some(1000),
        max_size: None,
        when_full: "block".into(),
    };
    config.validate().expect("memory buffer should be valid");
}

#[test]
fn config_validation_accepts_disk_buffer() {
    let mut config = full_config(None);
    config.sink.buffer = BufferConfig {
        buffer_type: "disk".into(),
        max_events: None,
        max_size: Some(268_435_488),
        when_full: "drop_newest".into(),
    };
    config.validate().expect("disk buffer should be valid");
}

#[test]
fn config_env_override_flat() {
    // The environment is per-process, so this must exclude every concurrent
    // `Config::load` for the whole set -> load -> remove sequence.
    let _exclusive = env_write_guard();

    // SAFETY: `env_write_guard` excludes every other reader and writer of the
    // config environment for the life of `_exclusive`.
    unsafe { std::env::set_var("DFE_TRANSFORM_VECTOR_PIPELINE_NAME", "env-override-test") };
    let config = Config::load(None).unwrap();
    unsafe { std::env::remove_var("DFE_TRANSFORM_VECTOR_PIPELINE_NAME") };

    assert_eq!(config.pipeline.name, "env-override-test");
}

/// Each side's production plaintext opt-in is off by default and reaches the
/// config from the double-underscore env form.
#[test]
fn the_plaintext_opt_ins_reach_the_config_from_the_env() {
    let defaults = Config::default();
    assert!(!defaults.source.allow_insecure_transport);
    assert!(!defaults.sink.allow_insecure_transport);
    let config = with_vars(
        &[
            (
                "DFE_TRANSFORM_VECTOR_SOURCE__ALLOW_INSECURE_TRANSPORT",
                Some("true"),
            ),
            (
                "DFE_TRANSFORM_VECTOR_SINK__ALLOW_INSECURE_TRANSPORT",
                Some("true"),
            ),
        ],
        || Config::load(None),
    )
    .unwrap();
    assert!(config.source.allow_insecure_transport);
    assert!(config.sink.allow_insecure_transport);
}

/// A credential written in the file survives the env layers, which read the
/// config back through its serialised form, and one that reads as a number
/// keeps its text through the flat and the `__` spellings.
#[test]
fn a_credential_keeps_its_text_through_the_env_layers() {
    let dir = TempDir::new().expect("tempdir");
    let path = dir.path().join("config.yaml");
    fs::write(
        &path,
        "sink:
  sasl:
    username: kafka-user
    password: hunter2
",
    )
    .expect("config file");
    let load = |vars: &[(&str, Option<&str>)]| -> Config {
        with_vars(vars, || Config::load(path.to_str())).expect("config loads")
    };

    let config = load(&[("DFE_TRANSFORM_VECTOR_PIPELINE__NAME", Some("round-trip"))]);
    assert_eq!(config.pipeline.name, "round-trip");
    assert_eq!(config.sink.sasl.password.expose(), "hunter2");

    let config = load(&[("DFE_TRANSFORM_VECTOR_SOURCE_SASL_PASSWORD", Some("0123"))]);
    assert_eq!(config.source.sasl.password.expose(), "0123");
    assert_eq!(config.sink.sasl.password.expose(), "hunter2");

    let config = load(&[("DFE_TRANSFORM_VECTOR_SOURCE__SASL__PASSWORD", Some("0456"))]);
    assert_eq!(config.source.sasl.password.expose(), "0456");
}

/// The flat spelling takes a comma list and beats the file.
#[test]
fn a_flat_broker_list_overrides_the_file() {
    let dir = TempDir::new().expect("tempdir");
    let path = dir.path().join("config.yaml");
    fs::write(
        &path,
        "source:
  brokers: [from-file:9092]
",
    )
    .expect("config file");

    let config = with_vars(
        &[(
            "DFE_TRANSFORM_VECTOR_SOURCE_BROKERS",
            Some("kafka-1:9092, kafka-2:9092"),
        )],
        || Config::load(path.to_str()),
    )
    .expect("config loads");

    assert_eq!(config.source.brokers, ["kafka-1:9092", "kafka-2:9092"]);
}

/// `config-check --config <file>` run by the binary from `dir`, returning what
/// it printed.
fn config_check_named(dir: &std::path::Path, file: &std::path::Path) -> String {
    let out = std::process::Command::new(env!("CARGO_BIN_EXE_dfe-transform-vector"))
        .arg("--config")
        .arg(file)
        .arg("config-check")
        .current_dir(dir)
        .env_remove("DFE_TRANSFORM_VECTOR_PIPELINE_NAME")
        .env_remove("DFE_TRANSFORM_VECTOR_SINK_TOPIC")
        .output()
        .expect("the binary runs");
    let printed = String::from_utf8_lossy(&out.stderr).into_owned();
    assert!(
        out.status.success(),
        "config-check failed:
{printed}"
    );
    printed
}

/// A file named with `--config` is the whole config: the working directory's
/// `settings.yaml` and `.env` add nothing to it.
#[test]
fn a_named_config_file_is_not_joined_by_the_working_directorys_files() {
    let dir = TempDir::new().expect("tempdir");
    fs::write(
        dir.path().join("settings.yaml"),
        "sink:
  topic: from_settings
",
    )
    .expect("settings.yaml");
    fs::write(
        dir.path().join(".env"),
        "DFE_TRANSFORM_VECTOR_PIPELINE_NAME=from_dotenv
",
    )
    .expect(".env");
    let named = dir.path().join("named.yaml");
    fs::write(
        &named,
        "sink:
  topic: from_the_named_file
",
    )
    .expect("named file");

    let printed = config_check_named(dir.path(), &named);

    assert!(printed.contains("from_the_named_file"), "{printed}");
    for ignored in ["from_settings", "from_dotenv"] {
        assert!(
            !printed.contains(ignored),
            "{ignored} reached a config that names its file:
{printed}"
        );
    }
}

/// `config` with `DFE_TRANSFORM_VECTOR_KAFKA_SECURITY_PROTOCOL` set to `protocol`,
/// or unset for `None`, through the flat env layer.
fn with_security_protocol(config: Config, protocol: Option<&str>) -> Config {
    use scalo::config::flat_env::ApplyFlatEnv;

    with_vars(
        &[("DFE_TRANSFORM_VECTOR_KAFKA_SECURITY_PROTOCOL", protocol)],
        || {
            let mut config = config;
            config.apply_flat_env("DFE_TRANSFORM_VECTOR");
            config
        },
    )
}

/// The chart stamps the broker's protocol, and a TLS listener needs TLS on
/// both endpoints whatever case the protocol is spelled in.
#[test]
fn an_ssl_security_protocol_turns_tls_on_for_both_endpoints() {
    for protocol in ["SASL_SSL", "SSL", "sasl_ssl"] {
        let config = with_security_protocol(Config::default(), Some(protocol));
        assert!(
            config.source.tls.enabled,
            "{protocol}: source TLS stayed off"
        );
        assert!(config.sink.tls.enabled, "{protocol}: sink TLS stayed off");
    }
}

#[test]
fn a_plaintext_or_unset_security_protocol_leaves_tls_off() {
    for protocol in [Some("SASL_PLAINTEXT"), Some("PLAINTEXT"), None] {
        let config = with_security_protocol(Config::default(), protocol);
        assert!(
            !config.source.tls.enabled,
            "{protocol:?}: source TLS came on"
        );
        assert!(!config.sink.tls.enabled, "{protocol:?}: sink TLS came on");
    }
}

/// The env only ever turns TLS on, so a plaintext protocol cannot switch off
/// the TLS a config file asked for.
#[test]
fn a_plaintext_security_protocol_keeps_tls_the_config_file_turned_on() {
    let file: Config = scalo::yaml::from_str(
        "source:\n  tls:\n    enabled: true\nsink:\n  tls:\n    enabled: true\n",
        "config.yaml",
        scalo::yaml::Profile::Config,
    )
    .unwrap();

    let config = with_security_protocol(file, Some("SASL_PLAINTEXT"));

    assert!(config.source.tls.enabled, "source TLS was switched off");
    assert!(config.sink.tls.enabled, "sink TLS was switched off");
}

/// `full_config` through the flat env layer with
/// `DFE_TRANSFORM_VECTOR_KAFKA_SASL_MECHANISM` set to `mechanism` (unset for `None`),
/// plus any other names in `extra`.
fn with_secret_mechanism(mechanism: Option<&str>, extra: &[(&str, Option<&str>)]) -> Config {
    use scalo::config::flat_env::ApplyFlatEnv;

    let mut vars = vec![("DFE_TRANSFORM_VECTOR_KAFKA_SASL_MECHANISM", mechanism)];
    vars.extend_from_slice(extra);
    with_vars(&vars, || {
        let mut config = full_config(None);
        config.apply_flat_env("DFE_TRANSFORM_VECTOR");
        config
    })
}

/// The Kafka source and sink as written into the Vector config.
fn written_kafka_components(config: &Config) -> (String, String) {
    use dfe_transform_vector::config::generate;

    let source = generate::generate_source_yaml(&config.source, &config.bridge);
    let sink = generate::generate_sink_yaml(
        &config.sink,
        &config.bridge,
        &["t".into()],
        true,
        &scalo::dlq::DlqConfig::default(),
    );
    (
        scalo::yaml::to_string(&source).unwrap(),
        scalo::yaml::to_string(&sink).unwrap(),
    )
}

/// The Kafka Secret carries the broker's mechanism in librdkafka's spelling,
/// and both Vector components must dial with it. Confluent Cloud serves PLAIN
/// alone, so a client left on the SCRAM default never joins.
#[test]
fn the_secret_mechanism_reaches_both_components_in_every_spelling() {
    for (given, written) in [
        ("PLAIN", "PLAIN"),
        ("SCRAM-SHA-256", "SCRAM-SHA-256"),
        ("SCRAM-SHA-512", "SCRAM-SHA-512"),
        ("plain", "PLAIN"),
        ("scram_sha_256", "SCRAM-SHA-256"),
    ] {
        let config = with_secret_mechanism(Some(given), &[]);

        assert_eq!(config.source.sasl.mechanism, given);
        assert_eq!(config.sink.sasl.mechanism, given);
        config
            .validate()
            .unwrap_or_else(|e| panic!("{given}: refused at startup: {e}"));
        let (source, sink) = written_kafka_components(&config);
        for (side, text) in [("source", &source), ("sink", &sink)] {
            assert!(
                text.contains(&format!("sasl.mechanism: {written}"))
                    && text.contains(&format!("mechanism: {written}")),
                "{given}: the {side} is not written with {written}:\n{text}"
            );
        }
    }
}

/// No mechanism in the env, or the empty one a plaintext broker's Secret
/// carries, leaves both components on the built-in SCRAM-SHA-512.
#[test]
fn an_absent_or_empty_secret_mechanism_keeps_the_default() {
    for mechanism in [None, Some("")] {
        let config = with_secret_mechanism(mechanism, &[]);

        assert_eq!(config.source.sasl.mechanism, "scram_sha_512");
        assert_eq!(config.sink.sasl.mechanism, "scram_sha_512");
        config.validate().expect("the default validates");
        let (source, sink) = written_kafka_components(&config);
        assert!(source.contains("sasl.mechanism: SCRAM-SHA-512"), "{source}");
        assert!(sink.contains("sasl.mechanism: SCRAM-SHA-512"), "{sink}");
    }
}

/// A mechanism the transform cannot authenticate with stops startup rather
/// than reaching Vector.
#[test]
fn an_unknown_secret_mechanism_is_refused_at_startup() {
    for mechanism in ["GSSAPI", "OAUTHBEARER", "SCRAM-SHA-1"] {
        let err = with_secret_mechanism(Some(mechanism), &[])
            .validate()
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("source.sasl.mechanism") && err.contains(mechanism),
            "{mechanism}: expected the key and the value in the error, got: {err}"
        );
    }
}

/// Two clusters: the endpoint's own name outranks the Secret's shared one.
#[test]
fn a_per_endpoint_mechanism_overrides_the_secret_one() {
    let config = with_secret_mechanism(
        Some("PLAIN"),
        &[(
            "DFE_TRANSFORM_VECTOR_SINK_SASL_MECHANISM",
            Some("scram_sha_256"),
        )],
    );

    assert_eq!(config.source.sasl.mechanism, "PLAIN");
    assert_eq!(config.sink.sasl.mechanism, "scram_sha_256");
}

/// `config-check` run by the binary from `dir` with `vars` set, returning what it printed.
fn config_check_with_env(dir: &std::path::Path, vars: &[(&str, &str)]) -> String {
    let out = std::process::Command::new(env!("CARGO_BIN_EXE_dfe-transform-vector"))
        .arg("config-check")
        .current_dir(dir)
        .env_remove("DFE_TRANSFORM_VECTOR_PIPELINE_NAME")
        .env_remove("DFE_TRANSFORM_VECTOR_SINK_TOPIC")
        .envs(vars.iter().copied())
        .output()
        .expect("the binary runs");
    let printed = String::from_utf8_lossy(&out.stderr).into_owned();
    assert!(out.status.success(), "config-check failed:\n{printed}");
    printed
}

/// `config-check` run by the binary from `dir`, returning what it printed.
fn config_check_in(dir: &std::path::Path) -> String {
    config_check_with_env(dir, &[])
}

/// The binary reads `DFE_TRANSFORM_VECTOR_` names and ignores the `DFE_TRANSFORM_` ones
/// the app shared with dfe-transform-vrl: flat, `__` nested and `VECTOR_` keys alike.
#[test]
fn only_the_dfe_transform_vector_prefix_reaches_the_config() {
    let dir = TempDir::new().expect("tempdir");
    fs::write(
        dir.path().join("settings.yaml"),
        "sink:\n  topic: from_the_file\n",
    )
    .expect("config file");

    let printed = config_check_with_env(
        dir.path(),
        &[
            ("DFE_TRANSFORM_VECTOR_PIPELINE_NAME", "new_pipeline"),
            ("DFE_TRANSFORM_VECTOR_SINK__TOPIC", "new_topic"),
            ("DFE_TRANSFORM_VECTOR_VECTOR_BINARY", "/new/vector"),
        ],
    );
    for expected in ["new_pipeline", "new_topic", "/new/vector"] {
        assert!(printed.contains(expected), "{expected} was not read");
    }

    let printed = config_check_with_env(
        dir.path(),
        &[
            ("DFE_TRANSFORM_PIPELINE_NAME", "old_pipeline"),
            ("DFE_TRANSFORM_SINK__TOPIC", "old_topic"),
            ("DFE_TRANSFORM_SOURCE_BROKERS", "old-broker:9092"),
            ("DFE_TRANSFORM_VECTOR_BINARY", "/old/vector"),
            ("DFE_TRANSFORM_VRL_SINK_TOPIC", "vrl_topic"),
        ],
    );
    for ignored in [
        "old_pipeline",
        "old_topic",
        "old-broker",
        "/old/vector",
        "vrl_topic",
    ] {
        assert!(!printed.contains(ignored), "{ignored} was read");
    }
}

/// The binary reads the `.env` in its working directory and no other.
///
/// A `.env` in a parent directory belongs to whatever project sits above, so a
/// search up the tree loads another project's settings and credentials.
#[test]
fn a_dotenv_in_a_parent_directory_is_not_loaded() {
    let root = TempDir::new().expect("tempdir");
    let project = root.path().join("project");
    fs::create_dir(&project).expect("project dir");
    fs::write(
        project.join("settings.yaml"),
        "sink:\n  topic: from_the_file\n",
    )
    .expect("project config");
    fs::write(
        root.path().join(".env"),
        "DFE_TRANSFORM_VECTOR_PIPELINE_NAME=from_parent_dotenv\n",
    )
    .expect("parent .env");

    let printed = config_check_in(&project);
    assert!(
        !printed.contains("from_parent_dotenv"),
        "a .env in the parent directory reached the config"
    );

    // The project's own .env still loads.
    fs::write(
        project.join(".env"),
        "DFE_TRANSFORM_VECTOR_SINK_TOPIC=from_project_dotenv\n",
    )
    .expect("project .env");
    let printed = config_check_in(&project);
    assert!(
        printed.contains("from_project_dotenv"),
        "the project's own .env did not reach the config"
    );
    assert!(
        !printed.contains("from_parent_dotenv"),
        "a .env in the parent directory reached the config"
    );
}

// =========================================================================
// KafkaSource integration tests
// =========================================================================

#[test]
fn dfe_source_derives_topics_and_cg() {
    let dir = TempDir::new().unwrap();
    let config_path = dir.path().join("config.yaml");
    fs::write(
        &config_path,
        r#"
dfe_source: syslog
sink:
  brokers:
    - kafka:9092
source:
  brokers:
    - kafka:9092
"#,
    )
    .unwrap();

    let config = load_config(Some(config_path.to_str().unwrap())).unwrap();
    assert_eq!(config.source.topics, vec!["syslog_land"]);
    assert_eq!(config.sink.topic, "syslog_load");
    assert_eq!(config.source.group_id, "dfe-transform-vector-syslog");
}

#[test]
fn dfe_source_with_pipeline_name_uses_pipeline_in_cg() {
    let dir = TempDir::new().unwrap();
    let config_path = dir.path().join("config.yaml");
    fs::write(
        &config_path,
        r#"
dfe_source: syslog
pipeline:
  name: syslog-enriched
sink:
  brokers:
    - kafka:9092
source:
  brokers:
    - kafka:9092
"#,
    )
    .unwrap();

    let config = load_config(Some(config_path.to_str().unwrap())).unwrap();
    assert_eq!(config.source.topics, vec!["syslog_land"]);
    assert_eq!(config.sink.topic, "syslog_load");
    assert_eq!(
        config.source.group_id,
        "dfe-transform-vector-syslog-enriched"
    );
}

#[test]
fn dfe_source_explicit_overrides_win() {
    let dir = TempDir::new().unwrap();
    let config_path = dir.path().join("config.yaml");
    fs::write(
        &config_path,
        r#"
dfe_source: syslog
source:
  brokers:
    - kafka:9092
  topics:
    - custom_input_topic
  group_id: custom-consumer-group
sink:
  brokers:
    - kafka:9092
  topic: custom_output_topic
"#,
    )
    .unwrap();

    let config = load_config(Some(config_path.to_str().unwrap())).unwrap();
    // Explicit values should NOT be overridden by KafkaSource
    assert_eq!(config.source.topics, vec!["custom_input_topic"]);
    assert_eq!(config.sink.topic, "custom_output_topic");
    assert_eq!(config.source.group_id, "custom-consumer-group");
}

#[test]
fn dfe_source_not_set_uses_explicit_config() {
    let dir = TempDir::new().unwrap();
    let config_path = dir.path().join("config.yaml");
    fs::write(
        &config_path,
        r#"
source:
  brokers:
    - kafka:9092
  topics:
    - raw_events
  group_id: my-group
sink:
  brokers:
    - kafka:9092
  topic: out_events
"#,
    )
    .unwrap();

    let config = load_config(Some(config_path.to_str().unwrap())).unwrap();
    assert_eq!(config.source.topics, vec!["raw_events"]);
    assert_eq!(config.sink.topic, "out_events");
    assert_eq!(config.source.group_id, "my-group");
    assert!(config.dfe_source.is_none());
}

// ---------------------------------------------------------------------------
// Enum and range validation (codec, encoding, compression, offset, thresholds)
// ---------------------------------------------------------------------------

#[test]
fn config_validation_catches_invalid_codec() {
    let mut config = full_config(None);
    config.source.decoding.codec = "msgpack".into();
    let err = config.validate().unwrap_err();
    assert!(
        err.to_string().contains("source.decoding.codec"),
        "expected codec validation error, got: {err}"
    );
    assert!(err.to_string().contains("json, raw_bytes, protobuf"));
}

#[test]
fn config_validation_catches_invalid_encoding() {
    let mut config = full_config(None);
    config.sink.encoding = "csv".into();
    let err = config.validate().unwrap_err();
    assert!(
        err.to_string().contains("sink.encoding"),
        "expected encoding validation error, got: {err}"
    );
    assert!(err.to_string().contains("json, raw_bytes"));
}

#[test]
fn config_validation_catches_invalid_compression() {
    let mut config = full_config(None);
    config.sink.compression = "brotli".into();
    let err = config.validate().unwrap_err();
    assert!(
        err.to_string().contains("sink.compression"),
        "expected compression validation error, got: {err}"
    );
}

#[test]
fn config_validation_catches_invalid_auto_offset_reset() {
    let mut config = full_config(None);
    config.source.auto_offset_reset = "earliest".into(); // Kafka term, not Vector term
    let err = config.validate().unwrap_err();
    assert!(
        err.to_string().contains("auto_offset_reset"),
        "expected auto_offset_reset validation error, got: {err}"
    );
    assert!(err.to_string().contains("largest, smallest"));
}

#[test]
fn config_validation_catches_drain_timeout_exceeds_session() {
    let mut config = full_config(None);
    config.source.session_timeout_ms = 30000;
    config.source.drain_timeout_ms = Some(30000); // Equal = invalid (must be less)
    let err = config.validate().unwrap_err();
    assert!(
        err.to_string().contains("drain_timeout_ms"),
        "expected drain_timeout validation error, got: {err}"
    );
}

#[test]
fn config_validation_catches_drain_timeout_greater_than_session() {
    let mut config = full_config(None);
    config.source.session_timeout_ms = 10000;
    config.source.drain_timeout_ms = Some(20000);
    let err = config.validate().unwrap_err();
    assert!(
        err.to_string()
            .contains("drain_timeout_ms (20000) must be less than session_timeout_ms (10000)"),
        "expected specific drain/session error, got: {err}"
    );
}

#[test]
fn config_validation_accepts_drain_timeout_less_than_session() {
    let mut config = full_config(None);
    config.source.session_timeout_ms = 30000;
    config.source.drain_timeout_ms = Some(15000);
    config
        .validate()
        .expect("drain_timeout < session_timeout should be valid");
}

#[test]
fn config_validation_accepts_no_drain_timeout() {
    let mut config = full_config(None);
    config.source.drain_timeout_ms = None;
    config
        .validate()
        .expect("absent drain_timeout should be valid (default derivation)");
}

/// A zero poll re-reads the transform files in a tight loop, and zero expiry
/// ticks zero every merged gauge in the tick that sets it.
#[test]
fn config_validation_refuses_zero_intervals() {
    for (reload_on, poll_secs, expiry_ticks, refused) in [
        (true, 0, 4, Some("reload.poll_interval_secs")),
        (false, 0, 4, None),
        (true, 1, 4, None),
        (true, 30, 0, Some("vector_metrics_expiry_ticks")),
        (true, 30, 1, None),
    ] {
        let mut config = full_config(None);
        config.reload.enabled = reload_on;
        config.reload.poll_interval_secs = poll_secs;
        config.metrics.vector_metrics_expiry_ticks = expiry_ticks;
        let case = format!("reload={reload_on} poll={poll_secs} expiry={expiry_ticks}");
        match (config.validate(), refused) {
            (Ok(()), None) => {}
            (Err(e), Some(field)) => assert!(e.to_string().contains(field), "{case}: {e}"),
            (outcome, _) => panic!("{case}: {outcome:?}"),
        }
    }
}

#[test]
fn config_validation_catches_sasl_enabled_without_username() {
    let mut config = full_config(None);
    config.source.sasl.enabled = true;
    config.source.sasl.username = String::new();
    config.source.sasl.password = "some-password".into();
    let err = config.validate().unwrap_err();
    assert!(
        err.to_string().contains("username must not be empty"),
        "expected SASL username validation error, got: {err}"
    );
}

/// Vector expands no `${VAR}`, so a placeholder credential would reach the
/// broker as the literal text and every login would fail.
#[test]
fn config_validation_refuses_an_env_placeholder_in_a_credential() {
    for (side, field) in [
        ("source", "username"),
        ("source", "password"),
        ("sink", "username"),
        ("sink", "password"),
    ] {
        let mut config = full_config(None);
        let sasl = if side == "source" {
            &mut config.source.sasl
        } else {
            &mut config.sink.sasl
        };
        let value = "${KAFKA_SASL_CREDENTIAL}".to_string();
        if field == "username" {
            sasl.username = value;
        } else {
            sasl.password = value.into();
        }
        let err = config.validate().unwrap_err().to_string();
        assert!(
            err.contains(&format!("{side}.sasl.{field}")) && err.contains("placeholder"),
            "{side}.sasl.{field}: expected the placeholder refusal, got: {err}"
        );
    }
}

#[test]
fn config_validation_accepts_a_secret_dir_in_place_of_credentials() {
    let mut config = full_config(None);
    config.source.sasl.username.clear();
    config.source.sasl.password = SensitiveString::default();
    config.source.sasl.secret_dir = Some("/var/run/secrets/dfe-kafka".into());
    config
        .validate()
        .expect("a secret directory supplies both credentials");
}

#[test]
fn config_validation_refuses_a_secret_dir_beside_credentials() {
    let mut config = full_config(None);
    config.sink.sasl.secret_dir = Some("/var/run/secrets/dfe-kafka".into());
    let err = config.validate().unwrap_err().to_string();
    assert!(
        err.contains("sink.sasl.secret_dir") && err.contains("set one of them"),
        "two sources for one credential must be refused, got: {err}"
    );
}

#[test]
fn config_validation_refuses_a_relative_secret_dir() {
    let mut config = full_config(None);
    config.source.sasl.username.clear();
    config.source.sasl.password = SensitiveString::default();
    config.source.sasl.secret_dir = Some("secrets/kafka".into());
    let err = config.validate().unwrap_err().to_string();
    assert!(
        err.contains("absolute path"),
        "a relative secret_dir must be refused, got: {err}"
    );
}

/// The API takes unauthenticated requests, so on it may only bind loopback.
#[test]
fn config_validation_keeps_the_vector_api_on_loopback() {
    let mut config = full_config(None);
    config.vector.api_enabled = false;
    config.vector.api_address = "0.0.0.0:8686".into();
    config
        .validate()
        .expect("an address is not checked while the API is off");

    config.vector.api_enabled = true;
    let err = config.validate().unwrap_err().to_string();
    assert!(
        err.contains("loopback"),
        "a wildcard bind must be refused, got: {err}"
    );

    for address in ["127.0.0.1:8686", "[::1]:8686"] {
        config.vector.api_address = address.into();
        config
            .validate()
            .unwrap_or_else(|e| panic!("{address} is loopback and must pass: {e}"));
    }
}

/// A credential in `Debug` output ends up in logs and panic messages.
#[test]
fn sasl_debug_output_never_carries_the_password() {
    let config = full_config(None);
    let printed = format!("{config:?}");
    assert!(
        !printed.contains("kafka-pass"),
        "Debug printed the password: {printed}"
    );
    assert!(printed.contains("***REDACTED***"));
}

#[test]
fn config_validation_accepts_all_valid_codecs() {
    for codec in &["json", "raw_bytes", "protobuf"] {
        let mut config = full_config(None);
        config.source.decoding.codec = (*codec).into();
        config
            .validate()
            .unwrap_or_else(|e| panic!("codec '{codec}' should be valid, got: {e}"));
    }
}

#[test]
fn config_validation_accepts_all_valid_compressions() {
    for comp in &["none", "gzip", "lz4", "snappy", "zstd"] {
        let mut config = full_config(None);
        config.sink.compression = (*comp).into();
        config
            .validate()
            .unwrap_or_else(|e| panic!("compression '{comp}' should be valid, got: {e}"));
    }
}

#[test]
fn config_validation_accepts_all_valid_sasl_mechanisms() {
    for mech in &[
        "plain",
        "scram_sha_256",
        "scram_sha_512",
        "PLAIN",
        "SCRAM-SHA-256",
        "SCRAM-SHA-512",
    ] {
        let mut config = full_config(None);
        config.source.sasl.mechanism = (*mech).into();
        config.source.sasl.enabled = true;
        config.source.sasl.username = "user".into();
        config
            .validate()
            .unwrap_or_else(|e| panic!("SASL mechanism '{mech}' should be valid, got: {e}"));
    }
}

// ---------------------------------------------------------------------------
// Complex config combinations and realistic edge cases
// ---------------------------------------------------------------------------

#[test]
fn config_minimal_valid_passes_validation() {
    // The absolute minimum config that should validate
    let config = Config {
        pipeline: PipelineConfig { name: "x".into() },
        source: SourceConfig {
            brokers: vec!["b:9092".into()],
            topics: vec!["t".into()],
            group_id: "g".into(),
            ..Default::default()
        },
        sink: SinkConfig {
            brokers: vec!["b:9092".into()],
            topic: "out".into(),
            ..Default::default()
        },
        ..Default::default()
    };
    config.validate().expect("minimal config should validate");
}

#[test]
fn config_with_all_fields_populated_validates() {
    // Everything set to non-default values -- tests that maximal configs pass
    let config = Config {
        dfe_source: Some("syslog".into()),
        pipeline: PipelineConfig {
            name: "syslog-enriched".into(),
        },
        source: SourceConfig {
            brokers: vec![
                "kafka-1:9092".into(),
                "kafka-2:9092".into(),
                "kafka-3:9092".into(),
            ],
            topics: vec!["raw_land".into(), "backup_land".into()],
            group_id: "dfe-transform-vector-syslog".into(),
            decoding: DecodingConfig {
                codec: "protobuf".into(),
            },
            sasl: SaslConfig {
                enabled: true,
                mechanism: "scram_sha_256".into(),
                username: String::new(),
                password: SensitiveString::default(),
                secret_dir: Some("/var/run/secrets/dfe-kafka".into()),
            },
            tls: TlsConfig {
                enabled: true,
                trust: scalo::tls::TrustChoice::Bundle,
                ca_paths: vec!["/etc/ssl/ca.pem".into()],
                client_cert_path: Some("/etc/ssl/client.pem".into()),
                client_key_path: Some("/etc/ssl/client.key".into()),
                ..Default::default()
            },
            auto_offset_reset: "smallest".into(),
            session_timeout_ms: 45000,
            commit_interval_ms: 10000,
            drain_timeout_ms: Some(20000),
            topic_lag_metric: false,
            librdkafka_options: [("debug".into(), "consumer".into())].into(),
            transport: Transport::Bus,
            listen: "0.0.0.0:6000".into(),
            listen_tls: Some(scalo::tls::ServerTlsConfig::from_files(
                "/etc/tls/tls.crt",
                "/etc/tls/tls.key",
            )),
            allow_insecure_transport: true,
            acknowledgements: scalo::transport::AcknowledgementsConfig::new(false),
        },
        sink: SinkConfig {
            transport: Transport::Bus,
            endpoint: "https://dfe-loader:6000".into(),
            endpoint_tls: Some(scalo::tls::ClientTlsConfig::default()),
            brokers: vec!["kafka-1:9092".into()],
            topic: "enriched_load".into(),
            dlq_topic: "enriched_dlq".into(),
            key_field: ".org_id".into(),
            encoding: "raw_bytes".into(),
            compression: "lz4".into(),
            sasl: SaslConfig {
                enabled: true,
                mechanism: "plain".into(),
                username: "producer".into(),
                password: "secret".into(),
                secret_dir: None,
            },
            tls: TlsConfig {
                enabled: true,
                skip_verify: true,
                ..Default::default()
            },
            allow_insecure_transport: true,
            buffer: BufferConfig {
                buffer_type: "disk".into(),
                max_events: None,
                max_size: Some(536_870_912), // 512 MiB
                when_full: "drop_newest".into(),
            },
            batch: BatchConfig {
                max_events: 5000,
                max_bytes: Some(5_000_000),
                timeout_secs: 2,
            },
            message_timeout_ms: 120_000,
            socket_timeout_ms: 30_000,
            librdkafka_options: [("queue.buffering.max.kbytes".into(), "1048576".into())].into(),
        },
        bridge: BridgeConfig {
            to_vector: "127.0.0.1:16100".into(),
            from_vector: "127.0.0.1:16101".into(),
        },
        transforms: TransformConfig {
            dir: Some("/etc/dfe-transform-vector/transforms".into()),
            files: None,
            ..Default::default()
        },
        vector: VectorConfig {
            binary: "/opt/vector/bin/vector".into(),
            data_dir: "/var/data/vector".into(),
            api_enabled: true,
            api_address: "127.0.0.1:8686".into(),
            log_level: "debug".into(),
            version: "0.53.0".into(),
            version_check: "warn".into(),
            ..Default::default()
        },
        metrics: MetricsConfig {
            address: "0.0.0.0:9090".into(),
            vector_metrics_address: "127.0.0.1:9598".into(),
            ..Default::default()
        },
        logging: LoggingConfig {
            level: "debug".into(),
            format: "text".into(),
        },
        reload: ReloadConfig {
            enabled: true,
            poll_interval_secs: 15,
        },
        dlq: DeadLetterConfig::default(),
    };
    config
        .validate()
        .expect("fully-populated config should validate");
}

#[test]
fn config_multiple_validation_errors_reports_first() {
    // Multiple invalid fields -- verify we get a clear first error, not a confusing cascade
    let config = Config {
        pipeline: PipelineConfig {
            name: String::new(), // Invalid: empty
        },
        source: SourceConfig {
            brokers: vec![],                 // Invalid: empty
            topics: vec![],                  // Invalid: empty
            group_id: String::new(),         // Invalid: empty
            auto_offset_reset: "bad".into(), // Invalid
            ..Default::default()
        },
        sink: SinkConfig {
            brokers: vec![],
            topic: String::new(),
            encoding: "avro".into(),     // Invalid
            compression: "bzip2".into(), // Invalid
            ..Default::default()
        },
        ..Default::default()
    };
    let err = config.validate().unwrap_err();
    // First validation is pipeline.name
    assert!(
        err.to_string().contains("pipeline.name"),
        "first validation error should be pipeline.name, got: {err}"
    );
}

// ---------------------------------------------------------------------------
// Edge cases and boundary values (AI trap: happy-path overfitting)
// ---------------------------------------------------------------------------

#[test]
fn config_malformed_yaml_produces_error() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("bad.yaml");
    fs::write(&path, "{{{{not valid yaml: [[[").unwrap();

    let result = load_config(Some(path.to_str().unwrap()));
    assert!(result.is_err(), "malformed YAML should produce error");
}

#[test]
fn config_empty_file_loads_defaults() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("empty.yaml");
    fs::write(&path, "").unwrap();

    let config = load_config(Some(path.to_str().unwrap())).unwrap();
    assert_eq!(config, Config::default());
}

#[test]
fn config_unknown_nested_keys_are_ignored_and_the_rest_loads() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("extra.yaml");
    fs::write(
        &path,
        r#"
pipeline:
  name: "test"
  completely_unknown_field: 42
source:
  brokers: ["kafka:9092"]
  topics: ["t"]
  group_id: "g"
sink:
  brokers: ["kafka:9092"]
  topic: "out"
"#,
    )
    .unwrap();

    let config = load_config(Some(path.to_str().unwrap())).unwrap();
    assert_eq!(config.pipeline.name, "test");
    assert_eq!(config.sink.topic, "out");
}

#[test]
fn config_reloading_state_keeps_readiness() {
    // During hot-reload, readiness stays healthy (old config still running)
    use dfe_transform_vector::vector::Lifecycle;
    use dfe_transform_vector::vector::lifecycle::State;

    let lc = Lifecycle::new();

    // Running -> ready
    lc.set(State::Running);
    assert!(lc.state().is_ready());

    // Reloading -> still ready (critical: traffic keeps flowing during reload)
    lc.set(State::Reloading);
    assert!(
        lc.state().is_ready(),
        "Reloading state must maintain readiness -- traffic should keep flowing"
    );
}

// =========================================================================
// Kafka security floor
// =========================================================================

/// The variables `scalo::env::is_production` reads, highest priority first.
const APP_ENV_VARS: [&str; 3] = ["APP_ENV", "ENVIRONMENT", "ENV"];

/// Run `f` with `APP_ENV` set to `app_env`, or with none of the three
/// environment-name variables set.
fn with_app_env<T>(app_env: Option<&str>, f: impl FnOnce() -> T) -> T {
    // The environment is per-process, so this must exclude every concurrent
    // reader for the whole set -> run -> remove sequence.
    let _exclusive = env_write_guard();

    // SAFETY: nextest gives this test its own process, and `_exclusive` holds
    // off every guarded reader and writer of the environment besides.
    unsafe {
        for var in APP_ENV_VARS {
            std::env::remove_var(var);
        }
        if let Some(value) = app_env {
            std::env::set_var("APP_ENV", value);
        }
    }
    let result = f();
    unsafe { std::env::remove_var("APP_ENV") };
    result
}

/// Validate `config` under `app_env`, as [`with_app_env`] sets it.
fn validate_with_app_env(
    config: &Config,
    app_env: Option<&str>,
) -> dfe_transform_vector::Result<()> {
    with_app_env(app_env, || config.validate())
}

/// The SASL and TLS settings of one Kafka side of `config`.
fn side_security<'a>(
    config: &'a mut Config,
    side: &str,
) -> (&'a mut SaslConfig, &'a mut TlsConfig) {
    match side {
        "source" => (&mut config.source.sasl, &mut config.source.tls),
        _ => (&mut config.sink.sasl, &mut config.sink.tls),
    }
}

/// Assert `result` is the floor refusing `side`, carrying scalo's `reason`.
fn assert_floor_refused(result: dfe_transform_vector::Result<()>, side: &str, reason: &str) {
    let message = result
        .expect_err(&format!("{side}: the security floor must refuse this"))
        .to_string();
    assert!(
        message.contains(&format!("{side} Kafka client refused")) && message.contains(reason),
        "{side}: expected a floor refusal naming '{reason}', got: {message}"
    );
}

/// The `allow_insecure_transport` opt-in of one side of `config`.
fn side_opt_in<'a>(config: &'a mut Config, side: &str) -> &'a mut bool {
    match side {
        "source" => &mut config.source.allow_insecure_transport,
        _ => &mut config.sink.allow_insecure_transport,
    }
}

/// PLAIN sends the password itself, so without TLS it crosses the network in
/// the clear -- in development as much as in production, opted in or not.
#[test]
fn sasl_plain_without_tls_is_refused_in_every_environment() {
    for side in ["source", "sink"] {
        let mut config = full_config(None);
        let (sasl, tls) = side_security(&mut config, side);
        sasl.mechanism = "plain".into();
        tls.enabled = false;

        for allow_insecure_transport in [false, true] {
            *side_opt_in(&mut config, side) = allow_insecure_transport;
            for app_env in [None, Some("development"), Some("production")] {
                assert_floor_refused(validate_with_app_env(&config, app_env), side, "PLAIN");
            }
        }

        // The same credentials over TLS are what PLAIN is for.
        side_security(&mut config, side).1.enabled = true;
        for app_env in [None, Some("production")] {
            validate_with_app_env(&config, app_env)
                .unwrap_or_else(|e| panic!("{side}: PLAIN over SASL_SSL must pass: {e}"));
        }
    }
}

#[test]
fn tls_skip_verify_is_refused_only_in_production() {
    for side in ["source", "sink"] {
        let mut config = full_config(None);
        side_security(&mut config, side).1.skip_verify = true;

        validate_with_app_env(&config, None)
            .unwrap_or_else(|e| panic!("{side}: skip_verify outside production must pass: {e}"));
        assert_floor_refused(
            validate_with_app_env(&config, Some("production")),
            side,
            "enable.ssl.certificate.verification",
        );
    }
}

/// SCRAM without TLS runs SASL_PLAINTEXT. With neither on, the generator
/// writes no protocol and librdkafka runs PLAINTEXT. Production refuses both
/// unless the side's `allow_insecure_transport` opts in.
#[test]
fn a_transport_without_tls_is_refused_in_production() {
    for (protocol, sasl_on) in [("SASL_PLAINTEXT", true), ("PLAINTEXT", false)] {
        for side in ["source", "sink"] {
            let mut config = full_config(None);
            let (sasl, tls) = side_security(&mut config, side);
            tls.enabled = false;
            if !sasl_on {
                *sasl = SaslConfig::default();
            }

            validate_with_app_env(&config, None)
                .unwrap_or_else(|e| panic!("{side}: {protocol} outside production must pass: {e}"));
            assert_floor_refused(
                validate_with_app_env(&config, Some("production")),
                side,
                &format!("'{protocol}'"),
            );

            *side_opt_in(&mut config, side) = true;
            validate_with_app_env(&config, Some("production"))
                .unwrap_or_else(|e| panic!("{side}: {protocol} with the opt-in must pass: {e}"));
        }
    }

    validate_with_app_env(&full_config(None), Some("production"))
        .expect("SASL_SSL on both sides must pass in production");
}

/// A side on the direct transport has no Kafka client, so there is nothing
/// for the floor to judge.
#[test]
fn the_floor_skips_a_side_on_the_direct_transport() {
    let mut config = full_config(None);
    config.sink.transport = Transport::Direct;
    config.sink.tls.enabled = false;

    validate_with_app_env(&config, Some("production"))
        .expect("a direct sink carries no Kafka client for the floor to refuse");
}

/// dfe-engine and the other DFE stages name the transports `grpc` and `kafka`,
/// so a config file naming either loads as the transport it names.
#[test]
fn a_config_file_may_name_the_transport_grpc_or_kafka() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("transport.yaml");
    let load = |yaml: &str| {
        fs::write(&path, yaml).unwrap();
        // Only the file may set the transport here.
        with_vars(
            &[
                ("DFE_TRANSFORM_VECTOR_SOURCE_TRANSPORT", None),
                ("DFE_TRANSFORM_VECTOR_SINK_TRANSPORT", None),
                ("DFE_TRANSFORM_VECTOR_SOURCE__TRANSPORT", None),
                ("DFE_TRANSFORM_VECTOR_SINK__TRANSPORT", None),
            ],
            || Config::load(Some(path.to_str().unwrap())),
        )
    };

    let direct = load(
        "source:\n  transport: grpc\n  listen: 0.0.0.0:6000\nsink:\n  transport: grpc\n  endpoint: http://dfe-loader:6000\n",
    )
    .unwrap();
    assert_eq!(direct.source.transport, Transport::Direct);
    assert_eq!(direct.sink.transport, Transport::Direct);

    let bus = load(
        "source:\n  transport: kafka\n  topics: [raw]\nsink:\n  transport: kafka\n  topic: enriched\n",
    )
    .unwrap();
    assert_eq!(bus.source.transport, Transport::Bus);
    assert_eq!(bus.sink.transport, Transport::Bus);

    assert!(
        load("sink:\n  transport: tcp\n").is_err(),
        "a transport name the config does not know must fail the load"
    );
}

/// A validator reading the emitted schema must take every transport name the
/// config file reads, each for the transport the file reads it as.
#[test]
fn the_emitted_schema_lists_every_transport_name_the_file_reads() {
    let schema = serde_json::to_value(schemars::schema_for!(Config)).unwrap();
    let branches = schema["$defs"]["Transport"]["oneOf"].as_array().unwrap();
    let mut listed = Vec::new();
    for branch in branches {
        let names = branch["enum"].as_array().unwrap();
        let canonical: Transport = serde_json::from_value(names[0].clone()).unwrap();
        assert_eq!(serde_json::to_value(canonical).unwrap(), names[0]);
        for name in names {
            let read: Transport = serde_json::from_value(name.clone()).unwrap();
            assert_eq!(read, canonical, "{name} reads as another transport");
            listed.push(name.as_str().unwrap().to_string());
        }
    }
    listed.sort();
    assert_eq!(listed, ["bus", "direct", "grpc", "kafka"]);
}

/// A raw `librdkafka_options` entry that weakens the transport.
///
/// Over a big dial the derived-key check refuses it outright. With the big
/// dials off, scalo's floor refuses it in every environment.
#[test]
fn a_raw_librdkafka_security_override_that_weakens_the_transport_is_refused() {
    let mut config = full_config(None);
    config
        .sink
        .librdkafka_options
        .insert("security.protocol".into(), "SASL_PLAINTEXT".into());
    let message = validate_with_app_env(&config, None)
        .expect_err("a raw protocol under sink.tls must be refused")
        .to_string();
    assert!(
        message.contains("sink.librdkafka_options sets 'security.protocol'"),
        "{message}"
    );

    let mut config = full_config(None);
    config.sink.sasl = SaslConfig::default();
    config.sink.tls = TlsConfig::default();
    config.sink.librdkafka_options.extend([
        (
            "security.protocol".to_string(),
            "SASL_PLAINTEXT".to_string(),
        ),
        ("sasl.mechanism".to_string(), "PLAIN".to_string()),
    ]);
    for app_env in [None, Some("production")] {
        assert_floor_refused(validate_with_app_env(&config, app_env), "sink", "PLAIN");
    }
}

/// The file a user-declared Kafka component is written into.
const USER_KAFKA_FILE: &str = "10_user_kafka.yaml";

/// Assemble a config whose one transform file declares a Kafka source or sink
/// with `security` as its SASL and TLS blocks, under `app_env`.
fn assemble_user_kafka(
    section: &str,
    security: &str,
    app_env: Option<&str>,
) -> dfe_transform_vector::Result<std::path::PathBuf> {
    let component = match section {
        "sources" => "  side_feed:\n    type: kafka\n    group_id: side\n    topics: [side_land]\n",
        _ => {
            "  side_feed:\n    type: kafka\n    inputs: [dfe_source]\n    topic: side_copy\n    \
              encoding:\n      codec: json\n"
        }
    };
    let yaml = format!(
        "transforms:\n  passthrough:\n    type: remap\n    inputs: [dfe_source]\n    source: \".\"\n\
         {section}:\n{component}    bootstrap_servers: kafka-1:9093\n{security}"
    );

    let transforms_dir = TempDir::new().unwrap();
    fs::write(transforms_dir.path().join(USER_KAFKA_FILE), yaml).unwrap();
    let output = TempDir::new().unwrap();
    let config = full_config(Some(transforms_dir.path().to_string_lossy().into_owned()));

    with_app_env(app_env, || assembler::assemble(&config, output.path()))
}

/// A Kafka source or sink in a transform file would run on Vector's own client
/// with the credentials in reach, so it is refused however safe its settings.
#[test]
fn a_user_kafka_component_is_refused_in_every_environment() {
    let safe = "    sasl:\n      enabled: true\n      mechanism: SCRAM-SHA-512\n    \
                tls:\n      enabled: true\n";
    for section in ["sources", "sinks"] {
        for app_env in [None, Some("development"), Some("production")] {
            let message = assemble_user_kafka(section, safe, app_env)
                .expect_err(&format!(
                    "a user {section} block under {app_env:?} must be refused"
                ))
                .to_string();
            assert!(
                message.contains(USER_KAFKA_FILE)
                    && message.contains(&format!("top-level key '{section}'")),
                "{section} under {app_env:?}: {message}"
            );
        }
    }
}

#[test]
fn config_shutting_down_is_not_ready() {
    use dfe_transform_vector::vector::Lifecycle;
    use dfe_transform_vector::vector::lifecycle::State;

    let lc = Lifecycle::new();
    lc.set(State::ShuttingDown);
    assert!(
        !lc.state().is_ready(),
        "ShuttingDown must not be ready -- K8s should stop routing traffic"
    );
}
