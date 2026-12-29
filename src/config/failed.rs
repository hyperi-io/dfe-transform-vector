// Project:   dfe-transform-vector
// File:      src/config/failed.rs
// Purpose:   Route records that fail their transform to the DLQ
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Dead letters for records a transform errors on.
//!
//! Every `remap` reroutes a failed record to its `dropped` output. A VRL
//! `abort` is rerouted there too, so a filter keeps the errors and discards the
//! aborts. One remap turns an error into scalo's DLQ entry: on the bus it
//! feeds the dead letter sink, and on the direct transport it goes back through
//! the sink to the bridge, which writes it to the DLQ.
//!
//! Nothing here applies while `dlq.enabled` is false.

use std::collections::{HashMap, HashSet};
use std::io;
use std::path::Path;
use std::sync::OnceLock;

use serde::Deserialize;
use serde_json::{Map, Value, json};
use uuid::Uuid;

use super::generate::{
    DIRECT_BATCH_MAX_BYTES, DLQ_SERVICE, DLQ_SINK_LABEL, SINK_LABEL, dead_letter_payload_cap,
    header_copy_vrl, vrl_string,
};
use super::loader::Config;
use super::secrets::write_private;
use super::transforms::LoadedTransform;
use super::wiring::WiringResult;

/// Label of the filter that keeps the transform errors and discards the aborts.
pub const FAILED_FILTER_LABEL: &str = "dfe_failed";

/// Label of the remap that writes a failed record's DLQ entry for the bus.
pub const FAILED_DLQ_LABEL: &str = "dfe_failed_dlq";

/// Label of the remap that hands a failed record back to the bridge on the
/// direct transport.
pub const FAILED_RETURN_LABEL: &str = "dfe_failed_return";

/// The key a returned record sits under, with a random suffix so no sender can
/// write a record the bridge takes for one.
static RETURNED_KEY: OnceLock<String> = OnceLock::new();

/// What [`RETURNED_KEY`] starts with, before 32 hex digits.
const RETURNED_KEY_PREFIX: &str = "_dfe_dead_letter_";

/// The file under `vector.data_dir` that keeps [`RETURNED_KEY`].
const RETURNED_KEY_FILE: &str = "dead-letter-key";

/// The longest reason a dead letter gives, in characters. A VRL error quotes
/// the whole value it failed on.
const REASON_MAX_CHARS: usize = 1024;

/// The longest topic name Kafka takes.
const TOPIC_MAX_CHARS: usize = 249;

/// The most bytes of a failed record the direct transport carries back, half a
/// sink batch so its base64 stays under what the bridge's listener takes.
const RETURNED_MAX_BYTES: u64 = DIRECT_BATCH_MAX_BYTES / 2;

/// The key in use, made here where [`keep_key`] kept none.
fn returned_key() -> &'static str {
    RETURNED_KEY.get_or_init(random_key)
}

fn random_key() -> String {
    format!("{RETURNED_KEY_PREFIX}{}", Uuid::new_v4().simple())
}

/// Keep the returned records' key in `data_dir`, beside Vector's disk buffer, so
/// a failed record still in that buffer is known after a restart.
///
/// Call it before the config is assembled, as a key already in use stays.
///
/// # Errors
///
/// The key can't be read or written, and lasts for this process alone.
pub fn keep_key(data_dir: &Path) -> io::Result<()> {
    let path = data_dir.join(RETURNED_KEY_FILE);
    let key = match std::fs::read_to_string(&path) {
        Ok(kept) if is_key(&kept) => kept,
        Ok(_) => write_key(&path)?,
        Err(e) if e.kind() == io::ErrorKind::NotFound => write_key(&path)?,
        Err(e) => return Err(e),
    };
    let _ = RETURNED_KEY.set(key);
    Ok(())
}

fn is_key(kept: &str) -> bool {
    kept.strip_prefix(RETURNED_KEY_PREFIX)
        .is_some_and(|id| id.len() == 32 && id.bytes().all(|b| b.is_ascii_hexdigit()))
}

/// Write a new key to `path`, readable by this user alone.
fn write_key(path: &Path) -> io::Result<String> {
    let key = random_key();
    write_private(path, &key)?;
    Ok(key)
}

/// The transforms that route failed records, and the input a sink gains.
#[derive(Debug, Default)]
pub struct FailedRoute {
    transforms: Map<String, Value>,
    /// The sink that takes the entries, with the component feeding it.
    feeds: Option<(&'static str, &'static str)>,
}

impl FailedRoute {
    /// Add the routing transforms and the sink input to `sink_yaml`.
    pub fn apply(self, sink_yaml: &mut Value) {
        if let Some((sink, feeder)) = self.feeds
            && let Some(Value::Array(inputs)) =
                sink_yaml.pointer_mut(&format!("/sinks/{sink}/inputs"))
        {
            inputs.push(feeder.into());
        }
        if self.transforms.is_empty() {
            return;
        }
        if let Value::Object(root) = sink_yaml
            && let Value::Object(transforms) = root.entry("transforms").or_insert_with(|| json!({}))
        {
            transforms.extend(self.transforms);
        }
    }
}

/// Route every record a `remap` errors on to the DLQ.
///
/// Rewrites the `remap` transforms' drop options and returns what the sink
/// config gains. A `remap` whose own options say what to do with a failure is
/// left as written: `drop_on_error` or `reroute_dropped` set to false, or its
/// `dropped` output read by another transform.
pub fn route(
    config: &Config,
    transforms: &mut [LoadedTransform],
    wiring: &WiringResult,
) -> FailedRoute {
    let mut route = FailedRoute::default();
    let dropped = reroute_remaps(transforms, wiring);
    if dropped.is_empty() {
        return route;
    }
    route.transforms.insert(
        FAILED_FILTER_LABEL.into(),
        json!({
            "type": "filter",
            "inputs": dropped,
            "condition": r#".metadata.dropped.reason == "error""#,
        }),
    );
    let (label, sink, program) = if config.sink.transport.is_direct() {
        (FAILED_RETURN_LABEL, SINK_LABEL, return_program(config))
    } else {
        (FAILED_DLQ_LABEL, DLQ_SINK_LABEL, entry_program(config))
    };
    route.transforms.insert(
        label.into(),
        json!({ "type": "remap", "inputs": [FAILED_FILTER_LABEL], "source": program }),
    );
    route.feeds = Some((sink, label));
    route
}

/// Set `drop_on_error` and `reroute_dropped` on each `remap` that leaves them
/// to the app, and return the `dropped` outputs to read.
fn reroute_remaps(transforms: &mut [LoadedTransform], wiring: &WiringResult) -> Vec<String> {
    let read: HashSet<&str> = wiring
        .components
        .iter()
        .flat_map(|c| c.inputs.iter().map(String::as_str))
        .collect();
    let mut dropped = Vec::new();
    for transform in transforms {
        let Some(Value::Object(components)) = transform.yaml.get_mut("transforms") else {
            continue;
        };
        for (label, component) in components {
            let Value::Object(component) = component else {
                continue;
            };
            let off = |key: &str| component.get(key).and_then(Value::as_bool) == Some(false);
            let output = format!("{label}.dropped");
            if component.get("type").and_then(Value::as_str) != Some("remap")
                || off("drop_on_error")
                || off("reroute_dropped")
                || read.contains(output.as_str())
            {
                continue;
            }
            component.insert("drop_on_error".into(), true.into());
            component.insert("reroute_dropped".into(), true.into());
            dropped.push(output);
        }
    }
    dropped
}

/// VRL that leaves a failed record's `body`, `reason`, `record` and
/// `destination`.
fn failure_vrl(config: &Config) -> String {
    let unknown = vrl_string(&config.sink.topic);
    let destination = match config.source.topics.as_slice() {
        _ if config.source.transport.is_direct() => format!("destination = {unknown}"),
        [only] if !only.starts_with('^') => format!("destination = {}", vrl_string(only)),
        // Many topics, or a `^` pattern: the record says which one it was read from.
        // A transform can have replaced the topic Vector's source wrote.
        _ => format!(
            "destination = truncate(to_string(.topic) ?? \"\", limit: {TOPIC_MAX_CHARS})\n\
             if destination == \"\" {{ destination = {unknown} }}"
        ),
    };
    format!(
        r#"{destination}
reason = "VRL runtime error: " + (to_string(.metadata.dropped.message) ?? "the transform failed")
reason = truncate(reason, limit: {REASON_MAX_CHARS}, suffix: "...")
del(.metadata.dropped)
if .metadata == {{}} {{ del(.metadata) }}
body = encode_json(.)
record = .
"#
    )
}

/// The VRL that turns a failed record into the DLQ topic's entry: the record
/// under `_json` where it is within the cap, else its head under `_raw`.
fn entry_program(config: &Config) -> String {
    let cap = dead_letter_payload_cap(&config.sink, &config.dlq.0);
    let mut program = failure_vrl(config);
    program.push_str(&format!(
        "original = length(body)\nwhole = original <= {cap}\n\
         budget = if whole {{ {cap} - original }} else {{ {cap} }}\n"
    ));
    program.push_str(&header_copy_vrl("record", "budget"));
    program.push_str(&format!(
        ". = header\n\
         .timestamp = to_unix_timestamp(now(), unit: \"milliseconds\")\n\
         .service = {service}\n\
         .reason = reason\n\
         .attempts = 0\n\
         .destination = destination\n\
         if whole {{\n  ._json = record\n}} else {{\n  \
         ._raw = encode_base64(slice!(body, 0, {cap} - header_bytes))\n  \
         ._raw_encoding = \"base64\"\n}}\n\
         if !whole {{\n  .truncated = true\n  .original_bytes = original\n}}\n\
         if length(header_dropped) > 0 {{\n  .header_dropped = header_dropped\n}}\n",
        service = vrl_string(DLQ_SERVICE),
    ));
    program
}

/// The VRL that hands a failed record back to the bridge, whose DLQ writes the
/// entry and cuts the payload to `dlq.max_payload_bytes`.
fn return_program(config: &Config) -> String {
    let mut program = failure_vrl(config);
    program.push_str(&format!(
        "original = length(body)\n\
         if original > {RETURNED_MAX_BYTES} {{\n  \
         reason = reason + \" (cut from \" + to_string(original) + \" bytes)\"\n  \
         body = slice!(body, 0, {RETURNED_MAX_BYTES})\n}}\n\
         . = {{{key}: {{\"reason\": reason, \"destination\": destination, \
         \"body\": encode_base64(body)}}}}\n",
        key = vrl_string(returned_key()),
    ));
    program
}

/// A failed record as it comes back from Vector on the direct transport.
#[derive(Debug, Deserialize)]
pub struct Returned {
    /// Why the record failed.
    pub reason: String,
    /// Where the record was headed.
    pub destination: String,
    /// The record's bytes, base64.
    pub body: String,
}

/// The dead letter `payload` carries, or `None` for a record to deliver.
#[must_use]
pub fn returned(payload: &[u8]) -> Option<Returned> {
    let key = returned_key();
    // Spares every delivered record a parse.
    if !payload.strip_prefix(b"{\"")?.starts_with(key.as_bytes()) {
        return None;
    }
    let mut record: HashMap<String, Returned> = serde_json::from_slice(payload).ok()?;
    record.remove(key)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::wiring::{auto_wire, extract_components};

    fn transform(yaml: &str) -> LoadedTransform {
        LoadedTransform {
            path: "test.yaml".into(),
            yaml: scalo::yaml::from_str(yaml, "test.yaml", scalo::yaml::Profile::Config)
                .expect("test transform"),
        }
    }

    /// Each `remap` reroutes its failures unless its own options say otherwise.
    #[test]
    fn a_remap_reroutes_its_failures_unless_it_says_what_to_do_with_them() {
        for (options, rerouted) in [
            ("", true),
            ("    drop_on_error: true\n", true),
            ("    reroute_dropped: true\n", true),
            ("    drop_on_abort: false\n", true),
            ("    drop_on_error: false\n", false),
            ("    reroute_dropped: false\n", false),
        ] {
            let mut transforms = vec![transform(&format!(
                "transforms:\n  step:\n    type: remap\n    source: '.x = 1'\n{options}"
            ))];
            let wiring =
                auto_wire(extract_components(&transforms).expect("components")).expect("wiring");

            let dropped = reroute_remaps(&mut transforms, &wiring);

            let step = &transforms[0].yaml["transforms"]["step"];
            assert_eq!(!dropped.is_empty(), rerouted, "{options:?}: {dropped:?}");
            assert_eq!(
                step["reroute_dropped"] == true && step["drop_on_error"] == true,
                rerouted,
                "{options:?}: {step}"
            );
        }
    }

    #[test]
    fn a_remap_whose_dropped_output_is_read_keeps_it() {
        let mut transforms = vec![transform(
            "transforms:\n  step:\n    type: remap\n    reroute_dropped: true\n    \
             source: '.x = 1'\n  audit:\n    type: remap\n    inputs: [\"step.dropped\"]\n    \
             source: '.y = 1'\n",
        )];
        let wiring =
            auto_wire(extract_components(&transforms).expect("components")).expect("wiring");

        assert_eq!(reroute_remaps(&mut transforms, &wiring), ["audit.dropped"]);
    }

    #[test]
    fn only_a_record_under_the_kept_key_is_a_returned_dead_letter() {
        const LETTER: &str = r#"{"reason":"why","destination":"t","body":"aGk="}"#;
        let ours = format!(r#"{{"{}":{LETTER}}}"#, returned_key());
        assert_eq!(
            returned(ours.as_bytes()).map(|l| l.reason).as_deref(),
            Some("why")
        );
        let guessed = "0".repeat(32);
        for delivered in [
            r#"{"id":"e1"}"#.to_string(),
            format!(r#"{{"_dfe_dead_letter":{LETTER}}}"#),
            format!(r#"{{"_dfe_dead_letter_{guessed}":{LETTER}}}"#),
            "not json".to_string(),
        ] {
            assert!(returned(delivered.as_bytes()).is_none(), "{delivered}");
        }
    }

    #[test]
    fn the_key_is_kept_beside_the_buffer_and_a_damaged_one_replaced() {
        use std::os::unix::fs::PermissionsExt as _;

        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join(RETURNED_KEY_FILE);
        std::fs::write(&path, "_dfe_dead_letter_cut").expect("a cut key");

        keep_key(dir.path()).expect("the key is written");
        let kept = std::fs::read_to_string(&path).expect("the kept key");
        assert!(is_key(&kept), "{kept}");
        assert_eq!(returned_key(), kept);

        keep_key(dir.path()).expect("the key is read");
        assert_eq!(std::fs::read_to_string(&path).expect("the kept key"), kept);
        assert!(keep_key(&dir.path().join("missing")).is_err());

        std::fs::remove_file(&path).expect("remove the key");
        keep_key(dir.path()).expect("a new key is written");
        let mode = std::fs::metadata(&path)
            .expect("metadata")
            .permissions()
            .mode();
        assert_eq!(mode & 0o777, 0o600);
    }

    #[test]
    fn a_new_key_replaces_the_old_one_whole_and_is_synced_into_its_folder() {
        use std::os::unix::fs::PermissionsExt as _;

        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join(RETURNED_KEY_FILE);
        let staged = dir.path().join(format!("{RETURNED_KEY_FILE}.new"));
        let set_mode = |mode: u32| {
            std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(mode))
                .expect("set the folder's mode");
        };
        std::fs::write(&path, "_dfe_dead_letter_cut").expect("a cut key");

        std::fs::create_dir(&staged).expect("a folder at the staged name");
        assert!(write_key(&path).is_err());
        let old = std::fs::read_to_string(&path).expect("the old file");
        assert_eq!(old, "_dfe_dead_letter_cut");
        std::fs::remove_dir(&staged).expect("free the staged name");

        // Write and search only, so the folder can't be opened to sync it.
        set_mode(0o300);
        let opens = std::fs::File::open(dir.path()).is_ok();
        let kept = write_key(&path);
        set_mode(0o700);
        assert_eq!(kept.is_err(), !opens, "{:?}", kept.err());
    }
}
