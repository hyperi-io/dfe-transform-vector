// Project:   dfe-transform-vector
// File:      src/config/kafka_defaults.rs
// Purpose:   Load librdkafka defaults from central config or scalo fallback
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Central librdkafka defaults loader.
//!
//! Attempts to load profiles from `$DFE_CONFIG_DIR/shared/librdkafka.yaml`.
//! Falls back to `scalo::kafka_config` coded-in constants if the
//! file is not present. A file that is there and cannot be read or parsed
//! stops startup, through [`check_central_file`].

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::OnceLock;

use scalo::kafka_config;
use scalo::transport::kafka::{KafkaSizingConfig, SelfRegulationProfile};
use tracing::{debug, warn};

/// Parsed librdkafka profiles from the central config file.
#[derive(Debug, Default)]
struct CentralProfiles {
    consumer: BTreeMap<String, BTreeMap<String, String>>,
    producer: BTreeMap<String, BTreeMap<String, String>>,
}

/// Cached central profiles -- loaded once at first access.
static CENTRAL_PROFILES: OnceLock<Result<Option<CentralProfiles>, String>> = OnceLock::new();

/// The central librdkafka config file under `dir`. An empty `dir` is unset.
fn central_config_path(dir: Option<String>) -> Option<PathBuf> {
    dir.filter(|dir| !dir.is_empty())
        .map(|dir| PathBuf::from(dir).join("shared").join("librdkafka.yaml"))
}

/// Load and parse the central librdkafka.yaml file.
fn load_central_profiles() -> Result<Option<CentralProfiles>, String> {
    let Some(path) = central_config_path(std::env::var("DFE_CONFIG_DIR").ok()) else {
        return Ok(None);
    };
    load_profiles(&path)
}

/// The profiles in `path`, or `None` when there is no file there.
fn load_profiles(path: &Path) -> Result<Option<CentralProfiles>, String> {
    let fail = |reason: String| format!("{}: {reason}", path.display());
    if !path.try_exists().map_err(|e| fail(e.to_string()))? {
        debug!(path = %path.display(), "Central librdkafka config not found, using scalo defaults");
        return Ok(None);
    }
    let raw: serde_json::Value = scalo::yaml::from_path(path, scalo::yaml::Profile::Config)
        .map_err(|e| fail(e.to_string()))?;
    if !raw.is_null() && !raw.is_object() {
        return Err(fail(
            "not a mapping of consumer and producer profiles".into(),
        ));
    }

    let profiles = CentralProfiles {
        consumer: profiles_under(&raw, "consumer").map_err(fail)?,
        producer: profiles_under(&raw, "producer").map_err(fail)?,
    };

    debug!(
        consumer_profiles = profiles.consumer.len(),
        producer_profiles = profiles.producer.len(),
        path = %path.display(),
        "Loaded central librdkafka profiles"
    );

    Ok(Some(profiles))
}

/// The profiles that set something under `section`, which may be left out.
fn profiles_under(
    raw: &serde_json::Value,
    section: &str,
) -> Result<BTreeMap<String, BTreeMap<String, String>>, String> {
    use serde_json::Value;

    let named = match raw.get(section) {
        None | Some(Value::Null) => return Ok(BTreeMap::new()),
        Some(Value::Object(named)) => named,
        Some(_) => return Err(format!("{section} is not a mapping of profiles")),
    };
    let mut profiles = BTreeMap::new();
    for (name, settings) in named {
        match settings {
            Value::Null => {}
            Value::Object(settings) => {
                let map = parse_profile_map(settings);
                if !map.is_empty() {
                    profiles.insert(name.clone(), map);
                }
            }
            _ => return Err(format!("{section}.{name} is not a mapping of settings")),
        }
    }
    Ok(profiles)
}

/// Parse a YAML mapping of string key-value pairs into a BTreeMap.
fn parse_profile_map(
    mapping: &serde_json::Map<String, serde_json::Value>,
) -> BTreeMap<String, String> {
    let mut map = BTreeMap::new();
    for (key, v) in mapping {
        let value = match v {
            serde_json::Value::String(s) => s.clone(),
            serde_json::Value::Bool(b) => b.to_string(),
            serde_json::Value::Number(n) => n.to_string(),
            _ => continue,
        };
        map.insert(key.clone(), value);
    }
    map
}

/// Get the cached central profiles, loading on first access.
fn get_central() -> Option<&'static CentralProfiles> {
    CENTRAL_PROFILES
        .get_or_init(load_central_profiles)
        .as_ref()
        .ok()?
        .as_ref()
}

/// Refuse a central librdkafka file that is there and cannot be used.
///
/// # Errors
///
/// Returns the file's path and why it could not be read or parsed.
pub fn check_central_file() -> Result<(), String> {
    match CENTRAL_PROFILES.get_or_init(load_central_profiles) {
        Ok(_) => Ok(()),
        Err(reason) => Err(reason.clone()),
    }
}

/// Settings held as pairs, as the map scalo's `merge_librdkafka_layers` takes.
pub(super) fn profile_to_map(profile: &[(&str, &str)]) -> BTreeMap<String, String> {
    profile
        .iter()
        .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
        .collect()
}

/// Get consumer profile defaults.
///
/// Tries the central config file first (`$DFE_CONFIG_DIR/shared/librdkafka.yaml`),
/// falls back to `scalo::kafka_config` constants.
#[must_use]
pub fn consumer_profile(profile_name: &str) -> BTreeMap<String, String> {
    if let Some(central) = get_central()
        && let Some(profile) = central.consumer.get(profile_name)
    {
        return profile.clone();
    }

    // Fallback to scalo constants
    if profile_name != "production" {
        warn!(
            profile = profile_name,
            "Unknown consumer profile, using production"
        );
    }
    profile_to_map(kafka_config::CONSUMER_PRODUCTION)
}

/// Get producer profile defaults.
///
/// Tries the central config file first (`$DFE_CONFIG_DIR/shared/librdkafka.yaml`),
/// falls back to `scalo::kafka_config` constants.
#[must_use]
pub fn producer_profile(profile_name: &str) -> BTreeMap<String, String> {
    if let Some(central) = get_central()
        && let Some(profile) = central.producer.get(profile_name)
    {
        return profile.clone();
    }

    // Fallback to scalo constants
    if profile_name != "production" {
        warn!(
            profile = profile_name,
            "Unknown producer profile, using production"
        );
    }
    with_sizing(kafka_config::PRODUCER_PRODUCTION)
}

/// The batching and codec keys scalo's own producers take from `sizing`. No
/// level: `sink.compression` may pick a codec a zstd level is invalid for.
const SIZING_PRODUCER_KEYS: &[&str] = &["linger.ms", "compression.type"];

/// A scalo producer profile with the batching delay and codec of scalo's
/// throughput sizing, which scalo's profiles leave to the sizing surface.
fn with_sizing(profile: &[(&str, &str)]) -> BTreeMap<String, String> {
    let mut map = profile_to_map(profile);
    let resolved = KafkaSizingConfig {
        profile: SelfRegulationProfile::Throughput,
        ..KafkaSizingConfig::default()
    }
    .resolved_producer_map();
    for key in SIZING_PRODUCER_KEYS {
        if let Some(value) = resolved.get(*key) {
            map.insert((*key).to_string(), value.clone());
        }
    }
    map
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_empty_config_dir_names_no_central_file() {
        assert_eq!(central_config_path(Some(String::new())), None);
        assert_eq!(central_config_path(None), None);
        assert_eq!(
            central_config_path(Some("/etc/dfe".into())),
            Some(PathBuf::from("/etc/dfe/shared/librdkafka.yaml"))
        );
    }

    /// Keep a `DFE_CONFIG_DIR` in the environment out of the fallback tests.
    fn no_central_file() {
        let _ = CENTRAL_PROFILES.set(Ok(None));
    }

    #[test]
    fn fallback_consumer_production() {
        no_central_file();
        let profile = consumer_profile("production");
        assert_eq!(
            profile["partition.assignment.strategy"],
            "cooperative-sticky"
        );
        assert_eq!(profile["fetch.min.bytes"], "1048576");
        assert_eq!(profile["enable.auto.commit"], "false");
        assert_eq!(profile.len(), kafka_config::CONSUMER_PRODUCTION.len());
    }

    /// The fallback producer profile batches and compresses as the scalo
    /// producer of the throughput sizing profile does, whatever name asks.
    #[test]
    fn fallback_producer_profile_takes_scalo_sizing() {
        no_central_file();
        for name in ["production", "unknown"] {
            let profile = producer_profile(name);
            assert_eq!(profile["linger.ms"], "20", "{name}");
            assert_eq!(profile["compression.type"], "zstd", "{name}");
            assert_eq!(
                profile.len(),
                kafka_config::PRODUCER_PRODUCTION.len() + SIZING_PRODUCER_KEYS.len(),
                "{name}"
            );
        }
    }

    #[test]
    fn unknown_profile_falls_back_to_production() {
        no_central_file();
        let profile = consumer_profile("nonexistent");
        assert_eq!(
            profile["partition.assignment.strategy"],
            "cooperative-sticky"
        );
    }

    #[test]
    fn parse_profile_map_handles_types() {
        let mut mapping = serde_json::Map::new();
        mapping.insert("key1".into(), serde_json::Value::String("value1".into()));
        mapping.insert("key2".into(), serde_json::Value::Bool(true));
        mapping.insert("key3".into(), serde_json::Value::Number(42.into()));

        let map = parse_profile_map(&mapping);
        assert_eq!(map["key1"], "value1");
        assert_eq!(map["key2"], "true");
        assert_eq!(map["key3"], "42");
    }
}
