// Project:   dfe-transform-vector
// File:      src/config/mod.rs
// Purpose:   Configuration module -- loading, generation, and assembly
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Configuration loading, YAML generation, and assembly.
//!
//! Configuration cascade (highest to lowest priority):
//!   1. CLI args (--config, --log-level, etc.)
//!   2. Environment variables (`DFE_TRANSFORM_VECTOR_*`)
//!   3. `./.env` in the working directory, never a parent's, read only when
//!      no file is named
//!   4. Config file `--config` or `DFE_TRANSFORM_VECTOR_CONFIG` names, else
//!      scalo's `settings.yaml` locations
//!   5. Hard-coded defaults

pub mod assembler;
pub mod failed;
pub mod generate;
pub mod kafka_defaults;
pub mod loader;
pub mod reload;
pub mod secrets;
pub mod staging;
pub mod transforms;
pub mod validate;
pub mod wiring;

pub use loader::{
    BatchConfig, BridgeConfig, BufferConfig, Config, DecodingConfig, LoggingConfig, MetricsConfig,
    PipelineConfig, ReloadConfig, SaslConfig, SaslMechanism, SinkConfig, SourceConfig, TlsConfig,
    TransformConfig, Transport, VectorConfig,
};
