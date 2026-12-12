// Project:   dfe-transform-vector
// File:      tests/integration/mod.rs
// Purpose:   Integration test submodule declarations
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

mod config;
mod config_env;
mod config_reach;
// A leak check has to fail the test when the container is still there, and the
// poll loop it sits after cannot express that as an assert.
#[allow(clippy::panic)]
mod container_hygiene;
mod credential_reassembly;
mod dead_letter_vrl;
mod deployment;
mod direct_transport;
mod fixtures;
mod fuzz_seeds;
mod lifecycle;
mod metrics;
mod pgo_workload;
mod reload;
mod scaling;
mod signals;
mod vector_validate;
