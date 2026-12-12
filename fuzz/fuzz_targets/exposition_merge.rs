// Project:   dfe-transform-vector
// File:      fuzz/fuzz_targets/exposition_merge.rs
// Purpose:   Fuzz target for the exposition_merge body
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

#![no_main]

#[allow(dead_code)]
#[path = "bodies.rs"]
mod bodies;

libfuzzer_sys::fuzz_target!(|data: &[u8]| bodies::exposition_merge(data));
