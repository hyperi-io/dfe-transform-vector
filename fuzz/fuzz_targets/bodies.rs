// Project:   dfe-transform-vector
// File:      fuzz/fuzz_targets/bodies.rs
// Purpose:   Fuzz target bodies, shared by the libFuzzer bins and the stable seed smoke test
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! One function per target, each fed hostile bytes and required not to panic.
//!
//! This file uses `dfe_transform_vector` and its public dependencies only, so
//! the libFuzzer bins in `fuzz/fuzz_targets` and the stable `cargo test` in
//! `tests/integration/fuzz_seeds.rs` compile the same bodies.

use bytes::Bytes;
use dfe_transform_vector::bridge::{VECTOR_EVENT_LEVELS, as_event, decodes_within};
use dfe_transform_vector::metrics::scrape::{ExpositionMerger, ReloadCounts};
use prost::Message;
use scalo::transport::vector_compat::convert::json_to_event_wrapper;
use scalo::transport::vector_compat::proto::vector::PushEventsRequest;

/// An event the depth gate accepts must encode and decode under prost's default limit.
pub fn bridge_event(data: &[u8]) {
    let event = as_event(&Bytes::copy_from_slice(data));
    if !decodes_within(&event, VECTOR_EVENT_LEVELS) {
        return;
    }
    let request = PushEventsRequest {
        events: vec![json_to_event_wrapper(&event)],
    };
    let encoded = request.encode_to_vec();
    assert!(
        PushEventsRequest::decode(encoded.as_slice()).is_ok(),
        "an event the depth gate accepts must decode under prost's default recursion limit"
    );
}

/// Two merges on one merger, since the second sees the state the first left.
pub fn exposition_merge(data: &[u8]) {
    let Ok(text) = std::str::from_utf8(data) else {
        return;
    };
    let mut merger = ExpositionMerger::default();
    std::hint::black_box(merger.merge(text));
    std::hint::black_box(merger.merge(text));
}

pub fn reload_counts(data: &[u8]) {
    let Ok(text) = std::str::from_utf8(data) else {
        return;
    };
    std::hint::black_box(ReloadCounts::parse(text));
}
