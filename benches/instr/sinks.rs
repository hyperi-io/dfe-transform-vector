// Project:   dfe-transform-vector
// File:      benches/instr/sinks.rs
// Purpose:   The event state and the steps every workload's arms share
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! One inbound push as the bridge takes it: each record's payload sized, read as the JSON event
//! Vector's protocol carries, checked against Vector's decode depth, and wrapped as a Vector log
//! event. The gRPC hops and Vector's own transforms are outside every arm.
//!
//! Each step returns the bytes and the records it made, so teardown's sum is N times the bytes of
//! one step. The event arm returns the input's length and the later arms the events that
//! cleared their stage. Setup round-trips the wrapped events back to JSON, so a wrap that loses a
//! field fails before the count.

#![allow(
    clippy::panic,
    reason = "a bench panics to fail a run, and every panic names what failed"
)]

use bench_harness::{Arm, BatchIteration, select_all};
use bytes::Bytes;
use dfe_transform_vector::bridge::{VECTOR_EVENT_LEVELS, as_event, decodes_within, parsed_size};
use scalo::transport::vector_compat::{event_wrapper_to_json, json_to_event_wrapper};

/// What a run may take once parsed in a pod with the contract's 512 MiB limit.
const RUN_BUDGET: usize = 62 * 1024 * 1024;

/// One step through an arm's work, returning the bytes and the records it made.
pub type Step = fn(&mut Push) -> (u64, u64);

/// One arm: its name, path label, step and committed digest.
pub type ArmSpec = (&'static str, &'static str, Step, u64);

/// The arms of one workload, the control first.
pub fn arms(table: &'static [ArmSpec], n: usize, b: usize) -> Vec<Arm> {
    table
        .iter()
        .enumerate()
        .map(|(at, &(name, path, step, digest))| {
            let arm = Arm::batch(name, n, b, move || build(step, b))
                .path(path)
                .expect(digest);
            if at == 0 { arm.control() } else { arm }
        })
        .collect()
}

/// Read the fixtures, build the push, then warm one step and check the wrap round-trips.
fn build(step: Step, b: usize) -> BatchIteration {
    let lines = records("w1/events.ndjson", b);
    select_all(&lines);
    let mut push = Push::new(&lines);
    step(&mut push);
    round_trips(&push);
    Box::new(move |_| step(&mut push))
}

/// `count` lines of the fixture at `relative`, cycled in order, each without its LF.
pub fn records(relative: &str, count: usize) -> Vec<Vec<u8>> {
    let bytes = bench_harness::fixture(relative);
    let lines: Vec<&[u8]> = bytes
        .split(|&byte| byte == b'\n')
        .filter(|line| !line.is_empty())
        .collect();
    lines
        .iter()
        .cycle()
        .take(count)
        .map(|line| line.to_vec())
        .collect()
}

/// The sum teardown expects of `n` steps that each make `bytes`.
#[allow(
    dead_code,
    reason = "the unit tests call it, and cargo bench compiles them out"
)]
pub fn total(bytes: u64, n: usize) -> u64 {
    bytes * n as u64
}

/// A push's record payloads, built outside the count.
pub struct Push {
    payloads: Vec<Bytes>,
    out: Vec<Bytes>,
}

impl Push {
    /// The payloads of `lines`.
    pub fn new(lines: &[Vec<u8>]) -> Self {
        Self {
            payloads: lines.iter().cloned().map(Bytes::from).collect(),
            out: Vec::with_capacity(lines.len()),
        }
    }
}

/// The copy each arm opens with, which no bridge change touches.
pub fn copy_step(push: &mut Push) -> (u64, u64) {
    push.out.clear();
    for payload in &push.payloads {
        push.out.push(Bytes::copy_from_slice(payload));
    }
    let bytes = push.out.iter().map(|payload| payload.len() as u64).sum();
    (bytes, push.out.len() as u64)
}

/// Each payload sized against a run's budget, then read as the JSON event Vector's protocol carries.
pub fn event_step(push: &mut Push) -> (u64, u64) {
    let mut bytes = 0;
    for payload in &push.payloads {
        bytes += payload.len() as u64;
        std::hint::black_box(parsed_size(payload, RUN_BUDGET));
        std::hint::black_box(as_event(payload));
    }
    (bytes, push.payloads.len() as u64)
}

/// Each event checked against Vector's decode depth, `sent` of them within it.
pub fn depth_step(push: &mut Push) -> (u64, u64) {
    let mut sent = 0;
    for payload in &push.payloads {
        std::hint::black_box(parsed_size(payload, RUN_BUDGET));
        if decodes_within(&as_event(payload), VECTOR_EVENT_LEVELS) {
            sent += 1;
        }
    }
    (sent, sent)
}

/// Each event within the depth wrapped as a Vector log event.
pub fn wrap_step(push: &mut Push) -> (u64, u64) {
    let mut sent = 0;
    for payload in &push.payloads {
        std::hint::black_box(parsed_size(payload, RUN_BUDGET));
        let event = as_event(payload);
        if decodes_within(&event, VECTOR_EVENT_LEVELS) {
            std::hint::black_box(json_to_event_wrapper(&event));
            sent += 1;
        }
    }
    (sent, sent)
}

/// Check each payload's wrapped event reads back as the event it came from.
///
/// # Panics
///
/// When a wrap loses or changes a field, so the run never counts a wrong result.
fn round_trips(push: &Push) {
    for (at, payload) in push.payloads.iter().enumerate() {
        let event = as_event(payload);
        let back = event_wrapper_to_json(&json_to_event_wrapper(&event));
        assert!(
            back.as_ref() == Some(&event),
            "payload {at}: the wrapped event reads back as {back:?}, not {event}"
        );
    }
}
