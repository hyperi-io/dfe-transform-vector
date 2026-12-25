// Project:   dfe-transform-vector
// File:      benches/instr/w1.rs
// Purpose:   W1, an inbound push of JSON records on its way to Vector
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! One inbound push of B records, 4 JSON events, a plain text line and a JSON array cycled from
//! the fixture, taken a stage further by each arm in the order the bridge runs them. Each arm adds,
//! and drains to:
//!
//! - `control_copy_batch_b100`: a copy of each payload, which no bridge change touches. A copied record.
//! - `event_batch_b100`: each payload sized against a run's budget, then read as the JSON event
//!   Vector's protocol carries. A read event.
//! - `depth_batch_b100`: each event checked against Vector's decode depth. An admitted event.
//! - `wrap_batch_b100`: each admitted event wrapped as a Vector log event. A wrapped event.

use bench_harness::Arm;

use crate::sinks::{self, ArmSpec, copy_step, depth_step, event_step, wrap_step};

/// N: the pushes each arm counts.
const N: usize = 20_000;

/// B: the records one push carries.
const B: usize = 100;

/// Each arm's name, path, step and digest. The digest is the bytes one step makes: the payloads
/// for the copy and the read, and the events that cleared the stage for the depth check and the
/// wrap. A unit test holds each to the fixtures.
const ARMS: [ArmSpec; 4] = [
    ("control_copy_batch_b100", "control", copy_step, 15_222),
    ("event_batch_b100", "json", event_step, 15_222),
    ("depth_batch_b100", "json, depth", depth_step, 100),
    ("wrap_batch_b100", "json, depth, wrapped", wrap_step, 100),
];

/// The workload's arms.
pub fn arms() -> Vec<Arm> {
    sinks::arms(&ARMS, N, B)
}

#[cfg(test)]
mod tests {
    /// A fixture change moves an arm's bytes, and the failure names the digest to commit.
    #[test]
    fn each_arms_digest_is_one_steps_bytes_from_the_fixtures() {
        use super::{ARMS, B};
        use crate::sinks::{records, total};

        // A unit test has no config() to hand the counted process its fixtures.
        let corpus = concat!(env!("CARGO_MANIFEST_DIR"), "/benches/instr/fixtures");
        temp_env::with_var("BENCH_FIXTURES", Some(corpus), || {
            let input: u64 = records("w1/events.ndjson", B)
                .iter()
                .map(|l| l.len() as u64)
                .sum();
            // None of the fixture's records nests past Vector's decode depth.
            let expected = [input, input, B as u64, B as u64];
            for ((name, _, _, digest), bytes) in ARMS.into_iter().zip(expected) {
                let bytes = total(bytes, 1);
                assert_eq!(
                    bytes, digest,
                    "{name}: the fixtures make {bytes} bytes a step, so commit {bytes} in ARMS"
                );
            }
        });
    }
}
