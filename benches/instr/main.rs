// Project:   dfe-transform-vector
// File:      benches/instr/main.rs
// Purpose:   Instruction counts for the bridge's inbound record path, one workload a push
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! W1 is an inbound push of JSON records, taken through the direct-transport bridge one stage
//! further an arm. Gungraun counts each arm's N iterations in perf direct mode, and bench-harness
//! keeps setup and teardown outside the count:
//!
//! ```text
//! cargo bench --bench instr --features jemalloc -- --default-tool=perf --nocapture
//! ```

#![allow(
    missing_docs,
    clippy::missing_panics_doc,
    reason = "a bench panics to fail a run, and every panic names what failed"
)]

#[cfg(feature = "jemalloc")]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

#[cfg(target_os = "linux")]
mod sinks;
#[cfg(target_os = "linux")]
mod w1;

#[cfg(target_os = "linux")]
mod linux {
    use std::hint::black_box;
    use std::path::Path;

    use bench_harness::{Allocator, Case, Done, case, gungraun, run, teardown};
    use gungraun::{LibraryBenchmarkConfig, library_benchmark, library_benchmark_group};

    use crate::w1;

    /// The allocator this bench links, as the release build links it.
    const ALLOCATOR: Allocator = if cfg!(feature = "jemalloc") {
        Allocator::Named("jemalloc")
    } else {
        Allocator::glibc()
    };

    /// The bench target and its group as Gungraun prints them, the front of every bench key.
    const MODULE: &str = "instr::instr";

    /// The fixtures a `cargo bench` in this checkout reads.
    const CHECKOUT: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/benches/instr/fixtures");

    /// The harness's config, with each workload's label, bench function and arms.
    pub fn config() -> LibraryBenchmarkConfig {
        let workloads = [("W1", "w1_push", w1::arms())];
        bench_harness::config(ALLOCATOR, MODULE, &workloads, Path::new(CHECKOUT))
    }

    fn setup_w1(name: &str) -> Case {
        case("W1", &w1::arms(), name)
    }

    #[library_benchmark(setup = setup_w1, teardown = teardown)]
    #[bench::control_copy_batch_b100("control_copy_batch_b100")]
    #[bench::event_batch_b100("event_batch_b100")]
    #[bench::depth_batch_b100("depth_batch_b100")]
    #[bench::wrap_batch_b100("wrap_batch_b100")]
    fn w1_push(arm: Case) -> Done {
        black_box(run(arm))
    }

    library_benchmark_group!(name = instr, benchmarks = [w1_push]);
}

#[cfg(target_os = "linux")]
use bench_harness::gungraun::main;
#[cfg(target_os = "linux")]
use linux::instr;

#[cfg(target_os = "linux")]
main!(config = linux::config(), library_benchmark_groups = instr);

#[cfg(not(target_os = "linux"))]
fn main() {}
