// Project:   dfe-transform-vector
// File:      src/metrics/pressure.rs
// Purpose:   Feed scalo's scaling pressure from Vector's metrics
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! What the scaling pressure reads on a Vector supervisor.
//!
//! Vector owns the Kafka consumer and the buffers, so both signals come off its
//! exporter: the records waiting on this pod's partitions and how full the
//! sink's buffer is. Memory is the pod's, read from scalo's guard.

use std::sync::Arc;
use std::time::{Duration, Instant};

use scalo::memory::MemoryGuard;
use scalo::scaling::{KAFKA_LAG_COMPONENT, ScalingComponent, ScalingPressure};
use tracing::warn;

use super::scrape::Derived;
use crate::config::Config;

/// Component fed with how full the sink's buffer is.
pub const BUFFER_COMPONENT: &str = "buffer_depth";

/// Records waiting on this pod's partitions that read as a full lag score.
const LAG_SATURATION: f64 = 100_000.0;

/// The components the app registers. Lag alone reaches 100 on the bus, so a
/// backlog held up in the transforms passes a KEDA target with the buffer empty.
#[must_use]
pub fn scaling_components(config: &Config) -> Vec<ScalingComponent> {
    if config.source.transport.is_direct() {
        return vec![ScalingComponent::new(BUFFER_COMPONENT, 1.0, 1.0)];
    }
    vec![
        ScalingComponent::new(KAFKA_LAG_COMPONENT, 1.0, LAG_SATURATION),
        ScalingComponent::new(BUFFER_COMPONENT, 0.30, 1.0),
    ]
}

/// Feeds the pressure from one exposition after another.
pub struct PressureFeed {
    pressure: Arc<ScalingPressure>,
    memory: Arc<MemoryGuard>,
    /// How often the Kafka source commits, `None` on the direct transport.
    commit_interval: Option<Duration>,
    /// When the source's received total was last read, and what it was.
    received: Option<(Instant, f64)>,
}

impl PressureFeed {
    /// A feed into `pressure`, with the lag component on the bus alone.
    #[must_use]
    pub fn new(pressure: Arc<ScalingPressure>, memory: Arc<MemoryGuard>, config: &Config) -> Self {
        let commit_interval = (!config.source.transport.is_direct())
            .then(|| Duration::from_millis(config.source.commit_interval_ms.into()));
        if commit_interval.is_some() && !config.source.topic_lag_metric {
            warn!(
                "source.topic_lag_metric is false, so Vector reports no lag and a backlog on \
                 the source topics never raises scaling_pressure"
            );
        }
        Self {
            pressure,
            memory,
            commit_interval,
            received: None,
        }
    }

    /// Feed the process's memory, which no exposition from Vector carries.
    pub fn observe_memory(&self) {
        self.pressure
            .set_memory(self.memory.current_bytes(), self.memory.limit_bytes());
    }

    /// Feed one exposition's totals, carried across Vector restarts.
    ///
    /// A healthy consumer's committed lag is what it read since the last commit,
    /// so that much comes off before the rest counts as waiting. The first
    /// exposition has no intake rate, and feeds no lag.
    pub fn observe(&mut self, derived: &Derived, now: Instant) {
        self.observe_memory();
        self.pressure
            .set_component(BUFFER_COMPONENT, derived.buffer_fill);
        let Some(commit_interval) = self.commit_interval else {
            return;
        };
        if let Some((then, received)) = self.received {
            let elapsed = now.saturating_duration_since(then).as_secs_f64();
            if elapsed > 0.0 {
                let rate = (derived.received - received).max(0.0) / elapsed;
                let uncommitted = rate * commit_interval.as_secs_f64();
                self.pressure.set_component(
                    KAFKA_LAG_COMPONENT,
                    (derived.source_lag - uncommitted).max(0.0),
                );
            }
        }
        self.received = Some((now, derived.received));
    }
}

#[cfg(test)]
mod tests {
    use scalo::memory::{MemoryGuardConfig, UsageSource};
    use scalo::scaling::ScalingPressureConfig;

    use super::*;
    use crate::config::loader::Transport;

    /// A feed on a guard that reads nothing but its own reservations, `held`
    /// per cent of its limit.
    fn feed(config: &Config, held: u64) -> (PressureFeed, Arc<ScalingPressure>) {
        const LIMIT: u64 = 1_000;
        let pressure = Arc::new(ScalingPressure::new(
            ScalingPressureConfig::default(),
            scaling_components(config),
        ));
        let memory = Arc::new(MemoryGuard::with_usage_source(
            MemoryGuardConfig {
                limit_bytes: LIMIT,
                ..MemoryGuardConfig::default()
            },
            UsageSource::Reservations,
        ));
        memory.add_bytes(LIMIT / 100 * held);
        (
            PressureFeed::new(Arc::clone(&pressure), memory, config),
            pressure,
        )
    }

    /// The memory gate closes while Vector's exporter answers nothing.
    #[test]
    fn memory_raises_the_pressure_with_no_exposition() {
        let (feed, pressure) = feed(&Config::default(), 90);
        feed.observe_memory();
        assert!((pressure.calculate() - 100.0).abs() < f64::EPSILON);
    }

    /// Two expositions 15 s apart at 20,000 records a second, so 100,000 of the
    /// uncommitted records are one default commit interval of intake.
    #[test]
    fn pressure_counts_what_waits_past_one_commit_interval_of_intake() {
        for (transport, lag, buffer_fill, memory, low, high) in [
            (Transport::Bus, 0.0, 0.0, 0, 0.0, 0.0),
            // Healthy and busy.
            (Transport::Bus, 100_000.0, 0.0, 0, 0.0, 0.0),
            (Transport::Bus, 150_000.0, 0.0, 0, 49.0, 51.0),
            (Transport::Bus, 1_000_000.0, 0.0, 0, 100.0, 100.0),
            (Transport::Bus, 100_000.0, 1.0, 0, 29.0, 31.0),
            // Past the memory gate, with nothing waiting.
            (Transport::Bus, 0.0, 0.0, 90, 100.0, 100.0),
            (Transport::Direct, 0.0, 0.0, 0, 0.0, 0.0),
            (Transport::Direct, 0.0, 1.0, 0, 100.0, 100.0),
        ] {
            let mut config = Config::default();
            config.source.transport = transport;
            let (mut feed, pressure) = feed(&config, memory);
            let start = Instant::now();
            for (seconds, received) in [(0, 0.0), (15, 300_000.0)] {
                let derived = Derived {
                    received,
                    source_lag: lag,
                    buffer_fill,
                    ..Derived::default()
                };
                feed.observe(&derived, start + Duration::from_secs(seconds));
            }

            let value = pressure.calculate();
            assert!(
                (low..=high).contains(&value),
                "{transport:?}, lag {lag}, buffer {buffer_fill}, memory {memory}: {value}"
            );
        }
    }
}
