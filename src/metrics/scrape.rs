// Project:   dfe-transform-vector
// File:      src/metrics/scrape.rs
// Purpose:   Scrape Vector's prometheus_exporter and merge it into the scalo registry
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Merge Vector's `internal_metrics` into the scalo registry.
//!
//! Vector exports its own counters through a `prometheus_exporter` sink on
//! `metrics.vector_metrics_address`. Nothing scraped that address, so
//! `vector_*` reached neither `/metrics` nor the OTLP push, and the wrapper's
//! own throughput counters read 0 while events flowed.
//!
//! This module closes that: a background task GETs the exporter on scalo's
//! metrics interval, parses the text exposition, and re-registers every sample
//! on the global `metrics` recorder that scalo's `MetricsManager` owns. From
//! there `vector_*` rides the normal app path -- the `/metrics` scrape and the
//! OTLP push both carry it, with the platform namespace and labels scalo
//! applies to every other metric.
//!
//! A component Vector drops stops being scraped, so its gauges are zeroed once
//! they have gone unseen for `metrics.vector_metrics_expiry_ticks` ticks, and
//! its counters forgotten after an hour. The merger tracks at most 50,000
//! series.

use std::collections::{BTreeMap, HashMap};
use std::hash::{BuildHasher, Hash, Hasher};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use metrics::Label;
use scalo::grippo::format::prometheus::{PrometheusLine, PrometheusReader};
use scalo::grippo::parse::FieldBuffers;
use scalo::transport::DEAD_LETTER_REJECTED;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tracing::{debug, info, warn};

use super::pressure::PressureFeed;
use super::{TOO_LARGE, WrapperMetrics, count_dropped_dead_letters};
use crate::config::failed::{FAILED_FILTER_LABEL, FAILED_RETURN_LABEL};
use crate::config::generate::{DLQ_SINK_LABEL, SINK_LABEL, SIZE_CAP_LABEL, SOURCE_LABEL};

/// Vector's per-component counter of events read in.
const VECTOR_RECEIVED: &str = "vector_component_received_events_total";

/// Vector's per-component counter of events emitted.
const VECTOR_SENT: &str = "vector_component_sent_events_total";

/// Vector's per-component counter of events dropped, on purpose or not.
const VECTOR_DISCARDED: &str = "vector_component_discarded_events_total";

/// Vector's per-component counter of errors.
const VECTOR_ERRORS: &str = "vector_component_errors_total";

/// Vector label naming the pipeline component a sample belongs to.
const COMPONENT_ID: &str = "component_id";

/// Vector label naming the sink a buffer belongs to.
const BUFFER_ID: &str = "buffer_id";

/// Vector's per-partition gauge of the records a consumer has not committed.
const VECTOR_LAG: &str = "vector_kafka_consumer_lag";

/// The size and capacity gauges of Vector's sink buffers: a memory buffer is
/// capped in events, a disk buffer in bytes.
const VECTOR_BUFFER_EVENTS: &str = "vector_buffer_size_events";
const VECTOR_BUFFER_MAX_EVENTS: &str = "vector_buffer_max_size_events";
const VECTOR_BUFFER_BYTES: &str = "vector_buffer_size_bytes";
const VECTOR_BUFFER_MAX_BYTES: &str = "vector_buffer_max_size_bytes";

/// Vector's counter of config reloads it applied.
const VECTOR_RELOADED: &str = "vector_reloaded_total";

/// Label on `vector_component_errors_total` naming what failed.
const ERROR_CODE: &str = "error_code";

/// Label Vector adds to a refused reload's error, naming why.
const REASON: &str = "reason";

/// The `error_code` values Vector counts a reload it did not apply under.
const RELOAD_ERROR_CODES: [&str; 3] = ["reload", "config_load", "recovery"];

/// Connect timeout for one scrape.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(2);

/// Read timeout for one scrape.
const READ_TIMEOUT: Duration = Duration::from_secs(5);

/// Cap on one exposition, headers included.
///
/// `READ_TIMEOUT` bounds how long a scrape may take, not how much it may
/// return. Vector's own exposition is well under a megabyte. Anything past
/// this cap is a runaway exporter, not metrics.
const MAX_EXPOSITION_BYTES: u64 = 4 * 1024 * 1024;

/// Ticks a merged gauge may go unseen before it is zeroed.
pub const DEFAULT_EXPIRY_TICKS: u32 = 4;

/// Ticks a merged counter may go unseen before the merger forgets it: on the
/// default 15 s metrics interval an hour, far past any Vector restart, whose
/// carried total the counter must keep.
const COUNTER_EXPIRY_TICKS: u32 = 240;

/// The most series the merger tracks at once. Vector's own exposition is a few
/// thousand, so this bounds label churn rather than a working pipeline.
const MAX_SERIES: usize = 50_000;

/// Minimum gap between unreachable-exporter WARN lines.
///
/// A crash-looping Vector is unreachable on every tick, so the first failure
/// warns and the rest only bump the counter until this elapses.
const WARN_EVERY: Duration = Duration::from_secs(300);

/// Throughput totals lifted out of one exposition.
#[derive(Debug, Default, PartialEq)]
pub struct Derived {
    /// `vector_component_received_events_total` on the wrapper's source.
    pub received: f64,
    /// `vector_component_sent_events_total` on the wrapper's sink.
    pub sent: f64,
    /// `vector_component_received_events_total` on the wrapper's sink: what it
    /// has taken on, delivered or not.
    pub sink_received: f64,
    /// `vector_component_discarded_events_total` on the wrapper's sink: records
    /// it rejected and dropped.
    pub sink_discarded: f64,
    /// `vector_component_errors_total` on the wrapper's sink.
    pub sink_errors: f64,
    /// `vector_component_discarded_events_total` on the size cap: records over
    /// the producer's ceiling, dropped there while `dlq.enabled` is false.
    pub oversize: f64,
    /// `vector_component_sent_events_total` on the dead letter sink: the dead
    /// letters the DLQ topic holds.
    pub dead_lettered: f64,
    /// `vector_component_discarded_events_total` on the dead letter sink:
    /// dead letters the broker refused for good.
    pub dlq_discarded: f64,
    /// `vector_component_received_events_total` on the direct transport's
    /// return remap: failed records the sink carries back to the DLQ.
    pub returned: f64,
    /// `vector_component_discarded_events_total` on the failed-record filter:
    /// records a transform aborted.
    pub aborted: f64,
    /// `vector_kafka_consumer_lag` on the wrapper's source, summed over the
    /// partitions that report one.
    pub source_lag: f64,
    /// How full the sink's buffer is, from 0 to 1.
    pub buffer_fill: f64,
}

/// The sink buffer's size and capacity, by events and by bytes.
#[derive(Debug, Default)]
struct SinkBuffer {
    events: f64,
    max_events: f64,
    bytes: f64,
    max_bytes: f64,
}

impl SinkBuffer {
    /// The fuller of the two, 0 where Vector reports no capacity.
    fn fill(&self) -> f64 {
        let ratio = |used: f64, max: f64| if max > 0.0 { used / max } else { 0.0 };
        ratio(self.events, self.max_events)
            .max(ratio(self.bytes, self.max_bytes))
            .min(1.0)
    }
}

impl Derived {
    /// Records a broker refused for good, on the sink or the dead letter sink.
    #[must_use]
    pub fn refused(&self) -> f64 {
        self.sink_discarded + self.dlq_discarded
    }

    /// Records the pipeline lost after taking them in: refused by a broker, or
    /// over the ceiling and not dead-lettered.
    #[must_use]
    pub fn rejected(&self) -> f64 {
        self.refused() + self.oversize
    }

    /// Records the sink delivered to the next stage.
    #[must_use]
    pub fn delivered(&self) -> f64 {
        (self.sent - self.returned).max(0.0)
    }

    /// Records the sink has taken on and neither delivered nor dropped.
    #[must_use]
    pub fn outstanding(&self) -> f64 {
        (self.sink_received - self.sent - self.sink_discarded).max(0.0)
    }
}

/// Fetch the exposition from Vector's `prometheus_exporter`.
///
/// Raw HTTP/1.1 over TCP: the request is one line and the response is read to
/// EOF under `Connection: close`. scalo's `HttpClient` is no substitute: it
/// reads `HTTP_PROXY`, so with one set it sends this loopback GET to the proxy
/// and every scrape fails.
///
/// # Errors
///
/// Returns the reason the exporter could not be read -- connect refused,
/// timeout, a non-200 status, or a body past the 4 MiB cap.
pub async fn fetch_exposition(address: &str) -> Result<String, String> {
    let mut stream = tokio::time::timeout(CONNECT_TIMEOUT, TcpStream::connect(address))
        .await
        .map_err(|_| format!("connect to {address} timed out"))?
        .map_err(|e| format!("connect to {address} failed: {e}"))?;

    let request = format!("GET /metrics HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\n\r\n");
    stream
        .write_all(request.as_bytes())
        .await
        .map_err(|e| format!("write to {address} failed: {e}"))?;

    // One byte past the cap, so a body that fills it is still distinguishable
    // from one that overran it.
    let mut capped = (&mut stream).take(MAX_EXPOSITION_BYTES + 1);
    let mut raw = Vec::new();
    tokio::time::timeout(READ_TIMEOUT, capped.read_to_end(&mut raw))
        .await
        .map_err(|_| format!("read from {address} timed out"))?
        .map_err(|e| format!("read from {address} failed: {e}"))?;

    if raw.len() as u64 > MAX_EXPOSITION_BYTES {
        // Merging a truncated exposition would publish a partial registry as if
        // it were the whole one, so the scrape fails instead.
        return Err(format!(
            "{address} returned more than {MAX_EXPOSITION_BYTES} bytes"
        ));
    }

    let response =
        String::from_utf8(raw).map_err(|_| format!("{address} returned a non-UTF-8 exposition"))?;

    let status = response.lines().next().unwrap_or_default();
    if !status.contains(" 200") {
        return Err(format!("{address} answered {status}"));
    }

    response
        .split_once("\r\n\r\n")
        .map(|(_, body)| body.to_string())
        .ok_or_else(|| format!("{address} returned a response with no body"))
}

/// One sample line of an exposition.
struct Sample<'a> {
    /// The metric name as written, a histogram's `_bucket`, `_sum` and `_count`
    /// suffixes included.
    name: &'a str,
    /// The type of the family the last `# TYPE` line named, when this sample
    /// belongs to it.
    kind: Option<&'a str>,
    /// The labels, sorted so a series keeps one registry key across ticks.
    labels: &'a [(&'a str, &'a str)],
    /// The sample's value.
    value: f64,
}

impl<'a> Sample<'a> {
    /// The value of the label `key`.
    fn label(&self, key: &str) -> Option<&'a str> {
        self.labels.iter().find(|(k, _)| *k == key).map(|(_, v)| *v)
    }

    /// Whether the sample is a total Vector counts, or has no type to say it is
    /// not: what the derived totals and the reload counts read.
    fn is_total(&self) -> bool {
        matches!(self.kind, None | Some("counter" | "untyped" | "unknown"))
    }

    /// Whether the sample merges as a counter. A counter's type says so and a
    /// gauge's says not. A histogram's buckets are cumulative counts. Every
    /// other sample reads by its name: a total or a count is a counter, and the
    /// rest a gauge, so a fractional `_sum` keeps its precision.
    fn is_counter(&self) -> bool {
        match self.kind {
            Some("counter") => true,
            Some("gauge") => false,
            Some("histogram") if self.name.ends_with("_bucket") => true,
            _ => self.name.ends_with("_total") || self.name.ends_with("_count"),
        }
    }
}

/// What reading an exposition found.
#[derive(Debug, Default, Clone, Copy)]
struct Reading {
    /// Samples read.
    samples: usize,
    /// Lines that did not parse and were skipped.
    skipped: usize,
}

/// Read every sample in `text` and hand each to `visit`.
///
/// A line that does not parse is skipped, so an odd line costs its own sample
/// and not the exposition. `buffers` keep their allocations from one call to
/// the next.
fn read_samples(
    text: &str,
    buffers: &mut FieldBuffers,
    mut visit: impl FnMut(&Sample<'_>),
) -> Reading {
    let mut reader = PrometheusReader::new();
    let mut fields = std::mem::take(buffers).open_str(text);
    let mut read = Reading::default();
    for line in text.lines() {
        fields.clear();
        match reader.line(line.as_bytes(), &mut fields) {
            Ok(PrometheusLine::Sample(_)) => {}
            Ok(_) => continue,
            Err(_) => {
                read.skipped += 1;
                continue;
            }
        }

        let (mut name, mut kind, mut value) = (None, None, None);
        let mut labels: Vec<(&str, &str)> = Vec::new();
        for i in 0..fields.len() {
            let (Some(field), Some(bytes)) = (fields.name_at(i), fields.bytes_at(i)) else {
                continue;
            };
            let Ok(written) = std::str::from_utf8(bytes) else {
                continue;
            };
            match field {
                "name" => name = name.or(Some(written)),
                "type" => kind = Some(written),
                "value" => value = value.or_else(|| written.parse::<f64>().ok()),
                _ => {
                    if let Some(label) = field.strip_prefix("labels.") {
                        labels.push((label, written));
                    }
                }
            }
        }
        let (Some(name), Some(value)) = (name, value) else {
            read.skipped += 1;
            continue;
        };
        labels.sort_unstable();
        visit(&Sample {
            name,
            kind,
            labels: &labels,
            value,
        });
        read.samples += 1;
    }
    *buffers = fields.close();
    read
}

/// One Vector running total carried across Vector restarts.
///
/// A total that falls is a restarted Vector counting from zero, so the total it
/// had reached becomes a base the new count adds to. Without it a counter stays
/// flat after a restart until the new count passes the old one.
#[derive(Debug, Default, Clone, Copy)]
struct Rebased {
    /// The raw total at the last exposition.
    last: f64,
    /// What every earlier Vector process counted.
    base: f64,
}

impl Rebased {
    /// The pod-lifetime total for this exposition's raw `total`.
    ///
    /// Zero says nothing -- an exposition that did not parse, a series not yet
    /// reported -- so it leaves the state alone. A restart still shows at the
    /// first non-zero total below the last.
    fn lifetime(&mut self, total: f64) -> f64 {
        if total <= 0.0 {
            return self.base + self.last;
        }
        if total < self.last {
            self.base += self.last;
        }
        self.last = total;
        self.base + total
    }

    /// The process counting this total was replaced: everything it counted
    /// joins the base, and the next total starts from zero.
    fn restart(&mut self) {
        self.base += self.last;
        self.last = 0.0;
    }
}

/// [`Derived`] carried across Vector restarts, for the counters the app
/// publishes.
///
/// The per-process totals stay as they are for [`SinkProgress`] and
/// [`DeadLetterDrops`], which detect a restart themselves.
#[derive(Debug, Default)]
pub struct LifetimeTotals {
    received: Rebased,
    sent: Rebased,
    sink_received: Rebased,
    sink_discarded: Rebased,
    sink_errors: Rebased,
    oversize: Rebased,
    dead_lettered: Rebased,
    dlq_discarded: Rebased,
    returned: Rebased,
    aborted: Rebased,
}

impl LifetimeTotals {
    /// Vector was restarted: the next totals are a new process's.
    pub fn restarted(&mut self) {
        for total in [
            &mut self.received,
            &mut self.sent,
            &mut self.sink_received,
            &mut self.sink_discarded,
            &mut self.sink_errors,
            &mut self.oversize,
            &mut self.dead_lettered,
            &mut self.dlq_discarded,
            &mut self.returned,
            &mut self.aborted,
        ] {
            total.restart();
        }
    }

    /// `derived`'s totals as counted since the pod started.
    pub fn carry(&mut self, derived: &Derived) -> Derived {
        Derived {
            received: self.received.lifetime(derived.received),
            sent: self.sent.lifetime(derived.sent),
            sink_received: self.sink_received.lifetime(derived.sink_received),
            sink_discarded: self.sink_discarded.lifetime(derived.sink_discarded),
            sink_errors: self.sink_errors.lifetime(derived.sink_errors),
            oversize: self.oversize.lifetime(derived.oversize),
            dead_lettered: self.dead_lettered.lifetime(derived.dead_lettered),
            dlq_discarded: self.dlq_discarded.lifetime(derived.dlq_discarded),
            returned: self.returned.lifetime(derived.returned),
            aborted: self.aborted.lifetime(derived.aborted),
            source_lag: derived.source_lag,
            buffer_fill: derived.buffer_fill,
        }
    }
}

/// The handle a merged series was registered on.
enum Handle {
    Counter(metrics::Counter),
    Gauge(metrics::Gauge),
}

/// One merged series: its handle, the key it was registered under, and how many
/// ticks since Vector last reported it.
struct Tracked {
    name: String,
    labels: Vec<Label>,
    handle: Handle,
    unseen: u32,
    /// The counter's total across Vector restarts. Unused for a gauge.
    total: Rebased,
}

impl Tracked {
    /// Confirm the entry really is this series, so a hash collision cannot hand
    /// one series another's handle.
    fn matches(&self, name: &str, pairs: &[(&str, &str)]) -> bool {
        self.name == name
            && self.labels.len() == pairs.len()
            && self
                .labels
                .iter()
                .zip(pairs)
                .all(|(l, (k, v))| l.key() == *k && l.value() == *v)
    }
}

/// Merges expositions onto the global recorder, tick after tick.
///
/// Carries the state one scrape cannot: the parse buffers, and the series
/// already registered. A cached series costs a hash and an atomic store per
/// tick -- the name and labels are built once, at first sight.
pub struct ExpositionMerger {
    /// Reused across ticks, so a parse allocates only for a larger exposition.
    buffers: FieldBuffers,
    /// Merged series by hash of name plus sorted labels.
    series: HashMap<u64, Tracked>,
    expiry_ticks: u32,
    /// The ceiling on `series`. A series past it is not merged.
    max_series: usize,
    /// Whether the ceiling has turned a series away since the last time it
    /// had room, so the warning logs once per episode.
    at_ceiling: bool,
}

impl Default for ExpositionMerger {
    fn default() -> Self {
        Self::new(DEFAULT_EXPIRY_TICKS)
    }
}

impl ExpositionMerger {
    /// A merger that zeroes a gauge after `expiry_ticks` ticks without it.
    #[must_use]
    pub fn new(expiry_ticks: u32) -> Self {
        Self {
            buffers: FieldBuffers::new(),
            series: HashMap::new(),
            expiry_ticks,
            max_series: MAX_SERIES,
            at_ceiling: false,
        }
    }

    /// Register every sample in `text` on the global recorder.
    ///
    /// Returns the throughput totals the derived app counters are built from.
    /// A line that does not parse is skipped and logged at debug.
    ///
    /// A histogram arrives pre-aggregated, and the metrics crate's Histogram
    /// takes observations, not buckets -- replaying them would re-bucket the
    /// data through scalo's own summary and change the numbers. Each cumulative
    /// bucket is republished as a counter instead, which round-trips the
    /// exposition unchanged.
    pub fn merge(&mut self, text: &str) -> Derived {
        self.tick();

        let mut derived = Derived::default();
        let mut sink_buffer = SinkBuffer::default();
        let mut buffers = std::mem::take(&mut self.buffers);
        let read = read_samples(text, &mut buffers, |sample| {
            if sample.label(BUFFER_ID) == Some(SINK_LABEL) {
                match sample.name {
                    VECTOR_BUFFER_EVENTS => sink_buffer.events += sample.value,
                    VECTOR_BUFFER_MAX_EVENTS => sink_buffer.max_events += sample.value,
                    VECTOR_BUFFER_BYTES => sink_buffer.bytes += sample.value,
                    VECTOR_BUFFER_MAX_BYTES => sink_buffer.max_bytes += sample.value,
                    _ => {}
                }
            }
            // librdkafka reports -1 for a partition it has no lag for.
            if sample.name == VECTOR_LAG && sample.label(COMPONENT_ID) == Some(SOURCE_LABEL) {
                derived.source_lag += sample.value.max(0.0);
            }
            if sample.is_total() {
                let v = sample.value;
                match (sample.name, sample.label(COMPONENT_ID)) {
                    (VECTOR_RECEIVED, Some(SOURCE_LABEL)) => derived.received += v,
                    (VECTOR_SENT, Some(SINK_LABEL)) => derived.sent += v,
                    (VECTOR_RECEIVED, Some(SINK_LABEL)) => derived.sink_received += v,
                    (VECTOR_DISCARDED, Some(SINK_LABEL)) => derived.sink_discarded += v,
                    (VECTOR_ERRORS, Some(SINK_LABEL)) => derived.sink_errors += v,
                    (VECTOR_DISCARDED, Some(SIZE_CAP_LABEL)) => derived.oversize += v,
                    (VECTOR_SENT, Some(DLQ_SINK_LABEL)) => derived.dead_lettered += v,
                    (VECTOR_DISCARDED, Some(DLQ_SINK_LABEL)) => derived.dlq_discarded += v,
                    (VECTOR_RECEIVED, Some(FAILED_RETURN_LABEL)) => derived.returned += v,
                    (VECTOR_DISCARDED, Some(FAILED_FILTER_LABEL)) => derived.aborted += v,
                    _ => {}
                }
            }

            if sample.is_counter() {
                self.counter(sample.name, sample.labels, sample.value);
            } else {
                self.gauge(sample.name, sample.labels, sample.value);
            }
        });
        self.buffers = buffers;
        if read.skipped > 0 {
            debug!(
                skipped = read.skipped,
                samples = read.samples,
                "lines of Vector's exposition did not parse and were skipped"
            );
        }

        self.expire();
        derived.buffer_fill = sink_buffer.fill();
        derived
    }

    /// Vector was restarted: every counter's next total is a new process's,
    /// even one that has already passed the old total.
    pub fn restarted(&mut self) {
        for tracked in self.series.values_mut() {
            tracked.total.restart();
        }
    }

    /// Age every series by one tick with no exposition to match it, so a scrape
    /// that never lands expires its gauges the same way a dropped component does.
    pub fn age(&mut self) {
        self.tick();
        self.expire();
    }

    /// One tick older, before this exposition marks what it carries as seen.
    fn tick(&mut self) {
        for tracked in self.series.values_mut() {
            tracked.unseen = tracked.unseen.saturating_add(1);
        }
    }

    /// Hash of one series: its name and its sorted labels.
    fn series_hash(&self, name: &str, pairs: &[(&str, &str)]) -> u64 {
        let mut hasher = self.series.hasher().build_hasher();
        name.hash(&mut hasher);
        pairs.hash(&mut hasher);
        hasher.finish()
    }

    /// Set a counter to Vector's `total` carried across Vector restarts,
    /// registering the series on first sight.
    fn counter(&mut self, name: &str, pairs: &[(&str, &str)], total: f64) {
        let series = self.series_hash(name, pairs);
        if let Some(tracked) = self.series.get_mut(&series)
            && tracked.matches(name, pairs)
            && let Handle::Counter(c) = &tracked.handle
        {
            c.absolute(to_u64(tracked.total.lifetime(total)));
            tracked.unseen = 0;
            return;
        }

        if !self.has_room(name) {
            return;
        }
        let labels = to_labels(pairs);
        let handle = metrics::counter!(name.to_string(), labels.clone());
        let mut carried = Rebased::default();
        handle.absolute(to_u64(carried.lifetime(total)));
        self.track(series, name, labels, Handle::Counter(handle), carried);
    }

    /// Set a gauge to `value`, registering the series on first sight.
    fn gauge(&mut self, name: &str, pairs: &[(&str, &str)], value: f64) {
        let series = self.series_hash(name, pairs);
        if let Some(tracked) = self.series.get_mut(&series)
            && tracked.matches(name, pairs)
            && let Handle::Gauge(g) = &tracked.handle
        {
            g.set(value);
            tracked.unseen = 0;
            return;
        }

        if !self.has_room(name) {
            return;
        }
        let labels = to_labels(pairs);
        let handle = metrics::gauge!(name.to_string(), labels.clone());
        handle.set(value);
        self.track(
            series,
            name,
            labels,
            Handle::Gauge(handle),
            Rebased::default(),
        );
    }

    /// Whether a new series fits under the ceiling, warning once when the
    /// ceiling first turns one away.
    fn has_room(&mut self, name: &str) -> bool {
        if self.series.len() < self.max_series {
            self.at_ceiling = false;
            return true;
        }
        if !self.at_ceiling {
            self.at_ceiling = true;
            warn!(
                series = self.series.len(),
                metric = name,
                "Vector reports more series than the merger tracks; new ones are not merged"
            );
        }
        false
    }

    fn track(
        &mut self,
        series: u64,
        name: &str,
        labels: Vec<Label>,
        handle: Handle,
        total: Rebased,
    ) {
        self.series.insert(
            series,
            Tracked {
                name: name.to_string(),
                labels,
                handle,
                unseen: 0,
                total,
            },
        );
    }

    /// Drop every gauge unseen for `expiry_ticks`, zeroing it, and every
    /// counter unseen for [`COUNTER_EXPIRY_TICKS`].
    ///
    /// Zeroed rather than unregistered: the facade hands out handles, not a
    /// registry, and a utilisation gauge frozen at its last value reads as a
    /// component that is still busy. A counter is kept far longer, flat,
    /// because a flat counter already rates to zero and its carried total must
    /// outlast a Vector restart. The exporter keeps both series either way.
    fn expire(&mut self) {
        let limit = self.expiry_ticks;
        let counter_limit = COUNTER_EXPIRY_TICKS.max(limit);
        self.series.retain(|_, tracked| match &tracked.handle {
            Handle::Counter(_) => tracked.unseen < counter_limit,
            Handle::Gauge(g) => {
                if tracked.unseen < limit {
                    return true;
                }
                g.set(0.0);
                false
            }
        });
    }
}

/// Own the label pairs a series is registered under.
fn to_labels(pairs: &[(&str, &str)]) -> Vec<Label> {
    pairs
        .iter()
        .map(|(k, v)| Label::new((*k).to_string(), (*v).to_string()))
        .collect()
}

/// Point the app's own throughput counters at Vector's.
///
/// Takes totals already carried across Vector restarts ([`LifetimeTotals`]),
/// because `Counter::absolute` keeps the running maximum and would hold a
/// restarted Vector's count flat until it passed the old one.
pub fn apply_derived(metrics: &WrapperMetrics, derived: &Derived) {
    metrics
        .app
        .records_received
        .absolute(to_u64(derived.received));
    let delivered = to_u64(derived.delivered());
    metrics.app.records_processed.absolute(delivered);
    // The platform's sink-side counter is the same number by another name and
    // reads 0 without this. ServiceMetrics only exposes an increment.
    metrics::counter!("records_delivered_total").absolute(delivered);
    metrics::counter!("records_filtered_total").absolute(to_u64(derived.aborted));
    // A record Vector rejected, or that went over the ceiling and no DLQ holds,
    // is gone, so it counts where every other app counts a lost record.
    metrics
        .app
        .records_error
        .absolute(to_u64(derived.rejected()));
    metrics
        .sink_errors_total
        .absolute(to_u64(derived.sink_errors));
}

/// Counts one of Vector's drop totals in scalo's dead-letter drop counter,
/// each drop once.
///
/// Vector's discard counters are running totals, so each exposition adds only
/// what grew since the last one. A total below the last is a restarted Vector
/// counting from zero again, and all of it is new.
#[derive(Debug)]
pub struct DeadLetterDrops {
    /// The `reason` label the drops are counted under.
    reason: &'static str,
    /// Which of the exposition's totals this counts.
    total: fn(&Derived) -> f64,
    /// That total at the last exposition.
    seen: f64,
}

impl DeadLetterDrops {
    /// Records over the producer's ceiling that the size cap dropped, while
    /// `dlq.enabled` is false, under `reason="too_large"`.
    #[must_use]
    pub fn too_large() -> Self {
        Self {
            reason: TOO_LARGE,
            total: |d| d.oversize,
            seen: 0.0,
        }
    }

    /// Records the broker refused for good on the sink or the dead letter sink
    /// -- an unknown topic, a failed authorisation, an invalid record -- under
    /// `reason="rejected"`.
    #[must_use]
    pub fn rejected() -> Self {
        Self {
            reason: DEAD_LETTER_REJECTED,
            total: Derived::refused,
            seen: 0.0,
        }
    }

    /// Vector was restarted: its next total is all new drops.
    pub fn restarted(&mut self) {
        self.seen = 0.0;
    }

    /// Count the drops since the last exposition, and return how many.
    pub fn record(&mut self, derived: &Derived) -> u64 {
        let total = (self.total)(derived);
        let fresh = if total >= self.seen {
            total - self.seen
        } else {
            total
        };
        self.seen = total;
        let fresh = to_u64(fresh);
        count_dropped_dead_letters(self.reason, fresh);
        fresh
    }
}

/// Whether the sink is still delivering the records it takes on.
///
/// Vector with an unlimited producer timeout holds a record it cannot deliver
/// -- a partition with no leader, a broker that is down -- for as long as that
/// lasts, while the process stays healthy. A record the broker refuses for good
/// is dropped instead, and Vector commits past it. Stalled means records are
/// waiting, held or refused within `stall_after`, and none has been delivered
/// for `stall_after`.
#[derive(Debug)]
pub struct SinkProgress {
    stall_after: Duration,
    /// Delivered at the last exposition.
    delivered: f64,
    /// Refused at the last exposition.
    refused: f64,
    /// When the sink last delivered, or last had nothing waiting.
    last_advance: Instant,
    /// When the refused total last grew.
    last_refusal: Option<Instant>,
}

impl SinkProgress {
    /// A tracker that calls the sink stalled after `stall_after` without
    /// progress. A zero `stall_after` never does.
    #[must_use]
    pub fn new(stall_after: Duration, now: Instant) -> Self {
        Self {
            stall_after,
            delivered: 0.0,
            refused: 0.0,
            last_advance: now,
            last_refusal: None,
        }
    }

    /// Record one exposition's totals, returning `true` when the sink is stalled.
    pub fn observe(&mut self, derived: &Derived, now: Instant) -> bool {
        // A restarted Vector starts its counters again from zero.
        if derived.sent < self.delivered || derived.sink_discarded < self.refused {
            self.delivered = 0.0;
            self.refused = 0.0;
            self.last_advance = now;
        }
        if derived.sink_discarded > self.refused {
            self.last_refusal = Some(now);
        }
        self.refused = derived.sink_discarded;

        // A refused record is lost, not moved on, so only a delivery is progress.
        let refusing = self
            .last_refusal
            .is_some_and(|at| now.saturating_duration_since(at) < self.stall_after);
        let waiting = derived.outstanding() > 0.0 || refusing;
        if derived.sent > self.delivered || !waiting {
            self.last_advance = now;
        }
        self.delivered = derived.sent;

        !self.stall_after.is_zero()
            && waiting
            && now.saturating_duration_since(self.last_advance) >= self.stall_after
    }
}

/// Scrape Vector's exporter on `interval` and merge each exposition.
///
/// Spawns a background task and returns immediately. A scrape that fails bumps
/// `transform_vector_scrape_failures_total` and warns at most once every five
/// minutes. It never aborts the loop and leaves `stalled` as it was. A gauge
/// unseen for `expiry_ticks` ticks is zeroed.
///
/// `stalled` is set while the sink has records waiting and has delivered none
/// for `stall_after`, and cleared when it delivers again -- see [`SinkProgress`].
///
/// `vector_pid` is the supervisor's record of the running Vector. A PID other
/// than the last one scraped is a restarted Vector, whose totals start again
/// from zero whether or not they have passed the old ones.
///
/// Each exposition also feeds `scaling`, when the scaling engine is on.
#[allow(
    clippy::too_many_arguments,
    reason = "each argument is one thing the task shares with the supervisor"
)]
pub fn spawn_vector_scrape_task(
    metrics: Arc<WrapperMetrics>,
    address: String,
    interval: Duration,
    expiry_ticks: u32,
    stall_after: Duration,
    stalled: Arc<AtomicBool>,
    vector_pid: Arc<Mutex<Option<u32>>>,
    mut scaling: Option<PressureFeed>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(interval);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut last_warn: Option<Instant> = None;
        let mut merger = ExpositionMerger::new(expiry_ticks);
        let mut progress = SinkProgress::new(stall_after, Instant::now());
        let mut dead_letters = [DeadLetterDrops::too_large(), DeadLetterDrops::rejected()];
        let mut lifetime = LifetimeTotals::default();
        let mut scraped_pid: Option<u32> = None;
        let current_pid = || {
            *vector_pid
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
        };

        loop {
            ticker.tick().await;
            let pid = current_pid();
            let fetched = fetch_exposition(&address).await;
            // A restart during the fetch leaves it unclear which process
            // answered, so that exposition is skipped.
            let fetched = match fetched {
                Ok(_) if current_pid() != pid => {
                    Err("Vector restarted during the scrape".to_string())
                }
                other => other,
            };
            if fetched.is_ok() && pid.is_some() && scraped_pid.is_some() && pid != scraped_pid {
                merger.restarted();
                lifetime.restarted();
                for drops in &mut dead_letters {
                    drops.restarted();
                }
            }
            match fetched {
                Ok(body) => {
                    scraped_pid = pid.or(scraped_pid);
                    let derived = merger.merge(&body);
                    let carried = lifetime.carry(&derived);
                    apply_derived(&metrics, &carried);
                    if let Some(feed) = &mut scaling {
                        feed.observe(&carried, Instant::now());
                    }
                    for drops in &mut dead_letters {
                        drops.record(&derived);
                    }
                    let now_stalled = progress.observe(&derived, Instant::now());
                    if stalled.swap(now_stalled, Ordering::Relaxed) != now_stalled {
                        if now_stalled {
                            warn!(
                                outstanding = derived.outstanding(),
                                refused = derived.sink_discarded,
                                stall_secs = stall_after.as_secs(),
                                "Vector's sink has delivered nothing it holds or was given; \
                                 reporting not ready"
                            );
                        } else {
                            info!("Vector's sink is delivering again; reporting ready");
                        }
                    }
                    debug!(
                        received = derived.received,
                        sent = derived.sent,
                        outstanding = derived.outstanding(),
                        rejected = derived.rejected(),
                        "merged Vector metrics into the scalo registry"
                    );
                }
                Err(reason) => {
                    merger.age();
                    metrics.scrape_failures_total.increment(1);
                    let due = last_warn.is_none_or(|t| t.elapsed() >= WARN_EVERY);
                    if due {
                        warn!(
                            error = %reason,
                            "Vector metrics exporter unreachable; vector_* will be stale"
                        );
                        last_warn = Some(Instant::now());
                    }
                }
            }
        }
    })
}

/// Clamp an exposition float into the counter's integer domain.
#[allow(
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss,
    reason = "v is finite and positive, and the cast saturates"
)]
fn to_u64(v: f64) -> u64 {
    if v.is_finite() && v > 0.0 {
        // `as` saturates at u64::MAX for a finite float since Rust 1.45.
        v as u64
    } else {
        0
    }
}

/// Vector's own count of the config reloads it has attempted, read from one
/// exposition.
///
/// A reload Vector applies counts in `vector_reloaded_total`. One it does not
/// apply counts in `vector_component_errors_total` under `error_code` `reload`
/// (the new topology was refused, with a `reason`), `config_load` (the files did
/// not load) or `recovery` (the old topology could not be put back either).
/// Either way the process stays up, so these counters are the only report.
#[derive(Debug, Default, Clone, PartialEq)]
pub struct ReloadCounts {
    /// Reloads Vector applied.
    pub applied: f64,
    /// Reloads Vector did not apply, by `error_code`, and `reason` where given.
    pub refused: BTreeMap<String, f64>,
}

impl ReloadCounts {
    /// Read the reload counters out of an exposition, or `None` when it holds
    /// lines and none of them parses. A counter Vector has not incremented yet
    /// is absent, and reads 0.
    #[must_use]
    pub fn parse(text: &str) -> Option<Self> {
        let mut counts = Self::default();
        let read = read_samples(text, &mut FieldBuffers::new(), |sample| {
            if !sample.is_total() {
                return;
            }
            match sample.name {
                VECTOR_RELOADED => counts.applied += sample.value,
                VECTOR_ERRORS => {
                    let Some(code) = sample
                        .label(ERROR_CODE)
                        .filter(|c| RELOAD_ERROR_CODES.contains(c))
                    else {
                        return;
                    };
                    let key = sample
                        .label(REASON)
                        .map_or_else(|| code.to_string(), |reason| format!("{code}/{reason}"));
                    *counts.refused.entry(key).or_default() += sample.value;
                }
                _ => {}
            }
        });
        (read.samples > 0 || read.skipped == 0).then_some(counts)
    }

    /// The refusals that grew since `before`, by `error_code` and `reason`.
    #[must_use]
    pub fn refused_since(&self, before: &Self) -> Vec<String> {
        self.refused
            .iter()
            .filter(|(key, total)| **total > before.refused.get(*key).copied().unwrap_or(0.0))
            .map(|(key, _)| key.clone())
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const EXPOSITION: &str = "\
# HELP vector_component_received_events_total events in
# TYPE vector_component_received_events_total counter
vector_component_received_events_total{component_id=\"dfe_source\",component_type=\"kafka\"} 85
# HELP vector_component_sent_events_total events out
# TYPE vector_component_sent_events_total counter
vector_component_sent_events_total{component_id=\"dfe_sink\",component_kind=\"sink\"} 84
vector_component_sent_events_total{component_id=\"dfe_source\",component_kind=\"source\"} 85
# HELP vector_utilization component busy ratio
# TYPE vector_utilization gauge
vector_utilization{component_id=\"dfe_sink\"} 0.25
# HELP vector_buffer_events buffered events
# TYPE vector_buffer_events gauge
vector_buffer_events 7
";

    #[test]
    fn derived_totals_come_from_the_wrapper_components() {
        let derived = ExpositionMerger::default().merge(EXPOSITION);
        assert_eq!(
            derived,
            Derived {
                received: 85.0,
                sent: 84.0,
                ..Derived::default()
            },
            "sent must come from the sink, not the source"
        );
    }

    /// The lag sums the source's partitions, leaving out librdkafka's -1, and
    /// the buffer is how full the Kafka sink's is, by events or by bytes.
    #[test]
    fn the_source_lag_and_the_sink_buffer_are_read_for_the_scaling_pressure() {
        let memory = "\
# TYPE vector_kafka_consumer_lag gauge
vector_kafka_consumer_lag{component_id=\"dfe_source\",topic_id=\"t\",partition_id=\"0\"} 40
vector_kafka_consumer_lag{component_id=\"dfe_source\",topic_id=\"t\",partition_id=\"1\"} -1
vector_kafka_consumer_lag{component_id=\"dfe_source\",topic_id=\"t\",partition_id=\"2\"} 2
vector_kafka_consumer_lag{component_id=\"user_source\",topic_id=\"u\",partition_id=\"0\"} 900
# TYPE vector_buffer_size_events gauge
vector_buffer_size_events{buffer_id=\"dfe_sink\",stage=\"0\"} 125
vector_buffer_size_events{buffer_id=\"dfe_dlq_sink\",stage=\"0\"} 500
# TYPE vector_buffer_max_size_events gauge
vector_buffer_max_size_events{buffer_id=\"dfe_sink\",stage=\"0\"} 500
vector_buffer_max_size_events{buffer_id=\"dfe_dlq_sink\",stage=\"0\"} 500
";
        let disk = "\
# TYPE vector_buffer_size_bytes gauge
vector_buffer_size_bytes{buffer_id=\"dfe_sink\",stage=\"0\"} 300
# TYPE vector_buffer_max_size_bytes gauge
vector_buffer_max_size_bytes{buffer_id=\"dfe_sink\",stage=\"0\"} 400
";
        let derived = ExpositionMerger::default().merge(memory);
        assert_eq!(derived.source_lag, 42.0);
        assert_eq!(derived.buffer_fill, 0.25);
        assert_eq!(ExpositionMerger::default().merge(disk).buffer_fill, 0.75);
    }

    /// A record Vector rejected, or the size cap held back, is counted as
    /// lost. The samples are the shapes Vector 0.58 exports.
    #[test]
    fn rejected_records_come_from_the_sink_and_the_size_cap() {
        let text = "\
# TYPE vector_component_received_events_total counter
vector_component_received_events_total{component_id=\"dfe_sink\",component_kind=\"sink\"} 100
# TYPE vector_component_sent_events_total counter
vector_component_sent_events_total{component_id=\"dfe_sink\",component_kind=\"sink\"} 90
# TYPE vector_component_discarded_events_total counter
vector_component_discarded_events_total{component_id=\"dfe_sink\",intentional=\"false\"} 4
vector_component_discarded_events_total{component_id=\"dfe_size_cap\",intentional=\"true\"} 3
vector_component_discarded_events_total{component_id=\"user_filter\",intentional=\"true\"} 50
# TYPE vector_component_errors_total counter
vector_component_errors_total{component_id=\"dfe_sink\",error_type=\"request_failed\",stage=\"sending\"} 2
";
        let derived = ExpositionMerger::default().merge(text);
        assert_eq!(derived.sink_received, 100.0);
        assert_eq!(derived.sink_discarded, 4.0);
        assert_eq!(derived.oversize, 3.0);
        assert_eq!(derived.sink_errors, 2.0);
        assert_eq!(
            derived.rejected(),
            7.0,
            "an operator's own filter is not a loss"
        );
        assert_eq!(derived.outstanding(), 6.0);
    }

    /// A record the DLQ topic holds is a dead letter, not a loss. Only the
    /// brokers' refusals, and the size cap's drops while `dlq.enabled` is
    /// false, count as lost. An abort is filtered, and a record handed back to
    /// the bridge is not a delivery.
    #[test]
    fn dead_letters_and_aborts_are_counted_apart_from_the_records_lost() {
        let text = "\
# TYPE vector_component_sent_events_total counter
vector_component_sent_events_total{component_id=\"dfe_dlq_sink\",component_kind=\"sink\"} 5
vector_component_sent_events_total{component_id=\"dfe_sink\",component_kind=\"sink\"} 10
# TYPE vector_component_received_events_total counter
vector_component_received_events_total{component_id=\"dfe_failed_return\"} 3
# TYPE vector_component_discarded_events_total counter
vector_component_discarded_events_total{component_id=\"dfe_dlq_sink\",intentional=\"false\"} 2
vector_component_discarded_events_total{component_id=\"dfe_sink\",intentional=\"false\"} 4
vector_component_discarded_events_total{component_id=\"dfe_size_cap\",intentional=\"true\"} 1
vector_component_discarded_events_total{component_id=\"dfe_failed\",intentional=\"true\"} 6
";
        let derived = ExpositionMerger::default().merge(text);
        assert_eq!(derived.dead_lettered, 5.0);
        assert_eq!(derived.refused(), 6.0);
        assert_eq!(
            derived.rejected(),
            7.0,
            "the dead letters are held and the aborts intended, so neither is lost"
        );
        assert_eq!(derived.aborted, 6.0);
        assert_eq!(derived.delivered(), 7.0);
    }

    /// The size cap's running total reaches scalo's drop counter once: each
    /// exposition adds what grew, and a restarted Vector's fresh total counts
    /// whole.
    #[test]
    fn size_cap_drops_count_once_each_across_expositions() {
        let recorder = metrics_util::debugging::DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        let mut drops = DeadLetterDrops::too_large();
        let at = |oversize: f64| Derived {
            oversize,
            ..Derived::default()
        };

        for (total, fresh) in [(3.0, 3), (3.0, 0), (5.0, 2), (1.0, 1), (0.0, 0)] {
            let counted = metrics::with_local_recorder(&recorder, || drops.record(&at(total)));
            assert_eq!(counted, fresh, "at a total of {total}");
            assert_eq!(
                crate::metrics::dropped_since(&snapshotter, TOO_LARGE),
                fresh,
                "at a total of {total}"
            );
        }
        assert_eq!(TOO_LARGE, "too_large", "scalo's own label for the reason");
    }

    /// A record the broker refused for good counts once under scalo's own
    /// `rejected`, the series an operator alerts on, and never as too large.
    #[test]
    fn sink_refusals_count_once_each_as_rejected() {
        let recorder = metrics_util::debugging::DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        let mut drops = DeadLetterDrops::rejected();
        let at = |sink_discarded: f64| Derived {
            sink_discarded,
            oversize: 9.0,
            ..Derived::default()
        };

        for (total, fresh) in [(4.0, 4), (4.0, 0), (10.0, 6), (2.0, 2)] {
            let counted = metrics::with_local_recorder(&recorder, || drops.record(&at(total)));
            assert_eq!(counted, fresh, "at a total of {total}");
            assert_eq!(
                crate::metrics::dropped_since(&snapshotter, DEAD_LETTER_REJECTED),
                fresh,
                "at a total of {total}"
            );
            assert_eq!(
                crate::metrics::dropped_since(&snapshotter, TOO_LARGE),
                0,
                "a refusal is not a record over the size ceiling"
            );
        }
        assert_eq!(DEAD_LETTER_REJECTED, "rejected");
    }

    fn holding(sink_received: f64, sent: f64) -> Derived {
        Derived {
            sent,
            sink_received,
            ..Derived::default()
        }
    }

    #[test]
    fn a_sink_that_holds_records_without_delivering_is_stalled_after_the_window() {
        let start = Instant::now();
        let window = Duration::from_secs(60);
        let mut progress = SinkProgress::new(window, start);

        assert!(!progress.observe(&holding(100.0, 90.0), start));
        assert!(
            !progress.observe(&holding(120.0, 90.0), start + Duration::from_secs(59)),
            "not yet stalled inside the window"
        );
        assert!(
            progress.observe(&holding(140.0, 90.0), start + window),
            "records outstanding and nothing delivered for the window"
        );
        assert!(
            !progress.observe(
                &holding(140.0, 95.0),
                start + window + Duration::from_secs(1)
            ),
            "one delivery clears it"
        );
    }

    #[test]
    fn an_idle_sink_is_never_stalled() {
        let start = Instant::now();
        let mut progress = SinkProgress::new(Duration::from_secs(1), start);
        assert!(!progress.observe(&holding(50.0, 50.0), start + Duration::from_secs(600)));
    }

    #[test]
    fn a_restarted_vector_resets_the_window_rather_than_reading_as_stalled() {
        let start = Instant::now();
        let mut progress = SinkProgress::new(Duration::from_secs(10), start);
        assert!(!progress.observe(&holding(100.0, 90.0), start));
        // Counters start from zero again after a restart.
        assert!(!progress.observe(&holding(5.0, 1.0), start + Duration::from_secs(11)));
    }

    #[test]
    fn a_zero_window_never_stalls() {
        let start = Instant::now();
        let mut progress = SinkProgress::new(Duration::ZERO, start);
        assert!(!progress.observe(&holding(100.0, 0.0), start + Duration::from_secs(3600)));
    }

    /// What the sink took on, delivered and had refused.
    fn refusing(sink_received: f64, sent: f64, sink_discarded: f64) -> Derived {
        Derived {
            sent,
            sink_received,
            sink_discarded,
            ..Derived::default()
        }
    }

    /// An ACL or missing-topic outage: every record is refused and dropped, so
    /// nothing is outstanding, and the only thing moving is the discard count.
    #[test]
    fn a_sink_whose_every_record_is_refused_is_stalled_after_the_window() {
        let start = Instant::now();
        let window = Duration::from_secs(60);
        let mut progress = SinkProgress::new(window, start);

        assert!(!progress.observe(&refusing(100.0, 90.0, 10.0), start));
        assert!(
            !progress.observe(
                &refusing(200.0, 90.0, 110.0),
                start + Duration::from_secs(30)
            ),
            "not yet stalled inside the window"
        );
        assert!(
            progress.observe(&refusing(300.0, 90.0, 210.0), start + window),
            "refusals are not progress: nothing delivered for the window"
        );
        assert!(
            !progress.observe(
                &refusing(310.0, 95.0, 215.0),
                start + window + Duration::from_secs(1)
            ),
            "one delivery clears it"
        );
    }

    #[test]
    fn a_sink_that_stops_being_refused_and_goes_idle_is_ready_a_window_later() {
        let start = Instant::now();
        let window = Duration::from_secs(60);
        let mut progress = SinkProgress::new(window, start);

        progress.observe(&refusing(100.0, 90.0, 10.0), start);
        assert!(progress.observe(&refusing(150.0, 90.0, 60.0), start + window));
        assert!(
            progress.observe(
                &refusing(150.0, 90.0, 60.0),
                start + window + Duration::from_secs(59)
            ),
            "the last refusal is still inside the window"
        );
        assert!(
            !progress.observe(&refusing(150.0, 90.0, 60.0), start + window + window),
            "no refusal for a whole window, and nothing held"
        );
    }

    #[test]
    fn an_occasional_refusal_among_deliveries_is_not_a_stall() {
        let start = Instant::now();
        let window = Duration::from_secs(10);
        let mut progress = SinkProgress::new(window, start);

        for tick in 0..10u32 {
            let t = f64::from(tick);
            assert!(!progress.observe(
                &refusing(100.0 * (t + 1.0), 99.0 * (t + 1.0), t + 1.0),
                start + window * tick
            ));
        }
    }

    /// Samples in the shape Vector 0.58's `internal_metrics` exports them:
    /// global counters carry `host`, a refused reload carries its `reason`.
    const RELOADS: &str = "\
# TYPE vector_reloaded_total counter
vector_reloaded_total{host=\"pod-1\"} 2
# TYPE vector_component_errors_total counter
vector_component_errors_total{error_code=\"reload\",error_type=\"configuration_failed\",host=\"pod-1\",reason=\"global_options_changed\",stage=\"processing\"} 1
vector_component_errors_total{error_code=\"config_load\",error_type=\"configuration_failed\",host=\"pod-1\",stage=\"processing\"} 3
vector_component_errors_total{component_id=\"dfe_sink\",error_type=\"request_failed\",host=\"pod-1\",stage=\"sending\"} 7
";

    #[test]
    fn reload_counts_read_applied_and_refused_reloads_only() {
        let counts = ReloadCounts::parse(RELOADS).expect("parses");
        assert_eq!(counts.applied, 2.0);
        assert_eq!(
            counts.refused,
            BTreeMap::from([
                ("config_load".to_string(), 3.0),
                ("reload/global_options_changed".to_string(), 1.0),
            ]),
            "a sink's own errors are not a reload"
        );
    }

    #[test]
    fn a_vector_that_has_not_reloaded_reads_zero() {
        let counts = ReloadCounts::parse(EXPOSITION).expect("parses");
        assert_eq!(counts, ReloadCounts::default());
    }

    #[test]
    fn refused_since_names_only_the_refusals_that_grew() {
        let before = ReloadCounts::parse(RELOADS).expect("parses");
        let mut after = before.clone();
        after.applied += 1.0;
        assert_eq!(after.refused_since(&before), Vec::<String>::new());

        after
            .refused
            .insert("reload/topology_build_failed".to_string(), 1.0);
        *after.refused.get_mut("config_load").expect("present") += 1.0;
        assert_eq!(
            after.refused_since(&before),
            ["config_load", "reload/topology_build_failed"]
        );
    }

    #[test]
    fn histogram_buckets_keep_the_le_label() {
        let text = "\
# TYPE vector_rtt_seconds histogram
vector_rtt_seconds_bucket{le=\"0.005\"} 3
vector_rtt_seconds_bucket{le=\"+Inf\"} 9
vector_rtt_seconds_sum 0.42
vector_rtt_seconds_count 9
";
        // Parses clean and yields no throughput -- the derived counters must
        // not pick up a histogram's _count.
        assert_eq!(ExpositionMerger::default().merge(text), Derived::default());
    }

    #[test]
    fn a_gauge_that_stops_being_reported_is_zeroed_after_the_expiry_ticks() {
        let tracks = |m: &ExpositionMerger, name: &str| m.series.values().any(|t| t.name == name);

        let mut merger = ExpositionMerger::new(2);
        merger
            .merge("# TYPE vector_utilization gauge\nvector_utilization{component_id=\"a\"} 0.9\n");
        assert!(tracks(&merger, "vector_utilization"), "gauge not tracked");

        // Vector drops the component: the series ages one tick per merge, and
        // a scrape that never lands ages it the same way.
        merger.merge("# TYPE vector_other gauge\nvector_other 1\n");
        assert!(
            tracks(&merger, "vector_utilization"),
            "one tick unseen is not yet expired"
        );
        merger.age();
        assert!(
            !tracks(&merger, "vector_utilization"),
            "the dropped gauge was not expired"
        );
    }

    /// A counter Vector stops reporting, after a transform is renamed or a
    /// topic retired, leaves the merger once it has outlasted any restart.
    #[test]
    fn a_counter_that_stops_being_reported_is_dropped_after_the_counter_expiry() {
        let tracks = |m: &ExpositionMerger| {
            m.series
                .values()
                .any(|t| t.name == "vector_component_sent_events_total")
        };
        let mut merger = ExpositionMerger::new(2);
        merger.merge(
            "# TYPE vector_component_sent_events_total counter\n\
             vector_component_sent_events_total{component_id=\"old\"} 5\n",
        );
        for _ in 0..COUNTER_EXPIRY_TICKS - 1 {
            merger.age();
        }
        assert!(
            tracks(&merger),
            "a counter must outlast a long Vector restart"
        );
        merger.age();
        assert!(!tracks(&merger), "a counter unseen for good was kept");
    }

    /// Label churn cannot grow the merger past its series ceiling.
    #[test]
    fn the_merger_tracks_no_more_series_than_its_ceiling() {
        use std::fmt::Write as _;

        let mut merger = ExpositionMerger::new(2);
        merger.max_series = 10;
        let mut text = String::from("# TYPE vector_util gauge\n");
        for i in 0..25 {
            writeln!(text, "vector_util{{component_id=\"c{i}\"}} 1").unwrap();
        }
        merger.merge(&text);
        assert_eq!(merger.series.len(), 10);
        merger.merge(&text);
        assert_eq!(
            merger.series.len(),
            10,
            "the ceiling held on the next merge"
        );
    }

    #[test]
    fn a_series_seen_again_is_not_re_registered() {
        let mut merger = ExpositionMerger::default();
        merger.merge(EXPOSITION);
        let registered = merger.series.len();
        merger.merge(EXPOSITION);
        assert_eq!(
            merger.series.len(),
            registered,
            "the second merge registered the same series twice"
        );
        assert!(
            merger.series.values().all(|t| t.unseen == 0),
            "a series carried by the exposition must not be ageing"
        );
    }

    /// A restarted Vector counts from zero again. The merged counter and the
    /// app's own totals keep counting from where the pod had got to, rather
    /// than holding flat until the new count passes the old one.
    #[test]
    fn counts_carry_across_a_vector_restart() {
        let recorder = metrics_util::debugging::DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        let exposition = |n: u64| {
            format!(
                "# TYPE vector_component_sent_events_total counter\n\
                 vector_component_sent_events_total{{component_id=\"dfe_sink\"}} {n}\n"
            )
        };
        let mut merger = ExpositionMerger::new(1);
        let mut lifetime = LifetimeTotals::default();

        // 100 before the restart, then the new Vector reaches 10, 50 and 60, with
        // two failed scrapes between that outlast the expiry, and an exposition
        // that does not parse either side of the restart.
        let bodies = [
            Some(exposition(100)),
            Some("not an exposition {".to_string()),
            None,
            None,
            Some(exposition(10)),
            Some(exposition(50)),
            Some("not an exposition {".to_string()),
            Some(exposition(60)),
        ];
        let mut published = Vec::new();
        metrics::with_local_recorder(&recorder, || {
            for body in &bodies {
                match body {
                    Some(text) => published.push(lifetime.carry(&merger.merge(text)).sent),
                    None => merger.age(),
                }
            }
        });
        assert_eq!(published, [100.0, 100.0, 110.0, 150.0, 150.0, 160.0]);

        let merged = snapshotter
            .snapshot()
            .into_vec()
            .into_iter()
            .find(|(key, ..)| key.key().name() == "vector_component_sent_events_total")
            .map(|(.., value)| value);
        assert_eq!(
            merged,
            Some(metrics_util::debugging::DebugValue::Counter(160)),
            "the merged counter held flat after the restart"
        );
    }

    /// A restarted Vector can pass the old total before the next scrape, so no
    /// decrease shows. The supervisor's restart signal rebases every count.
    #[test]
    fn a_restart_signal_rebases_a_count_that_never_fell() {
        let recorder = metrics_util::debugging::DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        let exposition = |n: u64| {
            format!(
                "# TYPE vector_component_sent_events_total counter\n\
                 vector_component_sent_events_total{{component_id=\"dfe_sink\"}} {n}\n\
                 # TYPE vector_component_discarded_events_total counter\n\
                 vector_component_discarded_events_total{{component_id=\"dfe_sink\"}} {n}\n"
            )
        };
        let mut merger = ExpositionMerger::new(4);
        let mut lifetime = LifetimeTotals::default();
        let mut drops = DeadLetterDrops::rejected();

        let (published, dropped) = metrics::with_local_recorder(&recorder, || {
            let before = merger.merge(&exposition(100));
            let first = (lifetime.carry(&before).sent, drops.record(&before));
            merger.restarted();
            lifetime.restarted();
            drops.restarted();
            let after = merger.merge(&exposition(150));
            let second = (lifetime.carry(&after).sent, drops.record(&after));
            ([first.0, second.0], [first.1, second.1])
        });
        assert_eq!(published, [100.0, 250.0], "the app's own total");
        assert_eq!(dropped, [100, 150], "each drop of the new Vector counted");
        let merged = snapshotter
            .snapshot()
            .into_vec()
            .into_iter()
            .find(|(key, ..)| key.key().name() == "vector_component_sent_events_total")
            .map(|(.., value)| value);
        assert_eq!(
            merged,
            Some(metrics_util::debugging::DebugValue::Counter(250)),
            "the merged counter"
        );
    }

    /// Each sample merges as a total or a level by its `# TYPE` and its name,
    /// and its labels come through as written, a bucket's `le` and a quantile
    /// included.
    #[test]
    fn samples_merge_by_type_and_name_with_their_labels_as_written() {
        use metrics_util::debugging::{DebugValue, DebuggingRecorder};

        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        let text = "\
# TYPE vector_rtt_seconds histogram
vector_rtt_seconds_bucket{component_id=\"a\",le=\"0.005\"} 3
vector_rtt_seconds_bucket{component_id=\"a\",le=\"+Inf\"} 9
vector_rtt_seconds_sum{component_id=\"a\"} 0.42
vector_rtt_seconds_count{component_id=\"a\"} 9
# TYPE vector_size_bytes summary
vector_size_bytes{quantile=\"0.5\"} 12
vector_size_bytes_sum 24
vector_size_bytes_count 2
# TYPE vector_open gauge
vector_open 5
# TYPE vector_events_total counter
vector_events_total 7
vector_untyped_total 8
vector_untyped_level 1.5
";
        metrics::with_local_recorder(&recorder, || {
            ExpositionMerger::default().merge(text);
        });

        let mut merged: Vec<(String, String, bool)> = snapshotter
            .snapshot()
            .into_vec()
            .into_iter()
            .map(|(key, _, _, value)| {
                let labels: Vec<String> = key
                    .key()
                    .labels()
                    .map(|l| format!("{}={}", l.key(), l.value()))
                    .collect();
                (
                    key.key().name().to_string(),
                    labels.join(","),
                    matches!(value, DebugValue::Counter(_)),
                )
            })
            .collect();
        merged.sort();

        let want = [
            ("vector_events_total", "", true),
            ("vector_open", "", false),
            ("vector_rtt_seconds_bucket", "component_id=a,le=+Inf", true),
            ("vector_rtt_seconds_bucket", "component_id=a,le=0.005", true),
            ("vector_rtt_seconds_count", "component_id=a", true),
            ("vector_rtt_seconds_sum", "component_id=a", false),
            ("vector_size_bytes", "quantile=0.5", false),
            ("vector_size_bytes_count", "", true),
            ("vector_size_bytes_sum", "", false),
            ("vector_untyped_level", "", false),
            ("vector_untyped_total", "", true),
        ]
        .map(|(name, labels, counter)| (name.to_string(), labels.to_string(), counter));
        assert_eq!(merged, want);
    }

    /// A line that does not parse costs its own sample and not the exposition.
    #[test]
    fn a_line_that_does_not_parse_is_skipped_and_the_rest_merges() {
        let text = "\
# TYPE vector_component_received_events_total counter
vector_component_received_events_total{component_id=\"dfe_source\"} 85
not an exposition {
vector_component_sent_events_total{component_id=\"dfe_sink\"} 84
vector_broken{component_id=\"dfe_sink\" 1
# TYPE vector_odd nonsense
";
        let derived = ExpositionMerger::default().merge(text);
        assert_eq!((derived.received, derived.sent), (85.0, 84.0));
    }

    /// Reload counts read an empty exposition as none, and text with no sample
    /// in it as not an exposition.
    #[test]
    fn reload_counts_tell_an_empty_exposition_from_one_that_does_not_parse() {
        assert_eq!(ReloadCounts::parse(""), Some(ReloadCounts::default()));
        assert_eq!(
            ReloadCounts::parse("# HELP vector_reloaded_total reloads\n"),
            Some(ReloadCounts::default())
        );
        assert_eq!(ReloadCounts::parse("<html>not metrics {</html>\n"), None);
    }

    #[test]
    fn negative_and_non_finite_counters_clamp_to_zero() {
        assert_eq!(to_u64(-1.0), 0);
        assert_eq!(to_u64(f64::NAN), 0);
        assert_eq!(to_u64(12.9), 12);
    }

    /// A counter, a gauge and a 6-bucket histogram per group, over enough
    /// groups to stand for a large topology.
    fn large_exposition() -> String {
        use std::fmt::Write as _;

        let mut text = String::new();
        for i in 0..231 {
            let labels = format!("component_id=\"c{i}\",component_kind=\"sink\",pipeline=\"p{i}\"");
            writeln!(text, "# TYPE vector_bytes_{i}_total counter").unwrap();
            writeln!(text, "vector_bytes_{i}_total{{{labels}}} {i}").unwrap();
            writeln!(text, "# TYPE vector_util_{i} gauge").unwrap();
            writeln!(text, "vector_util_{i}{{{labels}}} 0.25").unwrap();
            writeln!(text, "# TYPE vector_rtt_{i}_seconds histogram").unwrap();
            for (n, le) in ["0.005", "0.01", "0.05", "0.1", "1", "+Inf"]
                .iter()
                .enumerate()
            {
                writeln!(
                    text,
                    "vector_rtt_{i}_seconds_bucket{{{labels},le=\"{le}\"}} {n}"
                )
                .unwrap();
            }
            writeln!(text, "vector_rtt_{i}_seconds_sum{{{labels}}} 0.42").unwrap();
            writeln!(text, "vector_rtt_{i}_seconds_count{{{labels}}} 6").unwrap();
        }
        text
    }

    /// Merge cost over a large exposition -- printed, never asserted, because a
    /// timing assertion is a flake. No recorder is installed, so this measures
    /// parse plus key/label construction, not the registry lookup.
    ///
    /// `cargo test --release --lib -- --ignored --nocapture merge_cost`
    #[test]
    #[ignore = "timing measurement, not pass/fail"]
    fn merge_cost_over_a_large_exposition() {
        let text = large_exposition();
        let rounds = 100;
        let mut merger = ExpositionMerger::default();
        let start = std::time::Instant::now();
        for _ in 0..rounds {
            let _ = merger.merge(&text);
        }
        let elapsed = start.elapsed();

        // Without the series cache: a fresh merger re-registers every series.
        let uncached_start = std::time::Instant::now();
        for _ in 0..rounds {
            let _ = ExpositionMerger::default().merge(&text);
        }
        let uncached = uncached_start.elapsed();

        println!(
            "lines={} rounds={rounds} per_merge={:?} uncached={:?}",
            text.lines().count(),
            elapsed / rounds,
            uncached / rounds,
        );
    }
}
