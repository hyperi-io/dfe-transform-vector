// Project:   dfe-transform-vector
// File:      src/bridge.rs
// Purpose:   Carry records between DFE's Push transport and Vector on the direct transport
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! The direct-transport bridge.
//!
//! On the bus, Vector talks to Kafka itself and this module does nothing. On
//! `direct` there is no broker, and the two protocols do not meet: the rest of
//! DFE speaks scalo's `Transport/Push`, Vector speaks `vector.Vector/PushEvents`.
//! The supervisor translates, so a record crosses four hops inside the pod:
//!
//! ```text
//!   receiver/fetcher --Push--> [listener] --PushEvents--> Vector `vector` source
//!                                                              |
//!                                                          transforms
//!                                                              |
//!   loader/next stage <--Push-- [listener] <--PushEvents-- Vector `vector` sink
//! ```
//!
//! Both inner hops stay on loopback: they exist inside one pod and nothing
//! outside it may reach them.
//!
//! The two halves are independent. A stage that consumes a topic and pushes
//! onward runs the lower leg alone. A stage that receives pushes and produces to
//! a topic runs the upper one. Vector's own component follows the same split --
//! `kafka` on the bus end, `vector` on the direct one.
//!
//! ## A push is answered once it is delivered
//!
//! Each leg is a scalo `BatchEngine` pipeline over a listener built armed, so
//! with `source.acknowledgements` on (the default) no push is answered until
//! the hop after it has taken the records:
//!
//! - inbound: the upstream sender's push is answered once `PushEvents` returns,
//!   and Vector's `vector` source, with acknowledgements on, returns only once
//!   Vector's sink has delivered.
//! - outbound: Vector's `PushEvents` is answered once the next stage accepted
//!   the records, so Vector's own source is released only then.
//!
//! A hop that refuses is retried until the push's hold deadline, then the push
//! is answered `Unavailable` and its sender retries: duplicates are possible,
//! loss is not. At shutdown each listener closes to new pushes and drains what
//! it already holds.
//!
//! A record leaves without being delivered only when no resend could deliver
//! it: one over the next stage's message-size ceiling, one nested too deep for
//! Vector to decode, one too large for the pod's memory once parsed, one with
//! more values than the return listener takes, or one in a run Vector rejects
//! for good. Each goes to the DLQ, and its push is answered
//! once the DLQ holds it. With `dlq.enabled` off it is dropped and counted in
//! `pipeline_dead_letters_dropped_total`.
//!
//! A record the next stage's listener refuses is retried like any other, because
//! scalo's gRPC client gives a refusal for good and one that can clear the same
//! answer.
//!
//! With `dlq.enabled`, two more records go to the DLQ: one that isn't JSON, at
//! intake, and one a transform errored on, which Vector hands back through its
//! sink ([`crate::config::failed`]).
//!
//! A leg whose pipeline fails stops the service, so the pod restarts rather
//! than run on with a listener nobody reads.
//!
//! ## Deadlines
//!
//! The deadlines nest, outermost first, so an inner hop is always answered
//! while the hop around it can still answer its own sender:
//!
//! - [`intake_hold`] (18 s, the hold of the ladder's depth-1 rung): the longest the intake listener holds a push,
//!   under the deadline of the stage pushing in.
//! - [`return_hold`] (16.5 s): the longest the listener Vector's sink pushes
//!   into holds a push. On direct to direct that hold sits inside the intake
//!   one, with room for Vector's own sink batching.
//! - [`send_timeout_ms`] (15 s, that rung's next-hop deadline): each send to the next stage, and each dial to
//!   Vector, gives up after this, so a hung hop is retried inside the hold.
//!
//! ## Pressure and memory
//!
//! Only the intake listener sheds pushes under the governor's pressure. The
//! return listener is the only drain for everything the intake holds, so
//! shedding it would stall the stage until the holds expired into duplicates.
//! Both lease what they hold on the runtime's memory guard. A parsed event can
//! be many times its payload, so a run to Vector is held to a share of the
//! guard's limit as well as to [`VECTOR_PUSH_BYTES`].

use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::time::Duration;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use bytes::Bytes;
use scalo::compression::Compression;
use scalo::dlq::Dlq;
use scalo::governor::UnifiedPressure;
use scalo::logger::log_debounced;
use scalo::memory::MemoryGuard;
use scalo::transport::filter::FilteredDlqEntry;
use scalo::transport::grpc::{GrpcConfig, GrpcToken, GrpcTransport};
use scalo::transport::hold::{HoldLadder, Rung};
use scalo::transport::vector_compat::VectorCompatClient;
use scalo::transport::{
    AcknowledgementsConfig, Record, SendResult, SinkConfirmation, TransportError, TransportSender,
    WorkBatch,
};
use scalo::worker::engine::{BlockPieces, Refusals};
use scalo::worker::{BatchEngine, EngineError};
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, info, warn};

use crate::config::generate::DLQ_SERVICE;
use crate::config::{Config, SinkConfig, SourceConfig, failed};
use crate::{Error, Result};

/// The room the return hold leaves inside the intake hold for Vector's
/// one-second sink batching.
pub const SINK_BATCHING_MARGIN: Duration = Duration::from_millis(1_500);

/// A transform's rung on scalo's hold ladder: one hop behind the receiver.
#[allow(clippy::expect_used)]
fn rung() -> Rung {
    HoldLadder::DEFAULT
        .rung(1)
        .expect("the default hold ladder has a depth-1 rung")
}

/// The longest the intake listener holds a push: under the upstream stage's
/// send deadline, over [`return_hold`].
#[must_use]
pub fn intake_hold() -> Duration {
    rung().hold
}

/// The longest the listener Vector's sink pushes into holds a push: inside
/// [`intake_hold`] by [`SINK_BATCHING_MARGIN`], over [`send_timeout_ms`].
#[must_use]
pub fn return_hold() -> Duration {
    intake_hold().saturating_sub(SINK_BATCHING_MARGIN)
}

/// Each send to the next stage, and each dial to Vector, gives up after this,
/// inside [`return_hold`], so the hold can still retry it.
#[must_use]
pub fn send_timeout_ms() -> u64 {
    u64::try_from(rung().next_hop_deadline.as_millis()).unwrap_or(u64::MAX)
}

/// Payload bytes one `PushEvents` to Vector carries at most, bar a single
/// record over it, which goes alone.
///
/// Vector's `vector` source refuses a request that decodes past 100 MiB, and a
/// batch it refuses would be retried until its hold ran out, on every resend.
/// The intake listener bounds one record at 16 MiB, so a request this size
/// stays under that cap at several times its payload once encoded.
pub const VECTOR_PUSH_BYTES: usize = 16 * 1024 * 1024;

/// The part of the memory guard's limit one run to Vector may take once parsed:
/// a seventh, 62 MiB in a 512 MiB pod (512 x 0.85 / 7), because the supervisor and
/// Vector hold a run up to six times over between them, beside what each takes
/// idle.
const PARSED_RUN_SHARE: u64 = 7;

/// The most values one event may hold: scalo's default `max_batch_records` with
/// 1% to spare for the envelope, because the return listener refuses a message
/// over that and Vector's sink retries the refusal for ever.
const EVENT_VALUES_MAX: usize = 990_000;

/// The least time between two WARNs about a dead letter, which every record of
/// a push can be.
const DEAD_LETTER_WARN_INTERVAL_MS: u64 = 10_000;

/// Recursion levels Vector's decoder has left at an event's top `Value`:
/// prost's limit of 100, less the `EventWrapper` and `Log` around it.
///
/// An event past it fails the whole push with a code that reads as retryable,
/// so the bridge dead-letters it instead.
pub const VECTOR_EVENT_LEVELS: u32 = 98;

/// What the service runtime lends the bridge.
#[derive(Clone, Default)]
pub struct BridgeRuntime {
    /// The runtime's batch engine, which runs both legs. The runtime has none
    /// without a worker pool, and [`Bridge::build`] then fails.
    pub engine: Option<Arc<BatchEngine>>,
    /// Pressure the intake listener sheds pushes on while it holds intake.
    pub pressure: Option<Arc<UnifiedPressure>>,
    /// The guard both listeners lease held bytes on, which also sizes their
    /// held-byte ceilings.
    pub memory_guard: Option<Arc<MemoryGuard>>,
    /// Where both legs send a record the hop after them would refuse for
    /// good. Without one such a record is dropped and counted.
    pub dlq: Option<Arc<Dlq>>,
}

/// Spawn the DLQ both legs write to.
///
/// It runs on its own token, so it outlives the bridge and takes the dead
/// letters of what the legs drain at shutdown.
///
/// # Errors
///
/// The DLQ can't be spawned from `config`, or is on and can't open its files:
/// the first dead letter would hold its push for ever.
pub async fn dead_letter_queue(config: &Config) -> Result<Dlq> {
    let dlq = Dlq::spawn(&config.dlq.0, DLQ_SERVICE, None, CancellationToken::new())
        .map_err(|e| Error::Config(format!("dlq: {e}")))?;
    if config.dlq.0.enabled {
        let dir = config.dlq.0.file.path.join(DLQ_SERVICE);
        let refuse =
            |e: String| Error::Config(format!("dlq: cannot write under {}: {e}", dir.display()));
        // An empty write fails where no backend started. A file that will not
        // open is a WARN to scalo, which tries again at the first dead letter.
        dlq.write_confirmed(Vec::new())
            .await
            .map_err(|e| refuse(e.to_string()))?;
        tokio::fs::OpenOptions::new()
            .append(true)
            .create(true)
            .open(dir.join("dlq.ndjson"))
            .await
            .map_err(|e| refuse(e.to_string()))?;
    }
    Ok(dlq)
}

/// The half that carries records INTO Vector.
struct Inbound {
    /// Accepts `Transport/Push` from the rest of DFE.
    upstream: GrpcTransport,
    /// Hands them to Vector's `vector` source.
    to_vector: Arc<VectorCompatClient>,
    /// Whether a record that isn't JSON is dead-lettered rather than wrapped.
    dead_letters: bool,
    /// The most one run to Vector holds.
    run_budget: RunSize,
}

/// The half that carries records OUT of Vector.
struct Outbound {
    /// Accepts `PushEvents` back from Vector's `vector` sink.
    from_vector: GrpcTransport,
    /// Pushes them to the next stage.
    downstream: Arc<GrpcTransport>,
    /// Routing key stamped on every outgoing record -- the `<source>_load`
    /// label the next stage picks its table by.
    destination: Arc<str>,
    /// Whether Vector hands failed records back for the DLQ.
    dead_letters: bool,
}

/// The listeners and clients that make up the bridge.
///
/// Each half is built only when its end of the pipeline is on the direct
/// transport, so a stage that consumes a topic and pushes onward (or the
/// reverse) binds one leg rather than two -- and a leg with no Vector component
/// at the other end is never started.
///
/// Built before Vector is spawned, so a port that cannot be bound fails startup
/// rather than surfacing after readiness has been published.
pub struct Bridge {
    inbound: Option<Inbound>,
    outbound: Option<Outbound>,
    /// Runs both legs. `batch_processing.max_chunk_size` is the records moved
    /// per hop.
    engine: Arc<BatchEngine>,
}

impl Bridge {
    /// Bind the listener and open the client each direct end needs.
    ///
    /// # Errors
    ///
    /// Fails when `runtime` lends no batch engine, an address cannot be bound
    /// or an endpoint URI is unusable.
    pub async fn build(config: &Config, runtime: BridgeRuntime) -> Result<Self> {
        let engine = runtime.engine.ok_or_else(|| {
            Error::Config(
                "the direct transport needs the runtime's batch engine, which a start without a \
                 worker pool doesn't have -- check the worker_pool section"
                    .into(),
            )
        })?;
        if let Some(dlq) = runtime.dlq {
            engine.set_dlq(dlq);
        }
        let bridge = &config.bridge;
        let acknowledgements = config.source.acknowledgements;

        let inbound = if config.source.transport.is_direct() {
            let upstream = listener(
                &upstream_config(&config.source),
                acknowledgements,
                Hold {
                    max: intake_hold(),
                    pressure: runtime.pressure.clone(),
                    memory_guard: runtime.memory_guard.clone(),
                },
                "upstream Push listener",
            )
            .await?;
            let to_vector = VectorCompatClient::connect_lazy_within(
                &format!("http://{}", bridge.to_vector),
                send_timeout_ms(),
            )
            // The leg never leaves loopback, so a codec only costs CPU.
            .and_then(|client| client.with_compression(Compression::NONE))
            .map_err(|e| {
                Error::Transport(format!(
                    "bridge.to_vector '{}' is not a usable endpoint: {e}",
                    bridge.to_vector
                ))
            })?;
            info!(
                listen = %config.source.listen,
                to_vector = %bridge.to_vector,
                acknowledgements = acknowledgements.enabled,
                "bridge inbound ready"
            );
            Some(Inbound {
                upstream,
                to_vector: Arc::new(to_vector),
                dead_letters: config.dlq.0.enabled,
                run_budget: RunSize {
                    payload: VECTOR_PUSH_BYTES,
                    parsed: runtime.memory_guard.as_ref().map_or(usize::MAX, |guard| {
                        usize::try_from(guard.limit_bytes() / PARSED_RUN_SHARE)
                            .unwrap_or(usize::MAX)
                    }),
                },
            })
        } else {
            None
        };

        let outbound = if config.sink.transport.is_direct() {
            // Vector's sink is a Vector-protocol client, so this end must accept
            // that protocol as well as the native one.
            // No pressure here: this leg drains what the intake holds.
            let from_vector = listener(
                &GrpcConfig::server(&bridge.from_vector).with_vector_compat(),
                acknowledgements,
                Hold {
                    max: return_hold(),
                    pressure: None,
                    memory_guard: runtime.memory_guard.clone(),
                },
                "bridge.from_vector listener",
            )
            .await?;
            let downstream = GrpcTransport::new(&downstream_config(&config.sink))
                .await
                .map_err(|e| {
                    Error::Transport(format!(
                        "sink.endpoint '{}' is not a usable endpoint: {e}",
                        config.sink.endpoint
                    ))
                })?;
            info!(
                from_vector = %bridge.from_vector,
                endpoint = %config.sink.endpoint,
                acknowledgements = acknowledgements.enabled,
                "bridge outbound ready"
            );
            Some(Outbound {
                from_vector,
                downstream: Arc::new(downstream),
                destination: Arc::from(config.sink.topic.as_str()),
                dead_letters: config.dlq.0.enabled,
            })
        } else {
            None
        };

        Ok(Self {
            inbound,
            outbound,
            engine,
        })
    }

    /// Run whichever directions this deployment has, until shutdown.
    ///
    /// Each leg stops taking pushes once its token is cancelled and drains what
    /// it already holds. The outbound token is separate so the leg Vector's
    /// sink flushes into can stay up until Vector has exited.
    ///
    /// A leg whose pipeline fails cancels `failed` at once, so the service can
    /// stop Vector while the other leg drains.
    ///
    /// # Errors
    ///
    /// Returns the first leg's failure, once both legs have stopped.
    pub async fn run(
        self,
        inbound_shutdown: CancellationToken,
        outbound_shutdown: CancellationToken,
        failed: CancellationToken,
    ) -> Result<()> {
        let Self {
            inbound,
            outbound,
            engine,
        } = self;
        let engine = &engine;
        let failed = &failed;

        let inbound = async {
            match inbound {
                Some(half) => leg_ended(
                    "inbound",
                    run_inbound(engine, &half, inbound_shutdown).await,
                    failed,
                ),
                None => Ok(()),
            }
        };
        let outbound = async {
            match outbound {
                Some(half) => leg_ended(
                    "outbound",
                    run_outbound(engine, &half, outbound_shutdown).await,
                    failed,
                ),
                None => Ok(()),
            }
        };
        let (inbound, outbound) = tokio::join!(inbound, outbound);
        debug!("direct-transport bridge stopped");
        inbound.and(outbound)
    }
}

/// What Vector's `vector` source answering proves: with acknowledgements on it
/// returns only once its sink has delivered.
const VECTOR_CONFIRMS: SinkConfirmation = SinkConfirmation::Remote;

/// A leg's end: a failure also cancels `failed`, so the service stops rather
/// than run on with a listener nothing reads.
fn leg_ended(
    leg: &'static str,
    ended: std::result::Result<(), EngineError>,
    failed: &CancellationToken,
) -> Result<()> {
    ended.map_err(|e| {
        error!(leg, error = %e, "bridge leg stopped -- stopping the service");
        failed.cancel();
        Error::Transport(format!("bridge {leg} leg stopped: {e}"))
    })
}

/// The Push listener the previous stage pushes to.
fn upstream_config(source: &SourceConfig) -> GrpcConfig {
    GrpcConfig {
        listen_tls: source.listen_tls.clone(),
        allow_insecure_transport: source.allow_insecure_transport,
        ..GrpcConfig::server(&source.listen)
    }
}

/// The client for the next stage's Push listener.
fn downstream_config(sink: &SinkConfig) -> GrpcConfig {
    GrpcConfig {
        send_timeout_ms: send_timeout_ms(),
        tls: sink.endpoint_tls.clone(),
        ..GrpcConfig::client(&sink.endpoint)
    }
}

/// How a listener holds the pushes it takes.
struct Hold {
    /// The longest a push is held.
    max: Duration,
    /// Pressure the listener sheds pushes on, for the intake only.
    pressure: Option<Arc<UnifiedPressure>>,
    /// The guard held bytes are leased on.
    memory_guard: Option<Arc<MemoryGuard>>,
}

/// Bind a receive server built armed, so no push is answered before the
/// pipeline releases its records.
async fn listener(
    config: &GrpcConfig,
    acknowledgements: AcknowledgementsConfig,
    hold: Hold,
    what: &str,
) -> Result<GrpcTransport> {
    let mut builder = GrpcTransport::builder(config)
        .acknowledgements(acknowledgements)
        .armed(true)
        .max_hold(hold.max);
    if let Some(pressure) = hold.pressure {
        builder = builder.pressure(pressure);
    }
    if let Some(guard) = hold.memory_guard {
        builder = builder.memory_guard(guard);
    }
    let listen = config.listen.clone().unwrap_or_default();
    builder
        .start()
        .await
        .map_err(|e| Error::Transport(format!("{what} could not bind '{listen}': {e}")))
}

/// A refusal the pipeline retries until the push's hold deadline.
fn retry_later() -> EngineError {
    EngineError::Transport(TransportError::Backpressure)
}

/// Upstream Push listener to Vector's `vector` source.
async fn run_inbound(
    engine: &BatchEngine,
    half: &Inbound,
    shutdown: CancellationToken,
) -> std::result::Result<(), EngineError> {
    let to_vector = &half.to_vector;
    let dead_letters = half.dead_letters;
    let budget = half.run_budget;
    engine
        .pipeline(&half.upstream)
        .listener("inbound")
        .shutdown(shutdown)
        .sink_confirms(VECTOR_CONFIRMS)
        .run_with_pieces(
            |batch, _scope| Ok(batch),
            |batch: &WorkBatch<GrpcToken>, pieces: &BlockPieces<'_>| {
                // Shares the payload buffers. Each run is parsed only when it is
                // sent, so one run's events are held at a time, not the batch's.
                let records: Vec<Record> = batch.records.clone();
                let to_vector = Arc::clone(to_vector);
                let refusals = pieces.refusals();
                async move {
                    let sizes: Vec<RunSize> = records
                        .iter()
                        .map(|r| RunSize {
                            payload: r.payload.len(),
                            parsed: parsed_size(&r.payload, budget.parsed),
                        })
                        .collect();
                    // A push that can clear retries the whole batch, so a run
                    // Vector already took is sent again: duplicated, never lost.
                    for run in runs_within(&sizes, budget) {
                        let (sent, events) = events_for_vector(
                            &records[run.clone()],
                            &sizes[run],
                            budget.parsed,
                            &refusals,
                            dead_letters,
                        );
                        if events.is_empty() {
                            continue;
                        }
                        match to_vector.send_events_status(&events).await {
                            Ok(()) => {}
                            Err(status) if VectorCompatClient::is_permanent_rejection(&status) => {
                                warn!(
                                    code = ?status.code(),
                                    message = status.message(),
                                    records = sent.len(),
                                    "Vector rejected the records for good -- handing them to \
                                     the DLQ"
                                );
                                let reason = format!(
                                    "Vector rejected the run for good ({:?}): {}",
                                    status.code(),
                                    status.message()
                                );
                                dead_letter_rejected(&sent, &reason, &refusals);
                            }
                            Err(status) => {
                                warn!(
                                    error = %status,
                                    records = records.len(),
                                    "Vector would not take the batch -- holding it and retrying"
                                );
                                return Err(retry_later());
                            }
                        }
                    }
                    Ok(())
                }
            },
        )
        .await
}

/// Hand `records`, a run Vector refused for good, to the DLQ under `reason`.
/// Vector's answer names no record, so the whole run goes.
fn dead_letter_rejected(records: &[&Record], reason: &str, refusals: &Refusals) {
    for record in records {
        refusals.dead_letter(record, reason);
    }
}

/// What records take on their way to Vector, in bytes.
#[derive(Debug, Clone, Copy, Default)]
struct RunSize {
    /// Their payloads.
    payload: usize,
    /// The values their payloads parse to.
    parsed: usize,
}

/// Consecutive runs of `sizes` whose totals stay within `budget`. A record over
/// the budget runs alone.
fn runs_within(sizes: &[RunSize], budget: RunSize) -> Vec<Range<usize>> {
    let mut runs = Vec::new();
    let mut start = 0;
    let mut total = RunSize::default();
    for (index, size) in sizes.iter().enumerate() {
        let grown = RunSize {
            payload: total.payload.saturating_add(size.payload),
            parsed: total.parsed.saturating_add(size.parsed),
        };
        let over = grown.payload > budget.payload || grown.parsed > budget.parsed;
        if over && index > start {
            runs.push(start..index);
            start = index;
            total = *size;
        } else {
            total = grown;
        }
    }
    if start < sizes.len() {
        runs.push(start..sizes.len());
    }
    runs
}

/// The bytes `payload` takes as a parsed `Value`, its strings aside: exact where
/// that could be over `budget`, else a ceiling that also counts the separators
/// inside strings.
pub fn parsed_size(payload: &[u8], budget: usize) -> usize {
    // At most 6 a byte, so a block's sum fits a u8 and the loop vectorises.
    let slots = |block: &[u8]| usize::from(block.iter().map(|&b| value_slots(b)).sum::<u8>());
    let bytes = |slots: usize| slots.saturating_mul(size_of::<serde_json::Value>());
    let (blocks, tail) = payload.as_chunks::<32>();
    let ceiling = blocks.iter().map(|block| slots(block)).sum::<usize>() + slots(tail);
    if bytes(ceiling) <= budget {
        return bytes(ceiling);
    }
    // Any other payload is one value, or fails to parse at its first byte.
    if !matches!(payload.trim_ascii_start().first(), Some(b'{' | b'[')) {
        return bytes(1);
    }
    let mut exact = 0;
    let mut quoted = false;
    let mut rest = payload.iter();
    while let Some(&byte) = rest.next() {
        match byte {
            b'"' => quoted = !quoted,
            // The byte an escape covers can't end the string.
            b'\\' if quoted => {
                rest.next();
            }
            _ if !quoted => exact += usize::from(value_slots(byte)),
            _ => {}
        }
    }
    bytes(exact)
}

/// The `Value`s a structural byte makes room for: a list holds four from its
/// first entry, an object about six with its index, and each separator adds one.
fn value_slots(byte: u8) -> u8 {
    u8::from(byte == b'[') * 4
        + u8::from(byte == b'{') * 6
        + u8::from(byte == b',')
        + u8::from(byte == b':')
}

/// The values inside `value`, which Vector encodes as one repeated entry each.
fn values_within(value: &serde_json::Value) -> usize {
    match value {
        serde_json::Value::Object(fields) => {
            fields.len() + fields.values().map(values_within).sum::<usize>()
        }
        serde_json::Value::Array(items) => {
            items.len() + items.iter().map(values_within).sum::<usize>()
        }
        _ => 0,
    }
}

/// Vector's `vector` sink to the next stage's Push listener.
async fn run_outbound(
    engine: &BatchEngine,
    half: &Outbound,
    shutdown: CancellationToken,
) -> std::result::Result<(), EngineError> {
    let destination = &half.destination;
    let downstream = &half.downstream;
    let dead_letters = half.dead_letters;
    engine
        .pipeline(&half.from_vector)
        .listener("outbound")
        .shutdown(shutdown)
        // Screens out what the next stage's listener would refuse outright, so
        // such a record is counted rather than sent and silently left out.
        .sender(&**downstream)
        .run_with_pieces(
            |mut batch: WorkBatch<GrpcToken>, scope: &scalo::worker::BatchScope<'_>| {
                if dead_letters {
                    batch
                        .records
                        .retain(|record| match returned_dead_letter(&record.payload) {
                            Some(entry) => {
                                scope.dead_letter(entry);
                                false
                            }
                            None => true,
                        });
                }
                // The next stage routes on the record key, and a record that
                // came back through Vector carries none.
                for record in &mut batch.records {
                    record.key = Some(Arc::clone(destination));
                }
                Ok(batch)
            },
            |batch: &WorkBatch<GrpcToken>, pieces: &BlockPieces<'_>| {
                let records: Vec<Record> = batch.records.clone();
                let downstream = Arc::clone(downstream);
                let refusals = pieces.refusals();
                async move { send_to_next_stage(&*downstream, &records, &refusals).await }
            },
        )
        .await
}

/// Send `records` to the next stage, or return the refusal the pipeline
/// retries.
///
/// A `FilteredDlq` or `Reject` answer to a batch names no record, so the batch
/// is sent again as two halves, down to the record that is refused by itself.
/// That one goes back to the pipeline through `refusals`, which writes it to the
/// DLQ before the source is released. Records already sent go out twice: a
/// duplicate, never a loss.
async fn send_to_next_stage<S: TransportSender>(
    downstream: &S,
    records: &[Record],
    refusals: &Refusals,
) -> std::result::Result<(), EngineError> {
    static LAST_WARN: AtomicU64 = AtomicU64::new(0);
    if records.is_empty() {
        return Ok(());
    }
    // The next part to send is last, so the parts go out in record order.
    let mut parts = vec![records];
    while let Some(part) = parts.pop() {
        match (downstream.send_batch(part).await, part) {
            (SendResult::Ok, _) => {}
            (answer @ (SendResult::FilteredDlq | SendResult::Reject(_)), [record]) => {
                let reason = match answer {
                    SendResult::Reject(e) => format!("the next stage refused the record: {e}"),
                    _ => "the sender to the next stage refused the record".to_owned(),
                };
                if log_debounced(&LAST_WARN, DEAD_LETTER_WARN_INTERVAL_MS) {
                    warn!(%reason, "handing records to the DLQ");
                }
                refusals.dead_letter(record, reason);
            }
            (SendResult::FilteredDlq | SendResult::Reject(_), _) => {
                let (first, second) = part.split_at(part.len() / 2);
                parts.extend([second, first]);
            }
            (refused, _) => return Err(refusal(refused, part.len())),
        }
    }
    Ok(())
}

/// The retry for a send to the next stage that was not taken.
fn refusal(result: SendResult, records: usize) -> EngineError {
    match result {
        SendResult::Fatal(e) => error!(
            error = %e,
            records,
            "next stage refused the batch -- holding it and retrying"
        ),
        _ => debug!(records, "next stage is backpressured -- holding the batch"),
    }
    retry_later()
}

/// A payload as the JSON event Vector's protocol carries.
///
/// A DFE record is JSON, but the bridge may not drop one that is not: anything
/// that will not parse as a JSON object becomes `{"message": <text>}`, which is
/// where Vector's own decoders put bytes they cannot read.
pub fn as_event(payload: &Bytes) -> serde_json::Value {
    event_of(serde_json::from_slice(payload).ok(), payload)
}

/// [`as_event`] for a payload already parsed.
fn event_of(parsed: Option<serde_json::Value>, payload: &[u8]) -> serde_json::Value {
    match parsed {
        Some(value) if value.is_object() => value,
        _ => serde_json::json!({ "message": String::from_utf8_lossy(payload) }),
    }
}

/// The DLQ entry for a failed record Vector handed back, or `None` for a record
/// to deliver.
fn returned_dead_letter(payload: &[u8]) -> Option<FilteredDlqEntry> {
    let letter = failed::returned(payload)?;
    let body = STANDARD.decode(&letter.body).unwrap_or_else(|e| {
        warn!(error = %e, "a returned record's body is not base64 -- keeping it as it came back");
        payload.to_vec()
    });
    Some(FilteredDlqEntry {
        payload: body,
        key: Some(letter.destination.into()),
        reason: letter.reason,
    })
}

/// The records to send and their events, in step. A record handed to `refusals`
/// for the DLQ is not sent: one whose size in `sizes` is over `parsed_budget`,
/// which is never parsed, one nested too deep for Vector to decode, or, with
/// `dead_letter_unparsed`, one that isn't JSON.
fn events_for_vector<'a>(
    records: &'a [Record],
    sizes: &[RunSize],
    parsed_budget: usize,
    refusals: &Refusals,
    dead_letter_unparsed: bool,
) -> (Vec<&'a Record>, Vec<serde_json::Value>) {
    static LAST_WARN: AtomicU64 = AtomicU64::new(0);
    let refuse = |record: &Record, reason: String| {
        if log_debounced(&LAST_WARN, DEAD_LETTER_WARN_INTERVAL_MS) {
            warn!(%reason, "handing records to the DLQ");
        }
        refusals.dead_letter(record, reason);
    };
    let mut sent = Vec::with_capacity(records.len());
    let mut events = Vec::with_capacity(records.len());
    for (record, size) in records.iter().zip(sizes) {
        if size.parsed > parsed_budget {
            refuse(
                record,
                format!(
                    "the record takes {} bytes parsed, over the {parsed_budget} the pod's \
                     memory limit allows",
                    size.parsed
                ),
            );
            continue;
        }
        let parsed = serde_json::from_slice::<serde_json::Value>(&record.payload);
        if let Err(e) = &parsed
            && dead_letter_unparsed
            && !record.payload.is_empty()
        {
            refusals.dead_letter(
                record,
                format!("serialisation error: payload is not JSON: {e}"),
            );
            continue;
        }
        let event = event_of(parsed.ok(), &record.payload);
        // The size counts at least one slot a value, so only a large one is walked.
        let too_many = size.parsed > EVENT_VALUES_MAX * size_of::<serde_json::Value>()
            && values_within(&event) > EVENT_VALUES_MAX;
        if !decodes_within(&event, VECTOR_EVENT_LEVELS) {
            refuse(
                record,
                "the event nests too deep for Vector to decode".to_owned(),
            );
        } else if too_many {
            refuse(
                record,
                format!("the event holds over {EVENT_VALUES_MAX} values"),
            );
        } else {
            sent.push(record);
            events.push(event);
        }
    }
    (sent, events)
}

/// Whether Vector decodes `value` as a `Value` with `levels` of prost's
/// recursion left. An object costs three levels to its fields (`Value`,
/// `ValueMap`, map entry) and an array two (`Value`, `ValueArray`), so the
/// recursion stops within 49 calls, whatever the input.
pub fn decodes_within(value: &serde_json::Value, levels: u32) -> bool {
    levels >= 1
        && match value {
            serde_json::Value::Object(fields) => {
                levels >= 2
                    && fields
                        .values()
                        .all(|field| decodes_within(field, levels.saturating_sub(3)))
            }
            serde_json::Value::Array(items) => {
                levels >= 2
                    && items
                        .iter()
                        .all(|item| decodes_within(item, levels.saturating_sub(2)))
            }
            _ => true,
        }
}

/// Whether this configuration runs the bridge at all.
///
/// Either end is enough: a stage that consumes a topic and pushes onward needs
/// the outbound leg alone, and the reverse needs the inbound one. [`Bridge`]
/// builds whichever halves apply.
#[must_use]
pub fn is_enabled(config: &Config) -> bool {
    config.source.transport.is_direct() || config.sink.transport.is_direct()
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use scalo::transport::{
        DeliveryGuarantee, PayloadFormat, RecordMeta, TransportBase, TransportResult,
    };

    use super::*;

    #[test]
    fn a_json_object_passes_through_unchanged() {
        let event = as_event(&Bytes::from_static(br#"{"id":"e1","level":"info"}"#));
        assert_eq!(event["id"], "e1");
        assert_eq!(event["level"], "info");
    }

    /// Dropping is not an option, so a payload Vector's protocol cannot carry
    /// as an object still arrives -- as the text it was.
    #[test]
    fn a_payload_that_is_not_a_json_object_arrives_as_a_message() {
        assert_eq!(
            as_event(&Bytes::from_static(b"not json at all"))["message"],
            "not json at all"
        );
        assert_eq!(
            as_event(&Bytes::from_static(b"[1,2,3]"))["message"],
            "[1,2,3]"
        );
        assert_eq!(as_event(&Bytes::new())["message"], "");
    }

    #[test]
    fn invalid_utf8_is_carried_lossily_rather_than_dropped() {
        let event = as_event(&Bytes::from_static(&[0xff, 0xfe, b'h', b'i']));
        assert!(
            event["message"].as_str().is_some_and(|s| s.ends_with("hi")),
            "the readable bytes must survive: {event}"
        );
    }

    #[test]
    fn either_end_on_direct_enables_the_bridge() {
        let mut config = Config::default();
        assert!(!is_enabled(&config));

        config.source.transport = crate::config::Transport::Direct;
        assert!(is_enabled(&config));

        config.source.transport = crate::config::Transport::Bus;
        config.sink.transport = crate::config::Transport::Direct;
        assert!(is_enabled(&config));
    }

    /// A refused hop is waited out to the push's deadline, never taken as a
    /// reason to stop the leg.
    #[test]
    fn a_refused_hop_is_retried_not_fatal() {
        assert!(matches!(
            retry_later(),
            EngineError::Transport(ref e) if e.is_recoverable()
        ));
    }

    /// A send the next stage did not take is held and retried, never dropped.
    #[test]
    fn a_send_not_taken_is_retried() {
        assert!(matches!(
            refusal(SendResult::Backpressured, 3),
            EngineError::Transport(ref e) if e.is_recoverable()
        ));
        assert!(matches!(
            refusal(SendResult::Fatal(TransportError::Send("refused".into())), 3),
            EngineError::Transport(ref e) if e.is_recoverable()
        ));
    }

    /// The deadlines nest strictly, outermost first: the intake hold, then the
    /// return hold with room for Vector's one-second sink batching, then each
    /// send. An inner hop that outlived the one around it would be cut off
    /// rather than answered.
    #[test]
    fn the_deadlines_nest_intake_over_return_over_send() {
        let send = Duration::from_millis(downstream_config(&SinkConfig::default()).send_timeout_ms);
        let (intake, ret) = (intake_hold(), return_hold());
        assert_eq!(send, Duration::from_millis(send_timeout_ms()));
        assert_eq!(
            [intake, ret, send].map(|hold| hold.as_millis()),
            [18_000, 16_500, 15_000],
            "docs/direct-transport.md gives these holds"
        );
        assert!(
            intake > ret + Duration::from_secs(1),
            "the {ret:?} return hold leaves Vector no room inside the {intake:?} intake hold"
        );
        assert!(
            ret > send,
            "a {send:?} send outlives the {ret:?} return hold"
        );
    }

    /// `source.listen_tls` and `sink.endpoint_tls` from the config file reach
    /// scalo's listener and client configs, and neither is set by default.
    #[test]
    fn grpc_tls_sections_reach_the_transport_configs() {
        use scalo::tls::{ClientTlsConfig, CryptoProfile, ServerTlsConfig, TrustChoice};

        let yaml = "source:\n  transport: direct\n  listen: 0.0.0.0:6000\n  listen_tls:\n    \
                    profile: cnsa2\n    cert_file: /etc/tls/tls.crt\n    key_file: /etc/tls/tls.key\n\
                    sink:\n  transport: direct\n  endpoint: https://dfe-loader:6000\n  endpoint_tls:\n    \
                    profile: cnsa2\n    trust: bundle\n    ca_paths: /etc/tls/ca.crt\n";
        let config: Config =
            scalo::yaml::from_str(yaml, "config.yaml", scalo::yaml::Profile::Config).unwrap();

        let upstream = upstream_config(&config.source);
        assert_eq!(upstream.listen.as_deref(), Some("0.0.0.0:6000"));
        assert_eq!(
            upstream.listen_tls,
            Some(ServerTlsConfig {
                profile: CryptoProfile::Cnsa2,
                ..ServerTlsConfig::from_files("/etc/tls/tls.crt", "/etc/tls/tls.key")
            })
        );

        let downstream = downstream_config(&config.sink);
        assert_eq!(
            downstream.endpoint.as_deref(),
            Some("https://dfe-loader:6000")
        );
        assert_eq!(downstream.send_timeout_ms, send_timeout_ms());
        assert_eq!(
            downstream.tls,
            Some(ClientTlsConfig {
                profile: CryptoProfile::Cnsa2,
                trust: TrustChoice::Bundle,
                ca_paths: vec!["/etc/tls/ca.crt".into()],
                ..ClientTlsConfig::default()
            })
        );

        let plaintext = Config::default();
        assert_eq!(upstream_config(&plaintext.source).listen_tls, None);
        assert_eq!(downstream_config(&plaintext.sink).tls, None);
    }

    /// A PushEvents is split so none outgrows what Vector's `vector` source
    /// decodes, and one record the intake admitted always fits on its own.
    #[test]
    fn no_push_to_vector_outgrows_what_its_source_decodes() {
        // Vector's `vector` source decode cap, its global decompressed-size cap.
        const VECTOR_DECODE_LIMIT: usize = 100 * 1024 * 1024;
        assert!(
            GrpcConfig::default().max_message_size <= VECTOR_PUSH_BYTES,
            "one record the intake admits must fit a push on its own"
        );
        const {
            assert!(
                VECTOR_PUSH_BYTES * 3 < VECTOR_DECODE_LIMIT,
                "a push at the budget must stay under Vector's cap at three times its payload"
            );
        }
    }

    /// A run ends at whichever budget it fills first.
    #[test]
    fn runs_stay_within_the_budgets_and_an_oversize_record_runs_alone() {
        let payload = |payload| RunSize { payload, parsed: 0 };
        let parsed = |parsed| RunSize { payload: 0, parsed };
        for (sizes, budget, runs) in [
            (&[][..], 10, &[][..]),
            (&[3, 3, 3], 100, &[(0, 3)]),
            (&[5, 5, 5], 10, &[(0, 2), (2, 3)]),
            (&[4, 20, 4], 10, &[(0, 1), (1, 2), (2, 3)]),
            (&[20, 1], 10, &[(0, 1), (1, 2)]),
        ] {
            for size in [&payload as &dyn Fn(usize) -> RunSize, &parsed] {
                let sizes: Vec<RunSize> = sizes.iter().map(|&n| size(n)).collect();
                let split: Vec<(usize, usize)> = runs_within(&sizes, size(budget))
                    .into_iter()
                    .map(|run| (run.start, run.end))
                    .collect();
                assert_eq!(split, runs, "{sizes:?}");
            }
        }
    }

    /// Separators inside a string make no value, so a long text is never taken
    /// for a large record, and an escaped quote doesn't end the string.
    #[test]
    fn a_payload_is_sized_by_the_values_it_parses_to() {
        let text = ",".repeat(1_000);
        for (payload, slots) in [
            (r#"{"a":[0,1],"b":{}}"#.to_owned(), 20),
            (format!("[{}0]", "[0],".repeat(1_000)), 4 + 5 * 1_000),
            (format!(r#"{{"message":"{text}"}}"#), 7),
            (format!(r#"{{"message":"a\"{text}\\","b":0}}"#), 9),
            (format!("{text} a line of text"), 1),
        ] {
            let bytes = slots * size_of::<serde_json::Value>();
            assert_eq!(parsed_size(payload.as_bytes(), 0), bytes, "{payload:.60}");
            assert!(
                parsed_size(payload.as_bytes(), usize::MAX) >= bytes,
                "the ceiling is under the exact size of {payload:.60}"
            );
        }
    }

    fn record(payload: impl Into<Bytes>) -> Record {
        Record {
            payload: payload.into(),
            key: None,
            headers: Vec::new(),
            metadata: RecordMeta {
                timestamp_ms: None,
                format: PayloadFormat::Json,
            },
        }
    }

    /// How many records `refusals` holds: its `Debug` is the only reader.
    fn handed_back(refusals: &Refusals) -> usize {
        let shown = format!("{refusals:?}");
        let count: String = shown.chars().filter(char::is_ascii_digit).collect();
        count.parse().expect("Refusals shows its count")
    }

    #[test]
    fn a_record_vector_cannot_take_is_handed_back_and_the_rest_sent() {
        let records = [
            record(r#"{"id":1}"#),
            record(format!(r#"{{"x":[{}0]}}"#, "0,".repeat(1_000))),
            record(format!("{}1{}", r#"{"k":"#.repeat(40), "}".repeat(40))),
            record("{oops not json"),
            record(r#"{"id":2}"#),
        ];
        let budget = 1_000 * size_of::<serde_json::Value>();
        let sizes: Vec<RunSize> = records
            .iter()
            .map(|r| RunSize {
                payload: r.payload.len(),
                parsed: parsed_size(&r.payload, budget),
            })
            .collect();
        for (dead_letter_unparsed, sent_count, refused) in [(true, 2, 3), (false, 3, 2)] {
            let refusals = Refusals::default();
            let (sent, events) =
                events_for_vector(&records, &sizes, budget, &refusals, dead_letter_unparsed);
            assert_eq!(sent.len(), sent_count, "{events:?}");
            assert_eq!(events.len(), sent_count);
            assert_eq!(handed_back(&refusals), refused);
        }

        assert!(EVENT_VALUES_MAX < GrpcConfig::default().max_batch_records);
        for (zeros, sent_count) in [(EVENT_VALUES_MAX - 1, 1), (EVENT_VALUES_MAX, 0)] {
            let large = record(format!(r#"{{"x":[{}0]}}"#, "0,".repeat(zeros - 1)));
            let sizes = [RunSize {
                payload: large.payload.len(),
                parsed: parsed_size(&large.payload, usize::MAX),
            }];
            let refusals = Refusals::default();
            let (sent, _) = events_for_vector(
                std::slice::from_ref(&large),
                &sizes,
                usize::MAX,
                &refusals,
                true,
            );
            assert_eq!(sent.len(), sent_count, "{zeros} zeros");
            assert_eq!(handed_back(&refusals), 1 - sent_count);
        }
    }

    /// Answers `answer` to every send that holds the record `bad`, takes the
    /// rest, and logs what each send held.
    struct Scripted {
        answer: fn() -> SendResult,
        sends: Mutex<Vec<String>>,
    }

    impl TransportBase for Scripted {
        fn close(&self) -> impl Future<Output = TransportResult<()>> + Send {
            std::future::ready(Ok(()))
        }
        fn is_healthy(&self) -> bool {
            true
        }
        fn name(&self) -> &'static str {
            "scripted"
        }
        fn delivery_guarantee(&self) -> DeliveryGuarantee {
            DeliveryGuarantee::Acknowledged
        }
    }

    impl TransportSender for Scripted {
        fn send(
            &self,
            _destination: &str,
            _payload: Bytes,
        ) -> impl Future<Output = SendResult> + Send {
            std::future::ready(SendResult::Ok)
        }

        fn send_batch(&self, records: &[Record]) -> impl Future<Output = SendResult> + Send {
            let held: Vec<_> = records
                .iter()
                .map(|r| String::from_utf8_lossy(&r.payload))
                .collect();
            let held = held.join(" ");
            let refused = held.contains("bad");
            self.sends.lock().expect("send log").push(held);
            std::future::ready(if refused {
                (self.answer)()
            } else {
                SendResult::Ok
            })
        }
    }

    /// A refused block is halved until the refused record is by itself, which
    /// is the one handed back, in two sends a halving. One that can clear is
    /// returned for the pipeline to retry.
    #[tokio::test]
    async fn a_refused_block_hands_back_only_the_record_that_is_refused() {
        let filtered = || SendResult::FilteredDlq;
        let rejected = || SendResult::Reject(TransportError::Send("no".into()));
        let busy = || SendResult::Backpressured;
        let halved = &["a bad c d", "a bad", "a", "bad", "c d"][..];
        for (answer, block, sends, refused) in [
            (filtered as fn() -> SendResult, "a bad c d", halved, 1),
            (rejected, "a bad c d", halved, 1),
            (filtered, "bad", &["bad"], 1),
            (rejected, "bad", &["bad"], 1),
            (filtered, "a c", &["a c"], 0),
            (busy, "a bad c d", &["a bad c d"], 0),
        ] {
            let sender = Scripted {
                answer,
                sends: Mutex::default(),
            };
            let refusals = Refusals::default();
            let records: Vec<Record> = block.split(' ').map(|r| record(r.to_owned())).collect();

            let sent = send_to_next_stage(&sender, &records, &refusals).await;

            let retried = matches!(answer(), SendResult::Backpressured);
            assert_eq!(sent.is_err(), retried, "{block}: {sent:?}");
            assert_eq!(*sender.sends.lock().expect("send log"), sends, "{block}");
            assert_eq!(handed_back(&refusals), refused, "{block}");
        }
    }

    /// The `listener` and `guarantee` of every `pipeline_delivery_guarantee`
    /// series `snapshotter` saw, `(none)` for a series with no listener.
    fn guarantees(snapshotter: &metrics_util::debugging::Snapshotter) -> Vec<(String, String)> {
        let mut published: Vec<(String, String)> = snapshotter
            .snapshot()
            .into_vec()
            .into_iter()
            .filter(|(key, ..)| key.key().name() == "pipeline_delivery_guarantee")
            .map(|(key, ..)| {
                let label = |name: &str| {
                    key.key()
                        .labels()
                        .find(|l| l.key() == name)
                        .map_or_else(|| "(none)".to_owned(), |l| l.value().to_owned())
                };
                (label("listener"), label("guarantee"))
            })
            .collect();
        published.sort();
        published
    }

    /// Each leg's pipeline publishes its own guarantee series, told apart by
    /// `listener`, and nothing writes the unlabelled series.
    #[tokio::test(flavor = "current_thread")]
    async fn each_leg_publishes_its_own_guarantee() {
        let mut config = Config::default();
        config.source.transport = crate::config::Transport::Direct;
        config.source.listen = "127.0.0.1:0".into();
        config.sink.transport = crate::config::Transport::Direct;
        config.sink.endpoint = "http://127.0.0.1:1".into();
        config.bridge.from_vector = "127.0.0.1:0".into();
        let engine = BatchEngine::new(scalo::worker::engine::BatchProcessingConfig::default());
        let runtime = BridgeRuntime {
            engine: Some(Arc::new(engine)),
            ..BridgeRuntime::default()
        };
        let bridge = Bridge::build(&config, runtime).await.expect("bridge binds");

        // One thread, so every task the bridge spawns records here.
        let recorder = metrics_util::debugging::DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        let _recording = metrics::set_default_local_recorder(&recorder);
        let stop = CancellationToken::new();
        let task = tokio::spawn(bridge.run(stop.clone(), stop.clone(), CancellationToken::new()));
        tokio::time::sleep(Duration::from_millis(200)).await;
        stop.cancel();
        task.await
            .expect("bridge task")
            .expect("a shutdown is not a leg failure");

        assert_eq!(
            guarantees(&snapshotter),
            vec![
                ("inbound".to_owned(), "at_least_once".to_owned()),
                ("outbound".to_owned(), "at_least_once".to_owned()),
            ]
        );
    }

    /// A leg that stops on its own takes the service down with it. One that
    /// stops cleanly does not.
    #[test]
    fn a_failed_leg_signals_the_service_and_returns_its_error() {
        let failed = CancellationToken::new();
        assert!(leg_ended("inbound", Ok(()), &failed).is_ok());
        assert!(!failed.is_cancelled());

        let ended = leg_ended("outbound", Err(EngineError::Sink("gone".into())), &failed);
        assert!(
            failed.is_cancelled(),
            "a failed leg must signal the service"
        );
        let message = ended.expect_err("a failed leg is an error").to_string();
        assert!(
            message.contains("outbound") && message.contains("gone"),
            "{message}"
        );
    }
}
