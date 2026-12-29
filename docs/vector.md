# Vector

Vector is the child process in [dfe-transform-vector](architecture.md) that does the transform work. The supervisor spawns it, restarts it and merges its metrics.

| | |
|---|---|
| Repo | [hyperi-io/dfe-transform-vector][repo] |
| Code | `src/vector/`, `src/health.rs`, `src/metrics/` |
| Image | `ghcr.io/hyperi-io/dfe-transform-vector` |
| Vector release | Baked in, `VECTOR_VERSION` in `src/deployment.rs` |
| Config reference | [config.example.yaml](../config.example.yaml) |
| Config keys | `vector`, `metrics`, `source.acknowledgements` |
| Ops port 9090 | `/livez`, `/readyz`, `/metrics`, `/scaling/pressure` |
| Vector exporter | `127.0.0.1:9598`, loopback only |
| Metrics | Listed under [Key metrics](#key-metrics) |

Vector is `Running` once it is alive 500 ms after spawn. An exit nobody asked for is a crash, followed by a restart after the backoff.

```mermaid
---
config:
  theme: base
  fontFamily: Inter, -apple-system, Segoe UI, Roboto, Helvetica, Arial, sans-serif
  themeVariables:
    fontSize: 15px
    lineColor: "#64748B"
    primaryTextColor: "#0F172A"
    actorBkg: "#FFFFFF"
    actorBorder: "#94A3B8"
    actorTextColor: "#0F172A"
    actorLineColor: "#64748B"
    signalColor: "#64748B"
    signalTextColor: "#0F172A"
    noteBkgColor: "#FFFFFF"
    noteBorderColor: "#94A3B8"
    noteTextColor: "#0F172A"
  themeCSS: >-
    .messageText{paint-order:stroke;stroke:#FFFFFF;stroke-width:3px;stroke-linejoin:round}
---
stateDiagram-v2
    direction LR
    accTitle: L4 Detail -- Vector lifecycle
    accDescr: The supervisor initialises and validates, then starts Vector. Vector is running once it is alive 500 ms after spawn, and a reload returns to running. A crash from starting or running waits out the backoff and starts again. Shutdown ends the lifecycle.
    state "Shutting down" as ShuttingDown
    [*] --> Initialising
    Initialising --> Validating
    Validating --> Starting
    Starting --> Running: settled
    Running --> Reloading: change
    Reloading --> Running: done
    Running --> Crashed: exit
    Starting --> Crashed: exit
    Crashed --> Starting: backoff
    Running --> ShuttingDown: SIGTERM
    ShuttingDown --> [*]
```

*Figure 1. L4 Detail -- Vector lifecycle.* Up: [L3 Components -- dfe-transform-vector](architecture.md).

## How it works

Of these states `/readyz` can answer 200 in `Running` and `Reloading` alone, and the sink and idle rules under Interfaces apply on top.

Startup runs in this order: the config loads and validates, the runtime binds the ops listener, `/readyz` starts reporting the lifecycle, `vector --version` is checked against `vector.version`, the directory is assembled, `vector validate` passes, the bridge binds its listeners on direct, and Vector is spawned. A failure before the spawn stops the process with its error.

Any exit Vector was not asked for is a crash, exit 0 included. `crashes_total` counts it, the lifecycle reads `Crashed`, and Vector is respawned after a backoff that starts at 1 s, doubles to 60 s, each wait spread by 20% either way, and resets once a run has lasted five minutes. There is no crash limit, and `restarts_total` counts each respawn. One Vector runs per pod, and replicas scale out.

SIGTERM or SIGINT stops the intake. Vector then gets a SIGTERM and has 55 s to exit before a SIGKILL. The bridge drains for up to 15 s and the process exits 0. It exits non-zero after a longer drain, or where a bridge leg failed and started the shutdown.

On a version mismatch `strict` and `warn` emit a security data-quality event, and no metric records it.

| `vector.version_check` | On a mismatch |
|---|---|
| `strict` (the default) | Logs it and exits |
| `warn` | Logs a warning and continues |
| `disabled` | Runs no check, not even `vector --version` |

## Interfaces

All of these are on `metrics.address`, 9090 by default.

| Path | Answers |
|---|---|
| `/livez` | 200 whenever the ops listener answers |
| `/readyz` | 200 or 503, below |
| `/metrics` | The supervisor's metrics and every merged `vector_*` |
| `/scaling/pressure` | scalo's scaling pressure |

`/readyz` answers 503 `{"status":"starting"}` until the runtime hands the service over. A bus config with no topics then idles: 200, `pipeline_idle` 1, no Vector, until the config file names a topic. Once running, it answers 503 unless the lifecycle is `Running` or `Reloading`, and when the sink has held or rejected records for `metrics.sink_stall_secs` (60 by default) without delivering any. On direct the bridge's gRPC transports report there as well. `Reloading` is entered only from `Running`, so a change landing mid crash-backoff can't turn it to 200.

## Scaling and failure

With `source.acknowledgements.enabled`, the default, delivery is at-least-once on both transports. On bus the sink's acknowledgements hold Vector's source offsets until delivery, so a crash redelivers from the last committed offset. On direct a push is answered once the next hop has it. With acknowledgements off, both answer at receipt.

A record that fails a transform, is over the next stage's message-size ceiling, or on direct isn't JSON, is a dead letter ([what doesn't become one](architecture.md#dead-letters)). On direct it goes to scalo's file DLQ, NDJSON under `/var/spool/scalo/dlq` on the contract's `dlq` writable path. So do a record nested too deep for Vector to decode, one holding over 990,000 values, one [too large for the pod's memory](direct-transport.md#scaling-and-failure) once parsed and a run Vector's source rejects for good. On bus it goes to `sink.dlq_topic` (see [Config engine](internals.md#interfaces)), counted in `vector_component_sent_events_total{component_id="dfe_dlq_sink"}` and in no drop counter.

With `dlq.enabled: false` an errored record is passed on unchanged unless its transform sets `drop_on_error: true`, so a masking transform that fails sends the record on unmasked. On direct a record that isn't JSON is wrapped as a `message`. An oversize record is dropped and counted in `pipeline_dead_letters_dropped_total{reason="too_large"}`. One nested too deep, holding too many values or too large once parsed, and a run Vector rejects, are dropped and counted under `reason="rejected"`.

On bus a record the broker rejects for good is dropped and counted under `rejected` whatever `dlq` says. With a direct source and a bus sink the broker's rejection comes back to the bridge, so the run it was in goes to the file DLQ.

The `dlq` path is an emptyDir with a 1 GiB limit, so the files go with the pod unless `writablePaths.dlq.persistence.enabled` gives it a claim, and by default the files take no more than that, the oldest going first. Kubernetes evicts a pod that writes past the volume's limit, so raise both together. A direct run that can't write its file DLQ doesn't start. Point `dlq.file.path` at a directory you can write.

On bus Vector holds the records, bounded by its `buffer` settings and the container's memory limit.

`vector.data_dir` sits on the contract's `data` writable path, an emptyDir unless `writablePaths.data.persistence.enabled` gives it a claim, so a disk buffer outlives a Vector restart but not a pod. A disk buffer answers for a record before the record is written to the file, so a Vector killed in between loses it. A memory buffer, the default, answers only once the sink has delivered. The supervisor logs `DISK BUFFER HAS NO DURABLE STORAGE` at startup when a disk buffer sits on ephemeral storage.

## Key metrics

Metric names are bare unless `metrics.namespace` is set, and `dfe-transform-vector metrics-manifest` prints the catalogue. The supervisor's metrics:

- `transform_vector_lifecycle_state{state}`, 1 on the current state, and `pipeline_ready`.
- `crashes_total` and `restarts_total`, since the service started.
- `transform_vector_config_reloads_total{result}`, `config_reloads_total{result}` and `config_validation_errors_total`.
- `transform_vector_scrape_failures_total` and `transform_vector_sink_errors_total`.
- The record counters below, derived from Vector's component counters, since Vector and not the supervisor owns the Kafka client.

Each supervisor metric reads one Vector counter on the components named, and the list under the table says what two of them subtract. `received`, `sent` and `discarded` are `vector_component_<name>_events_total`, and `errors` is `vector_component_errors_total`.

| Supervisor metric | Counter | `component_id` |
|---|---|---|
| `records_received_total` | received | `dfe_source` |
| `records_processed_total` | sent | `dfe_sink` |
| `records_delivered_total` | sent | `dfe_sink` |
| `records_filtered_total` | discarded | `dfe_failed` |
| `records_error_total` | discarded | `dfe_sink`, `dfe_size_cap`, `dfe_dlq_sink` |
| `transform_vector_sink_errors_total` | errors | `dfe_sink` |
| `pipeline_dead_letters_dropped_total{reason="too_large"}` | discarded | `dfe_size_cap` |
| `pipeline_dead_letters_dropped_total{reason="rejected"}` | discarded | `dfe_sink`, `dfe_dlq_sink` |
| Dead letters on the DLQ topic | sent | `dfe_dlq_sink` |

- `records_processed_total` and `records_delivered_total` subtract the failed records direct carries back, the `received` count on `dfe_failed_return`.
- `records_filtered_total` is the VRL aborts. With `dlq.enabled: false`, or a transform that sets `drop_on_error` or `reroute_dropped` to `false`, Vector counts them on the transform's own `component_id` instead.
- The two `pipeline_dead_letters_dropped_total` series grow by what their counter grows.
- Dead letters on the DLQ topic have no supervisor counter of their own. The Vector series is merged with the other `vector_*` series.

The scrape reads Vector's exporter on scalo's metrics interval and re-registers every sample. A failed scrape is not fatal: it counts `transform_vector_scrape_failures_total`, warns at most once every five minutes, and leaves readiness as it was. A response over 4 MiB is a failed scrape, not a partial merge. A counter is set with `absolute` and carried across Vector restarts: a total that falls is a restarted Vector, and the old count becomes a base. A histogram arrives pre-aggregated, so each `_bucket` registers as a counter with its `le` label. A gauge Vector stops reporting is zeroed after `metrics.vector_metrics_expiry_ticks` scrapes, a counter is forgotten after 240, and at most 50,000 series merge.

dfe-infra's values set a CPU target and, on its single, scale and mesh profiles, add a pressure trigger through `keda.extraTriggers`. The supervisor feeds `scaling_pressure`, on a scale of 0 to 100, from each scrape of Vector's exporter:

- `kafka_lag`, on bus alone, is `vector_kafka_consumer_lag` on `dfe_source` summed over this pod's partitions, less one `source.commit_interval_ms` of intake. 100,000 records waiting reads 100, and the first scrape feeds none.
- `buffer_depth` is how full the `dfe_sink` buffer is. A full one adds 30 on bus and reads 100 on direct.
- Pod memory at `scaling.memory_gate_threshold` of its limit reads 100.
- A Vector that is down or a stalled sink reads 0.

CPU is not part of it, so a pod that is compiling VRL with nothing waiting reads near 0.

## Related

- [Config engine](internals.md), what Vector is started on
- [Direct transport](direct-transport.md), the bridge on the direct path
- [librdkafka.md](librdkafka.md), the Kafka client Vector runs on the bus

[repo]: https://github.com/hyperi-io/dfe-transform-vector
