# Config engine

The config engine is the part of [dfe-transform-vector](architecture.md) that turns one small YAML and your transform files into the directory Vector runs on.

| | |
|---|---|
| Repo | [hyperi-io/dfe-transform-vector][repo], `src/config/` |
| Image | `ghcr.io/hyperi-io/dfe-transform-vector` |
| Chart | Assembled at release from `src/deployment.rs` |
| Config reference | [reference/configuration.md](reference/configuration.md) |
| Example config | [config.example.yaml](../config.example.yaml) |
| Kafka settings | [librdkafka.md](librdkafka.md) |
| Endpoints | - |
| Writes | `vector.config_dir`, reloads in `<config_dir>.next` |
| Metrics | Listed under [Key metrics](#key-metrics) |

It runs at startup and again on every transform reload. Vector never reads a directory that failed `vector validate`.

```mermaid
---
config:
  theme: base
  look: neo
  fontFamily: Inter, -apple-system, Segoe UI, Roboto, Helvetica, Arial, sans-serif
  flowchart:
    curve: linear
    nodeSpacing: 40
    rankSpacing: 64
    padding: 18
    wrappingWidth: 280
    htmlLabels: true
  elk:
    preset: modelOrder
    nodePlacementStrategy: BRANDES_KOEPF
    nodePlacementAlignment: BALANCED
  themeVariables:
    fontSize: 15px
    lineColor: "#64748B"
    primaryTextColor: "#0F172A"
    nodeBorder: "#334155"
    clusterBorder: "#0072B2"
    edgeLabelBackground: "#FFFFFF"
  themeCSS: >-
    p{margin:0}
    .node[data-look] rect,.node[data-look] path,.node[data-look] polygon,.node[data-look] .outer-path{filter:drop-shadow(0 1px 2px rgba(15,23,42,.10)) drop-shadow(0 6px 14px rgba(15,23,42,.10))}
    .node rect{rx:10px;ry:10px}
    .cluster rect{rx:16px;ry:16px}
    .node .label div{min-width:150px}
    .node.decision .label div{min-width:0}
    .cluster[data-look] rect{filter:none}
    .nodeLabel{line-height:1.35}
    .nodeLabel b{font-weight:600;font-size:15px;letter-spacing:-0.01em}
    .nodeLabel span{font-size:12.5px;font-weight:400;color:#334155}
    .cluster-label span.nodeLabel{display:inline-block;background:#FFFFFF;color:#0B2A3F;border:1.5px solid #0072B2;border-radius:999px;padding:2px 12px;font-size:11.5px;font-weight:700;letter-spacing:.09em;text-transform:uppercase}
    .flowchart-link{stroke-width:1.75px}
    .labelBkg{background:transparent!important}
    span.edgeLabel{display:inline-block;background:#FFFFFF!important;color:#1E293B;border:1px solid #94A3B8;border-radius:999px;padding:2px 10px;font-size:12px;font-weight:500}
    span.edgeLabel p{background:transparent!important}
    span.edgeLabel:empty{display:none}
    .label-icon{width:20px;height:20px;vertical-align:-4px;margin-right:6px}
    .icon-shape path[stroke-width="0"][fill="none"]{fill:#FFFFFF;stroke:#FFFFFF;stroke-width:12px;stroke-linejoin:round}
    .icon-shape p{background:transparent!important;color:#0F172A}
    .ingest .label-icon{color:#0E8A7D}
    .xform .label-icon{color:#7B4FB0}
    .load .label-icon{color:#0072B2}
    .bus .label-icon{color:#A8517F}
    .store .label-icon{color:#00785A}
    .ui .label-icon{color:#D9480F}
    .ext .label-icon{color:#64748B}
---
flowchart LR
    accTitle: L4 Detail -- Config engine
    accDescr: The config is loaded through its cascade and validated, and the secret files are written. The source is generated, the transform files are read and wired into a checked graph. The sink is generated and vector validate gates the directory before Vector is started or sent a SIGHUP.

    subgraph s1["1 Load"]
        direction TB
        load("<b>Load cascade</b>") --> check("<b>Validate config</b>") --> secrets("<b>Write secret files</b>")
    end
    subgraph s2["2 Wire"]
        direction TB
        source("<b>Generate source</b>") --> read("<b>Read transforms</b>") --> wire("<b>Wire and check</b>")
    end
    subgraph s3["3 Gate"]
        direction TB
        sink("<b>Generate sink</b>") --> gate("<b>vector validate</b>")
    end
    s1 --> s2 --> s3
  class load,check,secrets,source,read,wire,sink,gate part
  classDef ext fill:#F4F6F8,stroke:#94A3B8,stroke-width:1.5px,stroke-dasharray:5 4,color:#0F172A
  classDef ingest fill:#FFFFFF,stroke:#0E8A7D,stroke-width:3px,color:#0F172A
  classDef xform fill:#FFFFFF,stroke:#7B4FB0,stroke-width:3px,color:#0F172A
  classDef load fill:#FFFFFF,stroke:#0072B2,stroke-width:3px,color:#0F172A
  classDef bus fill:#FFFFFF,stroke:#A8517F,stroke-width:3px,color:#0F172A
  classDef store fill:#FFFFFF,stroke:#00785A,stroke-width:3px,color:#0F172A
  classDef ui fill:#FFFFFF,stroke:#D9480F,stroke-width:3px,color:#0F172A
  classDef decision fill:#FFFFFF,stroke:#9A6700,stroke-width:3px,color:#0F172A
  classDef error fill:#FFFFFF,stroke:#C2410C,stroke-width:3px,color:#0F172A
  classDef control fill:#FFFFFF,stroke:#334155,stroke-width:3px,color:#0F172A
  classDef part fill:#FFFFFF,stroke:#94A3B8,stroke-width:1.5px,color:#0F172A
  style s1 fill:none,stroke:#0072B2,stroke-width:1.5px,stroke-dasharray:6 4
  style s2 fill:none,stroke:#0072B2,stroke-width:1.5px,stroke-dasharray:6 4
  style s3 fill:none,stroke:#0072B2,stroke-width:1.5px,stroke-dasharray:6 4
```

*Figure 1. L4 Detail -- Config engine. Read each stage top to bottom, then right.* Up: [L3 Components -- dfe-transform-vector](architecture.md).

## How it works

`dfe-transform-vector --config <file> assemble <dir>` writes what `run` hands Vector, without starting it.

The wiring follows these rules:

- The source is always `dfe_source` and the sink always `dfe_sink`.
- A transform with no or empty `inputs` reads `dfe_source`, and an input written `source` becomes `dfe_source` in the file Vector reads.
- An input names a component (`parse`) or one of its named outputs (`split.accepted`). A `route` or `exclusive_route` has named outputs only, so a bare reference to one is rejected.
- Every output nothing reads feeds the sink, through `dfe_size_cap` on bus, each unread route and its `_unmatched` included.
- A transform file declares only `transforms` and `enrichment_tables`. A `sources:` key, a `lua` transform, or a table outside `transforms.data_dir` or on a credential path is rejected.
- A transform can't read a file, reach the network or inflate a record. A transform that sets `file` or `files` is rejected, and so is VRL anywhere in one that calls `get_hostname`, `http_request`, `dns_lookup`, `reverse_dns`, `parse_proto`, `encode_proto`, `validate_json_schema`, `decode_gzip`, `decode_zlib`, `decode_zstd`, `decode_lz4` or `decode_snappy`, or passes `psl` to `parse_etld` or `alias_sources` to `parse_groks`. dfe-transform-vrl rejects the same functions.
- Every `inputs` reference must resolve, every transform must be reachable from `dfe_source`, and the graph must have no cycle. The error names the component: `component 'enrich' references undefined input 'parser'`.
- Once every enrichment table file proves readable, `vector validate --no-environment` over the directory is the last gate. Its failure is reported as the components Vector named and their VRL error codes. Vector's report quotes the failing source, so none of that is logged.

## Interfaces

The files in `vector.config_dir`, which a reload swaps whole:

| File | What it holds |
|---|---|
| `00_global.yaml` | `timezone`, `data_dir`, API switch, secret backends |
| `00_source.yaml` | `dfe_source` |
| `50_NNN_<file>` | One transform file, its `inputs` wired |
| `90_sink.yaml` | `dfe_sink` |
| `99_observability.yaml` | Vector's metrics exporter |
| `.secrets/` | Owner-only files for a SASL credential given as text |

- `00_global.yaml` sets `timezone: UTC`, and holds one `directory` secret backend per credential source.
- `dfe_source` is a `kafka` source on bus, with the librdkafka layers in [librdkafka.md](librdkafka.md), or a `vector` source on `bridge.to_vector` on direct.
- Each transform file is re-serialised, in filename order.
- On bus `dfe_sink` is a `kafka` sink behind the `dfe_size_cap` route, with `dfe_size_cap_dlq` and `dfe_dlq_sink` for the records it holds back. On direct it is a `vector` sink dialling `bridge.from_vector`.
- `99_observability.yaml` sends `internal_metrics` to a `prometheus_exporter` on `metrics.vector_metrics_address`.

Credentials appear only as references: `SECRET[dfe_source_sasl.username]` for a `secret_dir`, `SECRET[dfe_credentials.source_sasl_username]` for a credential given as text. The assembler rejects a `secret_dir` that lacks its `username` or `password` file.

`dfe_size_cap` is a `route` that sends a record whose encoded length is over the producer's `message.max.bytes` less 128 bytes for the key, headers and framing out of its `_unmatched` output, and the rest out of `within_cap` to the sink. `message.max.bytes` is scalo's pipeline-wide record ceiling of 16 MiB unless the central profile or `sink.librdkafka_options` sets it. librdkafka's default of 1,000,000 bytes would refuse records the rest of the chain accepts.

While `dlq.enabled` is true, `dfe_size_cap_dlq` remaps each record from `_unmatched` into scalo's DLQ entry and `dfe_dlq_sink` writes it to `sink.dlq_topic` (`dfe_transform_dlq`, the shared topic dfe-loader loads). The entry is `truncated`: `original_bytes` is the record's length, `reason` names it and the ceiling, `destination` is `sink.topic`, and `_raw` is the first bytes as base64 with `_raw_encoding: base64`. The `_org_id`, `_source`, `_timestamp_received` and `_tags` values that fit are copied beside it, and any that do not are named in `header_dropped`.

The head and the copied values share `dlq.max_payload_bytes`, 512 KiB by default, held to half of what `message.max.bytes` leaves. `null` leaves that half alone as the limit. `dfe_dlq_sink` uses the main sink's brokers, credentials and librdkafka options, writes JSON with no key, and holds in a 500-event memory buffer that blocks when full, so an unreachable broker back-pressures the source rather than dropping the entry. With `dlq.enabled: false` there is no remap or second sink, and `dfe_size_cap` is a `filter` that drops the record.

While `dlq.enabled` is true, records a transform errors on are routed too. Each `remap` gets `drop_on_error` and `reroute_dropped`, unless it sets either to `false` or your own transform reads its `dropped` output. `dfe_failed` keeps the errors from those outputs and discards the aborts. `dfe_failed_dlq` turns an error into scalo's DLQ entry for `dfe_dlq_sink`, with the record under `_json`, or its head under `_raw` when it is over the head cap above.

On direct `dfe_failed_return` hands a failed record back through `dfe_sink` to the bridge, under a random key kept in `vector.data_dir/dead-letter-key`. A transform's error reason is cut to 1,024 characters.

## Scaling and failure

Every `reload.poll_interval_secs` (30 by default) the watcher polls the config file and the `.yaml` and `.yml` files of `transforms.dir`, or the listed `transforms.files`. The config file is the one `--config` or `DFE_TRANSFORM_VECTOR_CONFIG` names, else `./settings.yaml`. A `settings.yaml` read from `/config` or `~/.config` isn't watched. A kubelet ConfigMap update, which repoints the `..data` symlink, counts as a change.

A SIGHUP to the supervisor starts the same reload. An edit made while the service starts counts too. Enrichment table files are not watched, and with `reload.enabled: false` nothing is, and a SIGHUP is logged and ignored.

1. The config is re-read and validated.
2. A change to the app's keys outside the `transforms` block is rejected. The watcher logs `non-transform config changed -- requires pod restart`, counts `rejected`, and keeps the running config. The change stays in the file, so every later transform change is rejected until the pod restarts or the edit is reverted, which lets the next transform change reload. scalo's sections in the file are read once at startup and not compared: an edit to one needs a restart, and the watcher reloads the transforms and counts `success` without applying it.
3. A transform change is assembled into `<config_dir>.next`, its table files checked and `vector validate` run there. A failure is logged and counted `error`, and the directory Vector reads is untouched.
4. The two directories swap in one `renameat2(RENAME_EXCHANGE)`, so a Vector restarted mid-reload reads the old directory or the staged one. A filesystem that can't swap directories gets the files copied in place, which is not atomic.
5. Vector gets a SIGHUP, and its exporter is read for the outcome: `vector_reloaded_total` counts `success`, a refusal in `vector_component_errors_total` counts `error` and swaps the old directory back, and no answer within 60 s counts `unconfirmed`.

A failed file change is retried on the same files, from twice the poll interval to one minute. A failed SIGHUP reload of unchanged files waits for the next change or SIGHUP. `transform_vector_config_reloads_total{result}` counts `success`, `error`, `rejected` and `unconfirmed`. scalo's `config_reloads_total{result}` counts `success`, and every other outcome as `error`.

In a chart deployment an edit to the config or a file set rolls the pods anyway, because the chart hashes both into the pod template.

## Key metrics

A reload's outcome adds one to both reload counters on `:9090/metrics`.

| Metric | Healthy when |
|---|---|
| `transform_vector_config_reloads_total{result}` | `success` per change. `rejected`: an edit awaits restart |
| `config_reloads_total{result}` | No `error`, which is any outcome but `success` |
| `config_validation_errors_total` | Flat |

## Related

- [Vector](vector.md), the process the directory is handed to
- [reference/configuration.md](reference/configuration.md), the config layers and the chart
- [templates/bus.yaml](../templates/bus.yaml) and [templates/direct.yaml](../templates/direct.yaml), whole runnable topologies

[repo]: https://github.com/hyperi-io/dfe-transform-vector
