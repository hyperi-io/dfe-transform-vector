# dfe-transform-vector architecture

dfe-transform-vector runs a Vector pipeline as a DFE transform stage, for the transforms beyond VRL's `remap`. A Rust supervisor is PID 1 and gives Vector what every DFE app has: one config, one ops port, health, metrics and restarts.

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
    accTitle: L3 Components -- dfe-transform-vector
    accDescr: The previous stage sends records into the pod and the config and transform files configure it. Inside, the supervisor starts Vector and scrapes its metrics, and Vector handles the records. Records leave for the next stage and metrics go to the collector.
    prev("<b>Records in</b><br/><span>*_land topic or Push</span>")
    files("<b>Config files</b><br/><span>config and transforms</span>")
    subgraph POD["dfe-transform-vector"]
        direction TB
        sup[["<b>Supervisor</b><br/><span>config, process, metrics</span>"]]
        data[["<b>Records</b><br/><span>bridge and Vector</span>"]]
        sup -->|starts, scrapes| data
    end
    next("<b>Records out</b><br/><span>*_load topic or Push</span>")
    collector("<b>Metrics collector</b><br/><span>scrape or OTLP</span>")
    prev -->|records| POD
    files -->|config| POD
    POD -->|records| next
    POD -->|metrics| collector
  class prev,next bus
  class collector ext
  class files store
  class sup,data part
    %% merrow:begin
    classDef ingest fill:#FFFFFF,stroke:#0E8A7D,stroke-width:3px,color:#0F172A
    classDef xform fill:#FFFFFF,stroke:#7B4FB0,stroke-width:3px,color:#0F172A
    classDef load fill:#FFFFFF,stroke:#0072B2,stroke-width:3px,color:#0F172A
    classDef bus fill:#FFFFFF,stroke:#A8517F,stroke-width:3px,color:#0F172A
    classDef store fill:#FFFFFF,stroke:#00785A,stroke-width:3px,color:#0F172A
    classDef ui fill:#FFFFFF,stroke:#D9480F,stroke-width:3px,color:#0F172A
    classDef ext fill:#F4F6F8,stroke:#94A3B8,stroke-width:1.5px,stroke-dasharray:5 4,color:#0F172A
    classDef decision fill:#FFFFFF,stroke:#9A6700,stroke-width:3px,color:#0F172A
    classDef error fill:#FFFFFF,stroke:#C2410C,stroke-width:3px,color:#0F172A
    classDef control fill:#FFFFFF,stroke:#334155,stroke-width:3px,color:#0F172A
    classDef part fill:#FFFFFF,stroke:#94A3B8,stroke-width:1.5px,color:#0F172A
    style POD fill:none,stroke:#0072B2,stroke-width:1.5px,stroke-dasharray:6 4
    %% merrow:end
```

*Figure 1. L3 Components -- dfe-transform-vector.* Up: [L2 Services -- DFE deployment](https://github.com/hyperi-io/dfe-infra/blob/main/docs/architecture.md). Down: L4 Detail -- Supervisor and records, below.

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
flowchart TB
    accTitle: L4 Detail -- Supervisor and records
    accDescr: The config engine writes the Vector config that the process manager starts Vector on, and the supervisor scrapes Vector's metrics and merges them into its own. On the direct transport the bridge intake hands records to Vector and the bridge return takes them back.
    subgraph SUP["Supervisor"]
        direction LR
        cfg("<b>Config engine</b><br/><span>writes Vector's config</span>")
        proc("<b>Process manager</b><br/><span>spawns, restarts</span>")
        merge("<b>Metrics merge</b><br/><span>vector_* into ours</span>")
        cfg --> proc
    end
    subgraph DATA["Records"]
        direction LR
        intake("<b>Bridge intake</b><br/><span>direct only</span>")
        vec("<b>Vector</b><br/><span>the transform</span>")
        ret("<b>Bridge return</b><br/><span>direct only</span>")
        intake -.-> vec -.-> ret
    end
    SUP -->|starts, scrapes| DATA
  class cfg,proc,intake,vec,ret,merge part
    %% merrow:begin
    classDef ingest fill:#FFFFFF,stroke:#0E8A7D,stroke-width:3px,color:#0F172A
    classDef xform fill:#FFFFFF,stroke:#7B4FB0,stroke-width:3px,color:#0F172A
    classDef load fill:#FFFFFF,stroke:#0072B2,stroke-width:3px,color:#0F172A
    classDef bus fill:#FFFFFF,stroke:#A8517F,stroke-width:3px,color:#0F172A
    classDef store fill:#FFFFFF,stroke:#00785A,stroke-width:3px,color:#0F172A
    classDef ui fill:#FFFFFF,stroke:#D9480F,stroke-width:3px,color:#0F172A
    classDef ext fill:#F4F6F8,stroke:#94A3B8,stroke-width:1.5px,stroke-dasharray:5 4,color:#0F172A
    classDef decision fill:#FFFFFF,stroke:#9A6700,stroke-width:3px,color:#0F172A
    classDef error fill:#FFFFFF,stroke:#C2410C,stroke-width:3px,color:#0F172A
    classDef control fill:#FFFFFF,stroke:#334155,stroke-width:3px,color:#0F172A
    classDef part fill:#FFFFFF,stroke:#94A3B8,stroke-width:1.5px,color:#0F172A
    style SUP fill:none,stroke:#0072B2,stroke-width:1.5px,stroke-dasharray:6 4
    style DATA fill:none,stroke:#0072B2,stroke-width:1.5px,stroke-dasharray:6 4
    %% merrow:end
```

*Figure 2. L4 Detail -- Supervisor and records. The arrows between Bridge intake, Vector and Bridge return are the direct transport. On the bus Vector reads and writes Kafka itself.* Up: L3 Components -- dfe-transform-vector, above. Down: [L4 Detail -- Config engine](internals.md), [L4 Detail -- Vector](vector.md), [L4 Detail -- Direct transport bridge](direct-transport.md#how-it-works).

## How data flows

1. The **Config engine** turns the big-dial config and your transform files into a Vector config directory, wires the graph and runs `vector validate`.
2. The **Process manager** spawns **Vector** on that directory, and restarts it after a crash.
3. On the bus, Vector's `kafka` source reads `<source>_land`. On the direct transport, the **Bridge intake** takes Push calls on port 6000 and hands records to Vector over loopback.
4. Vector runs the transforms.
5. On the bus, Vector's `kafka` sink writes `<source>_load`. On direct, the **Bridge return** takes Vector's output and pushes it to the next stage.
6. The **Metrics merge** scrapes Vector's exporter and serves its `vector_*` series beside the supervisor's, on one port and one OTLP push.

## Components

The two boxes in Figure 1, then the parts inside each, as Figure 2 draws them:

| Part | Role | Page |
|---|---|---|
| Supervisor | Configures, runs and measures Vector | [internals.md](internals.md) |
| Records | Carries records through Vector | [direct-transport.md](direct-transport.md) |

- Supervisor
  - Config engine: builds and validates Vector's config, and reloads transforms ([internals.md](internals.md))
  - Process manager: spawns Vector, forwards SIGTERM, restarts it with backoff ([vector.md](vector.md#how-it-works))
  - Metrics merge: serves Vector's metrics with the supervisor's ([vector.md](vector.md#interfaces))
- Records
  - Bridge intake: translates scalo `Transport/Push` into Vector's `PushEvents` ([direct-transport.md](direct-transport.md))
  - Vector: the upstream binary, at the version `VECTOR_VERSION` pins ([vector.md](vector.md))
  - Bridge return: takes Vector's output and pushes it onward ([direct-transport.md](direct-transport.md))

You write the `transforms:` and `enrichment_tables:` blocks. The supervisor generates the source, the sink and the observability config.

## External dependencies

What the stage talks to, and what can stand in for it:

| Dependency | Needed for | Swappable |
|---|---|---|
| Kafka | The bus transport, read and written by Vector | Any reachable broker |
| A DFE service over gRPC | The direct sink, `http://dfe-loader:6000` by default | Any stage running a Push listener |
| Dead-letter queue | Records that can't be delivered | `dfe_transform_dlq` on the bus, a file spool on direct |
| dfe-engine | Writing a deployment per source config | - |

- Kafka is whatever broker `source.brokers` and `sink.brokers` reach. The direct transport needs none.
- The dead-letter queue takes records that fail a transform and records over the next hop's size ceiling. On direct it also takes records that aren't JSON, nest too deep for Vector or are too large for the pod's memory once parsed, and runs Vector rejects for good.
- dfe-infra's `apps.yaml` declares the app, so dfe-engine has no code for it.

## Deployment variants

Where the stage runs, and what turns it on:

| Variant | What runs |
|---|---|
| Docker `single` | One per source with a Vector transform, on by default |
| Kubernetes, every profile | On request, one per source config, replicas set by KEDA |

One Vector runs per pod, and replicas scale out. The released chart scales on CPU. dfe-infra's values add a pressure trigger in `single`, `scale` and `mesh`, which reads the pod's [scaling pressure](vector.md#scaling-and-failure): records waiting, the sink buffer and memory. Lag isn't a KEDA trigger of its own, because it rises when a downstream stage breaks and more pods can't fix that. A stalled sink holds the pressure at 0.

The chart mounts the config and transform files, and an edit to either rolls the pods. Outside a chart, a transform change hot-reloads. The config layers and what the chart fixes are in [reference/configuration.md](reference/configuration.md).

**Operations.** `/readyz` means Vector survived 500 ms after spawn and its sink isn't stalled. A pod with an unreachable broker and nothing held stays Ready. Vector's exporter on 9598 is a loopback debug surface, and 9090 is the scrape target.

**Performance.** Vector's buffers have no memory cap of their own, so the pod's limit has to cover Vector's worst case. For VRL alone, [dfe-transform-vrl](https://github.com/hyperi-io/dfe-transform-vrl) runs in-process with bounded buffers.

## Design considerations

**Security.** Vector runs whatever a transform file declares, with read access to the Kafka credentials. So a transform file may declare `transforms` (never `lua`) and `enrichment_tables` alone, and a table must resolve inside `transforms.data_dir` and outside every credential path. A transform can't read a file, reach the network or inflate a record: no transform may set `file` or `files`, and `get_hostname` and the VRL network, file and decompression functions are rejected before Vector sees them.

A failed validate is logged as the components and error codes alone, never the source Vector quotes. Credentials reach Vector as `SECRET[...]` file references, never as values in its config. Vector runs without the `DFE_TRANSFORM_VECTOR_*` variables, and VRL's `get_env_var` can read the rest of its environment.

**Reliability.** Delivery is at least once on both transports. A crashed Vector restarts on an exponential backoff capped at a minute, with no crash limit. A failed bridge leg stops the process, because its senders would otherwise retry forever against a live pod.

### Dead letters

With `dlq.enabled`, the default, a record a `remap` errors on reaches the DLQ with its reason, and so does one that isn't JSON on direct. So do, on direct, a record nested too deep for Vector to decode, one [too large for the pod's memory](direct-transport.md#scaling-and-failure) once parsed and a run Vector's source rejects for good. A `remap` that sets `drop_on_error` or `reroute_dropped` to false keeps its own choice.

A VRL `abort` is counted in `records_filtered_total`. These don't get there:

- A record on bus that isn't JSON. Vector's source drops it and counts it on `vector_component_errors_total{component_id="dfe_source",error_code="decoder_deserialize"}`.
- A record a sink rejects for a reason other than size, such as an unknown topic, a denied write or an invalid record. Vector can't reroute what a sink rejects, so it is dropped and its offset committed. Alarm on `pipeline_dead_letters_dropped_total{reason="rejected"}`.
- A dead letter the DLQ topic rejects for good. Later offsets are committed past it, and it counts under `rejected` too.
- A record the next stage's listener rejects on direct. scalo's gRPC client gives a rejection for good and one that can clear the same answer, so it is held and retried like any other.
- A record a `filter` or `route` condition errors on. Vector reads the condition as false.
- A failure in a `remap` that sets `drop_on_error: false` or `reroute_dropped: false`, or whose `dropped` output your own transform reads. It does what you wrote.

With `dlq.enabled: false` nothing is dead-lettered: an errored record is passed on unchanged, and one that isn't JSON is wrapped as a `message` on direct. A record the direct bridge can't deliver is dropped and counted in `pipeline_dead_letters_dropped_total`.

## Why it's built this way

**A subprocess, not a library.** Vector has no stable API for embedding. Running the upstream release binary makes a Vector upgrade a version bump and an image rebuild, not a rebuild against every Vector release.

**One pin.** `VECTOR_VERSION` in `src/deployment.rs` feeds the Dockerfile, the default `vector.version` and the contract. `vector.version_check: strict` stops a pod whose config and binary disagree.

**Polling for reload.** S3-backed mounts (s3fs, goofys, Mountpoint for S3) raise no filesystem events, so inotify would work on a laptop and silently stop reloading in production.

**Wiring from labels.** The config engine reads each transform's `inputs` and joins `dfe_source` to `dfe_sink` through them, so a transform author never hand-wires the topology.

## Diagram map

- [Figure 1. L3 Components -- dfe-transform-vector](architecture.md)
  - Figure 2. L4 Detail -- Supervisor and records (this page)
    - [L4 Detail -- Config engine](internals.md)
    - [L4 Detail -- Vector lifecycle](vector.md)
    - [L4 Detail -- Direct transport bridge](direct-transport.md)

## What's next

- [config.example.yaml](../config.example.yaml), the annotated config, and [config-schema.yaml](config-schema.yaml), every key
- [reference/configuration.md](reference/configuration.md), the config layers and the chart
- [librdkafka.md](librdkafka.md), the Kafka client settings, and [migration.md](migration.md), moving off the Vector chart
- [CONTRIBUTING.md Context](../CONTRIBUTING.md#context), where things live and the commands that test a change
