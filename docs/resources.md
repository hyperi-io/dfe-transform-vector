# Resources

The deployment contract (`contract` in `src/deployment.rs`) sets the pod's requests and limits, and the released chart takes them from it.

| | CPU | Memory |
|---|---|---|
| Target (request) | `100m` | `384Mi` |
| Fail limit (limit) | `500m` | `1Gi` |

The measured peak is 583 MiB, for the supervisor and Vector together. Steady use is about 185 to 515 MiB, depending on the load. Each load ran for five minutes on the bus transport at these limits, from a topic of 6, 8 or 32 partitions.

`queued.max.messages.kbytes` lets Vector's source hold 4 MiB of fetched records for each partition the pod reads, so raise the memory limit if you raise that key: [librdkafka.md](librdkafka.md#service-overrides).

Vector's buffers have no memory cap of their own, so a transform that holds events needs a higher limit. On the direct transport the limit also sets how large a record the intake takes: [direct-transport.md](direct-transport.md#scaling-and-failure).
