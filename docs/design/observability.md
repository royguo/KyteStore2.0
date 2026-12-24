# ChunkServer observability

To see a single disk's capacity and queues, browse its logs, or check which settings took effect, follow the [server dashboard guide](../guides/process-dashboard.md).

| Operator question | Interface | Collection |
|---|---|---|
| Is the disk keeping up with traffic? | `GET /stats` for current counters, `GET /metrics` for a cached OpenMetrics snapshot, optional Prometheus Remote Write | The disk owner keeps fixed-size counters for operations, errors, bytes and queues. It measures per-RPC latency and samples the Append and Read IO stages, by default with probability 1/64. |
| What happened during the last reporting window? | Structured logs, grouped by snapshot sequence | The reporting helper uses successive snapshots to calculate deltas. Idle operations and queues produce no detail rows. An occupied queue continues to report depth and oldest age. A queue draining to zero produces a final row. Disk, memory, metadata and delivery summaries remain available during idle windows. |
| Where did one request spend time? | SDK `RpcTraceScope`, or the equivalent C trace options | A nonzero ID correlates log lines. A positive threshold enables detailed timing and emits a warning when it is exceeded. `force_log` emits one breakdown per traced RPC at warning level. The breakdown starts at the first header bytes and includes the server's response preparation and any observed socket backpressure. |

The default reporting interval is 30 seconds. The maintainer publishes a bounded snapshot on the disk owner. A separate helper formats the cached exposition and log summary and handles compression, HTTP and retries. With no samples waiting and no delivery in progress the helper sleeps until publication or shutdown. A slow receiver can cause skips in the bounded queues. Use the delivery, skip and freshness metrics to distinguish a reporting gap from an idle disk. Configure the destination with `--metrics-remote-write-url`. Change `metrics_interval_seconds` and `metrics_sample_every` at runtime through the admin configuration endpoint. Setting the sampling interval to zero disables stage histograms while keeping operation counts and requested traces. [Options](../../src/service/chunkserver_options.h) · [Reporter](../../src/service/metrics_reporter.cc) · [Metrics and logs](../../src/service/metrics_encoder.cc)

With no trace ID, an ordinary request performs no detailed trace clock reads, stage-array initialization or trace logging. Sampled IO metrics, operation deadlines, checksums and queue accounting retain their normal costs. Metrics sampling and an explicit trace share the timestamp for a timed IO stage. Trace and instance IDs belong in logs; metric labels enumerate bounded operations, stages and queues. The 80-byte RPC header has the same size in every mode. [Trace options, thresholds and stages](sdk.md#slow-rpc-traces) · [IO instrumentation](../../src/chunkserver/io_metrics.h)

Log lines carry `node_id`, `disk_id` and `unique_id`. During bootstrap or outside a request, an unavailable disk or node is rendered as `-` and an unknown local instance as `0`. A nonzero `trace_id` is included when the scope has one. The process identity provides a fallback for the reporting and maintenance helpers. Repeated operational warnings can be rate-limited per call site. The bounded RTC thread-placement recorder used by tests is enabled explicitly in the test process. [Structured logger](../../src/common/log.cc) · [RTC event recorder](../../src/chunkserver/rtc_events.h)

## Trim and foreground reads

While a Chunk is under Trim, CS waits for earlier reads to finish and rejects new reads of that Chunk with `BUSY`, even outside the released range. The SDK can try another eligible replica within its deadline. Open the disk's [Metrics tab](../guides/process-dashboard.md#inspect-settings-metrics-and-logs) and filter for `kytestore_chunkserver_trim_`. These metrics cover both managed and standalone Trim, independent of IO sampling.

| Metric suffix | Interpretation |
|---|---|
| `blocked_read_ranges_total` | Read ranges rejected by this guard at the CS. A batch counts each rejected range once. Retries are separate attempts. A blocked range can still succeed on another replica. |
| `guards_total`, `guard_seconds_total` | Completed protection windows and their cumulative duration, including failed attempts after acquisition. One multi-range Trim holds a single guard. |
| `contended_guard_seconds` | Histogram of the full duration of completed guards that rejected at least one read. Ten rejections under one guard produce ten blocked ranges and one duration observation. |
| `reader_drain_seconds_total` | Portion of completed guard time spent waiting for earlier reads. Compare it with total guard time to separate reader drain from the remaining work, including backend IO and Flush. |
| `active_guards`, `oldest_guard_seconds` | Number of protected Chunks and age of the oldest active guard at sampling time. Both return to zero when idle. |

Durations measure protection on each Chunk. Concurrent windows can add up to more than one second per second on a disk. The CS returns `BUSY` immediately, so these durations cannot measure end-to-end client latency. To find the mean contended window in milliseconds per disk, use the following PromQL query. A disk with no completed contended windows has no mean for the interval.

```promql
1000 * rate(kytestore_chunkserver_trim_contended_guard_seconds_sum[5m])
  / (rate(kytestore_chunkserver_trim_contended_guard_seconds_count[5m]) > 0)
```

## SPDK blob handle cache

A disk process opens SPDK blob handles on demand. The default `--max-open-handles=131072` allows
one slot per 64 MiB Chunk across 8 TiB of logical capacity. Thin provisioning can put more Chunks
on the disk. `--spdk-handle-cache-mib=300` bounds the estimated SPDK heap for open and opening
blobs. Each charge depends on the blob's cluster count and also counts against `--memory-limit-mib`.
The process allocator accounts for the C++ cache nodes separately. Startup reserves no space for
unused handles. Recovery warms the cache as it inspects existing Chunks. The file-per-Chunk engine
keeps its default of 256 open descriptors.

Compare `kytestore_chunkserver_handles_resident` with `kytestore_chunkserver_handles_capacity`,
and `kytestore_chunkserver_handles_estimated_bytes` with `kytestore_chunkserver_handles_byte_limit`.
Use interval deltas of `handles_hits_total` and `handles_misses_total` under the same metric prefix
to calculate hit rate. Under count or memory pressure, the disk owner closes the least recently used
idle handles. In-flight I/O retains its handle through completion.

## ChunkServer data connections

Each data socket binds its node and disk identities before serving requests. The listener opens sockets
on demand up to `--max-connections` (200,000 by default) and preserves file descriptors for storage and
control traffic. Set the process soft file descriptor limit high enough for the intended number of peers.
`--max-inflight` and `--max-inflight-bytes` independently bound concurrent request work.

Each handler reserves `--connection-stack-kib` (1,024 KiB by default) of virtual stack space. Linux
backs stack pages as they are touched. The managed memory limit covers request buffers, backend
reservations, control stacks and heap allocations. Data stacks and kernel socket buffers are tracked
separately. Disconnected handlers can be reused for one second, up to 32 MiB of idle stack capacity.

| OpenMetrics series | Meaning |
|---|---|
| `kytestore_chunkserver_connections`, `kytestore_chunkserver_connection_limit` | Open data sockets including handshakes, and configured count limit |
| `kytestore_chunkserver_connection_stack_reserved_bytes` | Virtual capacity of all active and cached data stacks |
| `kytestore_chunkserver_connection_cached_stack_bytes` | Idle portion of the stack capacity available for reuse |
| `kytestore_chunkserver_connection_socket_estimated_bytes` | 64 KiB per open socket as a sizing estimate |
| `kytestore_chunkserver_connection_handlers_created_total`, `kytestore_chunkserver_connection_handlers_reused_total` | Cold handler creations and connections assigned an existing handler |
| `kytestore_chunkserver_connection_resource_rejections_total` | Connection refusals by count limit, allocation or file descriptor (`limit`, `memory`, `fd`) |

The process budget and resident memory measure different resources. Compare these counters with the
process RSS and kernel socket memory when sizing a service. At high connection counts, also allow enough virtual
memory mappings for guarded stacks (`vm.max_map_count`). [Connection admission](../../src/transport/rpc_connection_pool.cc)
