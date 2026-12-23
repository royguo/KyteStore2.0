# Project TODO

## Performance optimization

- [ ] Optimize metadata performance.

### SDK and ChunkServer data path

- [ ] **1. Small random reads.** Reconcile SDK bytes, foreground SPDK bytes, background reads and device sectors for
  4 and 32 KiB PRead. Use the result to decide whether to prototype a different page layout.
  - [x] Establish the single-disk baseline and the
    [4,082-byte payload per physical page](docs/design/chunk-layout.md).
  - [ ] **Deferred.** Evaluate 4 KiB payload pages with the 14-byte page headers stored in groups inside
    `device.img`. Compare cold and warm header-cache reads on sealed Chunks. Revisit native NVMe per-LBA
    metadata separately if a direct block-device backend is introduced.
- [x] **2. Per-disk RPC concurrency.** Validate throughput on a hot disk and memory use across disks.
  - [x] Open streams on demand and close them after one second idle. The SDK defaults to eight streams per disk
    and 128 in-flight physical RPCs across all disks. Both cloud presets use eight streams per disk.
    [SDK limits](docs/design/sdk.md) · [Benchmark presets](docs/design/aliyun-lab.md#measurement)
  - [x] Compare one, two and four connections on one SPDK AIO disk at fixed caller and worker counts. Test six
    and eight in an isolated build and measure throughput, P99, actual device depth and CPU per read.
  - [x] Verify Append and readback across eight or fourteen disks within the default SDK memory budget.
    The SDK tracks each live connection's 1 MiB virtual stack separately from that budget.
    [EC_UAW fan-out regression](tests/ut/integration/blob_cluster_test.cc)
- [ ] **3. Full-stripe EC writes.** Attribute the [mini-cluster](docs/design/aliyun-lab.md) throughput gap
  to SDK queueing, network transfer
  or storage completion under sustained load. Account for all six shard acknowledgements in the 4+2 workload.
  - [x] Reuse the caller's data and encode complete stripes into one [parity buffer](src/sdk/core/stripe_encoder.cc).
    [Batch adjacent complete stripes](src/sdk/core/blob_write_planner.h) within one Append.
  - [x] Correlate all six receipts of sampled 512 KiB writes on local SPDK AIO. Compare one and eight writers,
    test two versus four connections, and measure RPC count and SDK CPU at a fixed 1 MiB call size.
  - [x] Test batching two ready, full-stripe `AppendAsync` calls on one handle with no added wait. The prototype
    nearly halved physical RPCs, raised median throughput by 8% and more than doubled P99 at eight queued calls.
- [ ] **4. Small EC_UAW appends.** Measure the production mix of complete stripes and tails. Track SDK bytes
  copied and bytes sent to redo targets separately.
  - [x] Evaluate sharing the delta payload and its CRC across redo targets. The RAM-backed CS experiment
    improved 32 KiB throughput but increased 4 and 64 KiB P99 latency. Keep this change experimental.
  - [x] Bound the [redo window](src/protocol/uaw_redo.h) by EC geometry. Ready requests can already coalesce.
  - [x] ~~Delay ready RPCs to accumulate a batch.~~ Dropped to preserve single-request latency.
  - [x] ~~Introduce MIX redo in this round.~~ Dropped from this round given the expected savings and format cost.
- [ ] **5. Foreground service during faults and repair.** At a fixed foreground load, exercise a slow disk, a
  transient outage and concurrent repair. Verify published data, P99, recovery-read traffic and repair backlog drain.
  - [x] Cover disk loss, return and ambiguous writes in [cluster chaos](tests/chaos/cluster_chaos.py).

### EC_UAW mini-cluster

- [ ] Compare 16, 24 and 32 application lanes per client on the fixed topology. Track logical GiB/s, P99 latency and NVMe queue depth.
- [ ] Measure the effect of placing the ChunkServer RTC owner on a core with less network interrupt work. Keep the workload and disk placement fixed.
- [ ] At peak throughput, vary SDK I/O threads and ChunkServer memory separately. Compare CPU-seconds per GiB and peak RSS at equivalent throughput, latency and data integrity.

## Architecture upgrades

## Operations improvements

- [x] Automate on-demand cluster performance testing on cloud infrastructure.
  [Alibaba Cloud benchmark controller](docs/design/aliyun-lab.md)
- [ ] Schedule cloud performance regressions on a fixed topology and compare results across revisions.

## Ecosystem integrations

- [ ] Reassess plugin priorities. Review recent releases and documented deployments from WEKA, JuiceFS and MinIO for GPU workloads, shared filesystem caches and S3-compatible object access.
  Rank candidates by evidence of user demand, fit with the KyteStore Blob API and the effort to build and maintain each plugin. Record the rationale for the next plugin.
  [WEKA documentation](https://docs.weka.io/) · [JuiceFS documentation](https://juicefs.com/docs/community/introduction/) · [MinIO documentation](https://docs.min.io/)
- [ ] Integrate KyteStore with the RocksDB ecosystem.
- [ ] Add support for distributed cache plugins.
  - [ ] Evaluate a KyteStore L2 backend for LMCache so vLLM workers can reuse a prefix computed on another host.
    If selected for a prototype, benchmark LMCache with two-replica KyteStore and with Mooncake Store against cold vLLM prefill.
    Keep the model and host memory budget fixed. Warm a prefix on GPU 1, then request it on GPU 4 with empty local caches.
    Measure P95 time to first token, reused tokens and request throughput at a fixed latency target. [Four-node GPU lab](docs/design/aliyun-lab.md#gpu-mini-cluster)
- [ ] Add support for distributed filesystem plugins.
