# 2026-12-23 · Five-node NeoFS and KyteStore on 256 MiB files with parallel 4 KiB and 64 KiB random overwrite, sequential append, random read and sequential read

## 4 KiB performance per Core

![Logical IO per provisioned client CPU for NeoFS, KyteStore and the published WEKA and JuiceFS workloads](01-4kib-per-core.png)

This figure divides logical IOPS by all provisioned CPUs on one client host, including idle CPUs. It excludes storage and metadata hosts. It measures client host capacity. Estimating the CPU time per request would require comparable process measurements on all systems. The published figures use different file sizes, write acknowledgements, protection and hardware.

| Product | Source and workload | Client configuration |
|---|---|---|
| NeoFS | Median of three five-node runs below. One asynchronous request per 4 KiB block. Final `FSync` is timed. | One 64-vCPU host, four SDKs sharing a 32-CPU mask |
| KyteStore | Same cluster and file geometry. Random reads submit eight independent ranges per call. Sequential reads submit four. Appends include `SyncBlobMeta`. | Same 64-vCPU host and shared mask |
| WEKA | [Single-client AWS results and fio jobs](https://docs.weka.io/performance/testing-weka-system-performance) report 393,333 random read and 302,333 random write IOPS. Direct IO, 30 s, 64 jobs, 2 GiB files, depth 8. [Eight i3en.12xlarge storage hosts, 4+2 stripes and DPDK](https://docs.weka.io/performance/testing-weka-system-performance/test-environment-details). | One [c5n.18xlarge with 72 vCPUs](https://docs.aws.amazon.com/ec2/latest/instancetypes/co.html), four dedicated frontend cores |
| JuiceFS | [Official Cloud benchmarks](https://juicefs.com/docs/cloud/benchmark/performance_data) report peaks of 258,000 random read and 57,000 random write IOPS. The read test uses 12 jobs on one 10 GiB file at depth 8. The write test uses 512 MiB per job, depth 1 and local NVMe writeback. Both use fio direct IO for 20 s. | Read on JuiceFS 5.4 with 32 CPUs and 64 GiB. Write on 5.2 with 64 CPUs and 128 GiB. Both use 40 Gbit/s networking. |

Only NeoFS and KyteStore ran in this lab. The figure uses 64 client CPUs for each, 72 for WEKA and 32 for JuiceFS reads or 64 for JuiceFS writes. Values are rounded to the nearest whole IOPS per CPU. No comparable 4 KiB sequential result appears in the cited vendor tables. A dash leaves that value unspecified. KyteStore has no random overwrite operation on an existing Blob.

## Five-node configuration

| Role | Alibaba Cloud instances in Hangzhou zone B | Configuration |
|---|---|---|
| Client | 1 × `ecs.g9i.16xlarge`, 64 vCPUs, 256 GiB | 4 SDK processes, 8 CPUs and 16 GiB per SDK, 8 Blob workers and 256 in-flight RPCs per SDK. One shared affinity mask selects one logical CPU per physical core first. |
| Storage | 3 × `ecs.i4.2xlarge`, 8 vCPUs and 64 GiB each | One CS and one local NVMe device per host. 1,200 GiB SPDK AIO image, 6 RTC workers, 12 partitions, IO depth 120, 8 GiB CS memory limit, 1 GiB SPDK memory, no fixed bandwidth limits. |
| Metadata | 1 × `ecs.c9i.2xlarge`, 8 vCPUs, 16 GiB | PostgreSQL, CO, MS and one NM owning four shards. NM budget of 5 CPUs and 10 GiB, automatic page cache sizing, periodic GC disabled for this short run. |

Data and metadata use three replicas over private TCP. The MS unit capacity is 64 MiB. The raw Blob path bypasses NM. A separate iperf3 check using 36 parallel TCP streams across the three storage hosts measured 36.106 Gbit/s inbound and 37.703 Gbit/s outbound at the client. Replicated appends send more network bytes than the user payload.

The build used Clang 16.0.6, libc++, C++20, Release `-O3 -DNDEBUG` and the local worktree based on `47cd5fcaf2f65cb8b983e0abe14ed64340998817`. The worktree includes the Blob read window changes and the multi-file driver. The [runner](../../../plugin/neofs/bench/README.md#multi-file-baseline) and [case definitions](../../../plugin/neofs/bench/file_matrix.py) record the parameters.

## Measurement

Each round starts with empty files. The four SDK processes own 12 files each. All 48 producers make progress concurrently. Creating empty files and opening handles are outside the measurement. The append interval starts from length zero and includes all payload writes. The two read cases use the resulting full files. The test seeds the random generator with 7289 plus the global file index. Each reader samples one block per 16 MiB before timing to resolve some mappings. The SDK retains extent mappings only. It fetches file contents from storage. Extent lookups can still miss. Every returned block is checked.

| Operation | Measured work per round |
|---|---|
| Sequential append | One 256 MiB stream per file. NeoFS queues `PWriteAsync` at successive offsets with one exclusive writer per file. KyteStore queues `AppendAsync` and checks each acknowledged offset. No wraparound. |
| Sequential read | One full pass per file. |
| Random read | Ten seconds of independent, aligned offsets sampled uniformly with replacement per file, followed by a drain. |
| Random overwrite | One file's worth of random blocks per file, with replacement. Record the write ordinal so repeated writes can be checked. Include the final publication barrier. |

A full pass is 12 GiB, or 3,145,728 operations at 4 KiB and 196,608 at 64 KiB. For each overwrite test, a new set of processes checks every block in a deterministic permutation against the last write or the untouched initial bytes. Verification time is excluded. Runs use fresh datasets, alternate which product runs first, and never overlap workloads.

## Results

Each row summarizes three complete runs. The table shows medians and the IOPS range. Throughput uses the earliest process start through the last completion, including final write barriers. Each latency percentile is the median of the corresponding per-run values after pooling the four process histograms in each run. It measures submission through observed completion, including queueing and excluding the final barrier. For a multi-range read it measures the whole call.

### 4 KiB operations

| Operation | Layer | IOPS | Min–max IOPS | MiB/s | Gbit/s | P50 ms | P99 ms |
|---|---|---:|---:|---:|---:|---:|---:|
| Random overwrite | NeoFS | 131,114 | 116,306–178,778 | 512.2 | 4.30 | 1.407 | 73.727 |
| Sequential append | NeoFS | 366,502 | 365,105–368,143 | 1,431.6 | 12.01 | 3.199 | 8.703 |
| Sequential append | KyteStore | 381,276 | 379,848–381,667 | 1,489.4 | 12.49 | 3.967 | 5.375 |
| Random read | NeoFS | 815,606 | 795,028–832,807 | 3,186.0 | 26.73 | 3.711 | 5.631 |
| Random read | KyteStore | 846,341 | 825,405–919,992 | 3,306.0 | 27.73 | 2.559 | 6.655 |
| Sequential read | NeoFS | 679,234 | 672,102–687,523 | 2,653.3 | 22.26 | 0.991 | 1.599 |
| Sequential read | KyteStore | 640,501 | 639,062–787,165 | 2,502.0 | 20.99 | 1.983 | 4.351 |

With one range per call at the same logical depth, KyteStore achieved 773,774 IOPS at the median (754,426–820,100). The eight-range median was 9.4% higher. The batches contain independent 4 KiB offsets. Counting one callback per batch gives 105,793 calls/s. The single-range control was run after the primary matrix. Both controls used the same three datasets.

### 64 KiB operations

| Operation | Layer | IOPS | Min–max IOPS | MiB/s | Gbit/s | P50 ms | P99 ms |
|---|---|---:|---:|---:|---:|---:|---:|
| Random overwrite | NeoFS | 23,147 | 22,707–23,177 | 1,446.7 | 12.14 | 11.263 | 36.863 |
| Sequential append | NeoFS | 23,384 | 23,377–23,473 | 1,461.5 | 12.26 | 12.287 | 34.815 |
| Sequential append | KyteStore | 23,909 | 23,905–23,912 | 1,494.3 | 12.54 | 14.335 | 27.647 |
| Random read | NeoFS | 66,781 | 66,720–68,330 | 4,173.8 | 35.01 | 2.303 | 4.863 |
| Random read | KyteStore | 68,017 | 67,784–68,038 | 4,251.1 | 35.66 | 0.319 | 1.215 |
| Sequential read | NeoFS | 56,795 | 56,292–57,110 | 3,549.7 | 29.78 | 1.535 | 2.687 |
| Sequential read | KyteStore | 65,995 | 58,752–66,300 | 4,124.7 | 34.60 | 0.367 | 3.839 |

The 64 KiB random read medians reached 97.0% of the iperf3 inbound rate for NeoFS and 98.8% for KyteStore. Sequential reads were slower. Logical write throughput excludes replica traffic and cannot be compared directly to the client NIC rate.

### Client and service utilization on random reads

| IO | Layer | SDK CPU | CS CPU, total | NM CPU | Busiest CS thread | Disk reads/s, total | Disk KiB per logical read |
|---|---|---:|---:|---:|---:|---:|---:|
| 4 KiB | NeoFS | 15.49 | 13.83 | 1.11 | 99.5% | 828,094 | 8.21 |
| 4 KiB | KyteStore | 12.38 | 15.42 | — | 99.9% | 856,743 | 8.18 |
| 64 KiB | NeoFS | 3.80 | 2.74 | 0.25 | 19.0% | 76,092 | 71.26 |
| 64 KiB | KyteStore | 3.85 | 2.98 | — | 23.6% | 76,742 | 70.65 |

CPU here means observed CPU seconds per second. These counters give another view of the host-normalized rates in the figure. The NeoFS extent cache served 74.3% of lookups at 4 KiB and 76.9% at 64 KiB by median. These are mapping hits. All file bytes still came from the storage path.

## Interpretation and checks

The NeoFS 4 KiB random read median is **815,606 IOPS** with a peak of 832,807. The second round was 0.62% below 800,000. These runs use three replicas and 48 files. The 4 KiB NeoFS median is 96.4% of the eight-range KyteStore median. The earlier single-replica Blob run used a different workload.

During the 4 KiB random reads, the busiest CS thread was at 99–100% of one logical CPU. On NeoFS, the busiest RTC handled about 1.38 times the mean request rate across 18 RTC workers. The three disks together read approximately 8.2 KiB per 4 KiB logical operation. These observations suggest CPU and read amplification deserve attention before adding client concurrency. Host samples are approximate and taken strictly inside the measured intervals.

### 4 KiB overwrite behavior

| Round | IOPS | SDK mean publish (ms) | NM FIFO wait per request (ms) | NM apply per group (ms) | NM commit per group (ms) |
|---|---:|---:|---:|---:|---:|
| 1 | 178,778 | 42.66 | 19.19 | 9.48 | 19.18 |
| 2 | 131,114 | 52.07 | 26.14 | 10.31 | 24.01 |
| 3 | 116,306 | 61.89 | 31.13 | 10.62 | 28.14 |

The SDK [publish timer](../../../plugin/neofs/src/sdk/io/data_writer.cc) covers the request and reply, including any retry. The NM [queue and commit timers](../../../plugin/neofs/src/server/service.cc) measure stages inside that interval. These columns overlap. The NM reported zero waits for WAL queue capacity. The queue peaked below 16 MiB against a 160 MiB limit. Sequential append stayed within 1% across the three runs. Longer queued and committed work coincided with lower random overwrite throughput. The run kept a single NM alive across rounds, so it cannot isolate the effect of accumulated state, file placement or other time-dependent changes.

### Exceptions and retests

The original 64 KiB KyteStore random read profile used depth two per file and automatic connection sizing. Round two completed at 60,966 IOPS. Rounds one and three each failed twice with an unavailable callback and TCP connect timeouts. The final three measurements use the original three datasets with **one** outstanding request per file and **six** connections per disk. All three completed, with a median of 35.66 Gbit/s. Changing both parameters together leaves the precise cause of the improvement open.

Three exploratory 64 KiB controls also returned unavailable callbacks. Two used sequential reads of 64 Blobs at depths eight and two. The third used 48 Blobs at random read depth four and 12 connections per disk. Each failed attempt is excluded in full. The final profile is a short-run baseline. Long-term reliability at saturation remains untested.

## Selecting the file count

The initial 4 KiB random read sweep held the aggregate queue depth at 768 logical blocks on the same 32 client CPUs. The sweep used seven-second windows on subsets of 64 files populated with 64 KiB appends. The single-range controls use one request per block. A separate two-process NeoFS sweep at 12, 24 and 32 files produced 664,379, 706,532 and 690,768 IOPS.

| Files across four processes | Depth per file | NeoFS IOPS | KyteStore single-range IOPS |
|---:|---:|---:|---:|
| 24 | 32 | 715,296 | 707,694 |
| 32 | 24 | 734,982 | 770,920 |
| 48 | 16 | 723,336 | 738,845 |
| 64 | 12 | 722,145 | 736,446 |

At the original depth, 32 files led. A second sweep increased the number of outstanding requests. With 12 connections per disk and a depth of 64 per file, NeoFS reached 814,504 IOPS at 48 files and 803,822 at 64 files. Round P99 rose from 5.375 to 7.423 ms. At 32 files and depth 64, the same connection limit yielded 803,655 IOPS. The independent KyteStore eight-range trials reached 916,445 IOPS with 48 files at depth 48 and 915,480 with 64 files at depth 32. This led to a common working set of **48 files** for both IO sizes. These sweep numbers are excluded from the three-round results.

## Architecture

![Parallel NeoFS SDKs, sharded NeoFS MetaServers and KyteTree, control services, Data and Meta Blobs, and independent RTC workers on NVMe-backed ChunkServers](02-neofs-architecture.png)

The diagram shows how NM shards can be distributed. In this test, one NM owned all four. The SDK uses peer RPC for tokens and mappings, then accesses Data Blobs directly through the Blob SDK. NM persists its KyteTree pages, WAL and checkpoints through the Meta Blob path. Each CS routes partition `p` to RTC `p % 6` on its own disk.
