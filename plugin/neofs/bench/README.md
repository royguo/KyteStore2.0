# NeoFS measurement guide

Use the repository build that produced the installed KyteStore SDK and server programs. The examples assume the core test binaries are in `build-release-libcxx-ut`, with PostgreSQL available locally. The runner builds a C++ consumer of the installed NeoFS package. It uses a private PostgreSQL database, one Coordinator, one MS, four local AIO ChunkServers and one NeoFS process per requested shard. All fixtures are disposable. These are loopback tests on one host.

The launcher gives each owner `--nm-cpus 4 --nm-memory-mib 1024` and each SDK instance `--sdk-cpus 4 --sdk-memory-mib 128` by default. Override these independently. The owner derives its retained page budget unless `--cache-pages` is supplied. Zero forces cold reads. The separate `--reopen-cache-pages` verification profile defaults to zero. For direct binary runs, set `NEOFS_BENCH_SDK_CPUS` and `NEOFS_BENCH_SDK_MEMORY_MIB` explicitly. These budgets apply to each instance, even when several share one host.

## Measure small-file training IO

[neofs_training](training/main.cc) models the IO of a shuffled, map-style PyTorch
DataLoader. C++ threads share a client or a Linux mount. Each thread receives whole
batches in round-robin order and reads one file at a time. There is no GPU work,
image decoding, process startup or tensor collation. Use this test to isolate storage
costs before measuring a real training job.

From `plugin/neofs`, run a disposable two-shard cluster with PostgreSQL, CO, MS,
four AIO ChunkServers and two NMs. Use the core test build and the NeoFS build
directory containing the executables. Override them with `--core` and `--build`.
The example needs permission to mount FUSE, a build with `--with-fuse` and space
in `TMPDIR` for four 512 MiB images plus logs. Increase `--disk-mib` per image for
larger datasets. Each NM uses two CPUs and 4096 MiB. The client and mount each use
two CPUs and 256 MiB.

```bash
python3 bench/training/local.py --with-fuse --files=4096 --file-bytes=4096 \
  --workers=4 --batch-size=8 --epochs=2 --lookup=true >training.jsonl
```

Omit `--with-fuse` to compare two native SDK paths. Add `--immutable-dataset` with
`--with-fuse` to measure a read-only training mount. Keep the dataset unchanged
throughout the reads. The local script checks the options before starting the cluster,
then requires a clean two-shard offline check after removing the dataset. It passes
`--cache-extents=false` to both clients when specified. The Linux page cache remains active.

To measure a read-only SDK open that also returns file attributes, run the following command.

```bash
python3 bench/training/local.py --engine=sdk --stat-on-open=true --lookup=false \
  --files=4096 --file-bytes=4096 --workers=4 --batch-size=8 --epochs=2
```

Compare with `--engine=sdk --lookup=true` for separate Stat and OpenFile calls, or
`--engine=sdk --lookup=false` for OpenFile alone. With `--stat-on-open=true` the
open timer includes the metadata query and the lookup timer is absent. An extent
cache hit can still read a Data Blob. Use the NM operation counts, SDK Blob reads
and mount page reuse counters to distinguish these paths. The mount logs
`metadata_merged` for directory attribute queries combined before dispatch.

For an existing, **isolated test filesystem**, use [run.py](training/run.py) with
the metrics address of every NM and a mount of the same root. Reserve room for
replication, metadata and delayed GC. Run from the source tree. The binary can also
come from the installed Linux package.

```bash
python3 bench/training/run.py --binary=build/neofs_training \
  --nm=127.0.0.1:9109 --nm=127.0.0.1:9110 \
  --coordinator=127.0.0.1:9000 --namespace=10 --cpus=2 --memory-mib=4096 \
  --engine=all --mount-target="$HOME/neofs" --files=4096 --file-bytes=4096 \
  --workers=4 --batch-size=8 --epochs=2 --lookup=false >training.jsonl
```

The benchmark creates a private directory, ingests deterministic files through
the SDK, reuses one open parent and checks every byte. It checks the directory
identity before removing it. An interrupted run may leave the directory printed
on stderr. Each epoch uses one permutation without replacement across all engines.
The seed starts at 42 and increments each epoch. Paired runs reverse the order of
the first two engines on even epochs. Compare the first and repeated passes separately.
No cache is flushed between passes.

| Engine | Per-sample operation after the optional lookup |
| --- | --- |
| `sdk` | Read-only `OpenFile`, one `PRead`, then `CloseFile` |
| `fuse` | `openat`, one `pread`, then `close` on the mounted directory |
| `named` | SDK `PRead(parent, name, ...)` without a file handle. Batching and lifetime guarantees differ. Use this control on stable data only. |
| `both`, `sdk-pair`, `all` | SDK and FUSE, SDK and named, or SDK and FUSE followed by named |

Use `--lookup=true` to time a separate SDK `Stat` or Linux `fstatat` before opening.
With `--lookup=false`, the time for implicit name and attribute checks stays in
the operation that triggers them. Compare `--striped=true` (all shards) and
`--striped=false` (one shard). Allow at least one batch per worker and choose
64 to 262144 bytes per file. Check the remaining flags with `neofs_training --help`.

Each JSON line describes one engine and epoch.

- `files_s` and `mib_s` include verification. Setup, cleanup and NM counter
  collection run outside the timer. `latency_us` reports caller time per stage,
  file and worker batch. Only the batch includes verification. Missing stages are
  null. Percentiles use the lower edge of each merged histogram bucket.
- `nm.rpc_requests_by_op` and `nm.rpc_us_by_op` count completed NM handlers and
  their cumulative elapsed time. Background requests can contribute. Concurrent
  calls overlap. These counters cannot measure network packets or CPU consumption.
- `wal.mutations` counts logical metadata changes. Shard `GetStats` deltas report
  grouped journal `appends`, `syncs`, `bytes`, `append_us` and `sync_us`, alongside
  index `page_reads` and `checkpoints`. Divide counts by `files` for per-file costs.
  These are NM operations above replication and physical disk IO. Ordinary
  [reader leases](../src/index/handles.cc) use memory. A shard may append once
  to reserve up to 65,536 new handle IDs. A later pass can consume the same
  reservation, so zero appends during that pass is expected. Use the RPC
  counters to verify that each file was still opened and closed.
- Use the Python runner for NM deltas. Linux may deliver FUSE RELEASE after
  `close` returns. The runner waits up to five seconds for the matching close
  completions before the final WAL snapshot. It rejects missing owners, counter
  resets, RPC errors and unexpected open or close counts. Configure an external
  mount separately from the benchmark SDK.

### Profile FUSE dispatch

For one cold pass on a private mount, use a fresh local cluster and redirect the
diagnostics separately. Compare the same command without `--profile-dispatch`
to check the cost of instrumentation.

```bash
python3 bench/training/local.py --with-fuse --profile-dispatch --epochs=1 \
  --lookup=false --files=4096 --file-bytes=4096 --workers=8 --batch-size=8 \
  >training.jsonl 2>training.log
```

For an existing mount, enable `neofs_mount --profile-dispatch=true` at startup
and give `run.py` the foreground mount process ID with `--mount-pid=PID`.
The runner also supports CPU sampling alone with an uninstrumented mount.
Use a dedicated mount and ensure the PID refers to the process serving the
test path. Linux must allow the runner to read its `/proc` counters.

* **Per FUSE pass**, `mount_cpu` measures the interval between the two metrics
  barriers. This includes worker setup and excludes the wait for late close
  acknowledgements. Divide `dispatcher_ticks` by `ticks_per_second` and by
  `window_ns / 1e9` to get cores used by the main dispatch thread. Repeat
  with `process_ticks` for the whole mount, which includes that thread.
  Use runs lasting several seconds to reduce tick rounding.
* **Per mount**, clean unmount writes `NeoFS dispatch` totals to stderr. Use
  one pass per mount for attribution. The totals include setup, the directory
  walk and shutdown. The `phase` lines give exclusive dispatcher wall time.
  `poll` includes idle time. `receive` includes empty nonblocking attempts.
  `process` includes synchronous callbacks. `collect` is completion bookkeeping.
  `notification`, `inode` and `drain` time the eventfd read on a poll wakeup,
  an inode wait or a full barrier. A read can return immediately. `capacity`
  covers polling or waiting for completions at the total metadata storage
  limit. `reply` covers metadata installation and replies.
* **Admission** uses the existing Runtime workers. Compare `metadata_peak`
  against `metadata_limit` for execution, and `deferred_peak` against
  `deferred_limit` for requests still awaiting dispatch. `metadata_deferred`
  is cumulative. The combined peak `metadata_retained_peak` includes ordered
  replies and cannot exceed the sum of the limits. An execution slot can
  return before the dispatcher publishes the result.
* **Per operation**, divide cumulative nanoseconds by `jobs` for a mean when
  the count is nonzero. One directory job can serve several `replies`. For
  asynchronous metadata the stages are admission, deferral and staging (`submit_ns`),
  Runtime scheduling (`queue_ns`), SDK work through publication (`execute_ns`),
  waiting for selection (`ready_ns`) and reply handling (`reply_ns`).
  `ordered_min_ns` is a lower bound **within** `ready_ns`. It counts overlap
  with an unfinished predecessor required by FIFO, or an unresolved name for
  an independent job. `op=read` splits `ReadAsync` through callback entry
  (`callback_ns`) from the kernel reply (`reply_ns`). An ordinary queued
  reader close bypasses the metadata window. Its time stays in the caller
  and dispatcher totals.

Jobs and dispatcher phases overlap. Do not add them together or treat SDK wall
time as NM service time. The NM counters above measure the server handlers.
The aggregate profile starts after delivery for each operation. Use the
kernel trace below to measure time before delivery. Watch both throughput
and P99 as concurrency increases.

### Trace one cold FUSE read pass

Use a dedicated Linux client, a fresh foreground mount and one shuffled pass
over **independent** files. One reader thread issues `openat`, `pread64` and
`close` serially for each sample. Select `--lookup=false` to leave implicit
lookups in `openat`. Repeated reads, page-cache hits, multi-request reads,
mounts shared with other processes and explicit stat calls fall outside this
analyzer's contract.

1. Start `neofs_mount` with the usual options and `--trace-requests=16384`.
   Save stderr to a new private file, here `mount.log`. Set `MOUNT_PID` to the
   foreground PID. A nonzero count enables dispatch profiling and preallocates
   space for requests and full-window waits until unmount. At the limit of
   65,536 slots this uses about 7.5 MiB on x86-64. Zero disables capture.
2. Run the benchmark below on the same host and PID namespace. Supply your
   NM metrics addresses, Coordinator and namespace. The runner needs access
   to Linux tracefs at `/sys/kernel/tracing`, including function tracing, fork
   filters, syscall and scheduler events. It creates and removes its own
   instance with a 4 MiB buffer per logical CPU. Use the same account for the
   runner and mount. If tracefs is unavailable, use the aggregate profile above.
3. Unmount normally, wait for the mount process to exit, then analyze the two
   logs. Use separate files for a second run at 32 workers. Keep trace output
   outside the mount and compare against a pass with both options off.

```bash
python3 bench/training/run.py --binary=build/neofs_training \
  --nm=127.0.0.1:9109 --nm=127.0.0.1:9110 \
  --coordinator=127.0.0.1:9000 --namespace=10 --cpus=2 --memory-mib=256 \
  --engine=fuse --mount-target="$HOME/neofs" --mount-pid="$MOUNT_PID" \
  --files=2048 --file-bytes=4096 --workers=16 --batch-size=8 --epochs=1 \
  --lookup=false --striped=true --kernel-trace=kernel.txt >training.jsonl
```

```bash
python3 bench/training/trace_report.py --kernel=kernel.txt --mount-log=mount.log \
  --files=2048 --csv=files.csv >stages.json
```

The [collector](training/kernel_trace.py) uses the monotonic clock and exports
times, thread IDs and event types without syscall arguments. The mount adds
FUSE request IDs, opcodes and inode numbers. The [analyzer](training/trace_report.py)
matches each caller's syscall interval with its ordered requests, checks
the OPEN and READ inode, and reports unmatched samples in `excluded`.
Accept a complete pass only when `matched` equals the file count and
`excluded` is empty. Lost events, truncated reports and repeated inodes
invalidate a run. Use a smaller dataset on tracefs overflow.

| Output | How to read it |
| --- | --- |
| `open_first_receive`, `open_lookup_receive` | Time from syscall entry to the first completed `fuse_session_receive_buf` or to the LOOKUP specifically. A preceding GETATTR can make them different. |
| `*_before_queue`, `*_handoff` | Time to the first kernel marker, then the sum of marker-to-receive intervals for that call. `fuse_dev_wake_and_unlock` marks the queued request before wakeup. `fuse_dev_queue_req` starts queue insertion and includes lock acquisition. The interval includes delivery by the daemon. |
| `*_prepare`, `*_admission`, `*_runtime`, `*_execute` | User-space setup, time before posting, runtime queue and SDK work through result publication. READ execution spans asynchronous submission through callback entry. |
| `*_completed`, `*_reply`, `open_attr`, `open_between`, `*_to_return` | Completed metadata awaiting installation, reply, GETATTR handling, gaps between FUSE requests and final return. A reply is clipped at the next kernel marker or syscall exit if the caller already resumed. |
| `*_capacity`, `*_dispatcher_cpu`, `*_dispatcher_runnable` | Overlap with full-window polling, scheduled dispatcher time and runnable delay. Subtract `*_capacity_cpu` and `*_capacity_runnable` for time outside full-window polls. These are subsets of handoff. `*_processing_cpu` and `*_reply_cpu` are potentially overlapping subsets of scheduled time. |
| `*_first_*`, `*_preceding_mean_count` | The same diagnostics for the first handoff, and the mean number of other captured requests received before it during that interval. The latter excludes untraced opcodes such as RELEASE. |

CSV durations are nanoseconds. JSON timing arrays give mean, P99 and the
mean within the slowest 1% of whole files in microseconds. Add only the
disjoint means in [PARTS](training/trace_report.py). Percentiles, runnable
delays and `open_ordered_min` overlap other intervals. Scheduler intervals
require observed edges. Scheduled time can include kernel work or VM pauses.

## Compare shared and exclusive SDK writers

On a disposable Linux test filesystem, run the [writer comparison](fio/compare_writers.py)
from the plugin directory. Use the installed `bin/neofs_fio` in place of `build/neofs_fio`
to test a release package. The test requires a running owner for every shard and no mount.

```bash
python3 bench/fio/compare_writers.py build/neofs_fio \
  --coordinator=127.0.0.1:9000 --namespace=10 --cpus=2 --memory-mib=4096 >writer-results.jsonl
```

The script prints median IOPS and the ratio of medians to stderr. It writes 64 verified JSON
records to stdout, covering four seeds, two access patterns, two IO sizes, two file counts
and two lease modes. It creates temporary files and requires space for rewrites, metadata,
replication and delayed GC. Each pair reuses the same inodes and resets their contents.
The full matrix writes about 2.7 GiB of payload before replication. Use a separate test
namespace and reserve enough space for cleanup.

| Workload | 4 KiB | 64 KiB |
| --- | ---: | ---: |
| Jobs | 8 | 8 |
| File layout | 1 × 32 MiB or 8 × 4 MiB | 1 × 32 MiB or 8 × 4 MiB |
| Overwrites per mode and case | 1,536 | 256 |
| Bytes overwritten per case | 6 MiB | 16 MiB |

Each job calls blocking `PWrite` on disjoint offsets. Eight jobs on one file share
one handle. With eight files, each job owns one handle. Sequential runs partition the
ordered block list among jobs, so completion order can differ. Neither workload appends.
The two modes use the same data and offsets, with a final `FSync` per file inside the
timed interval. The test checks the complete image after reopening each file. Timing
differences depend on shard placement, background load and the storage backend.

For a single pair, use the [neofs_fio options and counters](../../../docs/guides/plugin-neofs.md#compare-native-and-mounted-io).
Compare `sdk_appends`, `sdk_syncs` and `sdk_publishes` to distinguish aggregation
of Data Blob appends from deferred metadata publication. Use `sync_ms` to check how
much work remains at the final barrier. Compare lease modes separately from thread count
and async queue depth.

## Compare a mounted writer with the exclusive SDK

Run [compare_mount.py](fio/compare_mount.py) against an existing mutable mount and its matching SDK namespace. Optionally add `--baseline-mount=/path/to/old-mount` for a second mounted client on the same filesystem. Use separate empty mount points.

```bash
python3 bench/fio/compare_mount.py build/neofs_fio --mount-target="$HOME/neofs" \
  --coordinator=127.0.0.1:9000 --namespace=10 --cpus=2 --memory-mib=4096 >mounted-writes.jsonl
```

Eight jobs overwrite an 8 MiB file or eight 1 MiB files on a disposable filesystem. Each engine uses fresh files, seed 42 and three passes with a final sync per file in every pass. Each pass writes 512 blocks of 4 KiB or 128 blocks of 64 KiB across the files. Random and sequential runs use the same non-overlapping block schedule across engines. The starting engine rotates between cases. Each engine closes the files and verifies every byte through the SDK before reporting its passes. Standard output contains the measurements. Standard error shows median IOPS and the ratio of mounted to SDK IOPS.

Add `--full` for the five-node comparison. Each pass covers the entire prefilled dataset, 4,096 operations at 4 KiB (16 MiB) or 1,024 at 64 KiB (64 MiB). For one file all jobs share a descriptor. For eight files each job has its own descriptor. Neither workload appends to EOF. The first mounted write includes the cost of acquiring a writer lease. The SDK acquires its lease at open, before timing starts.

## NM metadata benchmark

Run `./nm_bench.sh --interval=32768` from `plugin/neofs` for a 2 GiB file with 4 KiB random overwrites.
The [NM benchmark guide](nm/README.md) covers isolated memory, delayed storage and a disposable Blob
cluster. It distinguishes metadata publication throughput from SDK IOPS.

## Multi-file baseline

Use [file_matrix.py](file_matrix.py) on a dedicated Linux client in a disposable lab.
The [baseline](../../../docs/benchmarks/README.md) uses 48 independent 256 MiB files,
four processes with one SDK each and three replicas. Run the commands from
`plugin/neofs` after the plugin test build. Set `CO` to the reachable Coordinator
endpoint and `CLIENT_IP` to the client's private IPv4 address. Start the three
ChunkServers, CO, MS and a formatted four-shard NM first.

```bash
cmake --build build --target neofs_trial neofs_blob_read_trial
python3 bench/file_matrix.py --coordinator "$CO" --ip "$CLIENT_IP" --bin build \
    --output /tmp/neofs-files-01 --run files01 --plan
```

Review the plan, then omit `--plan` to run it. The default three rounds need at
least 32 allowed logical CPUs and a 64 GiB total SDK memory budget. The client
selects one CPU from each physical core before using SMT siblings. All SDKs
share that mask. Use `--clients`, `--cores` (per process) and `--files` together
to fit a different host. The file count must divide evenly among clients. Each
SDK gets 2 GiB per requested CPU. Use a new run ID and output path every time.
The runner never purchases or releases hosts, formats storage or deletes files.
Allow for 216 GiB of logical writes over three rounds, plus replication, file
headers, metadata and allocation overhead. Tear down the disposable lab after
collecting results.

| Size and layer | Append depth | Sequential read depth | Random read depth | Overwrite depth |
|---|---:|---:|---:|---:|
| 4 KiB NeoFS | 32 | 16 | 64 | 32 |
| 4 KiB KyteStore | 32 | 32 | 48 | N/A |
| 64 KiB NeoFS | 8 | 2 | 4 | 8 |
| 64 KiB KyteStore | 8 | 2 | 1 | N/A |

Depth counts logical blocks per file. KyteStore reads use four ranges per
sequential call and eight per random call at 4 KiB. Other calls submit one
block. The 4 KiB and 64 KiB NeoFS random reads use 12 connections per disk.
The 64 KiB sequential reads and the 64 KiB KyteStore random read use six.
Remaining cases use SDK connection sizing.

One producer grows each NeoFS file with `PWriteAsync` at successive EOF offsets.
KyteStore uses `AppendAsync` and checks the returned offsets. Both include final
publication in the write time. Read phases open new handles, sample one block
every 16 MiB to resolve mappings, then check every completed block. Random
reads run for ten seconds by default. Random overwrites issue a file's worth
of writes per file. A separate process replays the offset trace and validates
the last stamp at every block, including untouched blocks.

Each case stores a plan, client logs, per-process samples and the combined
result. The final `summary.json` reports median IOPS, range, median MiB/s and
median round P99 in microseconds. A failed phase stops the run. Preserve the
failed plan and logs when diagnosing it. The two single-host SDK controls
below have separate argument lists and cleanup rules.

## Direct IO trial

Use a disposable filesystem. The launcher creates files and overwrites them. It never provisions machines or formats a filesystem. Use one unique run ID and an empty output directory for each run. The [15-minute profile](trial.json) budgets one 64-vCPU host for CO, MS, PostgreSQL and a single 12-shard NM, three storage hosts with four CS disks each, and four 160 Gbit/s TCP client hosts. Every CS on one physical host must advertise the same node ID. Check that each three-copy group spans the three storage hosts.

Inspect the resolved plan offline with `python3 bench/trial.py`. Build `neofs_trial` with the plugin test targets or the standalone bench project against the installed SDK. Run the following from the plugin directory to validate the real SDK, NM, CO, MS, PostgreSQL, three CS processes and a disposable set of AIO images. Allow at least 12 GiB of free disk space for the 2 GiB trial.

```bash
python3 bench/local_trial.py ../../build-release-libcxx-ut build /tmp/neofs-check
python3 bench/trial_report.py /tmp/neofs-check --workers 1
```

For a multi-RTC run, use a fresh directory. Each local CS runs two RTC workers over eight logical partitions. The default run uses one RTC worker. Allow 16 GiB of free space on fast hosts. The launcher uses available space to reserve up to 3 GiB per CS beyond the seed file for overwrites, metadata and ingestion.

```bash
python3 bench/local_trial.py ../../build-release-libcxx-ut build /tmp/neofs-rtc \
  --rtc-workers 2 --read-depth 128 --async-write-depth 64
```

Each local result records CS counters under `rpc`. Use `cs0.rtc.0.requests` and the other per-disk worker counters to check placement. Compare `cs.read.backend_read.bytes` with `cs.read.request.bytes` for page amplification. These CS snapshots include preparation, verification and concurrent background work. SDK counters cover the timed window. Compare `read_rpcs` with `ops` to measure NM traffic and `grouped_reads` with `read_groups` to measure SDK batching. Extent cache hits describe metadata only.

Use `--random-io-kib 64` to run random reads and writes at 64 KiB. The default is 4 KiB.
For the distributed launcher set `sdk.IO_BYTES` to 4096 or 65536 in the profile. Sequential IO
and IngestFiles keep their own sizes. The trial records the resolved Blob worker and RPC limits
and the number of publication coroutines. The report rejects mixed random IO sizes.

To measure asynchronous random writes, use a fresh report directory and add `--async-write-depth 64` to the single-client command. Values from 1 to 512 select one submitter with that many outstanding futures. Omitting the flag uses eight blocking callers. Both modes include the final `FSync` in throughput. Each process reports the total time spent in that last write barrier in `final_fsync_us` for random and sequential writes. The request histograms measure calls or future completion before that barrier. Compare `ops / direct_appends` for CS batching and `ops / direct_publishes` for NM batching. Inspect `direct_sync_us` separately from `direct_publish_us`. Stage totals can overlap foreground requests.

A single read job can use the full SDK window of 4,096 outstanding futures. The local default is 16.
All jobs in an SDK process share the 4,096-request limit. Asynchronous writes accept up to 512 per job.

### Compare random reads with the Blob SDK

Build the optional `neofs_blob_read_trial` target in the plugin test build. Use a disposable cluster
with three storage nodes. This control creates fresh Blobs, verifies every returned byte and removes
the objects after a successful run. It runs without a NeoFS mount or an NM. For example, with a local
Coordinator on port 9700 and a unique trial name, run the following from the plugin directory.

```bash
cmake --build build --target neofs_blob_read_trial
NEOFS_BENCH_SDK_CPUS=16 NEOFS_BENCH_SDK_MEMORY_MIB=32768 \
  build/neofs_blob_read_trial 127.0.0.1:9700 trial-control 2048 10 4096 512 16 24 1 1 3
```

The arguments after the name specify total MiB, seconds, logical range bytes (4096 or 65536),
total outstanding ranges, ranges per call, padding bytes per 4 KiB, handles, Blobs and replicas.
A pack of one uses `PReadAsync`. Larger packs use `MultiPReadAsync` and record latency once per call.
Use zero padding for plain data or 24 to reproduce the current external record layout.
Use the same total size, depth and CPU budget when varying handles or Blobs. Each handle has one
producer that resubmits completed slots in callback order. Depth must divide evenly between
handles and packs, with fewer than 256 outstanding calls per handle.
Random offsets use the same seed and content stamps as the NeoFS driver for a single file.
The measured window includes completion processing, verification and drain. Creation,
map warmup and cleanup run outside the window.

For a repeatable restart check with the standalone `neofs_trial` driver, seed a fresh directory.
Set `NEOFS_BENCH_ASYNC_WRITES=1`, `NEOFS_BENCH_WRITES_PER_FILE=262144` and
`NEOFS_BENCH_STAMP_WRITES=1` for a fixed 4 KiB overwrite trace. Every block records its
submission number so repeated writes to one offset can be distinguished. Start a new reader
with the same file geometry, `NEOFS_BENCH_STAMP_WRITES=1` and
`NEOFS_BENCH_AFTER_WRITES=262144`. The reader reconstructs the final value of each
block before starting the timer. For a 2 GiB file, set `NEOFS_BENCH_READS_PER_FILE=524288`
and `NEOFS_BENCH_VERIFY_ALL=1` to visit every block exactly once. This permutation checks
recovery. Leave `NEOFS_BENCH_VERIFY_ALL` unset for uniform random reads with replacement.
The JSON field `client_cpu_us` measures CPU time across the whole client process during
the timed phase. Elapsed time includes a final write barrier.

The random IO driver reclaims a completed future before blocking on the oldest one. This keeps delayed requests from holding up the next submission when another slot is ready. For a comparison, build both trials from the same driver source, keep the filesystem geometry and queue depths fixed, alternate the versions and use independent write datasets. Report the random IO size, requests per second, latency distribution and final sync time together.

The single-client trial records NM journal counters before and after the timed phase. Compare `nm_append_us`, `nm_sync_us` and `nm_appended_bytes` with SDK publication time. For a standalone `neofs_trial` run, set `NEOFS_BENCH_NM_STATS=1` on one observer only. These measurements cover all shards and include concurrent activity. Summing them across clients would count the same work multiple times.

Each one-second `trial_sample` reports cumulative read RPCs, extent hits, misses and invalidations from local SDK counters. Difference consecutive samples to separate initial cache fill from sustained misses. `extent_bytes` is the current memory estimate for mappings. The observer also records the change in data GC steps, errors, bytes read, scanned, copied and retired between the two existing NM snapshots. `nm_data_gc_bytes` counts live payload copied. These counters include work on other files in the same shards.

Use `--parallel` with a fresh destination to exercise the multi-process launcher on two SDKs with smaller files. This checks the common start, per-worker logs, histogram merge and all five measurement windows without waiting 15 minutes.

For a distributed asynchronous write trial, set `sdk.ASYNC_WRITES` to `1` in a copy of the profile and set the `randwrite` depth to at most 512. The product of jobs and depth must fit 4,096 slots. The launcher checks the total outstanding requests per SDK against the asynchronous queue limit. The standard profile uses blocking writers.

Use `sdk.READ_WORKERS`, `sdk.WRITE_WORKERS` and `sdk.BATCH_PARALLELISM` to test the two SDK queues and their shared concurrency limit.
Use 0 for automatic sizing, 1–32 for reader and writer overrides, and 1–16 for batch parallelism. The resource budget can lower these limits.
The trial records the resolved `read_workers`, `write_workers` and `batch_parallelism` alongside its counters.
These values count concurrent operations on the shared runtime. They do not allocate additional CPU cores.

The benchmark normally sizes each SDK queue to `max(32, jobs × depth)`. Set `sdk.AUTO_DEPTH` to `1` (or `NEOFS_BENCH_AUTO_DEPTH=1` for a standalone trial) to use the SDK's normal resource-based queue sizes with the same offered depth. An asynchronous phase fails before its timed section if the offered depth exceeds the selected queue. Compare `async_read_depth` and `async_write_depth` in the output before attributing a change to the storage path.

For 4 KiB random reads, compare completed file reads with
`cs.read.request.bytes / 4096` over the same interval. One CS RPC can carry several ranges. Use
`cs.read.backend_read.bytes` to measure physical read amplification. A direct Blob replay still runs
through the Blob SDK. Measure a separate Chunk workload to establish the CS ceiling.

### Five-node runtime trial

Use [runtime-five.json](runtime-five.json) on a disposable filesystem with the
[matching Aliyun roles](../../../docs/guides/aliyun-dev-lab.md#five-node-blob-sdk-and-neofs-lab).
The metadata host runs one NM with four shards. The three CS hosts each serve one disk.
The client runs one SDK with 24 CPUs and 16 GiB. The plan reserves 32 GiB of logical seed data,
with additional space needed for replication, overwrites, ingestion, metadata and GC.

Before starting the client, wait for all four `NeoFS ready` records from the current NM start. When
metrics are enabled, check that `kytestore_neofs_assigned_shards` is four on this single owner.
A successful metrics scrape alone can precede completion of journal recovery. Record any failed
startup checks separately from timed results.

Run `python3 bench/trial.py --profile bench/runtime-five.json` from the plugin directory to inspect
the plan offline. For a live run, pass the same profile to both steps below, selecting a fresh run ID
and report directory. Set `CO` to the Coordinator endpoint and `CLIENT_IP` to the private client address.

```bash
args=(--profile bench/runtime-five.json --binary build/neofs_trial --client 0
      --coordinator "$CO" --ip "$CLIENT_IP" --run "$RUN_ID" --report "$REPORT_DIR")
python3 bench/trial.py prepare "${args[@]}" &&
  python3 bench/trial.py measure "${args[@]}" --start-ms "$(( $(date +%s) * 1000 + 15000 ))" &&
  python3 bench/trial_report.py "$REPORT_DIR" --workers 1
```

Each 30-second slot includes a 10-second measurement. The remaining time covers startup,
verification and cleanup. For longer trials keep using the standard [15-minute plan](trial.json).

### Distributed procedure

1. On an existing test cluster use the profile's `format` flags once and the `owner` flags on the NM. Supply the private IP and Coordinator endpoint. Allow the client hosts to contact all CS endpoints. Synchronize clocks before starting. The client refuses a different shard count. Its test directories explicitly use all 12 shards even with only one NM.
2. Copy the bench scripts, profile and installed client to each client host. Use the same run ID and a distinct client index from 0 through 3. Run `prepare` on every client, then wait for all measured content to be present before scheduling a start. This writes 256 non-sparse 2 GiB files, 512 GiB of user data before replication. Preparation, provisioning and cleanup are outside the measurement interval.
3. Start `measure` on every client with one UTC epoch in milliseconds 10–180 seconds ahead. The first two windows verify reads from the original files. The next two overwrite those files through open writer handles. The final window creates distinct 16 KiB files. Rerunning reads against the overwritten files will correctly fail the pattern check.

```bash
args=(--binary "$BIN" --coordinator "$CO" --ip "$IP" --run "$RUN" --client "$INDEX" --report "$REPORT")
python3 bench/trial.py prepare "${args[@]}"
# After the controller verifies all four preparations
python3 bench/trial.py measure "${args[@]}" --start-ms "$START_MS"
```

Each host runs eight SDK processes. Each process uses eight files for large-file IO. Per host there are 1,024 asynchronous 4 KiB reads or 256 synchronous 4 KiB writers. Each writer selects random blocks in a disjoint residue class of its file. Sequential IO uses 1 MiB calls. Ingest uses two threads per process and 256 files per call. Each 180-second slot budgets 150 seconds for submissions and 30 seconds for draining, verification, closing, reopening and warming the next window. The launcher fails a late start or overrun. Random writes verify a bounded sample per lane. Sequential writes and imports also verify samples. The reader verifies each measured read. Pattern generation and verification consume client CPU, with post-write checks outside the measured window.

### Diagnostics and output

* Use `NEOFS_DIRECT_TRACE_EVERY=1024` on the NM. Client sampling is set by the profile. Join SDK append, sync and publish spans to sampled NM publications using shard, Blob ID and end offset. Samples on different hosts are independent. Set the interval to 1 on a short diagnostic run to capture all stages. The default without the environment variable is off. Never log file data.
* The launcher saves per-process logs, SDK counters, microsecond histograms and one-second host samples in the phase directory. Capture other nodes with `python3 bench/trial_metrics.py --seconds 900`. Redirect stdout to a JSONL file. Repeat `--pid PID` per service and `--cs-admin PORT` per local CS. On the MS host pass `--ms /path/to/kytestore_metaserver CO_HOST:PORT MS_HOST:PORT`. Configure one-second CS snapshots. Use physical interface and device deltas separately, excluding loopback, partitions and double-counted bond members. Check CPU throttling, RSS, drops, disk busy time and MS request deltas before attributing a limit to the network.
* Collect the four `client-N` directories under one root. Run `python3 bench/trial_report.py "$ROOT"` to produce a compact HTML table and a JSON summary. Throughput uses verified completions divided by the common elapsed window including final draining. Latencies include SDK queueing and use the time the caller consumes each result. Ingest throughput counts files while its latency describes one batch. The report merges histograms, rejects incomplete or skewed runs and uses each bin's upper bound for percentiles.

## WEKA reference per dedicated core

Use the following fixed references for NeoFS comparisons. Divide the [published multi-client totals](https://docs.weka.io/performance/testing-weka-system-performance) by the [dedicated cores across eight backends and eight clients](https://docs.weka.io/performance/testing-weka-system-performance/test-environment-details). These are aggregate rates per configured core. The examples use DPDK clients and 4+2 protection. They do not measure a single core in isolation.

| WEKA deployment | Dedicated cores | 4 KiB random read IOPS | IOPS/core | Create/s/core | Stat/s/core | Delete/s/core |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| AWS | 8 × (7 + 4) = 88 | 1,978,330 | 22,481.02 | 904.53 | 21,940.01 | 1,336.86 |
| SuperMicro | 8 × (19 + 6) = 200 | 4,346,330 | 21,731.65 | 1,172.36 | 16,286.97 | 1,808.78 |

WEKA uses fio `randread`, 4 KiB blocks, 2 GiB files, 64 jobs, queue depth 8, direct IO and libaio for 30 seconds. The metadata columns use MDTest. Keep these baselines separate from the single-client measurements in the same report.

For NeoFS report verified reads per second divided by the total configured CPU budget. On a shared host, include the generator, SDK, NM, Blob services and database in the quota once. Report actual CPU use separately. For open-file random reads use `PReadAsync(FileHandle, ...)` with outstanding requests. Compare `max_reads_per_rpc=1` against the default on the same workload. Report file sizes, concurrency, cache limits, content hits, reads per Peer RPC, p99 latency and errors. Separate cache hits from reads that reach the ChunkServers. A loopback run in a shared vCPU quota and a distributed fio run measure different systems.

## Timed asynchronous reads

Use the stream generator to write a known data set, restart all owners, run random handle reads and then scan every byte. This example uses the local test cluster. Choose data and disk sizes that fit the hosts before scaling up.

```bash
./bench.sh --streams ingest --shards 3 --threads 8 --files 12 --bytes 4194304 --batch 1 --passes 1 --range-batch 32 --async-read 64 8 30 --metrics --report async.jsonl
```

The three arguments of `--async-read` are the number of jobs, the outstanding reads per job and the measurement duration in seconds. Each job uses `PReadAsync` on read-only handles. It selects files and aligned 4 KiB offsets from a deterministic sequence, stops submitting at the deadline and drains its FIFO. A status or content error fails the run. The timer includes issuing, waiting, checking and draining. Handle opens and closes are outside the timer. Each latency sample extends from submission to verification in FIFO order.

In the `async-random-4k` row, `operations` counts verified 4 KiB blocks. Compare `peer_rpcs` with the block count. The owner counters `content_hits` and `content_ranges` alone cannot establish a data cache hit ratio. The SDK reports `data_blob_opens` for open attempts, `data_blob_reads` for direct Blob API calls, `data_blob_bytes` for delivered mapped bytes including repeated destinations and `data_blob_retries` for whole requests replayed through the owner. One direct call can cover several blocks and can produce multiple device reads. For metadata, use `page_hits / (page_hits + page_reads)` when the denominator is positive. Report the working set, the owner cache budget and the file distribution across shards. A warm owner cache can serve most requests without reading the disk. Keep those results separate from direct device measurements.

Set `--extent-cache-mib` to change the SDK mapping budget. Zero selects one eighth of effective SDK memory. For example, `--sdk-memory-mib 8192 --extent-cache-mib 2048` sets a 2 GiB index within an 8 GiB budget. Stream samples report `extent_cache_capacity_bytes` alongside current usage in `extent_cache_bytes`. The NM page cache is configured separately through `--cache-pages` and `--reopen-cache-pages`.

For a matched comparison, repeat the same streams command with `--extent-cache off` and `--extent-cache on` (the default). Both paths read mapped payloads directly from Data Blobs. Only the second path reuses the SDK's location index. Use `extent_cache_hits / (extent_cache_hits + extent_cache_misses)` for the fraction of requested ranges that bypassed owner lookup. A mixed batch counts as a miss for every range. When the index is disabled both counters are zero. The first window includes the initial reader heartbeat and cold mapping lookups. Report later windows separately. Check `extent_invalidations`, `token_heartbeats` and `token_failures` alongside the foreground `read_rpcs`. Repeated calls to one Blob can merge, so use the CS request and byte counters to check actual traffic. The ratio of `cs.read.duration_us` to `cs.read.duration_count` measures mean time inside CS per completed read request when the count is positive. `cs.multi_read.ranges` counts input ranges. `cs.multi_read.saved_ios` counts backend commands avoided before retries. Check `cs.multi_read.split_retries` and `cs.multi_read.failed_ranges` before interpreting those savings.

Measure several windows on the same open handles to see whether the working set fits. Each job continues its random sequence across windows. This example uses the owner default after restart. Repeat with `--reopen-cache-pages 256` to limit each shard to 2 MiB. Allow time for metrics sampling and for each window to drain before `--timeout`.

```bash
./bench.sh --streams ingest --shards 3 --threads 12 --files 48 --bytes 1048576 --batch 1 --passes 1 --range-batch 32 --async-read 64 8 8 --async-read-windows 3 --async-read-workers 2 --reopen-cache-pages auto --metrics
```

Use `--async-read-workers` for the SDK read coroutine limit and `--read-rpc-items` for the RPC width. Check the effective values in the output. With `--metrics`, the local launcher reports `processes` for the client, each owner, Coordinator, MS and individual ChunkServers. Divide `cpu_seconds` by the window duration for average busy CPUs. `rss_bytes` is a sample at the end of the phase. When Linux exposes a finite cgroup v2 CPU quota, `cpu_group` reports `quota_cores`, `usage_usec`, `nr_throttled` and `nr_periods` for the shared group. The group includes unrelated jobs, so isolate performance runs from compilation and other tests. The sampler excludes waits for service metrics snapshots. For short phases the kernel clock tick limits accuracy. Owner `read_us` sums elapsed demand read time across shards, which can run concurrently.

For direct runs on a shared cluster, set `NEOFS_BENCH_NAMESPACE_ID` to a dedicated, already formatted test namespace. Use the same prefix and geometry on all clients. Set a distinct `NEOFS_BENCH_STREAM_ID` per load generator to give concurrent readers different random positions. Count owner statistics once across simultaneous clients. The disposable launcher clears these two overrides. Private directory tests with `--neighbor-stride` support up to 256 threads, with at most 16 per client in the launcher.

For a load generator on another host, set `NEOFS_BENCH_SDK_IP` to that host's reachable IPv4 address before running the benchmark binaries. The single-host launcher uses loopback by default. Set `NEOFS_BENCH_STREAM_PREFIX` to isolate stream data sets on a shared test filesystem. Use 1 to 100 ASCII letters, digits, hyphens or underscores. Keep the prefix unchanged from ingest through verification. The default is `stream`. The metadata benchmark uses its own worker directories regardless of this setting.

## Every public SDK method

With `--metrics`, each phase waits for fresh CS counters before and after the timed operation. The default client timeout for `--all-apis --metrics` is 600 seconds per round. An explicit `--timeout` sets the total wall time for that client including sampling.

Run from the plugin root with the installed SDK and server from the same build. Use a fresh path for each report.

```bash
./bench.sh --all-apis --shards 2 --files 512 --threads 8 --clients 2 --batch 16 --passes 3 --rounds 3 --report api.jsonl
./bench.sh --all-apis --shards 2 --files 512 --threads 8 --clients 2 --batch 16 --passes 3 --rounds 3 --read-rpc-items 1 --report single.jsonl
./bench.sh --all-apis --shards 2 --files 256 --batch 16 --passes 1 --cache-pages 0 --metrics --report cold.jsonl
```

Compare `PReadAsync.handle.window` in `api.jsonl` and `single.jsonl` to isolate the effect of SDK grouping on concurrent small-file reads. Both runs use the same submission window. The second limits each read RPC to one item. This phase reads the first block of each file. Random offsets inside large files require a separate workload.

The [API workload](api.cc) uses 4 KiB files by default. Use `--bytes 1024` for inline files. Each round verifies identities, offsets, contents, listing order and cleanup. A failure stops the run. Choose a file count divisible by the batch size with at least one batch per thread. The SDK renews open files in the background by default. Keep each handle sequence below 20 seconds to exclude renewal traffic from per-phase RPC counts.

* `Open` measures sequential SDK startup once per process. Use `mean_us` for that row. `GetClientStats`, `GetFilesystemInfo`, `GetDirectoryShards`, `ShardFor`, `DirectoryHash` and `IsStriped` run locally. For these small calls the clock, validation and scheduling cost can dominate. The runner does not change process limits.
* `GetScheme`, `GetUri`, working directory access, path qualification and block and replica defaults run locally. `SetTimes` updates mtime. The traversal phases exercise direct listings, recursive file enumeration and content summaries. `ReadFully` verifies every byte of a positioned read.
* `GetWriterLease` measures an active writer query. `RecoverLease.conditional` checks a saved ID. `RecoverLease.path` includes the query for a newly opened writer. Each phase verifies that the revoked handle returns `CLOSED` before reuse. `IsFileClosed` measures the subsequent closed-file query. Parent traversal counts toward each result.
* `ReadRanges` reads two disjoint parts of a file through one handle and checks caller ordering. `Available` and `Skip` measure cursor operations. `OpenAppend` returns the initial EOF with the lease. Compare its `peer_rpcs` with `OpenFile.path` for the same directory depth.
* `IsFile`, `IsDirectory`, `GlobStatus` and `GetFileBlocks` exercise identity lookups, pattern enumeration and logical splits. `Shrink`, `CreateOrReplace`, `Move` and `RemoveTree` use ordinary local directories. A tree removal includes the preflight traversal.
* `Read` requests one byte past EOF and checks the short result. `Tell` checks the resulting position and `Seek` rewinds to zero, both locally. `Write` overwrites the file through the sequential cursor. `Flush` waits for local sequential writes. `FStat`, `FSync` and `FDataSync` each check the leased inode through a single owner request. Check `peer_rpcs`, `appends` and `syncs` separately to distinguish an owner barrier from a storage publication.
* `ReadV`, `WriteV`, `PReadV` and `PWriteV` split a file buffer into two slices. `MultiPWrite` writes the second half first, then the first half in the same call. `CopyFileRange` copies to the adjacent range within the same file.
* `Dup`, `SetAppend` and `GetFileFlags` verify shared descriptor flags locally. `Seek.hole` checks the implicit hole at EOF and `Seek.data` returns to the first byte. Each search reaches the inode owner.
* `Mkdir.existing` checks an existing directory and `RemoveTree.absent` retries a completed tree removal. `Mkstemp` and `Mkdtemp` measure exclusive creation. Cleanup runs outside the timed phase. `FSync.directory` checks all shards of the striped dataset.
* `GetSpaceUsage` checks the filesystem report from shard zero. `GetMetricsText` renders local SDK counters. `GetConfigJson` reads the effective local configuration. These operations do not scan the namespace.
* On a fresh cluster the all-API runner allows up to ten seconds for the initial shard reports before timing `StatFS`. RPC errors still fail immediately.
* `StatFS` queries shard zero for a complete space report without the SDK cache. `FStatFS` also verifies the lease. `Exists`, `MkdirAll` and `Remove` operate on normalized paths. `OpenDir.stream` opens a walk. `ReadDir` fetches the first page and consumes one entry. `ReadDir.child` also returns a handle for a directory entry from the listing. `OpenDir.handle`, `GetDirHandle`, `TellDir`, `SeekDir`, `RewindDir` and `CloseDir` act locally.
* `Stat.path` includes parent resolution. `Stat` and `Stat.miss` use a previously opened directory handle. `OpenDir` measures opening that directory. `StatMany` uses hash ordering for groups spanning more than one request. Compare `peer_rpcs` per operation for path and handle phases.
* `.path`, `.name` and `.handle` select an absolute path, an open directory plus a name and an open file respectively for positioned IO, truncate and append. `PWrite.partial` changes one byte. `PWrite.128KiB` writes 32 full blocks. `PWrite.unaligned` preserves the first and last byte of that region. The `bytes` column is the initial file size.
* `ListFiles` and `ListShard` each time one full page with a previously checked cursor. The regular workload separately measures complete walks. The `entries_per_call` field carries the page or batch width.
* `Rename` and `RenameMany` stay on one owner per pair. On a multi-shard filesystem `Rename.cross` measures one transaction at a time, followed by reads of the moved files. Every request still passes through the public SDK. `peer_rpcs` includes SDK retries and redirects during the timed operation. It excludes the two statistics snapshots, background renewals and participant RPCs between owners.
* `IngestFiles.local` times local reads plus ingest. File preparation and cleanup are outside the timed phase. `IngestFiles.callback` uses an in-memory producer. Use the streaming test below to exercise multiple frames per file.
* `PReadAsync.handle` waits for each handle read. `PReadAsync.callback` verifies the callback form using the same offsets and lengths. `PReadAsync.handle.window`, `ReadFileAsync` and `PReadAsync.name` submit `--batch` independent futures per worker before collecting the results. Each reported latency covers one complete window. `PReadAsync.files` and `MultiPReadAsync` submit one explicit window. The workload sizes the SDK queue to cover the outstanding requests from all its callers. `grouped_reads` and `read_groups` count individual reads grouped by the SDK and the resulting groups. Compare `peer_rpcs` and `entries_s` for the network cost and throughput. `async_peer_rpcs` counts the subset of requests admitted by the native asynchronous Peer client.
* The timed phases form a sequence. For example, `PRead.name` follows `ReadFile` and an equal-size overwrite. `MultiPRead` follows `PRead.files` and `WriteFiles`. These reads can hit a refreshed content cache. Use `--cache-pages 0` for uncached owner reads. Both page and content hits count separately from Blob calls.
* Compare several runs in alternating order. Batch results report both calls per second and files per second. To study IO amplification divide demand reads, metadata syncs, data syncs and CS operations separately by `operations * entries_per_call`. A gather can still issue multiple CS requests.

## Small-file ingest

Use the same 4 KiB files for both overloads. Each run starts a fresh cluster, restarts the owners after ingest and verifies every file plus random reads. The local workload prepares temporary files before timing and reads them through the path overload during timing. Allow an extra 64 MiB and 16,384 local inodes for this example. The source files can be warm in the OS page cache.

```bash
./bench.sh --streams ingest --shards 2 --threads 4 --files 16384 --bytes 4096 --batch 1024 --range-batch 32 --passes 1 --reopen-cache-pages 4096
./bench.sh --streams ingest-local --shards 2 --threads 4 --files 16384 --bytes 4096 --batch 1024 --range-batch 32 --passes 1 --reopen-cache-pages 4096
```

Compare `ingest-files` (callbacks) and `ingest-files-local` (paths). Use `--metrics` to sample the underlying MS and CS counters. To vary the maximum number of 4 KiB files per request, set `--ingest-rpc-files` to 64, 128 or 256. With 256 entries, file contents fill at most 1 MiB even with the default 4 MiB byte budget. Each owner and each SDK call can have its own partial final request.

Compare SDK request widths at the same owner memory budget. Each NM derives its commit target at startup.

```bash
./bench.sh --streams ingest --shards 2 --threads 8 --files 16384 --bytes 4096 --batch 1024 --metrics
./bench.sh --streams ingest --shards 2 --threads 8 --files 16384 --bytes 4096 --batch 1024 --metrics --ingest-rpc-files 128
```

Compare `create_rpcs` with `data_appends`, `rpc.ms.sync` and `rpc.cs.append.requests`. Grouping can reduce Blob operations without changing the number of SDK create calls. The `data_syncs` counter counts published data batches, including those finished by `CloseAsync` at rollover. Only explicit sync calls contribute to `rpc.ms.sync`.

`--batch` controls files per SDK call. `--ingest-rpc-files` sets the per-request count from 1 to 256. `--ingest-rpc-bytes` sets payload capacity from 262144 to 4194304 bytes. Pass `--server-option=--rpc-merge-filesize-upper-limit=131072` to allow RPC merging for files up to 128 KiB. The separate `--server-option=--inlined-filesize-upper-limit=1024` controls inode contents. Compare `create_rpcs`, `data_appends`, `data_syncs`, `syncs` and `mib_s` in the ingest phase. `append_us` and `sync_us` measure Meta Blob operations summed across all owners. They can overlap in wall time. `files_per_call` is the SDK window size before splitting by owner. For sub-4 KiB files the random read phase checks complete files. The output includes the effective packing limits and file rate. Divide the file count by `seconds` for files per second.

## Checked streaming imports and concurrent reads

Run the following from the plugin root. The SDK and NM must be installed from the same build. Pass `--core PATH` if the test binaries are outside the default build directory.

```bash
./bench.sh --streams ingest --shards 2 --threads 8 --files 16 --bytes 4194304 --batch 4 --range-batch 64 --passes 1 --metrics
```

* Use `--streams append --batch 1` for the create-and-append baseline. Both workloads generate file bytes without creating local data files. They start a new owner and SDK before sequential and random 4 KiB verification.
* With `--range-batch 1` each logical read is a `PRead`. Larger values use `MultiPRead`, with up to four sequential ranges or the requested number of random ranges per call. The same offsets and file identities are checked in both modes. `--reopen-cache-pages 0` disables the owner cache during verification.
* Compare `mib_s`, `create_rpcs`, `read_rpcs`, `page_reads`, `content_ranges` and the MS and CS counters. `operations` and latency describe worker tasks. A task can contain multiple files or ranges. Compare 4 KiB throughput by dividing the total verified bytes by 4096 and elapsed seconds.
* The run fails on any unexpected status or byte difference. The crash and recovery workload is separate. Use `./test-chaos.sh --stream-rounds 24 --interrupt-ingest` to check ambiguous writes.

Add `--stream-read-bytes 1048576` to an ingest run with up to 256 files to check 1 MiB `PReadStream` calls after restart. Use `--passes 3` to record one `stream-scan` and two `stream-rescan` phases on the same open handles. The generator verifies the entire file, including a short last read. Compare `data_blob_reads`, `read_rpcs` and, with `--metrics`, `cs.read.requests` across the same number of bytes.

## Checked random overwrites and reads

Run the same 4 KiB workload twice with different write group sizes. Choose new report paths for each run.

```bash
./bench.sh --streams random --shards 1 --threads 16 --files 2 --bytes 2097152 --passes 3 --batch 1 --cache-pages 512 --reopen-cache-pages 128 --report random-single.jsonl
./bench.sh --streams random --shards 1 --threads 16 --files 2 --bytes 2097152 --passes 3 --batch 64 --cache-pages 512 --reopen-cache-pages 128 --report random-batch.jsonl
```

The client ingests generated files and opens them once. It checks every block in shuffled order before the first write, after each overwrite pass and after restarting the owners and SDK. Each pass overwrites every block exactly once with bytes derived from the pass, file and offset. Size each run so the open handles remain within their 60 s leases. Use 1–256 files, sizes divisible by 4 KiB, at most 16 GiB total and `--range-batch 1`.

With `--batch 1` each block uses one `PWrite`. Values from 2 to 64 group the shuffled offsets per file for `MultiPWrite`. Reads use individual `PRead` calls. Set `--read-rpc-items 1` to disable automatic grouping and isolate owner cache effects. Compare `blocks_s` for throughput. Latency percentiles and `ops_s` describe SDK calls, so a batch latency covers all blocks in that call. Compare `peer_rpcs`, owner `read_calls`, `content_hits`, `syncs` and `data_syncs` per pass. The `reopen-random-4k` phase uses a fresh NeoFS cache. The underlying storage can still have cached data.

Add `--random-rescans 3` to verify 256 KiB ranges after the shuffled block verification on reopened handles. The first pass reports `fragmented-scan`. Subsequent passes report `fragmented-rescan`. A hit can span multiple physical runs. Track foreground NM calls separately from CS reads and compare delivered bytes with the same files and overwrite pattern.

## Shuffled read windows

Run both widths against the same permutation and the same owners. This example uses a 512 KiB cache per owner with a 16 MiB total file payload.

```sh
plugin/neofs/bench.sh --core build-release-libcxx-ut --threads 8 --clients 4 --shards 4 --batch 64 --batch-rename --read-batch 512 --files 4096 --bytes 4096 --passes 3 --rounds 2 --segment-bytes 134217728 --cache-pages 64 --metrics
```

Use `--read-batch` with a width larger than `--batch`, up to 4096. The file count must divide evenly into at least one window per thread. Each round adds paired `random_lookup` and `random_read` phases. The generator shuffles a permutation with seed 724 plus the round number, checks every returned name, inode and payload, and reverses the order of the two widths on alternate rounds. The regular `read` phase keeps the creation batches. Compare `entries_s`, `peer_reads` (SDK read and lookup attempts), `read_calls` (owner Blob calls), and the separate MS and CS counters. Batch latency covers all names in that call. Metadata renewals may run during any phase. The paired widths share a live cache. Use separate cold-start experiments for recovery costs.

To compare metadata request sizes, repeat the following command with `--lookup-rpc-items` set to 64, 128 and 256. Use `--read-order input` as a baseline. The shuffled comparison deliberately defaults to input order. Select `--read-order hash` to match the public `StatMany` default. With `--read-batch`, the order applies to both shuffled phases and the request size affects only metadata lookups. Inspect `random_lookup` rows for the larger window and use `peer_rpcs` for total SDK attempts, including retries.

```sh
plugin/neofs/bench.sh --core build-release-libcxx-ut --threads 2 --clients 1 --shards 4 --batch 64 --batch-rename --read-batch 4096 --lookup-rpc-items 256 --read-order hash --files 8192 --bytes 4096 --passes 2 --cache-pages 32 --metrics
```

### Interpreting two storage streams

The metadata and scale workloads both include Data Blob fields. `appended`, `syncs`, `storage` and `live` refer to Meta Blobs, including any inline bytes. `data_bytes`, `data_appends`, `data_syncs`, `data_gc_scanned`, `data_gc_bytes` and `data_gc_retired` count work during the phase. `data_segments`, `data_storage_bytes` and `data_live_bytes` describe the end of the phase before replication. Use `--server-option=--inlined-filesize-upper-limit=0` to force nonempty files into Data Blobs. The default threshold is 1 KiB. Compare equal file sizes, directory widths and request windows. A payload write that crosses a segment boundary may require multiple Data Appends.

## Checked operation mix

From the repository root, run

```sh
./build.sh --plugin neofs
plugin/neofs/bench.sh --core build-release-libcxx-ut --files 1024 --threads 8 --clients 2 --passes 6 --rounds 3 --metrics
```

Add `--bytes 512` to exercise nonempty files. Add `--batch 32` for batched create, lookup, missing lookup, read, overwrite and delete. For this mode the file count must be divisible by the batch size, with at least one batch per thread. Rename uses individual calls by default. Add `--batch-rename` with `--batch` greater than 1 to measure `RenameMany` in the `rename_many` phase. The post-rename `verify` phase always uses individual reads. Every round verifies exclusive file identities, a complete enumeration, negative lookups, overwrite contents after renaming and an empty directory after removal.

Use `--rename-batch` to set a separate `RenameMany` width from 1 to 65,536 pairs. Choose a divisor of `--files`. The rename phase uses up to one worker per window. Other phases retain their own `--batch` size and thread count. The regular workload chooses a target on the source owner for each pair. The SDK splits the call into requests of at most 64 pairs per owner. For example, this run measures one large call and verifies every renamed file.

```bash
plugin/neofs/bench.sh --core build-release-libcxx-ut --threads 4 --clients 1 --shards 4 --files 65536 --batch 64 --rename-batch 65536 --passes 1 --metrics
```

Use `--shards 2` to distribute the same directory across two writers. The test chooses same-shard rename destinations before timing. Compare `--parallelism 1` and `--parallelism 4` for batches across owners. Multiple callers can already fill the queues, so record both the caller count and the SDK pool configuration.

## File layout and commit cost

Use the same geometry with `--bytes 1024`, `--bytes 1025` and `--bytes 4096` to compare small and maximum-size content extents. Set `--cache-pages 0` to isolate cold I/O. Compare `read` (batch) and `verify` (individual reads after rename) separately.

```sh
plugin/neofs/bench.sh --core build-release-libcxx-ut --files 512 --bytes 4096 --threads 4 --clients 2 --batch 32 --passes 3 --rounds 2 --cache-pages 4 --metrics
```

Use the private-directory workload below to measure grouping. Compare one client with concurrent clients on the same owner. NM takes the compatible requests already queued when it dispatches the group. Compare `syncs`, `rpc.ms.sync`, P99 and the rates of `kytestore_neofs_nm_fifo_requests_total` and `kytestore_neofs_nm_fifo_groups_total`. A segment replacement has its own Sync and fenced publication.

## Concurrent clients

Measure several clients on one owner with the same budget. Use a fresh report path on each run.

```sh
plugin/neofs/bench.sh --core build-release-libcxx-ut --files 4096 --threads 16 --clients 4 --batch 64 --batch-rename --bytes 4096 --cache-pages 4 --passes 1 --metrics --report /tmp/neofs-commits.jsonl
```

Compare `entries_s`, `p99_us`, `appended`, `rpc.ms.sync` and `rpc.cs.read.requests`. For small cache budgets, compare the post-scan point reads separately from the scan. A single Blob gather can still produce several CS RPCs. Longer groups may increase the time before the first caller receives its reply.

## Large directory and cold scans

```sh
plugin/neofs/bench.sh --core build-release-libcxx-ut --scale input --files 100000 --shards 2 --threads 4 --segment-bytes 67108864 --server-option=--segments=4 --metrics
```

Use these three modes to compare independent, exclusive creates. Each uses a single SDK with concurrent callers. File names have 17 bytes. The ingest timer includes preparing the order, generating file contents and waiting for SDK results. The oracle is written after timing.

| Mode | Call | Default window | Ordering |
| --- | --- | ---: | --- |
| `--scale input` | `CreateFiles` | 64 | Numeric input order |
| `--scale hash` | `CreateFiles` | 64 | Caller sorts the entire corpus by shard and directory hash |
| `--scale ingest` | `IngestFiles` | 4,096 | SDK groups and sorts each window independently |

Use `--batch` to adjust the window, and `--bytes` for the payload size from 0 (default) to 4,096. Keep the thread count, cache size, shard count and payload size fixed across comparisons. The last window per thread may be shorter.

```sh
plugin/neofs/bench.sh --core build-release-libcxx-ut --scale ingest --shards 4 --threads 8 --files 32768 --bytes 128 --metrics
```

For nonempty files, the separate `verify-content` phase reads **every** file after each reopen, checking its name, inode and binary contents. Compare `entries_s`, `create_rpcs` (including retries), `syncs`, `appended`, `page_reads` and `rpc.ms.sync`. The `append_us` and `sync_us` fields are totals across owners and may exceed wall time. When `cs.append.failed` rises, check `cs.errors.busy` and `cs.admission_decisions.bandwidth`. These are cluster-wide attempt counters for the sampled interval. File success is checked independently through the SDK and the reopened data.

By default, the test verifies every name and inode using both whole-directory listing and parallel independent shard walks. It checks a further 4,096 point samples with 25% missing names. It then restarts **every** NeoFS process, opens a new SDK and repeats the checks using the owner’s computed read window. The reopened cache defaults to zero pages. `--reopen-cache-pages` changes this independently of the ingest cache. To increase the number of cold repetitions, set `--rounds`. Choose `--disk-mib` per CS and `--timeout` per client run for larger experiments. The owner has to stay within the configured segment and temporary image capacity.

Use `--stripes N` with `--scale` to choose a fixed directory width from one through `--shards`. The default uses all formatted shards. The `stripe-placement` row reports file counts by physical shard, including zeroes. Both phases check the stored inode of every file against the participating owners and the name hash. Parallel scans contact only the selected shards.

```sh
plugin/neofs/bench.sh --core build-release-libcxx-ut --scale ingest --shards 4 --stripes 3 --threads 8 --files 32768 --bytes 128 --read-order hash
```

Use `--stripes 1` for an ordinary directory on one owner. The `stripe-placement` phase checks each file against its expected shard before and after restart. The single-owner workload verifies the full directory walk and omits the parallel striped walk.

```sh
plugin/neofs/bench.sh --core build-release-libcxx-ut --scale ingest --stripes 1 --shards 2 --threads 8 --files 320000 --bytes 128 --cache-pages 8192 --reopen-cache-pages 8192 --metrics
```

Add `--read-order hash` to compare `ReadOrder::kDirectoryHash` against the default input order during post-restart verification. The `verify-content-hash` phase submits the same 4,096-name windows and validates the same data. Compare `ranges`, `read_calls`, `cs.read.requests`, `cs.read.io_bytes` and wall time. Each invocation uses a fresh cluster.

Compare `--read-rpc-items 64`, `128` and `256` with the same input order, import batch size and cache budget. This flag sets the SDK read limit for `--scale`, `--read-batch` and `--all-apis`. In the scale verification rows, `read_rpcs` counts SDK read attempts, `read_calls` counts calls to Blob storage and `rpc.cs.read.requests` counts CS attempts with `--metrics`. The owner groups compatible queued reads separately. The owner combines compatible requests that are already waiting.

```sh
plugin/neofs/bench.sh --core build-release-libcxx-ut --scale ingest --shards 4 --threads 1 --files 4096 --bytes 4096 --batch 256 --read-order hash --read-rpc-items 128 --reopen-cache-pages 128 --metrics
```

To compare both sequential and parallel walks after a directory has been reordered on storage, use

```sh
plugin/neofs/bench.sh --core build-release-libcxx-ut --scale hash --files 1000000 --shards 2 --threads 4 --segment-bytes 67108864 --server-option=--segments=4 --disk-mib 1536 --metrics --pack --rounds 3
```

The `pack` phase explicitly starts the owners with `--pack-on-open=on`. The `reopen` phase starts them again with normal checkpointing. Both use the computed read window. Compare `startup_io` across stages and the subsequent `list`, `list-shards` and `sample` phases separately. A reduced number of CS calls does not imply lower total bytes across the maintenance cycle.

## Reading the output

Each line is JSON. Use `--report PATH` for a new output file. The runner refuses to overwrite an existing report.

| Field | Interpretation |
| --- | --- |
| `ops_s`, `entries_s`, `entries_per_call` | Completed API calls and processed items per second. Regular lists measure complete walks. The API workload measures one page per call. |
| `p50_us`, `p95_us`, `p99_us`, `max_us` | Elapsed time per logical call or walk in microseconds, including synchronous validation. A batch latency covers all its entries. |
| `reads` or `page_reads`, `read_calls` | Metadata page misses and total demand PRead or MultiPRead submissions, including content reads. One submission can issue several CS RPCs. |
| `ranges`, `gap_bytes` | Physical ranges sent to the SDK and extra bytes read across gaps. |
| `appended`, `gc_bytes`, `storage`, `live` | Foreground stripe writes, rotation writes, total lengths of the reachable Blobs and live page and file content bytes. Values precede replication. |
| `content_ranges`, `content_hits` | Physical extents read for separate file contents, included in `ranges`, and individual files returned from the content cache. |
| `sparse_segments`, `reclaimed_bytes` | Additional low-utilization segments evacuated and the net reduction in reachable Blob lengths on confirmed switches. Physical disk reclamation can lag. |
| `relocation_read_bytes` | Metadata and content reads for copying, including gaps. The scale test reports the owner total and the phase benchmark reports the difference. |
| `append_us`, `sync_us`, `read_us`, `cleaning_us` | Sum of elapsed service times on all owners. They can overlap across owners. The Sync measurement includes publication to MS. |
| `rpc` with `--metrics` | Counter differences on MS and all four CS processes. A missing counter has zero observed change. Names under `ms.` include background work. Failure categories are subsets of the corresponding operation counts. |
| `process_kib` | Whole server process resident, high-water and anonymous memory from Linux procfs. These values include the Blob SDK and allocator. |
| `replay`, `recovery_page_bytes`, `checkpoint`, `recovery_us` | Previous head length, extra parent and delta base reads, new checkpoint length and accumulated recovery time across owners. |

The optional counter sampler uses the local MS metrics command and the CS administration endpoints. It waits for each CS snapshot to cross the sample boundary. Counter collection occurs outside the timed section. CS byte totals are request payloads across replicas. SSD writes, journal overhead, device write amplification and network headers are separate. The time spent waiting for metric snapshots can increase overall test duration substantially.

For the [failure workload](../tests/chaos/soak.py), reserve at least one minute, use an empty report path and keep the target shard count at two. Workers mix empty files, small values, 513-byte values and 4 KiB files. The test also attempts a cross-shard replacement between ordinary directories on different owners. A second client checks the original contents of both directories before faults and after restart. Each worker controls disjoint names. A separate SDK verifies acknowledged writes. After an ambiguous operation, the checker accepts only the exact previous or proposed state. It also verifies rename uniqueness and checks the surviving shard while the other writer is paused or down. The final check compares a newly started pair of owners with the saved client reference.


Add `--mixed` to the soak workload to send batches of up to four file reads and overwrites from each worker. Each batch uses one owner and disjoint keys. For an interrupted overwrite with all keys present and enough capacity, the checker additionally verifies that the recovered state matches either the full old set or the full proposed set. It issues no second mutation while reconciling. This is an invariant of this specific single-owner storage test. Multi-owner batches retain independent outcomes.

## Private directories with rotating clients

The [WEKA metadata test](https://docs.weka.io/performance/testing-weka-system-performance#testing-metadata-performance-with-mdtest) uses file-only operations, one directory per MPI rank, and a neighbor offset between phases. This SDK workload reproduces those access patterns with local threads. It does not issue POSIX system calls or launch MPI processes. Keep these figures separate from MDTest scores.

```sh
plugin/neofs/bench.sh --core build-release-libcxx-ut --threads 8 --clients 8 --shards 4 --files 147056 --neighbor-stride 1 --passes 1 --rounds 3 --metrics --disk-mib 1536 --segment-bytes 268435456 --timeout 1800
```

This uses 18,382 empty files per worker, three rounds and one SDK per worker. Worker `t` creates files in its own directory. It then checks attributes in directory `t + stride`, reads files in `t + 2 × stride` and deletes files in `t + 3 × stride`, modulo the worker count. Independent directories are placed evenly on shards using `ShardFor`. Directory setup, checking global ID uniqueness and removing the empty directories run outside the timed file phases. Use at least two threads and give every worker the same number of files. This mode uses one name per call.

In mixed mode, two of the eight workers keep 64 fixed names across both shards. A concurrent reader walks the directory in pages of seven. It checks the shard, hash and component order, the stable inode identities and the unchanged continuation token on a failed request. A completed pass must include every fixed name exactly once. Other workers continue mutating the rest of the directory. This checks progress across owner changes without imposing a snapshot contract on names being modified.


### Hard links and GC counters

On filesystems supporting symbolic links, `Symlink.path` and `ReadLink.path` use a relative target. `Symlink.name` and `ReadLink.name` use a dangling target and a parent handle.

The all-API workload includes `Link.path` for absolute paths, `Link` for names under an open directory and `Link.cross` for a remote target on a multi-shard filesystem. The cross-shard phase issues one transaction at a time. Setup and alias removal run outside the timing window.

JSON results include the end-of-phase `data_obsolete_bytes`, `data_gc_pending_bytes`, `meta_physical_bytes`, `data_physical_bytes`, `reachable_logical_bytes` and `reachable_physical_bytes`. Cleaner work, gross retirement and sweep counts are phase differences. See [GC and space usage](../README.md#inspecting-gc-and-space-usage) for the distinction between publication and physical reclamation.

## Single-file write controls

Use a local build configured with `BUILD_TESTING=ON`. Run from the NeoFS plugin directory.
Each case gets a fresh private PostgreSQL database and disposable CS images. Use an empty report
path. The launcher never takes an existing cluster endpoint.

```bash
cmake --build build --target neofs_metaserver neofs_trial neofs_nm_memory_trial neofs_nm_index_trial neofs_blob_append_trial
python3 bench/write_limits.py ../../build-release-libcxx-ut build /tmp/neofs-write-check --quick
python3 bench/write_limits.py ../../build-release-libcxx-ut build /tmp/neofs-write-64 --depth 64
python3 bench/write_limits.py ../../build-release-libcxx-ut build /tmp/neofs-write-512 --depth 512
```

Each SDK uses the same four-core, 2 GiB sizing inputs. Each NM runs four shards with two cores
and 2 GiB. These processes share one host with the three CS processes, CO, MS and PostgreSQL.
Allow at least 12 GiB free. `--quick` checks the workflow with 32 MiB files. Use the default
2 GiB files for measurement. `--io-kib 64` selects the larger random IO size.

The three NeoFS cases seed one file and replay the same 1 GiB of aligned random overwrites
through one exclusive writer. The driver sets `NEOFS_BENCH_WRITES_PER_FILE` to keep the offset
sequence identical. Throughput includes the final FSync. The caller latency histogram stops
at future completion. Check `results.jsonl` for the observed operation counts and timings.

| Mode | What the timed operation includes |
| --- | --- |
| durable | Regular NM with the persistent journal and index |
| memory-log | Same NM and journal encoding with the metadata segment held in RAM |
| memory-index | Index updates only, with no commit log or recovery |
| blob | One bare AppendAsync per block, up to 128 outstanding appends and a final SyncBlobMeta |
| packed-sync | Approximate physical append sizes, reverse header space and periodic SyncBlobMeta |
| packed | Same packed input with a single final SyncBlobMeta |

The two volatile servers are local test targets excluded from installation. They require a
new lease with no published head. They reserve empty Blob IDs and leave file data on real
three-replica Data Blobs. They cannot recover, fail over or reopen the filesystem.
The index-only control requires direct writes and stops on cache exhaustion.

The Blob controls measure append throughput. They do not implement random overwrites.
The packed controls reuse a prepared buffer and report equivalent user operations per
second alongside the actual append count. At 4 KiB they use 32 records per append,
depth one and a periodic barrier every seven appends. At depth 512 the 4 KiB controls instead use 64 records
per append, depth four and a periodic barrier every four appends. At 64 KiB they use four records
per append, depth four and a periodic barrier every four appends. The unpacked Blob control
limits the selected depth to 128 to leave room under the per-handle admission limit. Use `--modes durable memory-index` for a shorter comparison.
