# NM metadata benchmark

Run from `plugin/neofs` after building the KyteStore C++ SDK. The launcher defaults to
`../../output/release/sdk` and builds only the Release benchmark and its dependencies.
Set `KYTESTORE_SDK_ROOT` to use another installation. A configured plugin test build also provides
the CMake target `nm_bench` at `bench/nm/nm_bench` in its build tree.

```bash
./nm_bench.sh --interval=32768 --verify=4096
```

The default test opens a real exclusive file handle, grants a stream, populates a 2 GiB file
sequentially and prepares a second Data Blob. It then publishes 262,144 uniformly random
4 KiB overwrites with replacement, with 256 descriptors per request by default. Lane zero uses the
same offset generator and seed as the asynchronous random write in `neofs_trial`.
The example reports eight intervals. Each interval starts at the state left by the preceding
one. File length stays constant while the extent index can grow.

## Measurement boundary

The driver feeds addressed Peer frames into [the shard dispatch shared with the NM](../../src/server/receive.h).
It runs the production decoder, sender checks, FIFO, grouping, filesystem operations, KyteTree index and WAL,
then encodes the response. Senders are local replay identities. Each stream has one synchronous issuer.
Independent streams can queue together, but a stream never advances past its own unconfirmed prefix.
The harness uses a static owner table and one BlobSdkRuntime coroutine per issuer.
The driver starts them together and checks that every frame reaches the NM on the shared runtime. It excludes discovery, incoming
Peer transport, periodic maintenance, space reports and the SDK front end. CPU and memory settings
feed the server sizing policy. They do not impose a process quota on the driver or simulated disk.

Data preparation, frame construction, final retry probes, release, close and verification are
outside timing. The preparation step synchronizes the Data Blob before any timed publication.
The replay acknowledges successive contiguous prefixes of that synchronized range. No file
payload crosses the measured NM boundary. Compare with [the SDK trial](../README.md#direct-io-trial)
to measure actual user writes including the final FSync.

## Choose the NM memory budget

Use the [server benchmark baseline](../../../../CODING_RULES.md#server-benchmark-budgets) of
2 GiB per CPU core. Pass the sizing inputs explicitly. The following runs keep one shard,
one writer, the same 2 GiB file and the same 262,144 random 4 KiB updates. The final two
runs isolate the effect of shrinking the page cache and then the overall NM budget.

```bash
./nm_bench.sh --cpus=2 --memory-mib=4096 --interval=65536 --verify=524288
./nm_bench.sh --cpus=2 --memory-mib=4096 --cache-pages=1024 --interval=65536 --verify=524288
./nm_bench.sh --cpus=2 --memory-mib=512 --cache-pages=1024 --interval=65536 --verify=524288
```

The [NM planner](../../src/server/sizing.h) normally allocates one eighth of the memory
budget to cached pages. The driver divides these pages among the shards. Each shard reserves
part of its share for immutable Data Blob reads. With one shard, 1,024 pages of 8 KiB give
KyteTree 7 MiB and the content cache 1 MiB. The minimum NM budget is 512 MiB.

Check `memory_budget`, `cache_pages_per_shard`, `live_bytes`, `page_reads` and `rotations`
across intervals. A large file with contiguous extents can have a small index. Confirm that
later intervals still fetch pages before treating the run as a cache pressure test. Use
`--local-blob` as the first argument to measure the cost of fetching pages through the Blob SDK.

### Isolate publication costs

Run the same seed with `--batch-blocks=256` and `--batch-blocks=1024`. Keep the 256-block prefill and physical append limit constant. The larger request models a full MS sync or multiple consecutive, confirmed syncs on one stream. A single synchronous issuer cannot prepare a following RPC while waiting for its own acknowledgement. Use independent writers on one shard to exercise the overlapping groups.

```bash
./nm_bench.sh --local-blob --cpus=2 --memory-mib=4096 --batch-blocks=256 --seed=7289 --verify=524288
./nm_bench.sh --local-blob --cpus=2 --memory-mib=4096 --batch-blocks=1024 --seed=7289 --verify=524288
./nm_bench.sh --local-blob --cpus=2 --memory-mib=4096 --writers=4 --file-mib=512 --operations=65536 --verify=131072 --batch-blocks=256 --seed=7289
```

Repeat with `--cache-pages=1024` to isolate page pressure. The four-writer case uses four separate 512 MiB files with the same aggregate size and update count. The request latency covers an entire publication. A larger list can improve block throughput while increasing the latency of one RPC.

## Storage modes

- The default `memory` backend retains each committed journal byte. Data records retain
  actual reverse headers and implicitly zero payload. A remount constructs fresh services
  over the published images in the same process.
- `delay` adds waits to measured Meta Blob appends and synchronizations. The OS can overshoot
  a requested delay. Inspect the measured times in the output.
- `--local-blob` starts temporary PostgreSQL, CO, MS and three AIO ChunkServers on loopback.
  This uses the real SDK, three-replica Data and Meta Blobs and MS leases. The wrapper removes
  the cluster at exit. Set `KYTESTORE_CORE_BUILD` if the core test binaries are outside
  `../../build-release-libcxx-ut`. Provide at least 15 GiB free in `TMPDIR` for the default case.
  The direct `--backend=blob` mode accepts a loopback Coordinator and an unused non-default
  namespace. It leaves the new filesystem in that cluster. Use disposable deployments only.

```bash
./nm_bench.sh --backend=delay --append-us=300 --sync-us=1500
./nm_bench.sh --local-blob --interval=32768
```

## Comparing workloads

- Use `--window-blocks=4096` to concentrate random writes in 16 MiB,
  `--workload=sequential` for consecutive updates or `--batch-blocks=64` for smaller publications.
  Both the seed and update records must fit their own Data Blob, including reverse headers.
- Use `--writers=2 --file-mib=1024 --operations=131072` with `--shards=1` and then
  `--shards=2`. Each issuer owns a different file. The latter also changes the number
  of independent journals and their delta budgets.
- `read` resolves data locations through PRead. `stat` reads attributes by handle and
  `renew` renews a writer. `create`, `lookup`, `unlink` and `rename` operate on distinct names.
  `list` requests pages of up to 64 entries using existing names as cursors. For a coordinated
  cross-shard move use `--workload=move --shards=2 --operations=1024`.
- `--probe-failures=true` exercises a failed journal append and a lost durable sync reply
  after timing with memory or delay storage. Both calls must report uncertain outcomes.
  Only the committed name may appear after recovery.

## Reading the results

Standard output contains JSON Lines. Diagnostics and resolved settings go to standard error.
Only use a run that exits successfully and ends in a `verified` record. Writes check a duplicate
receipt, a different sender, a retired stream and a closed handle. Verification compares the
expected Blob ID and byte offset for sampled logical positions before and after remount.
Use `--verify=524288` to check every block of the default file. These are mapping checks.
The SDK trial also reads the actual file contents.

| Field | Meaning |
| --- | --- |
| `operations`, `ops_per_s` | Logical 4 KiB block updates for writes, requests for other workloads |
| `requests`, `requests_per_s` | External NM frames, one publication can represent many blocks |
| `rpc_p50_ns`, `rpc_p99_ns` | Per-frame latency from shard dispatch through encoded reply |
| `elapsed_us`, `cpu_us` | Wall time including client decoding, and process CPU across all threads |
| `queue_us`, `apply_us`, `commit_us` | Summed FIFO wait per job and processing times per deferred publication group |
| `wal_groups`, `overlap_groups`, `overlap_jobs`, `discarded` | WAL attempts, following groups and requests started while a WAL was in flight, and invalidated requests |
| `wal_queue_limit_bytes`, `wal_queue_peak_bytes`, `wal_queue_waits` | Shared estimated work limit, peak since startup including prefill, and admission waits during the interval |
| `append_us`, `sync_us`, `rotation_us` | WAL append, WAL synchronization and checkpoint I/O time |
| `journal_bytes`, `copied_bytes`, `meta_bytes` | WAL frames, checkpoint outputs (pages and head) and their sum before replication |
| `page_reads`, `page_hits`, `delta_pages` | Page reads, logical lookups served without a storage read and leaves with persisted deltas |
| `remount_us`, `replay_bytes` | Service remount time and head bytes read across the mounted shards, including manifests |

Sum operation counts and divide by total elapsed time across intervals. Overlapping groups can
accumulate more time than the wall clock. Staging time for the following group can overlap the previous commit and the FIFO residence of those requests. Avoid adding append and sync time to commit time.
Use `./nm_bench.sh --help` for the registered options.

## Compare KyteTree backends

Build and install the current KyteStore SDK including `KyteStore::tree`. From `plugin/neofs`, run one
of the following commands. Use a new, disposable namespace for every manually supplied Blob cluster.

```bash
./nm_bench.sh --tree=local
./nm_bench.sh --local-blob --tree=both --verify=4096
```

The first command runs the NM against its in-memory storage model and replays the resulting trace
on a local filesystem. The second first runs the NM against CO, MS and three real CS processes on
loopback. It then replays the same frames sequentially through KyteTree on the local filesystem and
on the same Blob cluster. Use `--tree=blob` to skip the local copy. The paired default workload
requires about 15 GiB free for temporary cluster images. `TMPDIR` chooses the cluster scratch volume.
The local tree always uses a private child of `--tree-directory` (default `/tmp`).

The optional comparison covers one writer on one shard with `--workload=overwrite` or
`--workload=sequential`. The normal run still executes the complete NM service and verifies
ownership, retry handling and recovery. Each subsequent `phase=tree` result measures a separate
[extent index replay](tree_replay.cc) on the shared SDK runtime. It decodes the addressed
`PublishData` frames, validates the stream, grant and contiguous offsets, then updates the real
inode's extent map, logical size, usage and acknowledged prefix in one tree batch. The replay
uses the same [extent operations](../../../../tools/bench_tool/kyte_tree/workload.cc) as
`kyte_tree_bench`. The main sample (`nm_index=kyte_tree`) always runs the production index. The optional replay adds a separate microbenchmark. Its service scheduling, token
management, Peer replies and the preparation of user data are outside the tree measurement.

Each tree backend receives the identical ordered trace. The driver checks its last-write oracle
against the original stream, scans every mapping and repeats that scan on remount by default.
A failed comparison suppresses all throughput rows. Tree `ops_per_s` includes the final checkpoint.
`foreground_us` excludes that drain. The batch percentiles measure decoding through durable commit.
`wal_commit_us` includes append and durability waits, while `publish_us` covers manifest switching
and WAL suffix copying. The latter can overlap other work. Page, manifest, WAL and suffix bytes
are logical format bytes before replication and exclude the Blob head envelope. The tree's
`remount_us` covers recovery before lazy page reads. The subsequent full verification scan is untimed.

Run `./nm_bench.sh --help` for the registered options. The default comparison is disabled. Changing
`--memory-bytes` controls clean and dirty tree pages separately from the NM sizing input
`--memory-mib`. The tree's default page budget is 128 MiB, and the default WAL threshold is 8 MiB.
