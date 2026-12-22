# Field benchmarks

Run from an unpacked KyteStore package, or build the four named CMake targets and call them from the build directory. These are the primary workload drivers for development and for sizing a customer deployment. Use fresh test data and record the package's manifest, workload, layout, CPU affinity, storage device, metastore configuration and concurrent load with each result. Keep run output in the build directory or a caller-selected artifact directory.

| Driver | Target and workload |
| --- | --- |
| [`cs_bench local`](#single-disk-chunkserver) | Primary single-disk measurement. Run verified random reads or appends directly on the owning RTCs with the production journal, partition layout and SPDK AIO. |
| `cs_bench loopback` | Measure single-RTC TCP, client queues and RPC stage counters. Uses a volatile lifecycle fixture. |
| `cs_bench append\|pread` | Direct C client to one running CS. Each worker creates its own numeric Chunk starting at `--first-id`. A collision fails. Cleanup only targets acknowledged local UIDs. |
| `coordinator_bench discover\|disks\|resolve\|heartbeat` | Native RPC to one or more Coordinator seeds. Resolve requires the observed node and disk IDs. Heartbeat requires `--test-endpoint IP:FIRST_PORT` on a **disposable Coordinator**. It registers one synthetic ineligible disk per worker. The short leases expire and their normal registration history remains. |
| `ms_bench create\|lookup\|stat` | Public SDK catalog RPC through discovered MS endpoints. Uses fresh names and cleans up acknowledged objects. |
| `ms_bench groups` | Isolated Group preparation/publication and optional Seal drain, using two service instances inside one process, real PostgreSQL and scripted Coordinator/CS. Set `KYTE_PG_HOST`, `KYTE_PG_PORT`, `KYTE_PG_USER`, `KYTE_PG_DATABASE` for a disposable empty database. The driver applies the MS schema. |
| `blob_bench append\|pread` | End-to-end public SDK over a running cluster, one fresh Blob per worker. Accepts replica count or EC data/parity and logical stripe size in bytes. EC_AW Append uses full stripes. |

```sh
p=output/release/server
mkdir -p /data00/kyte-calibration-empty
"$p/tools/bench_tool/cs_bench" local --directory /data00/kyte-calibration-empty
export KYTE_COORDINATOR_ENDPOINTS=10.0.0.1:17000
"$p/tools/bench_tool/coordinator_bench" discover --workers 16 --operations 1000
"$p/tools/bench_tool/ms_bench" create --workers 16 --operations 100
"$p/tools/bench_tool/ms_bench" groups uaw4_2 8 32 --drain-seals
"$p/tools/bench_tool/cs_bench" append --endpoint 10.0.0.2:19000 --first-id 9000000000 --bytes 4096 --workers 4 --operations 128
"$p/tools/bench_tool/blob_bench" pread --layout ec-uaw --data 4 --parity 2 --stripe 262144 --bytes 65536 --working-set 64 --workers 8 --operations 200 --verify after
```

Remote workloads are closed-loop. Each worker has one logical call outstanding. `--operations` is per worker. Run successive tests at the same block size with increasing worker counts. Compare successful logical throughput and P99 latency with disk, network and MS counters. Choose the lowest concurrency that meets throughput within the deployment latency budget. `blob_bench` also accepts `--cpu-budget`, `--max-memory-bytes`, `--io-threads`, `--max-inflight` and `--timeout-ms` to vary SDK resources independently of application callers.

Remote drivers accept `--seed`, `--fault-ppm`, `--delay-ppm` and `--delay-us`. Probabilities range from 0 to 1,000,000. A selected fault drops the operation at the generator before dispatch. A selected delay contributes to measured latency. Actual server faults use the [chaos suites](../../tests/README.md). JSON output reports successful calls, logical bytes, injected skips, observed errors and P50/P99 in microseconds. Any unexpected RPC result or byte mismatch exits nonzero. PRead verifies every measured read by default. Use `--verify after` to compare the entire prepared working set outside the timed interval. Every successful Append is read back after measurement. Specialized local and Group workloads accept their own options and report phase-specific results.

The complete package also installs the specialized native benchmarks built for its enabled engines, and the metastore comparison driver. Source-tree Python campaigns for comparing revisions or launching CI fixtures are kept alongside the drivers in this directory. Optional comparison backends for metastore_bench require their respective database clients.

## Single-disk ChunkServer

Start with `cs_bench local` on a dedicated test disk. Build with SPDK enabled and use a Release build with coverage and fault injection disabled for performance comparisons. The standalone command needs one free physical core per RTC and a separate helper. It uses the CS placement policy and shared CPU reservation file. No running CS, Coordinator, MS or database is required.

Choose an **existing empty directory** on the target filesystem. For SPDK AIO both local commands use a new private subdirectory, check the live image descriptors for `O_DIRECT` and remove their own temporary files on exit. A hard kill can leave a `cs-bench-*` directory. Verify ownership before removing it. Never use a live CS data directory.

```sh
cs=output/release/server/tools/bench_tool/cs_bench
# Set KYTE_TEST_DATA to the empty directory on the test disk.
"$cs" local --directory "$KYTE_TEST_DATA"
"$cs" local --directory "$KYTE_TEST_DATA" --operation append --bytes 65536
"$cs" local --help
```

The default random read measures 4 KiB requests against four sealed 16 MiB Chunks per partition, one partition per RTC and one RTC. Each caller picks a random owned Chunk and aligned offset. Every returned byte is checked, including a marker derived from the Chunk ID and offset. A one-second warmup precedes the five-second measurement. Override the windows with `--warmup-ms` and `--duration-ms`, or use `--iterations N` for N measured reads per caller. Append fills the working set once with a single writer per Chunk. Create, Seal and full readback are outside the append timer.

To reproduce a server plan, supply `--cpus` (including the helper), `--memory-limit-mib` and the formatted `--partition-count`. The benchmark uses the [CS sizing rules](../../docs/guides/configuration.md#size-a-chunkserver-and-control-backpressure). Automatic planning selects up to six RTCs. With only `--rtc-workers` it accepts a higher count and supplies one additional CPU, a memory budget and one partition per worker. An explicit depth or DMA limit must support every worker. Inspect the plan without creating the scratch images.

```sh
"$cs" local --directory "$KYTE_TEST_DATA" --cpus 4 --memory-limit-mib 4096 --partition-count 7 --dump-config=json
```

The following command explicitly selects 12 RTCs for a 3 GiB working set. It resolves to 192 callers, 240 disk slots and event-driven AIO. Use `--dump-config=json` to inspect the derived settings without opening the disk. Keep `--partition-count`, `--chunks-per-partition`, `--concurrency` and `--io-depth` fixed when comparing different numbers of RTCs. The CS divides device slots evenly with integer division. Use a multiple of the worker count.

```sh
"$cs" local --directory "$KYTE_TEST_DATA" --rtc-workers 12 --partition-count 12 --chunks-per-partition 16
```

The local JSON record reports successful logical operations per second in `ops_s`, payload MiB/s, latency percentiles in microseconds, average CS pages spanned per call, process CPU usage in cores and completions drained after the timed window. The last histogram bin includes all latencies of 100,000 μs or longer. Failed verification or I/O exits nonzero. The average page count describes the CS layout. For a live CS use the [RPC and backend size distributions](../../docs/guides/cluster-admin.md#inspect-chunkserver-io-sizes) to check submitted I/O. Use device counters for actual physical IOPS. With 4,082 payload bytes per page, a 4 KiB logical read usually spans two pages. Compare against fio 8 KiB direct random reads at matching total queue depth and report the starting offset alignment separately.

Choose the next measurement by the cost you want to include.

| Question | Command |
| --- | --- |
| How much does the in-process client and loopback TCP path cost? | `cs_bench loopback --directory "$KYTE_TEST_DATA" --threads 4 --iterations 128` reports append and read CSV rows. The source-tree `run.py chunkserver` modes `chunks`, `shared` and `scale` use this path. |
| How fast is a real CS over TCP with its configured RTCs and backpressure? | Use `cs_bench pread` or `cs_bench append` with a test endpoint and an unused ID range. The load generator can run on the same or a different host. |
| What can the application achieve through the public SDK? | Use `blob_bench` against a deployed cluster. Compare payload bandwidth with a separate network baseline in the same direction. |

### Single-SDK Blob creation throughput

Start one Coordinator and one MS. Initialize one public SDK with the Coordinator address. The SDK sends Create calls directly to its discovered MS. Count successful `CreateBlob` acknowledgements per wall-clock second. Sweep **32, 64 and 128 concurrent callers** on that same SDK. Record the MS RPC worker count separately. Use three short runs per point, then confirm the best operating point with at least 262,144 calls per name distribution. Report sustained throughput, sample size, failure counts and P99. A capacity run requires every requested new name to succeed.

```sh
# Use a fresh prefix for each invocation on a disposable catalog.
build-release/metaserver_create_rpc_bench 127.0.0.1:9700 trial1-ordered 128 262144 0 ordered
build-release/metaserver_create_rpc_bench 127.0.0.1:9700 trial1-scattered 128 262144 0 scattered
```

`ordered` creates fresh, fixed-width names from increasing indices. `scattered` adds an occupied neighbor for each name before timing and submits distinct names in a reproducibly shuffled order. Both cases look up every binding and check ID uniqueness after timing. Use a nonzero `OCCUPIED_PCT` separately to exercise collisions. CSV columns are created, already exists, calls/s, P50 µs, P99 µs, occupied P99 µs, **successful creates/s**, and initially unavailable validation lookups. Validation retries temporary read errors in up to three passes. A missing name, incorrect ID or unresolved lookup fails the run. Report first-pass read failures separately. Setup, validation and pre-existing names are excluded from the numerator. The benchmark leaves its catalog entries for inspection. The packaged `ms_bench create` runs a shorter check and cleans up its own Blobs.

### EC Append dispatch

Use the source-tree writer fixture to distinguish EC fan-out, target-disk queueing, the global physical RPC limit and time to receive a reply. Configure a Release build with Photon, SPDK AIO, PostgreSQL, benchmarks and `-DKYTE_TRACE_APPEND_DISPATCH=ON`. The default build compiles out the event hooks. A trace build needs the capture library only in the SDK writer process.

```sh
cmake --build build --target sdk_writer_bench sdk_writer_mock_cs append_dispatch_probe \
    kytestore_coordinator kytestore_metaserver kytestore_chunkserver
python3 tools/bench_tool/sdk_writers_postgres.py --build build --output /tmp/writers.csv \
    --writers 8 --waves 1 --total-mib 256 --rounds 3 --append-kib 512 --io-threads 2 \
    --lanes 2 --max-inflight-rpcs 256 --trace-dir /tmp/append-traces --verify-data ends
python3 tools/bench_tool/analyze_append_dispatch.py /tmp/append-traces/r1-w8.csv \
    --groups 512 --slots 6 --lanes 2 --depth 256 --skip-first-bytes 2097152
```

- The fixture needs local PostgreSQL server and client tools. It starts independent Coordinator, MS and eight CS processes. Use fresh output paths. Set `TMPDIR` on the filesystem under test.
- The volatile CS retains witnesses at both ends of each Chunk. Add `--spdk-aio-disk-mib 3072 --verify-data all` to check every published byte on real SPDK AIO. Positional verification holds the expected input in application memory and runs after timing.
- For each aligned 512 KiB 4+2 Append, six 128 KiB unit writes must return valid receipts. The analyzer rejects incomplete or duplicate traces. It validates cold stripes before excluding them from timing. Each stage on the critical path follows the last unit to return. Send spread measures the interval between the first and last local TCP send completions.
- Disk occupancy counts physical lanes assigned to requests. Global waiting measures a dispatcher's permit waits that started at the limit. Both durations are intersected with each unit's queue residence. Time from a completed local send to the response header includes CS execution, transport and client rescheduling. Use CS stage metrics to inspect this interval.
- Set `--slow-ram-disk-us 4000` to delay storage writes on one volatile CS. Its log identifies the physical Chunks placed on the delayed disk. Set `--max-inflight-rpcs 4` to exercise global permit pressure independently.
- The writer buffers up to 262,144 events in memory and writes them once at exit. Exceeding that size fails the run. Use smaller runs for tracing, and a normal build for the throughput control.

## Compare MS transactions on PostgreSQL and FoundationDB

Run from a Linux source checkout with an existing Release build that enables PostgreSQL and benchmarks. Install the PostgreSQL server and client tools, plus matching FoundationDB server, CLI and C client development files (API 7.3 or later). Choose an existing scratch directory on the disk being measured and a new output directory. The driver builds both binaries and starts and stops its own databases.

```sh
python3 tools/bench_tool/run.py metastore compare-ms --build-dir build-release \
  --data-dir /mnt/ssd/bench --output build-release/ms-store-results
```

For a private FoundationDB installation, pass `--fdb-root PREFIX --fdb-server /path/to/fdbserver`. The default comparison uses the production PostgreSQL adapter and an experimental FoundationDB adapter. Use `--models postgres fdb-live` to compare both production catalogs in private databases. Workloads still choose their own MS settings, including the writer grant window. Two in-process MS instances exercise the same C++ transaction logic and catalog encodings. Placement and ChunkServer replies come from fixtures. Foreground service calls, their retries and synchronous metadata commits are timed. Database startup, data preparation and verification run outside the timed interval.

| Workload | Timed operation | Validation |
| --- | --- | --- |
| `create` | Create one Blob and commit its name, ID, alias and operation receipt. | Resolve the name and replay the same request from the second MS. |
| `open_read` | Open a sealed Blob and read its published Group mapping. | Check the returned Group and map size. |
| `open_write`, `open_write_large` | Acquire a writer over one or 64 previously sealed EC_UAW 8+3 Groups. | Check the writer epoch, EOF and every Group, then replay the original operation on a peer MS. |
| `close` | Close a writer with two prepared three-replica Groups and publish their map, EOF and Seal work. | Replay the close, read both Groups from the other MS and drain six Seal confirmations per Blob. |
| `work` | Claim one Seal ticket and report its successful completion. | Check ticket uniqueness and read back the durable per-replica confirmation. |
| `mixed` | Interleave 25% creates, 50% opens and 25% Seal claim/report calls. | Apply the corresponding checks to each operation. |

By default each case runs 256 logical calls at one and eight callers, with one discarded warmup and three measured rounds. Both servers use local durable commits on the same filesystem and take turns running. Each case gets fresh catalog data. PostgreSQL uses its production task tables and row locking. FoundationDB uses transactional ordered keys for the catalog, ready index and tickets, and a shared host clock for lease comparisons. Its per-value limit is 100,000 bytes.

The FDB benchmark adapter scopes its physical keys by namespace. Operation receipts up to 100,000 encoded bytes use one value. Larger receipts store a manifest and ordered parts in the original metadata transaction. Replays read the parts at one version and verify the complete catalog checksum before returning the original decision. The native 10,000,000-byte transaction limit applies to all mutations and affected keys together.

To run the native contract, use a matching FDB client and server installation. CTest creates and removes a private loopback database. The core suite also exercises the envelope and writer replay without an FDB service.

```sh
cmake -S . -B build-release -DKYTE_BENCH_FDB_ROOT=/opt/fdb -DKYTE_TEST_FDB_SERVER=/opt/fdb/sbin/fdbserver
cmake --build build-release --target kytestore_ut metastore_fdb_bench
ctest --test-dir build-release -R '^fdb_catalog$' --output-on-failure
```

Add `--fdb-open-size-page 64` to `metastore compare-ms` to produce `open-write-sizes.csv` after timing. This runs the actual writer publication for every supported replica count and EC data/parity combination. It samples 1, 16, 32 and one full page of Groups, bounded by Blob capacity. Each row gives the encoded receipt bytes and the C client's approximate native transaction size. Geometry percentiles describe this fixture distribution.

`results.csv` contains throughput, P50, P99 and logical retries per operation type and round. For a mixed trial, sum its operation counts and divide by the shared elapsed time. Its per-operation percentiles describe separate latency distributions. The output directory also contains per-trial logs and `manifest.json` with database versions, durability settings, binary hashes and host details.

### Compare physical designs and profile individual calls

Select a single model for a quick trial or list several for a paired comparison. A PostgreSQL-only run needs the PostgreSQL tools and development headers. FoundationDB files are needed when at least one selected model uses FDB.

```sh
python3 tools/bench_tool/run.py metastore compare-ms --build-dir build-release \
  --data-dir /mnt/ssd/bench --output build-release/ms-models \
  --models postgres fdb fdb-window fdb-sharded fdb-prefetch fdb-group fdb-batched \
  --workloads create open_read close claim report work mixed poll --callers 8 --profile
```

| Model | Change exercised by the shared MS driver |
| --- | --- |
| `postgres` | Production PostgreSQL catalog and worker tables. |
| `fdb-live` | Run the production FDB catalog with schema verification, its lease clock and default transaction policies. Each trial creates a private keyspace shared by both MS instances. |
| `fdb` | Fence an absent receipt and a name in a proven empty interval. Read other names by key. Commit the receipt, name, Blob and reverse alias together. Read the ordered ready index with native conflict protection. |
| `fdb-two-key` | Read the name and receipt in parallel as the control for the issuer model. |
| `fdb-window` | Read up to 16 due candidates on a snapshot, rotate the single-ticket selection and protect its exact ready key through commit. Task and Group validation remain serializable. |
| `fdb-sharded` | Maintain an additional 16-way ready index by ticket hash in the same transaction. Visit a rotating shard and fall back to the ordered window when that shard is empty. |
| `fdb-prefetch` | Use the window and issue independent Blob, Group and ready reads together after decoding a Seal ticket. |
| `fdb-bulk` | Extend prefetch to select independent groups of tickets from the oldest 256 candidates during cursorless batch claims. Cursor-based sweeps remain ordered. |
| `fdb-commit50us` | Use the bulk design and set the single-host FDB Commit Proxy minimum and idle batching intervals to 50 microseconds. Replication geometry, conflict checks and disk durability are the same. |
| `fdb-create-version` | Extend the 50 µs model by using the last confirmed local write version for the four-key conditional Create. Native conflict checks fence successful writes. A collision or definite abort goes through the fresh service transaction. All other operations acquire a fresh read version. |
| `fdb-create-two-read` | Check only the name and operation receipt at the hinted version. The service already reserved the new Blob ID durably. Its primary and reverse alias keys can be written directly in the same four-key transaction. |
| `fdb-create-certified` | When both lookup keys were absent at a known snapshot, use that exact read version and add explicit read conflicts on the two keys before writing all four rows. Each MS maintains its own bounded snapshot. Outside its coverage the adapter uses the two-read model. |
| `fdb-create-certified-batch` | Coalesce up to 32 waiting Creates per MS with no fixed delay. A batch can use one fenced commit when all names and receipts are certified absent at the same version and mutually distinct within the batch. Other batches check both keys transactionally and see earlier writes in the same batch. Each caller waits for its durable decision. |
| `fdb-group` | Extend prefetch with separate Group placement and donor-evidence keys. Read both at one version. Store the donor mask with its shared revision, check both records and write only changed values. |
| `fdb-batched` | Extend prefetch by collecting up to 32 waiting fresh creates within one MS. Check all four keys per request, fall back on collisions and acknowledge only after native commit. An idle caller submits immediately. |

The default `fdb` Create model samples the issuer’s last receipt key and the next occupied name at one read version. Each simulated SDK obtains its prefix from the MS allocator before timing. Up to 16 SDK sequences drive the workload. Each MS keeps up to 256 observations for two seconds. A warm Create inside the observed empty name interval fences both the name and receipt at commit. A name outside the interval needs a point read. An out-of-order sequence below the sampled receipt boundary needs an exact key check. The `fdb-two-key` control reads both keys. Stage profiles distinguish `issuer_boundaries` (new observations), `issuer_creates` (receipt fencing), `certified_creates` (both keys fenced from evidence) and `receipt_gets` (point reads). Counts include fallback inside the timed call.

All models retain the same request identities, lease fences, publication rules and receipt checks. Single-ticket window selection is advisory. The full, ordered coordinator pagination path retains its bounds. Each model runs additional checks for competing names, duplicate operations, changed arguments, stale generations, duplicate receipts, sparse queues and the durable Group source revision before timing. The two MS instances have independent adapter state.

Use `claim` to time ticket acquisition with confirmation after measurement, `report` to time confirmation of already claimed tickets and `poll` to time an empty queue. The original `work` and `mixed` workloads retain the claim and confirmation in one logical result. `summary.md` reports median throughput and relative speed against PostgreSQL. With `--profile`, `stages.csv` also reports attempted service calls, Busy and empty results, and the native FDB point, range and commit waits, conflicts and physical bytes. These counters describe instrumented catalog calls. Schema and clock reads in `fdb-live` can add client requests outside the counters. Native wait totals exclude queueing before a grouped create is submitted. Shared physical work is charged to the submitting thread. Background allocation is outside the foreground counters. Run without profiling for headline throughput and inspect individual rounds in `results.csv`.

For a healthy worker backlog, use `--workloads work_batch --operations 64`. One logical call here completes 16 distinct Seal tickets through the real batch claim and `ReportResults` paths. Multiply calls/s by 16 for tickets/s. Each batch can take several service calls when other workers hold some tickets. The workload reports end-to-end P99 per completed batch and verifies every ticket and donor slot.

To add a backend, link an implementation of `OpenBenchStores` with `metastore_ms_workload.cc` and the shared fixture. The factory supplies two independent MS adapters for the same catalog. Register the Python provisioner and its named models in `metastore_ms_compare.py`. Different physical designs can share a provisioner and binary. [Native provider interface](metastore_bench_backend.h)

### Compare optimistic named Blob creation

```sh
python3 tools/bench_tool/run.py metastore compare-ms --build-dir build-release \
  --data-dir /mnt/ssd/bench --output build-release/create-models \
  --models postgres fdb-create-version fdb-create-two-read fdb-create-certified \
  --workloads create --preload-creates 1024 --operations 32768 --callers 8 32
```

Preloading creates existing names and receipts through the service, closes those adapters, then opens two fresh MS adapters before measurement. With `--profile`, refresh work performed by a measured caller is included. The certified model scans the two namespace-scoped key ranges at one native read version. A complete scan stores hashes of occupied keys. A hash collision sends the request to the regular checks. Each snapshot lasts up to three seconds and covers at most 131,072 keys and 24 MiB of scanned key/value data. A capped scan certifies no keys. Other callers can use two point reads during a refresh. The native resolver rejects changes after the certified version. An occupied key, a definite conflict or an expired version is resolved through a checked transaction. An uncertain commit is returned to the service for replay with the same operation ID.

Select `--workloads create_contended` to send four independent operations per name. Throughput in this scenario counts all durable decisions. The `created` and `already_exists` columns distinguish successful creates from rejected operations. After timing, a peer verifies every binding and replays every operation. Startup contracts also drop a successful Create reply, reopen the catalog on fresh adapters and verify that a previously rejected operation stays rejected after the name is released.

The MS comparison also accepts `--workloads delete prepare_group commit_group`. Each sample owns a different Blob and times one acknowledged service call. Preparation times a successor of an active Group. Commit publishes a staged initial Group. The fixture creates the physical identities before timing. FDB profiles distinguish exact-key insertion probes from reads that resolve a stored receipt.

## KyteTree local metadata

With Photon and `KYTE_BUILD_BENCHMARKS=ON` in a configured build, use an existing local disk directory for `$scratch` and a new directory for `$results`. The Python 3 driver runs three repetitions of each case.

```sh
cmake --build "$build" --target kyte_tree_bench
python3 tools/bench_tool/kyte_tree/run.py "$build/kyte_tree_bench" "$scratch" "$results"
```

The [KyteTree](../../src/core/kytetree/README.md) driver starts a local SDK runtime without a cluster. Each trial owns a temporary child directory. It measures metadata for 4 KiB overwrites inside a logical 2 GiB file, sequential writes, a 16 MiB hot range, smaller batches, cache pressure and the directory operations for 16 KiB samples. The overwrite path updates extents, inode, live bytes and acknowledged offset in one durable batch. The benchmark omits file payloads and service RPCs. It verifies every mapping before and after reopening.

Append `--throughput` to the Python command to run the batch and checkpoint sweep. It compares 256 and 4,096 logical overwrites per commit at both 8 MiB and 32 MiB of WAL. The two sustained runs perform 1,048,576 overwrites each to compare 1 MiB and 4 MiB flushes across multiple checkpoints. Sequential writes and namespace operations use groups of 2,048. These groups model work already available at submission. KyteTree does not delay individual commits to fill them.

Inspect `medians.csv`, the effective configuration for each case and the per-run JSON lines. Throughput counts logical operations and includes the final checkpoint for writes. Latency percentiles and `batch_max_us` describe whole batches. The final drain is measured separately as `final_checkpoint_us`. Bytes per operation include WAL, copied WAL suffix, pages and manifest. The first lookup pass starts with an empty tree cache. The operating system may retain data across reopen.

Run `"$build/kyte_tree_bench" --help` for individual overrides or `--dump-config=json` for the resolved settings without performing disk I/O.
