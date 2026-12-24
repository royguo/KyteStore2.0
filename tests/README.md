# Tests

GitHub runs basic and mock module UTs on branch pushes and pull requests. Both jobs exercise the public C and C++ SDKs, placement and recovery rules, and in-memory metadata transactions. The unit workflow also runs the offline Alibaba Cloud harness and packaging checks. [Unit workflow](../.github/workflows/ci.yml) · [Case registry](ut/runner/cases.inc)

Set `KYTE_TEST_DATA` to an existing writable directory on the test disk. SPDK AIO requires a filesystem with direct I/O support. The cross-engine integration case also requires a kernel and container policy that permit `io_uring_setup`.

| Directory | Purpose | Entry point |
|---|---|---|
| [KiteCache unit tests](../plugin/kitecache/tests/ut/) | Independent `kitecache_ut` binary with ten CTest suites. The plugin driver builds and runs it. | `./build.sh --plugin kitecache` |
| [KiteCache House Cleaner](../plugin/kitecache/tests/chaos/house_cleaner_chaos.py) | Reclaim orphaned files after crashes or late uploads, retry interrupted checks and preserve committed or in-flight files | `./plugin/kitecache/test-chaos.sh CORE_BUILD_DIR KITECACHE_BUILD_DIR --house-cleaner` |
| [KiteCache recovery](../plugin/kitecache/tests/chaos/recovery_chaos.py) | Preserve keys across mixed replica failures and corrupt compaction outputs, confirm input loss across a timeout, delete a single-replica Chunk and interrupt publication while a sibling serves | `./plugin/kitecache/test-chaos.sh CORE_BUILD_DIR KITECACHE_BUILD_DIR --recovery` |
| [KiteCache plugin chaos](../plugin/kitecache/tests/chaos/chaos.py) | Concurrent registration, whole-writer shutdown on a rejected grant, delayed renewal replies, explicit restart, eviction, remote compaction and occupancy against four ChunkServers | `./plugin/kitecache/test-chaos.sh CORE_BUILD_DIR KITECACHE_BUILD_DIR` |
| [KiteCache single-hop forwarding](../plugin/kitecache/tests/chaos/forwarding_chaos.py) | Multi-shard roles, balanced reads, age validation, delayed packets, lost replies and namespace isolation | `./plugin/kitecache/test-chaos.sh CORE_BUILD_DIR KITECACHE_BUILD_DIR --forwarding` |
| [KiteCache Followers](../plugin/kitecache/tests/chaos/follower_chaos.py) | Secondary catch-up, file open counts, TTL, input reclamation, writer restart, clean start, metrics and MS deadline | `./plugin/kitecache/test-chaos.sh CORE_BUILD_DIR KITECACHE_BUILD_DIR --follower` |
| [KiteCache training](../plugin/kitecache/tests/chaos/training.py) | Verify sample bytes and complete read rotations after process kills, cold starts and writer replacement | `./plugin/kitecache/test-chaos.sh CORE_BUILD_DIR KITECACHE_BUILD_DIR --training --followers 8 --samples 256 --seconds 60` |
| [KiteCache large files](../plugin/kitecache/tests/chaos/usage_chaos.py) | Automatic flush of 160 MiB, cold reopen and secondary reads of inline and separated values after a delete. Uses four 2 GiB CS images. | `./plugin/kitecache/test-chaos.sh CORE_BUILD_DIR KITECACHE_BUILD_DIR --large-files` |
| [ut/](ut/README.md) | Deterministic unit and integration tests | `kytestore_ut` |
| `chaos/` | Injected faults, process crashes and recovery | The five independent targets below |
| [../tools/bench_tool/](../tools/bench_tool/README.md) | Independent performance drivers | `cs_bench`, `ms_bench`, `coordinator_bench`, `blob_bench` |
| `tools/` | Operator commands, AIOps plans, both fio engines and all four benchmark entry points on a real loopback cluster | `kytestore_ut --case operator_tools` through the PostgreSQL fixture |

Run `./build.sh` for a daily build. It compiles the full local unit suite in a sibling `<build-dir>-ut` tree, runs it with native PostgreSQL, and packages the production build after all tests pass. Install the test dependencies and run as a regular user. The local suite includes real Coordinator/MS/CS, the mini-cluster workload, the installed tools, Photon, SPDK and the I/O engines. Use `--skip-tests` when packaging an already tested revision. [Build prerequisites](../docs/design/build.md#prepare-a-linux-build)

## Hosted coverage

The coverage job instruments the PostgreSQL, Photon and SPDK targets with Clang and runs the CTest `core` group using the basic and mock profile. Changed-line and overall coverage share one source filter for compiled C/C++ in `src/` and `include/`. This includes the SDK, server and storage implementations, wire protocol and executable code in public headers. Tools (including bench and fio), operations and deployment scripts, tests and third-party code are outside the metric. The collector skips copies of core sources compiled by benchmarks and chaos probes. Each executable source line counts once across template instantiations. The artifact contains the line-by-line LCOV trace. [Coverage collector](../scripts/ci/collect_core_coverage.py)

The gate requires at least 90% coverage of added or modified executable core lines. Feature branches and PRs are compared with their merge base, and pushes to the default branch use the previous pushed revision. A pure rename within core adds zero lines. Moving a file into core brings its executable lines into the diff. A tools-only change shows N/A for the diff and still reports overall core coverage. A failed core test, a changed implementation missing coverage data, or a changed header absent from the build fails the job. The README shows the gate status and the latest published overall percentage for `main`. After a measured main push, a separate workflow publishes the SVG and tested commit to the `coverage-badges` branch. Readers can still see the last measurement while the next run is in progress. The badge workflow can also be dispatched on main to republish its measured check. [Coverage workflow](../.github/workflows/coverage.yml)

Register a basic or mock core case with `UT_BASIC_CASE` and a full-profile module case with `UT_CASE`. Use `UT_ACCEPTANCE_CASE` for operator tools, package checks and end-to-end workloads. CTest runs acceptance separately so workload traffic cannot add hits to the core UT report. Run `ctest -L '^core$'` or `ctest -L '^acceptance$'` in the build directory to select a group. The daily build runs both.

## Full local unit tests

Configure `KYTE_TEST_POSTGRES_INTEGRATION=ON` for the full local suite. On Linux with the PostgreSQL server and client packages installed, run as a regular user:

```sh
python3 tests/ut/with_postgres.py ctest --test-dir build --output-on-failure
```

The fixture runs native `initdb` and `pg_ctl` on a private loopback port and removes its directory when the command exits. Its default data directory is on `/dev/shm`. Give tmpfs enough capacity for the catalog and WAL, or set `KYTE_TEST_PG_DATA_ROOT` to a writable disk directory. Concurrent runs have independent directories, port numbers and credentials. The normal WAL and sync settings remain enabled. This covers a database process crash while the host is up. Use a disk-backed primary for storage latency or persistence across a host restart. CS data images stay on the direct-I/O test disk. [Metastore](../docs/design/metastore.md)

The `coordinator_process` integration case formats a 128 MiB SPDK AIO image under `KYTE_TEST_DATA` or the system temporary directory. First boot gets the shared 60-second disk startup budget. Registration and heartbeat checks start after the CS listener opens and have their own deadlines.

The standalone `adminserver_ut` suite tests the C++20 AdminServer with loopback peers and controlled lease times. It covers malformed and mixed-cluster pages, sampling during ownership changes, stale snapshots, cursor checks, monitoring restarts and private deployment settings. CTest also runs KiteCache card calculations with Node.js and evaluates its live query when promtool is installed.

The `process_dashboard` case verifies discovery through one Coordinator, two CS disk identities, short-lease renewal during slow sampling, lease expiry, capacity coverage, blocked replies across process changes, bounded log access and PostgreSQL snapshot reuse across restart. With `KYTESTORE_TEST_PROMETHEUS` set as in CI, the adjacent `promtool` validates the shipped Grafana expressions and evaluates capacity boundaries, weighted error rates and observed lease incidence on deterministic samples. Set `KYTE_TEST_ADMIN_BUNDLE` to an extracted monitoring distribution to query all five provisioned dashboards against actual process scrapes and check the health panels after stopping a disk. The `operator_tools` case also builds the lightweight release in a directory containing only the console sources, required protocol code and build helpers, then checks credential handling, offline configuration and preservation of the previous settings on failed live deployment.

To check the rendered process pages, install the Python Playwright package in the build's Python environment. Set `KYTE_TEST_DASHBOARD_BROWSER` to the absolute path of a Chromium executable when running the `process_dashboard` case. The browser checks all three process types, theme persistence, keyboard navigation, filters, narrow screens and log rotation. The same run checks AdminServer's node and disk navigation, process details, focus after row reordering, removal of invalid snapshots and narrow-screen layout. With `KYTE_TEST_ADMIN_BUNDLE` also set, it exercises the embedded Grafana dashboards, scope and time selection, theme changes and recovery from a simulated Grafana outage. Without the monitoring bundle it checks the raw process metrics fallback. The default suite requires no browser.

## Independent chaos suites

References marked historical identify earlier results outside this checkout. Use the commands below to generate new evidence with the current binaries. Writer takeover at target directory scale (historical, `02ffad2:tests/chaos/results/2026-11-26-writer-takeover/acceptance.json`) · November 25 campaign (historical, `02ffad2:tests/chaos/results/2026-11-25-sdk-and-cluster/acceptance.json`)

Build any target by name with `KYTE_ENABLE_FAULT_INJECTION=ON`. All five can be built with `BUILD_TESTING=OFF`. Use Clang and libc++. Enable Photon, SPDK and PostgreSQL for the complete set. Each invocation takes a fresh evidence directory.

| Target | Exercised component and dependencies | Failure or recovery evidence |
|---|---|---|
| `sdk_chaos` | Public SDK, real transports, scripted loopback Coordinator/MS/CS peers | Discovery loss, dropped Create, Append, SyncBlobMetaAsync, CloseAsync and resize receipts, truncated read map, batched MultiPRead failover across two stalled replicas, CRC corruption on one or both sources, per-SDK memory exhaustion and recovery, pending removal deadlines, invalid paginated names, and healthy-disk progress at RPC depth one and two while another disk stalls |
| `metaserver_chaos` | MS instances, transactional memory store and injected Coordinator/CS Clients | Metadata decisions, operation receipts, lease takeover and UAW repair under dependency failures |
| `coordinator_chaos` | Three real Coordinator processes on a private PostgreSQL database | Concurrent membership histories, endpoint failover, database outages and recovery |
| `chunkserver_chaos` | One or more CS processes with private SPDK AIO images | Disk, memory and journal failures, process interruption, preserved healthy data and page repair |
| `cluster_chaos` | Separate public SDK clients, one Coordinator, two MS processes sharing PostgreSQL by default and seven CS processes with private SPDK AIO images | Failover on the connected read disk, full data-path outage, independent and cold restarts, writer death during Append and after acknowledgement, an Append that times out with disk connections open, takeover while an original disk stays offline, and range publication, physical cleanup and offset reuse during disk delay, loss and return |

For a long mixed-API campaign, run the same target with a wall-clock duration. This mode creates
its own native PostgreSQL primary, one Coordinator, two MS processes and nine CS processes. Allow space for
nine 1 GiB SPDK AIO images on the scratch filesystem. The PostgreSQL data directory uses tmpfs.

Add `--soak-overlap` to hold one MS offline during a disk return, hold a disk offline during an MS
restart, and suspend two distinct disks in the same latency episode. The manifest records both targets.
Add `--soak-cache-mib 16` to give each independent reader a 16 MiB local SSD cache. Each process
starts cold. Runs of three minutes or longer require verified cache hits for every layout and record
each reader's hit bytes alongside the results of its independent byte checks.
After cold verification the controller requires physical bytes, allocation locators, Chunk metadata
and pending reclamation to return to their empty-disk baselines.

```sh
build-chaos/cluster_chaos --data-dir "$KYTE_TEST_DATA" --output "$KYTE_TEST_OUTPUT/cluster-soak" \
  --seed 6181202 --soak-seconds 3600 --soak-clients 3
```

Each application process maintains its own byte and namespace model and uses a separate SDK to
observe publication. The three layouts are Replica 3, EC_AW 4+2 and EC_UAW 4+2. Clients shuffle
Appends, synchronous and asynchronous reads, MultiPRead, SyncBlobMeta, Close, namespace operations and both
truncations. On an uncertain Append they reacquire the writer and compare adopted bytes before
submitting a missing suffix. The controller restarts services and the private PG primary, briefly
stalls disks, and returns offline disks while other clients keep running. Each completed mutation is
checked through its public API. At the end, fresh clients verify their saved models after a full
cold restart. The final check compares every disk with its initial free space and inspects outstanding
physical work. All scheduled tickets and parked creation probes must drain once every disk returns. The output contains the seed,
per-API counts and statuses, fault timing, binary digests, model files and process logs. Failed
runs retain their private AIO images at the scratch path in the manifest. [Cluster soak runner](chaos/cluster_soak.py)

```sh
cmake --build build-chaos --target sdk_chaos metaserver_chaos coordinator_chaos chunkserver_chaos cluster_chaos
build-chaos/sdk_chaos --output /tmp/kyte-sdk-run --seed 17001 --rounds 2 --trials 23 --require-fault-coverage
build-chaos/chunkserver_chaos --data-dir "$KYTE_TEST_DATA" \
  --output /tmp/kyte-cs-run --seed 17001 --rounds 1 --trials 3 --smoke-only
python3 tests/ut/with_postgres.py build-chaos/cluster_chaos --data-dir "$KYTE_TEST_DATA" \
  --output /tmp/kyte-discard-run --discard-restart --seed 21874 --rounds 3
python3 tests/ut/with_postgres.py build-chaos/cluster_chaos --data-dir "$KYTE_TEST_DATA" --output /tmp/kyte-cluster-run \
  --seed 17001 --rounds 3 --require-fault-coverage --scale-directory --default-chunk-boundary
```

`--discard-restart` runs one dedicated scenario per round on a private PostgreSQL database and seven SPDK AIO images. It leaves one byte live, stops one replica while newly covered Clusters are claimed, kills both MS processes, then reuses the tail offsets and drops the old Group. The oracle checks independent SDK readback, mixed MultiPRead results, immutable per-replica tickets, exact SPDK unmap counters on every CS and the successor data after a full restart. Inspect the manifest and SDK logs for evidence.

The cluster runner creates a private database on the supplied PostgreSQL service (`KYTE_TEST_PG_USER` and optional `KYTE_TEST_PG_HOST/PORT/PASSWORD`). Each CS has a private SPDK AIO image and node identity. Most rounds use 64 MiB images. Each full cluster round shuffles the registered faults. Three full cycles exercise every fault with replication, aligned EC and UAW EC. Increase `--rounds` for a longer run with fresh storage for each cluster. The SDK checks the exact content, ID, confirmed offsets and EOF from a fresh process after recovery. When a writer dies between submission and completion, the successor may retain an exact prefix of the offered suffix. Once the harness has seen the ACK, the full suffix must survive. A new append at the recovered offset and a final read of every Blob check that recovery can resume service. The manifest records seeds, observed receipts, binary hashes, layouts, faults and deferred APIs. Process logs identify the failing trial. The seed fixes input data and planned faults. Kernel scheduling determines which acknowledgements win a crash race.

The `single_disk_append_retry` trial stops the first required disk after opening a writer. The caller makes at least 256 alternating synchronous and asynchronous attempts on the unresolved handle, then exits. A successor checks the bytes adopted by MS, submits only the missing suffix and verifies the complete payload and a trailing marker from a fresh reader. The manifest records the actual retry count, elapsed time, adopted and retried bytes, and log bytes and warning lines for every process. Run `--fault single_disk_append_retry --rounds 1 --trials 3 --retry-storm-seconds 30` to hold the outage for 30 seconds per layout.

The SDK wire suite separately drives eight concurrent writers sharing one unreachable disk, checks that unrelated placement keeps accepting writes and counts actual payloads, probes and MS inspection requests. A second real-process check places four Blobs on the same seven-disk replica set. Three writers lose receipts, the fourth sees local rejections, and a read-only probe admits its explicit retry when the disk returns.

The SyncBlobMetaAsync outage trial stops every disk after an acknowledged Append. While all disks are stopped,
the writer must complete SyncBlobMetaAsync and Stat must report the newly committed EOF through MS. After the
disks resume, a reader opened before publication must read the published bytes and the same writer must
append a marker at exactly that EOF. Run `--fault sync_missing_disk --rounds 1 --trials 3` to
exercise all three protection modes.

The transient-disk trial keeps the original writer open, stops a disk, requests an MS inspection over the wire, waits for the public mask to withdraw that slot and reads the acknowledged bytes. It restarts the same disk, verifies the original UID, then appends with the same handle. The takeover trial instead kills the writer and requires the old unit to disappear on disk after a successor acquires the lease. To exercise a return near the default grace boundary, use `--fault transient_disk --rounds 1 --trials 1 --return-delay-seconds 52`. Small test images use explicit MS unit reservations. With `--default-chunk-boundary`, the first cluster boots with production MS capacity defaults and 256 MiB images. A public SDK Append crosses the 64 MiB boundary, a fresh reader checks the entire Blob and MS must publish distinct groups for the two adjacent offsets.

The optional `--scale-directory` check populates a private database with 8,192 nodes and 131,072 disk rows. Three fresh instances of the production MS placement reader load all rows through a real Coordinator and place a 14-unit group. One run disconnects the transport after the first page, requires an error with no published snapshot, then loads the entire directory using the same client. The manifest records the number of attempts and the wall time from restored access to publication. These counts correspond to 1 EiB of raw capacity at 16 disks of 8 TiB per host.

Run `--fault business_namespace_restart --rounds 1 --trials 3` to exercise each storage layout. The client creates the same Blob name in two business namespaces, renames and soft-deletes the business catalog, then opens a late writer. The runner kills both MS processes simultaneously. A cached reader must return the original bytes and an established writer must append at the expected offset before either MS restarts. After recovery, a fresh SDK verifies the tombstone, the late writes and both independent name bindings.

The namespace-reuse trial lists and renames aliases while a writer appends. It suspends a bound disk, removes the last name, binds the same name to a fresh ID and restarts one MS. After the disk returns, the old unit must be reclaimed and a fresh reader must see only the replacement bytes. The trial also deletes an active writer and checks that a later append fails. Run `--fault namespace_reuse --rounds 1 --trials 3` to cover all three layouts. The SDK completion plan lists the pending operations and their acceptance tests. [SDK write receipts](../docs/design/sdk.md#data-deadlines-and-write-receipts)

With `KYTE_ENABLE_FDB=ON`, the core suite runs `fdb_blob_guard` in a separate process. Its in-memory FDB test double checks reservation limits, cached read versions, exact owner conflicts and alternating namespaces without a server. Run `ctest --test-dir BUILD -R '^fdb_blob_guard$' --output-on-failure` after building `kytestore_ut`.

With the FDB driver and native test server configured, CTest also runs `fdb_catalog`, `fdb_control_process` and `fdb_quorum_process`. They create private loopback databases. The process test exercises two Coordinator and MS instances, lost registration replies, endpoint conflicts, an interrupted database, an MS crash and name reuse through the public SDK. The quorum case keeps one of three FDB processes offline until the surviving two confirm a fresh Blob. Pass `--seed` and `--rounds` to `tests/chaos/fdb_control.py` for an extended run.

## Coordinator chaos

Configure with Clang, libc++, `-DKYTE_ENABLE_POSTGRES=ON` and `-DKYTE_ENABLE_FAULT_INJECTION=ON`. By default the runner starts a private PostgreSQL instance for all three Coordinator processes.

```sh
cmake --build build-chaos --target coordinator_chaos
build-chaos/coordinator_chaos --output /tmp/kyte-coordinator-run --seed 17001 --rounds 8
```

The runner disables connections to its test database, terminates its sessions and checks visibility of an uncommitted disk edit. With its own PG instance it also exercises a read-only database, stops the primary in immediate mode, restarts it and verifies acknowledged registrations. When pointed at an existing test primary with `KYTE_TEST_PG_USER`, it confines faults to its randomly named database.

The runner snapshots its executables and checks operation histories against real-time precedence, reordered heartbeats, unique endpoint ownership and durable receipts. A native Client probe reports read and renewal counts per Coordinator. Each run writes `summary.json`, `operations.jsonl` and per-process logs. The seed reproduces the generated inputs and fault choices. Thread interleavings may vary. [Coordinator contract](../docs/design/coordinator.md) · Multi-instance acceptance record (historical, `02ffad2:tests/chaos/results/2026-11-23-coordinator-membership/acceptance.json`)

## MetaServer chaos

The in-process suite runs two MS instances over a serializable mock store and injectable Coordinator and CS Clients. Each round alternates default and business Blob IDs, including creates after rename and soft deletion. It races name bindings and switches MS instances during replicated (1, 2, 3, 4, 5 and 8 copies) and aligned EC writes, UAW group rotation, writer takeover, durable barriers and garbage collection. The oracle reconstructs bytes using the published mappings and independent mock disks. The runner saves the seed, executable hash, per-site calls and hits, retries, recreated service pairs and checked bytes. A fixed seed replays the workload and fault streams. The two racing threads can acquire the store in either order. A separate policy oracle draws placements from the target-size directory and injects individual disk, node and correlated node-group losses. It checks the original voter count, recoverable stripe rank and eligibility masks against independently counted observations.

```sh
cmake --build build-chaos --target kytestore_ut metaserver_chaos
build-chaos/kytestore_ut --case metaserver_service
build-chaos/metaserver_chaos --output /tmp/kyte-ms-chaos --seed 17001 --rounds 4 --trials 30 --fault-ppm 50000
```

Configure the build with `KYTE_ENABLE_FAULT_INJECTION=ON`. Add `--require-fault-coverage` to require at least one observed failure at every registered site across the entire campaign. This suite runs without a database daemon, physical CS, SPDK or Photon. [MetaServer contract](../docs/design/metaserver.md) · Standalone acceptance record (historical, `02ffad2:tests/chaos/results/2026-11-24-metaserver-control/acceptance.json`)

## Other test suites

Build `metastore_bench` or run `python3 tools/bench_tool/metastore_bench.py --help` to compare durable catalog
transactions. PostgreSQL is the default. Explicit engine selection remains available for comparative experiments. Every measured trial verifies its catalog, replay receipts, transactional rollback and read snapshots. Setup, commands and results (historical, `v2.0.2:docs/benchmarks/metastore.md`)

Run `python3 tests/ut/with_postgres.py build/kytestore_ut --filter metastore` to exercise schema verification, serialization and connection reuse. The PostgreSQL integration also exercises ambiguous commits and the network Blob path. [Schema tests](ut/metastore/metastore_test.cc) · [PostgreSQL tests](ut/metastore/postgres_metastore_test.cc)

开启 `KYTE_ENABLE_IO_ENGINE_EXPERIMENTS=ON` 后，单机 SDK 可通过独立 ChunkServer 进程对照三种存储引擎。每轮核对 Append 回执和 Read 数据，最后重启并再次读回。独立驱动支持指定绑核以及持续 4 KiB 场景。实验方法与结果 (historical, `v2.0.2:docs/benchmarks/storage-engines.md#chunk-io-engines`)

```sh
python3 tools/bench_tool/run.py chunkserver --mode io-engines --trials 6 \
  --build-dir build-engines --data-dir "$KYTE_TEST_DATA" --output /tmp/kyte-io-engines
```

The MS performance suite uses a dedicated PostgreSQL primary. The cluster performance suite returns **77 / UNSUPPORTED**. End-to-end fault tests use `cluster_chaos`.

修复的独立覆盖包括纯 EC 编解码 `ec_repair`、mock Client 与持久化目录 `chunk_repair`、两个 SPDK AIO 进程的 `replica_repair_process`。运行性能对照可使用统一入口，结果写入 `repair.json`。

```bash
python3 tools/bench_tool/run.py chunkserver --mode repair --backend spdk-aio \
  --build-dir build-release --data-dir "$KYTE_TEST_DATA" --output /tmp/repair-results \
  --trials 3 --repair-mib 128 --ec-shard-mib 8 --repair-io-mib-per-second 64
```

巡检性能对照使用 `--mode scrub`。同一进程交替启停巡检，同时运行 4 KiB SDK Read 与 Append，每轮校验写入数据和实际扫描页数。

```bash
python3 tools/bench_tool/run.py chunkserver --mode scrub --backend spdk-aio \
  --build-dir build-release --data-dir "$KYTE_TEST_DATA" --output /tmp/scrub-results --trials 3
```

`chunk_scrub` UT 检查扫描游标、Trim、丢失物理对象与跨窗口写序。修复混沌矩阵包含无人读取时的坏页发现、故障后自动重试、在线调速、三条并发供数连接共用预算，以及整块安装后的重启校验。
矩阵中的 `best_effort_trim` 用两个 SPDK AIO 进程模拟供数副本漏收 Trim，校验重建并重启后的每一个废弃页和保留字节，同时检查再次 Trim 稀疏区间后的磁盘用量。

可用生产二进制单独验证未封存坏页等待客户端 Seal、持续 GetInfo 时的扫描进度，以及供数端前台名额耗尽时的跨节点修复。每轮还会以 1 MiB/s 自动补齐一个 128 MiB 副本，持续超过 300 秒，随后重启并逐字节校验。单轮需预留约 7 分钟。

```bash
python3 tests/chaos/run.py chunkserver --scrub-only --build-dir build-release \
  --data-dir "$KYTE_TEST_DATA" --output /tmp/scrub-acceptance --rounds 1
```

## 构建与执行

The SPDK unit suite runs `chunk_tools_process` against two independent AIO disks. Package acceptance also compiles C and C++ consumers against the extracted SDK and exercises the matching server. The isolated server test uses bubblewrap, a C compiler and sha256sum. The filesystem-full test uses sudo to mount a private 32 MiB ext4 image and verifies recovery after restart.

```sh
python3 tests/ut/with_postgres.py python3 tests/ut/integration/run_release_examples.py --packages output/release
python3 tests/ut/integration/run_release_bundle.py "$UNPACKED_SERVER" "$SCRATCH_DIR"
tests/chaos/run-meta-enospc.sh "$UNPACKED_SERVER/bin" "$SCRATCH_DIR"
```

基础 UT 不需要 Photon/SPDK：

```bash
cmake -S . -B build-ut -DCMAKE_BUILD_TYPE=Debug -DKYTE_BUILD_BENCHMARKS=OFF
cmake --build build-ut --target kytestore_ut -j4
build-ut/kytestore_ut --list
build-ut/kytestore_ut
build-ut/kytestore_ut --filter local_chunk
# CTest invokes one unit-test binary. The binary reports PASS or FAIL for each case.
ctest --test-dir build-ut --output-on-failure
```

For the full single-node suite, configure `KYTE_ENABLE_PHOTON=ON`, `PHOTON_ROOT`, `LIBAIO_LIBRARY`, `KYTE_ENABLE_SPDK=ON` and `SPDK_ROOT`. [ChunkServer build instructions](../docs/design/build.md#build-the-chunkserver)
同一二进制包含纯 C 消费者、C++ SDK、ClientCore、RPC、文件、SPDK、恢复和管理接口回归。
配置与启动回归包含 `server_config`（优先级、错误拒绝、内存规划）、
`process_resources`（FD、CPU/NUMA 作用域恢复）、`startup_process`
（file/SPDK AIO 同参行为、只读检查、真实线程 affinity、在线准入上限及重启）。
The [repository rules](../CODING_RULES.md) cover shared types and protocols.
元数据配额与恢复边界由 `metadata`、`metadata_recovery` 覆盖；SPDK 共享额度与初始化失败清理
并入 `spdk_scale` / `spdk_recovery_process`。`metadata_bench merge NEW_DIRECTORY RECORDS` 用有序元数据夹具测量生产快照构建，期间并行提交真实 journal 记录并逐一校验截止点和后缀。独立 `metadata_bench write|load DIRECTORY RECORDS`
用于将生成快照和恢复分成两个进程测量，避免创建阶段的 RSS 峰值污染恢复结果；它不创建物理 Chunk。
`--case NAME ARGS...` 是内部子进程角色接口；正常使用 `--filter` 自动创建隔离目录。

每个用例 fork/exec **同一个 UT 二进制**，避免 Photon owner、SPDK 全局初始化、断言终止
相互污染；目录 fixture 与输出日志分开。每例 180 秒超时，失败清理整个子进程组。
`BUILD/ut-results-PID/` 保留逐例日志和 CSV。`blob_sdk` 覆盖同步和异步的最终状态、拒绝受理及延后完成。
`ut/sdk/installed_consumer/` 通过独立的 `find_package(KyteStoreClient)` 验证纯 C 和 C++17 用户只链接 Blob SDK。
启用 Photon 时另用显式链接的内部 Chunk Client 验证单盘进程读写。

## Full local coverage gate

The full local coverage gate requires **at least 90% overall line coverage** for the same core C/C++ sources as GitHub. It includes error paths and compiled NVMe support even on hosts without physical NVMe devices. Use a full Photon and SPDK Debug build with fault injection and the full test profile.

```bash
python3 -m venv .venv-test
.venv-test/bin/pip install -r tests/requirements.txt
# Configure a fresh full Photon/SPDK build with these options.
# -DCMAKE_BUILD_TYPE=Debug -DKYTE_ENABLE_COVERAGE=ON -DKYTE_ENABLE_FAULT_INJECTION=ON
python3 tests/ut/run_coverage.py --build-dir build-coverage \
  --output /tmp/kytestore-coverage-report --gcovr .venv-test/bin/gcovr
```

The script clears coverage counters, runs the core module and SDK consumer tests, and writes HTML, JSON, text reports and a manifest with the tested binary's SHA-256. A failed test or overall coverage below 90% returns a nonzero exit code. Run other tests and workloads in a separate build directory to keep their counters independent.

## Benchmarks

To isolate UAW parity encoding from RPC and storage, run `uaw_encode_bench APPEND_BYTES STRIPES [DATA PARITY [INPUT_STRIPES]]` from the build directory. For the mini-cluster geometry, `./uaw_encode_bench 524288 35000 4 2` reuses one 512 KiB input. Append `256` to rotate through 128 MiB. The output reports elapsed microseconds per completed stripe and a checksum of the verification stripe.

Use [`cs_bench local`](../tools/bench_tool/README.md#single-disk-chunkserver) for the single-disk storage baseline. Pass an empty scratch directory on the disk under test. The offline host runs the real partition owners, checks direct I/O and verifies the data. The operator suite exercises both this path and the TCP workloads.

```bash
build-release/cs_bench local --directory "$KYTE_TEST_DATA" --rtc-workers 2 --partition-count 4
```

For repeated loopback RPC measurements, the Python driver invokes `cs_bench loopback` in a new private directory per trial and saves stage metrics, binary hashes and raw logs. The loopback fixture uses a volatile lifecycle and a single RTC. Its CSV results include both append and read. Keep coverage and fault injection disabled for performance measurements.

```bash
python3 tools/bench_tool/run.py chunkserver --build-dir build-release \
  --backend spdk-aio --data-dir "$KYTE_TEST_DATA" \
  --mode chunks --channels 8 --threads 8 --bytes 65536 --iterations 128 \
  --warmup 1 --trials 5 --output /tmp/kytestore-aio-bench
```

The AIO loopback fixture preallocates a private image of up to 8 GiB. Both paths use the kernel filesystem and check the live `O_DIRECT` descriptors. Host or device caches can still affect the measurements. Reserve `--backend spdk-malloc` and the separate `chunkserver_mixed_bench` for CPU and scheduling experiments.

### Local disk baseline

Run `python3 tools/bench_tool/fio_baseline.py --help` for the direct-I/O workload and result options.

## 故障注入与混沌

```bash
# Use a dedicated build with -DKYTE_ENABLE_FAULT_INJECTION=ON, typically in Release mode.
python3 tests/chaos/run.py chunkserver --build-dir build-chaos \
  --backend spdk-aio --data-dir "$KYTE_TEST_DATA" \
  --seed 17010 --trials 100 --rounds 3 --output /tmp/kytestore-chaos
# Select --backend file only for the in-process filesystem fixture.
python3 tests/chaos/crash.py --server build-chaos/kytestore_chunkserver \
  --seed 17020 --trials 24 --output /tmp/kytestore-crash
```

`KYTE_FAULT_RETURN("site.name")` 在关键函数模拟错误返回，普通构建完全编译掉。
`kytestore::fault::Configure(seed, rules)` 设置站点、百万分比概率、跳过次数、最大命中数和
明确错误码；`Snapshot()` 记录调用/命中数，`Reset()` 关闭注入。规则先验证再整体替换；
并发调用计数受锁保护。相同二进制、种子和每站点调用顺序可复现；多线程调度不保证仅凭
种子逐条复现，因此必须保留命中记录、操作 trace 和二进制 SHA。

站点包含 `memory.pages`、`meta.put`、`file.{create,sync_created,sync_data,read,write,write_complete,seal,delete,trim}`、
`journal.{write,sync}`、`chunk_meta_checkpoint.{begin,finish}`、
`spdk.{acquire,create,read,write,write_complete,delete,delete_flush,trim}` 和副本修复站点。
`write_complete` 在真实写入完成之后返回错误，`journal.sync` 在写入后、sync 前失败，
`spdk.delete_flush` 模拟物理删除已完成而屏障未完成。这些用例核对部分副作用、盘级隔离和后台重试。错误矩阵 UT 同时覆盖 file 和 SPDK malloc。

`spdk.handle_open_delay` 和 `spdk.handle_close_delay` 在故障构建中让出 owner 协程，用于验证同一冷句柄的等待和 LRU 回收。
`target_binding` 用同一节点的两块 SPDK AIO 盘创建相同 Chunk 和 EOF。它验证未绑定连接被拒绝、过期地址不会写错盘、正确盘换端口重启后重新解析地址，以及回包丢失后的实际字节。[双盘用例](chaos/target_binding.py)
SPDK AIO 混沌套件中的 `independent_creates` 扣住两个原生完成事件，验证旁路创建、过载返回和强杀恢复。
`concurrent_creates` 按连接数分批提交不同 ID，逐笔核验重启后的状态、容量和 chunk_journal_sn，并读回样本数据。
`pending_delete_reclaim` 让物理删除跨重启持续失败，检查健康对象、同 ID 复用、后台回收指标及 journal 字节。
`queued_read_deadline` 在深度 1 扣住一次 AIO 完成，检查四个断连读释放名额、仍在线的读收到 DeadlineExceeded、请求 DMA 只由已提交 IO 持有，并在强杀后逐 Chunk 核对字节。
单独复现万级创建与强杀恢复可使用 Release 构建。该用例在指定的临时目录预分配
`(Blob 数 + 16) MiB` 的专用镜像，成功后自动清理。

```bash
python3 tests/chaos/run.py chunkserver --build-dir build-release --backend spdk-aio \
  --data-dir "$KYTE_TEST_DATA" --create-scale 10000 1024 64 128 --rounds 1 --output /tmp/kyte-create-scale
```

默认混沌入口现为 **真实 SPDK AIO 镜像 + 独立服务进程**。`chunkserver_chaos --serve` 复用生产
ChunkServerHost，测试规则先禁用，准备基准数据后由控制文件启用。C++ shim 仅链接进 chaos 二进制：
`aio.submit_error` 在目标镜像的 io_submit 返回错误；`aio.hang` 接受请求但不提交完成事件，真实 SPDK
callback 和 DMA 因而保持在途。`aio.flush_delay` 在原 owner 上扣住已成功的目标镜像 flush CQE，其他 CQE 继续交付。
测试 shim 同时拒绝对目标镜像调用同步 fsync，并分别注入 flush 提交及完成错误。
普通服务没有这些 linker wrappers。网络站点 `rpc.receive_error/send_error` 中断实际 socket；另验证坏头、
坏 body 和坏 CRC 均不修改存储。`memory.budget` 突然收紧实际受管分配预算，`memory.dma` 注入分配失败。
这些是受控故障，不是 NVMe 硬件挂起、内核 OOM-kill 或断电试验。

每轮包含固定回归、100% 命中的站点矩阵、10%/35%/80% 概率试验、六种请求/生命周期时机的 SIGKILL、
8 worker/16 Chunk 并发混合故障、owner CPU 竞争、延迟 flush，以及分别挂住 Append、Read 的完成事件。
同盘重启用例还覆盖无故障并发读写、删除后显式重建同一 ID，以及已确认的 Seal 日志整条缺失后依据 footer 恢复。

每轮还用两个独立进程测试副本修复。目标盘同时服务普通 Append 和 Read。加 `--replica-faults-only` 可单跑这一组，需要同一构建下的 `chunkserver_chaos`、`kytestore_ut` 和 `libkytestore_client.so`。每轮运行固定边界、`--trials` 笔概率试验，以及 4 至 32 次在同一进程中连续进行的隔离和替换。每轮的 `results.json` 记录实际故障点、命中位置、RPC 回执和重启后选中的物理实例。失败时保留现场镜像和日志。[副本混沌用例](chaos/replica_faults.py)

| 故障时机 | 必须验证的结果 |
|---|---|
| 页修复的窗口分配失败，或写入已完成后设备报 EIO | 使用独立输入逐页核对已写窗口及未触及范围。设备故障隔离旧实例，整块修复后重新读回数据。 |
| 封存副本的坏页范围与健康页相邻 | 在停机的 SPDK AIO 镜像中翻转连续三页的 CRC，经前台 Read 记录损坏。混入健康页的修复请求须整笔拒绝；先修中间页，再修两侧，按页比对重启后的数据和写入序号。 |
| 源端回复中途断连，或暂存数据改变后重新生成有效页 CRC | 未校验的整块副本不能发布。原实例或空目标的可见状态保持正确，故障解除后可重新执行。 |
| 携带实例 UID 的 Seal、Quarantine、Install、Replace 的 journal 写入、同步或内存发布失败 | 核对盘级隔离、强杀重启后可见的阶段、健康状态、UID、EOF、读边界和内容。在提交前后暂停期间验证其他 Chunk 的写入回执及读回。 |
| 旧 spdk blob 已经删除，设备 flush 失败 | 进程内重试屏障，定位记录数收敛到活跃对象数。同 ID 在本进程可以重建，重启后读取新内容。 |
| 复用刚删除的 ID，Create 的 journal 写入或同步失败 | 重启前对旧墓碑、健康 Chunk 和缺失 ID 的 Delete 均返回 JournalUnavailable。重启后只按已落下的 Create 选择物理对象，再次强杀后核对写入内容及旁路数据。 |
| EC(6,3) 重建途中一个源分片读超时 | 七个独立分片中先取六个。只隔离报错分片，失败的安装保持不可见。重试使用剩余六片，在正常运行和重启后按独立编码结果核对目标数据或校验分片。 |

The [repair contract](../docs/design/replica-repair.md) requires every donor to belong to the authorized generation. The [source selection tests](ut/chunkserver/storage/chunk_repair_test.cc) cover donor selection and retries. The historical mixed-generation experiment is unavailable in this checkout.

容量与定位写场景同时创建厚、薄 spdk blob，核对跨容量后覆盖、逐字节间隙、已占用的旧 footer 位置和更改默认配置后的重启结果。独立字节模型检查未触及区域、损坏边界页及并发读。故障场景包含真实耗尽设备空间、释放后重试，以及 spdk blob 扩容同步失败后立即 Seal。
独立数据 oracle 比对每次成功
Read 和重启后的可读前缀；健康的 Sealed 见证 Chunk 必须保持可读，不能把 Broken 当成通过。
输出保留启动命令、seed、计划、逐次命中、预期字节及 SHA256、metrics、恢复状态、ACK 丢失字节和二进制 SHA。
每个镜像在指定 data-dir 的新临时目录独占创建并检查实际 O_DIRECT fd；非预期失败保留镜像。
通过的轮次清理自建镜像，保留日志、独立预期数据和指标。存在可用性缺口、断言失败或进程退出状态异常时，另保留现场镜像。
`results.json` 区分 `passed`、`failed`、`availability_gaps`；后两者均退出非零。
停止测试使用仓库的 pidfd 停止命令，分别核对挂起请求与另一条连接的断开、迟到回调正常排空、超期强杀及旧进程退出状态，随后重开原盘并追加。
慢 flush 分别覆盖 Seal 和首次写标记，检查冷 Chunk 非尾页读取、管理请求、目标状态可见性、响应时机及重启。
写锁和 IO 槽各自覆盖排队超时、断连和原 offset 重试。追加错误覆盖真实提交拒绝和写完成后报错两种情形。
逐轮证据包括停机耗时、进程退出状态、重启读回，以及较早的写失败隔离对照。统一断连与有界停机 (historical, `02ffad2:tests/chaos/results/2026-11-18-shutdown/summary.json`) 原生异步 flush 与写失败隔离 (historical, `02ffad2:tests/chaos/results/2026-11-18-native-flush/README.md`)

随机错误驱动每轮重新加载 `chunk_meta_checkpoint`、journal 和物理文件，检查返回码、预算归还、Broken/Deleted
状态和可读取的已尝试数据前缀。`crash.py` 随机在请求头、部分 body、发送后、ACK 后 SIGKILL，
并随机损坏 Writable 尾页或 Sealed footer；验证 CRC、回滚标记、Broken 及恢复后继续追加。
它记录 ACK 数据未恢复的字节数，遵守当前 best-effort 恢复契约，不把 ACK 当成掉电持久化保证。

## Client and server observability

Client 计时与队列回归：`kytestore_ut --filter client_metrics` 验证排队、聚合、采样、预算拒绝、
分配失败、阶段延迟和 C/SDK 导出；`--filter io_metrics` 验证真实 SPDK DMA 池耗尽、回调和恢复
分离、writer wait。`photon_read_snapshot` 验证 tail wait，包括失败清理。
设置 `KYTESTORE_TEST_PROMETHEUS` 后，`metrics_process` 会同时验证服务端 Remote Write、
服务端 HTTP OpenMetrics 与 SDK 通过应用 exporter 暴露的 OpenMetrics 能被真实 Prometheus 查询。
`cs_bench loopback --client-sample-every 0|1|64` 与服务端 `--sample-every` 独立控制；
`--metrics-output` 包含 Client 请求/组阶段和队列高水位。
多轮证据和复现方法见 Client 性能报告 (historical, `v2.0.2:docs/benchmarks/observability.md#client-metrics-performance`)。

### MetaServer placement

Run `kytestore_ut --filter metaserver_placement` to test selection independently of SQL storage and service processes. The case checks deterministic slot order, distribution across unequal disk counts, node isolation, capacity eligibility, pagination, single-flight refresh and lease expiry. Run `kytestore_ut --filter metaserver_service` to check candidate persistence and replay with injected clients. [Policy tests](ut/metaserver/metaserver_placement_test.cc)

### Local MetaServer performance

Use a dedicated disk-backed PostgreSQL primary and set `KYTE_TEST_PG_USER` and its connection parameters. Each trial creates its own database. Two MS instances have separate connection pools and use fixture Coordinator and CS Clients. Choose `create`, `open_read`, `work`, `poll` or `mixed`. The runner records PostgreSQL settings, logical operation latency, throughput, retries, range starts and the run-wide WAL bytes across the primary. Use the two-revision RPC benchmark for comparisons through the public SDK. MS measurements (historical, `v2.0.2:docs/benchmarks/metaserver.md`)

```sh
cmake --build build --target metaserver_postgres_bench
build/metaserver_bench --build-dir build --workload mixed --threads 32 \
  --iterations 1024 --warmup 1 --trials 3 --output /tmp/kyte-ms-mixed
```

### PostgreSQL transaction and recovery tests

The unified runner creates per-case directories under `<build>/ut-results-<pid>`. Some process fixtures use `TMPDIR` or `KYTE_TEST_DATA`. Keep these directories on a filesystem with enough space below the CS stop-writing watermark.

With Photon, SPDK and PostgreSQL integration enabled, run `python3 tests/ut/with_postgres.py build/kytestore_ut --case postgres_blob_cluster`. The fixture starts Coordinator, MS and 16 CS processes on 15 distinct node identities. It exercises 64-bit allocation, replica and EC layouts, read recovery, interrupted group creation, writer takeover and replacement of a quarantined unit. [Cluster fixture](ut/integration/run_blob_cluster.py) · [SDK workload](ut/integration/blob_cluster_test.cc)

To measure ordinary physical Seal receipts on PostgreSQL, run the benchmark below with the benchmark targets enabled. It times batches of up to 32 receipts separately for a first donor confirmation, an already confirmed donor with a pending ticket, and a replay after completion. Setup and simulated CS work run outside the timed interval. Each trial verifies that every slot is durable and the Ready queue is empty.

```sh
python3 tests/ut/with_postgres.py python3 tools/bench_tool/run.py metaserver \
  --build-dir build --output "$RESULT_DIR" --workload seal_receipts --threads 1 --iterations 192 --trials 5
```

The native PostgreSQL test also forces a serialization failure during predecessor Seal. It verifies complete rollback, same-ID publication on the peer and exactly one set of work indexes. The group benchmark reproduces the contention under load. Group benchmark (historical, `v2.0.2:docs/benchmarks/metaserver.md#postgres-group-operations`)

The PostgreSQL metastore case checks concurrent catalog operations across two MS instances, the exact command count of a fresh CreateBlob, one-connection pool reuse and the caller-visible outcome when the acknowledgement is lost. It also counts foreground SQL exchanges for namespace-scoped lookups, listings, Stat and reader opens with warm and cold MS caches. The SDK wire test counts discovery and every MS frame during catalog calls and cached reads. The mock MS unit suite checks that concurrent cold callers share one complete registry scan, a failed page publishes no partial cache, and a slow scan cannot start a name query past the caller's deadline. The separate Coordinator chaos suite covers actual database process recovery. [Metastore cases](ut/metastore/postgres_metastore_test.cc) · [Coordinator chaos](#coordinator-chaos)


### Fault and recovery coverage by module

| Suite | Additional recovery oracle |
| --- | --- |
| SDK | After four malformed alias pages, retry the same exclusive cursor and recover both live names in order. |
| Coordinator | Lose the reply to a full-disk heartbeat. Replay on another Coordinator, verify reads still resolve, confirm every Coordinator excludes the disk from placement, then re-enable it. |
| MS | Two MS instances hand off a disk scan after claim expiry. Exercise a delayed physical Create, lost deletion acknowledgement and fenced old sessions. Check an independently recreated unit survives. |
| CS | Crash the process between inventory pages. Reject the stale cursor, enumerate each recovered UID once and compare all acknowledged data byte for byte. Runs in both smoke and full SPDK AIO campaigns. |
| Cluster | During ongoing Blob traffic, lose one disk and restart one of two MS nodes before returning the disk. The soak also exercises long-tail writes, name mutation, resize and multi-range reads. After a full cold start compare external models and wait for physical space and catalog work to converge. |

Run `cluster_chaos --backend fdb --fault cold_restart --fault namespace_reuse --trials 2 --data-dir SCRATCH --output NEW_DIR` with a native FDB build to verify SDK byte readback through seven SPDK AIO disks. Pass `--fdb-server` and `--fdb-cli` when the temporary-cluster binaries are outside the search path.

Use `cluster_chaos --soak-seconds 240 --soak-clients 3 --soak-overlap --data-dir SCRATCH --output NEW_DIR` for the mixed seedable campaign. Each actor keeps independent evidence for a distinct layout. Module manifests identify the seeded faults and the dependencies exercised.
