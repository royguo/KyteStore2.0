# NeoFS plugin

NeoFS provides [native and HDFS-style interfaces](#client-contract) in C++ and C on the public KyteStore Blob SDK. Both accept absolute paths, relative paths and qualified NeoFS URIs. The native interface also provides reusable directory handles, bulk ingest, sparse files and asynchronous IO. An NM is a NeoFS MetaServer process. The optional [Linux FUSE client](../../docs/guides/plugin-neofs.md#mount-neofs-on-linux) exposes basic file IO through a mountpoint.

## Build and run

[Deployment, reader cache diagnostics and writer recovery](../../docs/guides/plugin-neofs.md)

Build KyteStore first and deploy Coordinator (CO), MetaServer (MS) and ChunkServers (CS) with enough eligible placements for three copies. Use a dedicated existing business namespace. Reserve the `neofs.shard.` and `neofs.superblock.` Blob prefixes and their lease keys for this plugin. Recovery can unlink unreachable segment names under that prefix. Use a fresh test namespace. This build uses superblock v9, segment format v22 and Peer protocol v26 with v27 frames for grouped handle reads and v28 frames for grouped handle writes. The optional direct read protocol uses v29 for ordinary requests and mapped replies, and v30 for grouped handle requests. Older prototype formats, including v9/v21 and v8/v20, require their matching binaries. Use a new namespace for v9/v22. Never run the formatter to upgrade an existing filesystem. Upgrade clients and owners together. The new operations use optional flags and conditional removal payloads in existing NeoFS frames. The new format protects active SDK writes during checkpoint and restart. The direct write descriptor version is 2. Use matching binaries on every owner before enabling single-writer leases. Older owners cannot enforce the new lease modes. Drain all readers and writers before changing versions. The Peer transport assumes a trusted private network.

**Reader compatibility.** Upgrade the NM, SDK, mount, bindings and offline checker together. Existing durable reader pins remain readable until closed or expired. A new owner cannot recover an ordinary in-memory reader. The [orphan marker](src/index/lease_record.h) for an unlinked inode can remain on disk after the last reader closes. Older owners and offline checkers can reject that record even with the same superblock version. Verify rollback compatibility on a copy. See the [upgrade procedure](../../docs/guides/plugin-neofs.md#ch17).

From the repository root, with a matching SDK installed under `output/release/sdk`, run

```sh
./build.sh --plugin neofs
```

Add `--with-fuse` to build `neofs_mount` with pkg-config and libfuse3 development files (3.10 or later). Only the mount executable links libfuse3.

Add `--with-java` for the [optional Hadoop Java SDK](bindings/java/README.md). It installs `java/neofs-hadoop.jar`, `lib/libneofs_java.so` and a runnable directory listing example. The native build has no JDK dependency.

The driver requires Git, CMake 3.20+, Ninja, Python 3, Boost headers (`libboost-dev` on Ubuntu), a C11 compiler and a C++20 compiler matching the Blob SDK runtime on Linux. It initializes the pinned [Folly submodule](third_party/folly) on first use. The NM links only the [container support sources](third_party/folly.sources). Applications using the installed C or C++ SDK need neither Folly nor Boost headers.

The build runs the component, resource, superblock, placement, directory, storage, owner service, Blob contract, chaos contract, benchmark counter and model tests before installation. These tests need no running cluster. The installed plugin contains

```text
output/neofs/
├── bin/neofs_metaserver
├── bin/neofs_doctor
├── bin/neofs_fsck
├── bin/neofs_fio            # Linux SDK, FUSE and mmap comparison
├── bin/neofs_training       # Linux small-file training benchmark
├── bin/neofs_mount          # --with-fuse
├── share/licenses/neofs/folly/LICENSE
├── include/neofs/
│   ├── sdk.h
│   ├── sdk/
│   │   ├── client.h
│   │   ├── options.h
│   │   ├── types.h
│   │   ├── file.h
│   │   ├── directory.h
│   │   ├── batch.h
│   │   └── statistics.h
│   ├── posix/file.h
│   ├── hdfs/
│   │   ├── filesystem.h
│   │   ├── types.h
│   │   ├── stream.h
│   │   ├── input_stream.h
│   │   └── output_stream.h
│   └── c/
│       ├── sdk.h
│       ├── types.h
│       └── hdfs.h
└── lib/
    ├── libneofs_sdk.a
    ├── libneofs_c.so
    └── cmake/NeoFS/
```

For the optional [SDSL model](tests/sdsl_model.cc), run `./build.sh --plugin neofs --with-sdsl-test`. This initializes the pinned SDSL headers and checks predecessor searches on immutable numeric page boundaries against NeoFS key order. The model stays in the test build. The NM and SDK have no SDSL runtime dependency.

Build the KyteStore SDK from the same checkout before building NeoFS. The SDK must provide `BlobSdkRuntime`, `SyncBlobMetaAsync` and `CloseAsync`. Keep the matching KyteStore SDK and Chunk Client shared libraries alongside the plugin. For a custom SDK location use `--sdk PREFIX` during the build and provide its shared libraries on the loader search path at runtime.

With CO listening on the example loopback address and a fresh test namespace 1, format the filesystem once and start a single owner in one terminal

```sh
output/neofs/bin/neofs_metaserver mkfs --coordinator=127.0.0.1:9000 --cpus=4 --memory-mib=1024
output/neofs/bin/neofs_metaserver --coordinator=127.0.0.1:9000 --cpus=4 --memory-mib=1024
```

Wait for `NeoFS ready`. In a second terminal, build the [external SDK example](examples/list.cc) and list the root

```sh
plugin/neofs/examples/list.sh 127.0.0.1:9000 127.0.0.1 1 2 128
```

The arguments select Coordinator, local peer IPv4, namespace, SDK CPU cores and memory in MiB. An optional sixth argument checks the expected shard count. An empty filesystem prints no entries. The example uses `find_package(NeoFS CONFIG REQUIRED)` and links `NeoFS::neofs_sdk`. Set `NEOFS_ROOT` and `KYTESTORE_SDK_ROOT` for custom installations.

### Filesystem initialization

Use `mkfs` to set immutable geometry. For example, to format an existing, unused namespace 10 with 16 logical shards and a 128 KiB RPC merge file size limit, run

```sh
output/neofs/bin/neofs_metaserver mkfs --coordinator=127.0.0.1:9000 --namespace=10 --shards=16 --rpc-merge-filesize-upper-limit=131072 --cpus=4 --memory-mib=1024
```

For four NMs use `--nm-count=4` with a different `--nm-id` from 0 through 3 on each NM. NM 0 registers shards 0, 4, 8 and 12. Alternatively set its explicit list with `--shard=0,4,8,12`. Assign every preferred shard exactly once. See the [deployment example](../../docs/guides/plugin-neofs.md#deploy-multiple-nms). Each process needs reachable CO and peer addresses, a namespace and its own CPU and memory limits.

The [formatter](src/format/catalog.cc) writes a three-replica [superblock](src/format/superblock.cc). Its Blob ID identifies the filesystem. It records the namespace, format and segment versions, feature flags, root inode, name hash algorithm, logical shard count, soft file capacity, segment capacity, RPC merge file size limit and metadata checkpoint generation threshold per owner. A fenced MS head publishes the object after `SyncBlobMeta` and `Close`. Concurrent calls with identical geometry converge on the same ID. Conflicting calls return `CONFLICT`. Repeating `mkfs` preserves existing data. It refuses to initialize over older NeoFS segments with no superblock.

An owner validates the superblock before registering with CO. During startup, the [discovery code](src/format/bootstrap.h) retries only `UNAVAILABLE`, `IO_TIMEOUT` and `BUSY` during SDK initialization and reading the superblock. Both stages share a limit of 13 attempts with 15.15 s of total backoff, plus RPC time. A prolonged outage triggers endpoint discovery with a fresh SDK after six and nine failures. Logs identify the failed operation and status. This retry budget never replays formatting, acquiring a shard or mutating files.

[Peer registration](src/peer_bootstrap.h) has its own limit. The SDK and NM retry only `BUSY` caused by `CONFLICT`, the response for an aborted transaction. The four backoffs total 150 ms. A live owner's plain `CONFLICT`, a timeout or an uncertain outcome ends this attempt. Look for `stage=peer_open` in startup logs.

The SDK reads the superblock once during `Open`. Leave `Options::shard_count` at zero for discovery. A nonzero value must match. Missing, corrupt or unsupported superblocks prevent startup. Restore access to the original object before retrying. Do not delete the lease or reformat to repair a failure.

| Server option | Default | Contract |
| --- | --- | --- |
| `--coordinator` | required | Comma-separated CO seeds |
| `--namespace` | 1 | Existing namespace, one filesystem per namespace |
| `--shards` | 1 at format | Logical shard count. Startup discovers the formatted count. |
| `--shard` | 0 | Comma-separated preferred logical shard IDs. A single integer still selects one. |
| `--nm-id`, `--nm-count` | unset | Set both in place of `--shard`. Serve preferred IDs whose remainder modulo the planned NM count equals the zero-based NM ID. |
| `--takeover` | on | Accept temporary assignments for missing writers. Use `off` to limit this process to its preferred IDs. |
| `--ip`, `--port` | 127.0.0.1, 0 | Address to bind and advertise, port zero selects an available port. Use reachable addresses on all remote peers. |
| `--cpus` | required | Restrict this process to at most N logical CPUs in its allowed Linux affinity mask. |
| `--memory-mib` | required | Lower the process virtual address-space limit in MiB. Minimum 512. |
| `--capacity-bytes` | 0 | Optional soft limit for total linked file lengths. Set once with `mkfs`. Zero means unlimited. |
| `--space-report-ms` | 60000 | NM reporting period in milliseconds, 1000 through 600000. Use the same value on all NMs. |
| `--metrics-ip`, `--metrics-port` | 127.0.0.1, 0 | NM OpenMetrics endpoint at `/metrics`. Set a nonzero port on a private or loopback IPv4 interface to enable it. |
| `--inspect` | off | Enable the [shard heatmap](../../docs/guides/cluster-admin.md#read-the-capacity-dashboard) and [read-only AdminServer inspection](../../docs/guides/cluster-admin.md#browse-neofs-files-and-extents) on this port. Only enable on a trusted management network. The listener exposes filenames and storage metadata without authentication. |
| `--trace-every` | 0 | Set a positive sampling interval for NM requests and space queries. Enables batch report logs. |
| `--segment-bytes` | 4294967296 | Per-segment Blob capacity in bytes, 32 KiB through the SDK maximum. Read from the superblock on takeover. |
| `--segments` | 8 | Checkpoint generations per shard before a full repack (1–64, minimum effective value 2). Also bounds idle Data Blob readers. A generation can span multiple Blobs. Budget room for the new head, output pages and pending reclamation. |
| `--max-inflight-rpcs` | automatic | Shared limit on physical ChunkServer RPCs in the embedded Blob SDK. Omit to use the budget plan. |
| `--connections-per-peer` | automatic | Outbound sockets to a single peer, up to the outbound pool limit. |
| `--peer-max-outbound` | automatic | Outbound sockets across peers per transport pool, up to 4,096. |
| `--peer-max-inbound` | automatic | Inbound sockets including idle connections. Caps handler admission as well. Maximum 4,096. |
| `--rpc-merge-filesize-upper-limit` | 262144 | Inclusive threshold for packing files into a shared create RPC. Set at `mkfs`, 4096–1048576. A supplied startup value must agree with the superblock. |
| `--pack-on-open` | off | One-time maintenance at process startup. Repack live pages into one ordered checkpoint generation. |
| `--deltas` | on | Persist compact delta pages alongside base pages. `off` consolidates changed leaves at checkpoint time. Both modes use a WAL. |
| `--cache-pages` | automatic | Retained cache budget in units of 8 KiB, at most one quarter of the memory budget. Zero disables clean and content caching. Dirty images still use a small working set. See [memory accounting](#memory-accounting) for exclusions. |
| `--inlined-filesize-upper-limit` | 1024 | Store regular files up to this size in the inode page. Range 0–1024. Zero disables inline placement for nonempty writes. |
| `--gc-ms` | 1000 | Idle interval in ms between Data GC checks. Zero disables background Data GC. Expiration and transaction recovery still run. |
| `--verify-on-open` | off | Recompute live Data Blob bytes from inode and extent addresses and compare the catalog before publishing recovery. Adds a full scan of those metadata tables. |
| `--lease-ms` | 15000 | MS lease TTL in milliseconds. Renew every third of the TTL. CO membership has an independent nine-second TTL. |

### Shard ownership and failure recovery

Each [NM](src/server/shard_manager.cc) shares one Peer endpoint, Blob client and CPU budget. Every mounted shard has a separate Service, FIFO, MS lease, append log, cache and GC statistics. The NM divides the page budget across preferred shards and reserves up to one quarter across potential takeovers. A single [heartbeat worker](src/storage/shard_leases.cc) renews up to 256 grants per MS batch and checks each owner, fence and deadline independently.

1. CO reserves all preferred slots of an NM atomically. On a vacancy, the [assignment policy](src/components/shard_assignment.h) first counts each surviving NM's preferred shards. It assigns vacant IDs in ascending order to the eligible NM with the fewest assignments, breaking ties by lowest preferred ID. An opted-out NM still contributes to directory width.
2. NMs and SDKs use the local CO snapshot. CO records preferred slots separately from [position declarations](../../docs/design/plugin-runtime.md#coordinator-plugin-topology). A withdrawal excludes that member and shard from preferred and temporary selection. A candidate needs a current ready fence before the SDK can select it. Each addressed request carries the shard and MS fence, including token renewals. Participant commands also carry the originating shard-zero fence. Colocated participants use the same service validation and FIFO without a second network hop. Use matching NM and SDK builds.
3. CO membership expires after nine seconds by default. An NM waits three seconds after observing a vacancy before attempting a temporary mount. It cannot force a live MS lease open. After acquisition, the NM recovers the published head, WAL and writing Data Blob tails. It rechecks the candidate and lease before and after announcing readiness. Losing the reply prevents local admission under that fence. A lost CO registration stops the whole NM. A single MS grant failure closes admission on the affected shard.
4. When a preferred NM returns, the temporary NM removes the shard from admission. Active callbacks retain the previous grant until drained or expired. The preferred NM waits for a new MS fence and reopens the shard. The old fence cannot renew, release or publish the new head.

The two lease periods can overlap. Recovery time also depends on route refresh, process scheduling and replay. During a gap, operations requiring that shard can fail, including cross-shard edits coordinated by shard zero. Reconcile ambiguous writes before retrying. A takeover preserves directory hashes and Data Blob references. An ordinary read-only handle can return `CLOSED` after [recovery or handoff](#reading-during-a-shard-handoff).

### Isolating a failed shard

The [shard manager](src/server/shard_manager.cc) removes a shard after a rejected renewal, a missed individual deadline, a corrupt checkpoint under a live grant or an unrecoverable local journal failure. A normal handback, a busy mount and a successful same-grant recovery leave no isolation record. Losing the registration, an ambiguous batch renewal failure, an unclassified terminal error or loss of the last healthy shard stops the NM.

The [service](src/server/service.cc) wakes requests waiting for WAL memory and rejects untouched requests with `UNAVAILABLE`. A suspended writer retains its descriptor and reservation until its IO completes. Mutations whose outcome cannot be established return `OUTCOME_UNKNOWN`. A late reply cannot reopen admission or authorize a new sweep. NMs keep serving unrelated shards. Operations involving the isolated shard may fail, including transactions coordinated by shard zero.

The [isolation set](src/server/isolation.h) belongs to one Peer registration. A placement refresh cannot remount a blocked ID. The NM retries the withdrawal if CO is unavailable. Other peers can still observe an old snapshot during this interval. Once they see the withdrawal, they choose an eligible backup even though the original NM still serves its other shards. Each backup that fails on that shard is also excluded for the rest of its registration. With no eligible backup the shard stays unavailable. Correct the cause and restart the preferred NM with the same settings. Verify its new peer and higher MS fence.

The SDK checks the local routing snapshot when it uses an Extent mapping, synchronizes Reader Tokens and submits a Data Blob publication. The mapping and the stream belong to a particular MS fence. Reassigning a shard to the same peer with a higher fence still invalidates the old state. A stale read completion can trigger another lookup. A lost mutation response can mean the write committed. Check its result before retrying. Reader Tokens still permit cached reads during their bounded freshness window before the SDK sees the change.

### Resource limits

Start one owner with two logical CPUs and a 1 GiB virtual address-space ceiling.

```sh
output/neofs/bin/neofs_metaserver --coordinator=127.0.0.1:9000 --cpus=2 --memory-mib=1024
```

Both the formatter and the running owner require `--cpus` and `--memory-mib`. Each `Client::Open` requires `Options::resources` in cores and **bytes**. The last two required arguments to `examples/list.sh` are cores and MiB. Provide a budget per instance when sharing a host. Missing, zero or undersized budgets fail before network discovery.

Use at least 512 MiB per NM. This floor covers the virtual address space needed for connection and coroutine stacks during publication on the tested Linux build. Size larger deployments for all live indexes, connections and maximum concurrent I/O, including temporary assignments.

The [resource policy](src/resources.cc) uses the smaller of each requested budget and the visible host limits (affinity, address space and cgroup v2). It computes the defaults once at startup. Set individual options to tune the result within the budget and protocol limits. Server logs report the effective values. For the SDK, inspect `GetClientStats().settings`, `parallelism` and `max_calls`. A per-call `IngestOptions` override affects only that call. Filesystem geometry, placement, replication, timeouts and maintenance policy remain independent of host sizing.

| [Owner defaults](src/server/sizing.h) | 1 core, 512 MiB | 4 cores, 1 GiB |
| --- | ---: | ---: |
| Concurrent Peer handlers / parallel reads | 8 / 1 | 16 / 4 |
| Sockets per peer / outbound / inbound | 9 / 32 / 128 | 17 / 128 / 256 |
| Blob IO threads / in-flight requests / streams per disk | 1 / 32 / 6 | 4 / 128 / 24 |
| Retained cache budget | 64 MiB | 128 MiB |
| Read window / group items | 32 / 128 | 64 / 256 |
| Commit bytes / items | 2 MiB / 256 | 4 MiB / 512 |

| SDK defaults | 1 core, 64 MiB | 4 cores, 128 MiB |
| --- | ---: | ---: |
| Batch lanes / foreground calls | 1 / 16 | 4 / 32 |
| Sockets per peer / outbound / inbound | 17 / 32 / 16 | 36 / 128 / 16 |
| Blob IO threads / in-flight requests / streams per disk | 1 / 8 / 6 | 1 / 16 / 6 |
| Async coroutines / submissions per queue (read or write) | 1 / 64 | 2 / 256 |
| Reads / lookups per RPC | 64 / 128 | 128 / 256 |
| Ingest payload / files per RPC | 2 MiB / 128 | 4 MiB / 256 |
| SDK Extent cache limit | 8 MiB | 16 MiB |

Each instance normally gives one quarter of its budget to Blob managed allocations. The owner reserves one eighth for retained pages. A larger SDK extent cache reduces available IO memory. The [shared planner](src/resources.cc) determines Blob workers, physical RPC slots and socket limits. For an effective six cores and 8 GiB it gives an NM six IO workers, 192 physical RPC slots and up to 24 lazy connections per disk. A process may own more threads than cores. Linux affinity bounds where they execute.

Use `--dump-config=json` to inspect the plan without starting the NM. Look for derived `blob-io-threads`, `blob-connections-per-disk`, `peer-workers`, `read-parallelism`, `read-window`, `read-group-items`, `commit-bytes` and `commit-items`. Remove old command-line overrides for those derived values. Replace the old Blob RPC depth switch with `--max-inflight-rpcs` and remove the commit wait setting. The [configuration test](tests/config_contract.py) verifies the accepted switches and dependencies.

An application can call the NeoFS SDK from ordinary threads without initializing Photon. A synchronous call waits for its result. An asynchronous call returns a future. The SDK submits network work to the runtime owned by its Blob SDK instance. [Peer requests](src/components/peer_call.h) complete through the TCP reactor. [Direct data reads and writes](src/components/runtime_call.h), metadata publication and namespace usage queries can suspend on the same workers. A nested call on an existing worker continues there. Local cache hits do not require a network round trip. The CPU budget sizes the internal pool. Application threads, including threads waiting on futures, belong to the application. Use process affinity or a cgroup to enforce a host CPU limit.

Each NM obtains one [Blob SDK runtime](../../docs/design/plugin-runtime.md#sharing-a-blob-sdk-runtime) at startup. One cooperative loop checks cached placement and schedules maintenance. Segment reads, directory transactions and maintenance share a [dispatcher](src/components/fanout.cc) across all shards. Unavailable helper capacity makes callers continue inline. The ownership loop joins scheduled work before retiring a shard. The [lease heartbeat](src/storage/shard_leases.cc), [space reporting](src/server/space.cc), Peer RPCs and MS requests share the same IO workers.

The owner runs one maintenance pass per due shard. With a backlog, the next pass is due in 2 ms on an idle shard or 20 ms when foreground traffic arrived between or during passes. A short request counts even if it finished before the next check. With no backlog, the normal GC interval applies. This pacing affects cleanup only. A foreground commit never sleeps to fill a group.

The NM sets affinity before creating threads. Each ready Peer connection gets a bounded turn on one worker. Suspended handlers count against a process-wide concurrency limit, idle sockets do not. The default ceiling is the smallest of 32, eight per IO worker, one per 16 MiB of managed Blob budget and the inbound socket limit. This ceiling is independent of the physical IO slots its handlers need to complete.

Run [neofs_doctor](tools/neofs_doctor.py) with every NM metrics address for one filesystem. The installed command requires Python 3.9 or newer and its standard library. It reads monitoring snapshots without opening files or acquiring grants. See [diagnostic exit codes and examples](../../docs/guides/plugin-neofs.md#check-nm-ownership-and-reporting).

Use [neofs_fsck](../../docs/guides/plugin-neofs.md#check-published-metadata-and-file-data-offline) during offline maintenance. It uses the [independent consistency checker](src/fsck/check.h) and the published Blob SDK state. Its [standalone test](tests/fsck.cc) needs no running service.

```sh
cmake --build plugin/neofs/build --target neofs_fsck_ut
ctest --test-dir plugin/neofs/build -R '^neofs_fsck_ut$' --output-on-failure
```

The [NM metrics endpoint](src/server/telemetry.cc) exposes `kytestore_neofs_nm_peer_workers` as the admission limit, `nm_peer_peak_exchanges` as the observed peak and `nm_peer_runtime_requests_total` as the count served on the runtime. Here and below use the `kytestore_neofs_` prefix. During takeover compare `assigned_shards`, `nm_blob_io_threads`, `nm_runtime_ticks_total` and `nm_runtime_maintenance_total`. Long-lived coroutines can continue working without incrementing `nm_blob_plugin_completions_total`. The [monitoring guide](../../docs/guides/cluster-admin.md#monitor-neofs) explains how to distinguish Peer admission, physical RPC pressure and commit latency.

The NeoFS client passes its CPU and memory budgets to the [shared Blob SDK runtime](../../docs/design/plugin-runtime.md#sharing-a-blob-sdk-runtime). A synchronous user call may wait on its own thread. Internally [Peer calls](src/components/peer_call.h) use the asynchronous reactor. Blob operations on a worker yield to other tasks while waiting for network IO.

With 24 CPUs, 8 GiB and automatic client settings, the embedded SDK gets 2 GiB, 24 Photon workers and a shared limit of 768 physical CS RPCs. All handles and disks in that SDK draw from the same limit. Peer calls, metadata publication and token renewal retain their own admission limits. It can open up to 24 lanes on one disk across up to eight dispatchers. Sockets open on demand. The following tasks share those 24 workers.

| Client work | Default scheduling for this example |
| --- | --- |
| [Queued reads and writes](src/sdk/runtime/queue_workers.h) | Read and write coroutines start on demand, up to 16 readers and 10 writers in this example. Writes within one inode shard finish in order. |
| [Metadata publication](src/sdk/io/data_writer.cc) | Up to eight coroutines publish independent shards. Each waits for the Blob acknowledgement before sending the confirmed offsets to NM. |
| [Writer timer](src/components/runtime_loop.h) and [Token renewal](src/sdk/lease/token_renewal.cc) | One lazy timer handles publication deadlines, prefetch and idle close. One renewal loop wakes for the next due token or reader refresh. |
| [Batch dispatch](src/components/fanout.cc) | An eight-lane plan includes the caller and borrows up to seven helpers. Helpers return their slots when finished. |
| [Peer transport](../../src/sdk/peer/worker.cc) | One listener by default, one TCP reactor and one CO heartbeat run as SDK coroutines. The background snapshot serves route lookups. |

An idle queue lane retains a stack and a plugin task slot until shutdown. [Resource sizing](src/resources.cc) fits queue and publication limits together, leaving room for both background loops and a transient helper. With 64 MiB this allows one read lane, one write lane and two publishers. Under transient quota pressure, a batch caller can do the remaining work itself. If a publisher cannot start, the writer waits for earlier publications and finishes the same acknowledged batch inline. A rejected asynchronous write returns `BUSY` before queuing.

Peer service loops charge stack memory to the embedded Blob SDK independently of plugin task slots. Application threads and additional SDK instances have separate budgets.

Inspect `Client::GetConfigJson` for `blob-worker-limit`, `blob-control-threads`, `blob-workers-per-disk`, `blob-max-memory-bytes`, `blob-plugin-task-limit` and `publication-workers`. The `kytestore_neofs_sdk_blob_` metrics from `Client::GetMetricsText` include active IO and control workers, the peak dispatcher count per disk, inflight RPCs, memory reservations and plugin task counts. Both queries use local state.

#### Connection limits

Start with only the CPU and memory budgets. Sockets open on demand. The owner allows one connection per inbound handler to the same participant, plus one for concurrent recovery. The SDK allows all foreground calls, the shared batch helpers and a token renewal to reach the same owner. The synchronous and asynchronous pools each apply the outbound limits. One slow peer can occupy several connections during a cross-shard delete.

Override socket limits on the NM command line or in `Options::connections` on a client. For example, `--connections-per-peer=12` caps outbound connections to one peer. Use `options.connections.per_peer = 12` on the SDK. Inspect the `NeoFS resources` startup log and `client.GetClientStats().settings.connections` for the resolved values. C callers can pass a zero-initialized `neofs_connection_settings_t` to `neofs_open_with_connections` and inspect `neofs_get_connection_settings`. The [Java binding](bindings/java/README.md#configure-one-client) uses Hadoop configuration properties.

Omit a CLI flag or set a client field to zero for automatic sizing. An explicit total bounds an automatic per-target limit. An explicit per-target limit can raise an automatic total. Conflicting explicit values fail before discovery. Low limits can cause `BUSY` on concurrent calls. If a deletion returns `OUTCOME_UNKNOWN`, follow [directory recovery](#deleting-a-directory) before retrying.

For a dedicated SDK application, call `SetProcessLimits` once at the beginning of `main`, before creating any threads. The example uses a 1 GiB process limit and a smaller per-instance budget.

```cpp
neofs::sdk::Status Start(neofs::sdk::Client& sdk) {
  auto status = neofs::sdk::SetProcessLimits({2, 1024ull << 20});
  if (!status.ok()) return status;
  neofs::sdk::Options options;
  options.coordinator_endpoints = "127.0.0.1:9000";
  options.resources = {2, 128ull << 20};
  return sdk.Open(options);
}
```

In a shared process, omit the process call and set only `Options::resources`. Opening an SDK never changes the host limits. Its CPU setting sizes managed concurrency. Application threads, returned vectors and other SDK instances remain under host control. The SDK requires at least 64 MiB of managed budget. With automatic Extent cache sizing, foreground calls share half of it through [weighted admission](src/components/admission.h). Ordinary calls reserve 1 MiB plus 1 KiB per batch item. A whole-file `PRead` window adds 4 KiB per requested file and `MultiPRead` adds the sum of requested lengths, including duplicates. Ingest reserves 768 bytes per file plus file information for local paths. Each participating lane reserves 1 MiB for callback scratch, framing and results, plus the largest actual payload in this window. Shared helpers only consume a reservation when they participate. If extra helpers would exceed the budget, the caller continues with less parallelism. These are admission charges. They do not include caller-owned memory or enforce a process-wide RSS limit. Synchronous calls borrow the inputs until return. Asynchronous reads retain copies under a separate queue budget. By default 16–32 calls can run at once, depending on CPU capacity. Set `Options::max_calls` to override this within 1–32. Local admission returns `BUSY` before dispatch and leaves the output unchanged. Reduce outstanding calls or window size when this happens.

Linux enforces the explicit memory limit with both soft and hard `RLIMIT_AS`. On glibc, explicit process memory limits also cap arena count to reduce unused virtual reservations. A memory-limited MetaServer restricts default worker stacks to 2 MiB. The SDK leaves host thread stack sizes unchanged. The address-space ceiling includes mappings and stacks. It can reject allocations long before RSS reaches the limit. Raising the hard limit generally requires restarting under a different parent. A cap too close to the actual footprint can cause allocation failures or process termination. CPU affinity constrains all subsequently created threads to the selected logical CPUs. External affinity changes remain possible. Use cgroups for resident memory accounting and scheduling quotas. Use separate processes to enforce independent OS limits on SDK instances.

## Client contract

**Coordinate readers and writers of the same file.** A read that overlaps a write, append or truncate is best effort. It can fail or return stale bytes, and even a successful operation spanning multiple [extent lookups](#direct-reads-from-data-blobs) can contain different versions. A handle preserves file identity while its lease is valid. It does not freeze contents. This applies to native and HDFS-style calls, including asynchronous and vectored reads.

For a stable training input, finish writing and close the output file before publishing its name. Read immutable files and wait for all outstanding reads before modifying them. Files can be updated independently. The SDK does not acquire a distributed lock for each read or recheck the file version after a successful transfer. Detected protocol and checksum errors still fail the operation.

Use `find_package(NeoFS CONFIG REQUIRED)` with the NeoFS and KyteStore installation prefixes. Both API families ship in the same two libraries. C++ consumers of the earlier prototype must recompile with the new namespace. The native C symbols retain their `NEOFS_1` ABI.

| API | C++20 with `NeoFS::neofs_sdk` | C11 with `NeoFS::neofs_c` |
| --- | --- | --- |
| Native | [neofs/sdk.h](include/neofs/sdk.h), `neofs::sdk::Client` | [neofs/c/sdk.h](include/neofs/c/sdk.h), `neofs_*` |
| HDFS | [neofs/hdfs/filesystem.h](include/neofs/hdfs/filesystem.h), `neofs::sdk::hdfs::FileSystem` | [neofs/c/hdfs.h](include/neofs/c/hdfs.h), `neofs_hdfs_*` |

Open one [Client](include/neofs/sdk/client.h) and share it across threads. Stop callers before destroying it. CO supplies the current writer route. The client joins as a non-owner peer and can issue writes to any owner. The following example assumes a fresh namespace.

```cpp
#include <neofs/sdk.h>

neofs::sdk::Status CreateSample(neofs::sdk::Client& sdk) {
  neofs::sdk::Entry dir, file;
  auto s = sdk.Mkdir("/train", dir, neofs::sdk::DirectoryLayout::kStriped);
  if (!s.ok()) return s;
  return sdk.CreateFile("/train/part-00", file, "sample");
}
```

### Native interface

Use the native client for batching, asynchronous reads, shard placement and diagnostics. The [C binding](src/c_api/native) converts opaque handles and buffers into calls on that same C++ client.

| Purpose | C++ | C |
| --- | --- | --- |
| Effective client configuration | `GetConfigJson` | `neofs_get_config_json` |
| Space reports and local metrics | `GetSpaceUsage`, `GetMetricsText` | `neofs_get_space_usage`, `neofs_get_metrics_text` |
| Filesystem and defaults | `GetFilesystemInfo`, `GetDefaultBlockSize`, `GetDefaultReplication`, `GetStatus` | `neofs_get_filesystem_info`, `neofs_get_default_block_size`, `neofs_get_default_replication`, `neofs_get_status` |
| Paths | `GetScheme`, `GetUri`, `GetWorkingDirectory`, `SetWorkingDirectory`, `ResolvePath`, `MakeQualified` | `neofs_get_scheme`, `neofs_get_uri`, `neofs_get_working_directory`, `neofs_set_working_directory`, `neofs_resolve_path`, `neofs_make_qualified` |
| Status and timestamps | `Stat`, `FStat`, `StatMany`, `SetTimes`, `IsFile`, `IsDirectory` | `neofs_stat`, `neofs_fstat`, `neofs_stat_many`, `neofs_set_times`, `neofs_is_file`, `neofs_is_directory` |
| Directory mutations | `Mkdir(path)`, `Move`, `RemoveTree` | `neofs_ensure_directory`, `neofs_move`, `neofs_remove_tree`, `neofs_remove_tree_with_result` |
| File mutations | `CreateOrReplace`, `OpenAppend`, `Shrink` | `neofs_create_or_replace`, `neofs_open_append`, `neofs_shrink` |
| Logical splits and matching | `GetFileBlocks`, `BlockList::At`, `GlobStatus` | `neofs_get_file_blocks`, `neofs_block_at`, `neofs_glob_status` |
| Stream positioning and exact reads | `Available`, `Skip`, `ReadRanges` | `neofs_available`, `neofs_skip`, `neofs_read_ranges` |
| Enumeration and summaries | `ListStatus`, `ListFiles`, `GetContentSummary` | `neofs_list_status`, `neofs_list_files`, `neofs_list_page`, `neofs_get_content_summary` |
| Streams | `OpenFile`, `ReadFully`, `Seek`, `Flush`, `CloseFile` | `neofs_open_file`, `neofs_read_fully`, `neofs_seek`, `neofs_flush`, `neofs_close_file` |
| Batch and asynchronous reads | `MultiPReadAsync`, `PReadAsync` | `neofs_multi_pread_async`, `neofs_pread_async`, `neofs_future_get` |
| Ingest | `IngestFiles` with local paths or callbacks | `neofs_ingest_paths`, `neofs_ingest_files` |

In C, initialize options with `neofs_options_init`, then supply the Coordinator seeds and CPU and memory budgets. Set each output handle to `NULL` before use. Close files and free their wrappers. A successful async submission has a separate completion status. Call `neofs_future_get` once, inspect every returned row and release both the batch and future. Even a failed bulk call can return partial results. Byte views from `neofs_batch_get` live until `neofs_batch_free`. See the [pure C client test](tests/c_api/native.c) for a complete example.

`ReadFully` reads an exact range across 256 KiB fragments without changing the sequential position. A short result returns `READ_PAST_END` and leaves the destination unchanged. Ordinary `Read` and `PRead` still return a successful short read. The 128 MiB default block size is a logical input split hint. The extent granularity remains 4 KiB and the filesystem uses three replicas. `GetStatus` uses the [filesystem space report](#filesystem-space-reports). Unbounded capacity and remaining bytes are empty optionals in C++ and `UINT64_MAX` in C.

`ListStatus` calls the visitor for direct children, or once for a file. `ListFiles(path, recursive, visitor)` visits regular files only. The visitor gets an absolute path and can stop the walk by returning an error. `GetContentSummary` counts names, logical bytes and directories including the start directory. Each hard link counts as one file name. The [walker](src/sdk/directory.cc) reuses the inode returned by each parent, keeps one bounded page per ancestor and never reads file contents. Concurrent mutations can affect later pages.

File timestamps are Unix milliseconds. Creation time stays with the inode across writes, hard links, moves and GC. Modification time tracks logical writes, changed lengths and explicit `SetTimes`. A file stores equal timestamps once. Local directory times change with direct name edits. The HDFS status for a striped directory has no modification time. The implicit root also lacks a creation time. HDFS status omits access and POSIX change times. On new volumes, FUSE and the native inode attribute API expose explicit access times, change times and directory activity separately. An unavailable timestamp is `-1`. For `SetTimes`, pass `-1` to leave a field unchanged. Explicit access-time changes return `UNSUPPORTED` without applying any other change.

### Shared stream IO

Use [`neofs::sdk::FileStream`](include/neofs/sdk/stream.h) for sequential access. The C++ HDFS adapter, C HDFS functions and Java streams use the same [implementation](src/sdk/io/file_stream.cc). Keep the opening client alive until the stream closes.

```cpp
neofs::sdk::Status Upload(neofs::sdk::Client& client, std::span<const std::string> fragments) {
  neofs::sdk::FileStream stream;
  auto s = stream.Create(client, "/dataset/part-01", false);
  if (!s.ok()) return s;
  for (const auto& fragment : fragments) {
    s = stream.WriteBuffered(fragment);
    if (!s.ok()) break;
  }
  auto closed = stream.Close();
  return s.ok() ? closed : s;
}
```

| Operation | Native C++ | HDFS C++ | HDFS C | Java |
| --- | --- | --- | --- | --- |
| Aggregate small writes | `FileStream::WriteBuffered` | `OutputStream::WriteBuffered` | `neofs_hdfs_write_buffered` | `write` |
| Sequential read with read-ahead | `FileStream::Read(length, data)` | `InputStream::Read(length, data)` | `neofs_hdfs_read` | `read` |
| Exact range batches | `Client::ReadRanges` or `FileStream::ReadVectored` | `InputStream::ReadVectored` | `neofs_hdfs_read_vectored` | `readVectored` |
| Multiple paths | `Client::StatPaths` | `FileSystem::GetFileStatuses` | `neofs_hdfs_get_file_statuses` | `getFileStatuses` |

* Buffered success means the stream accepted the bytes. Check `Flush`, `Sync` or `Close` before publishing a file. A process exit can lose pending bytes. A failed submission stops buffered writes and its bytes are never resubmitted by close. `Write(data, confirmed)` drains a pending prefix first and reports confirmed bytes for the current call only. The low-level `Client::Write` and `PWrite` keep their existing completion semantics.
* The default input hint is 4 KiB. After two successful sequential calls, small reads can fetch up to 64 KiB. Positioned reads bypass the window. A successful seek discards the window, and a failed seek preserves it. Explicit HDFS `Open` buffer sizes cap each RPC. `OpenWithHint` sets only the initial read size.
* Set `Options::streams` before `Open`. The default write target is 256 KiB, configurable in 4 KiB multiples up to 256 KiB. The read-ahead target is at most 256 KiB. Zero read-ahead keeps the initial hint. Set either byte budget to zero to disable that direction. Each direction defaults to the smaller of 64 MiB and one quarter of the SDK work pool. Both limits together may cover at most half the pool. Reservations are lazy, leave RPC slots free and fall back to smaller buffers or direct IO under pressure. Inspect `GetClientStats().settings.streams` for effective limits. C callers can pass `neofs_stream_options_t` to `neofs_open_configured`.
* The native SDK groups up to 4,096 paths per window by parent and returns results in input order. Each group uses the existing owner lookup planner. A missing path fails the call without replacing the output. Read-only content summaries retry transient busy responses and disappearing children with 10, 20 and 40 ms delays. Each attempt restarts at the same absolute path with empty counts.

### HDFS adapter

The [HDFS adapter](src/adapters/hdfs) provides a subset of Hadoop filesystem semantics. It runs in the application process. Paths use `neofs://` URIs. The native client runs without a JVM. The optional Java SDK implements Hadoop FileSystem and LeaseRecoverable over the same C adapter. No NameNode or HDFS wire service is involved.

```text
C++ native calls  ──────────────────────────────────────┐
C native calls    ── neofs_* ───────────────────────────┤
C++ HDFS calls    ── hdfs::FileSystem ──────────────────┼── sdk::Client ── NeoFS MetaServer
C HDFS calls      ── neofs_hdfs_* ── hdfs::FileSystem ──┘
                         ▲
Java FileSystem   ── JNI ┘
```

A view borrows its native client. All views of the same client share its working directory, connection pool, quotas, queues and lease manager. Each open has its own cursor. An input stream remains bound to its inode across rename and unlink. It cannot be used for native writes. The view and streams may be destroyed independently as long as the C++ client outlives them. Serialize access to one stream with close and destruction.

| Operation | HDFS C++ | Native implementation |
| --- | --- | --- |
| Identity and paths | `GetScheme`, `GetUri`, `GetHomeDirectory`, `GetWorkingDirectory`, `SetWorkingDirectory`, `MakeQualified`, `ResolvePath` | Only `ResolvePath` checks that the entry exists |
| Attributes | `GetFileStatus`, `GetFileStatuses`, `Exists`, `SetTimes`, `IsFile`, `IsDirectory` | The two type checks use identity-only lookups and return false on a missing path |
| Directories | `Mkdir`, `Mkdirs`, `ListStatus`, `ListFiles`, `GlobStatus`, `GetContentSummary` | `Mkdir`, `MkdirAll`, paginated walks and component matching |
| Logical splits | `GetFileBlockLocations`, `ListLocatedStatus` | `GetFileBlocks` and `BlockList::ForFile` reuse file lengths |
| Move and removal | `Rename`, `Delete` | `Move`, `Remove` and `RemoveTree` |
| Logical usage | `GetUsed` | With a path, return the length from `GetContentSummary`. Without a path, return the sampled total for distinct linked files |
| Capacity | `GetStatus` | Soft limit, estimated linked file lengths and remaining logical bytes. Missing or stale reports return `UNAVAILABLE` |
| Writer leases | `IsFileClosed`, `RecoverLease` | The native client inspects and conditionally revokes one exclusive grant |
| Input | `Open`, `Read`, `ReadFully`, `ReadVectored`, `Seek`, `GetVisibleLength`, `Available`, `Skip`, `GetPos`, `Close` | A read-only descriptor, the native cursor and exact positioned reads |
| Output | `CreateNewFile`, `Create`, `CreateNonRecursive`, `Append`, `Truncate`, `Write`, `WriteBuffered`, `Flush`, `HFlush`, `HSync`, `GetPos`, `Close` | Native exclusive create, name replacement, append, shrink and synchronization barriers |

Use both interfaces on the same client. This example opens a file that the application has already ingested.

```cpp
#include <neofs/hdfs/filesystem.h>

neofs::sdk::Status ReadHeader(neofs::sdk::Client& client, std::string& header) {
  neofs::sdk::hdfs::FileSystem fs(client);
  neofs::sdk::hdfs::InputStream stream{};
  auto s = fs.Open("/train/part-00", stream);
  if (!s.ok()) return s;
  s = stream.ReadFully(0, 4, header);
  auto closed = stream.Close();
  return s.ok() ? closed : s;
}
```

In C, call `neofs_open` once. Pass its `neofs_client_t*` to both families. Initialize each stream output to `NULL`. A C stream holds a client reference until close or free. Close explicitly to observe errors, then free the wrapper. See the [mixed C client](tests/c_api/hdfs.c) and [mixed C++ client](tests/hdfs/filesystem.cc).

```c
#include <neofs/c/sdk.h>
#include <neofs/c/hdfs.h>

neofs_status_t read_header(neofs_client_t* client, char header[4]) {
  neofs_hdfs_input_stream_t* input = NULL;
  neofs_status_t result = neofs_hdfs_open(client, "/train/part-00", &input);
  if (result != KYTESTORE_OK) return result;
  result = neofs_hdfs_read_fully(input, 0, header, 4);
  neofs_status_t closed = neofs_hdfs_input_close(input);
  neofs_hdfs_input_free(input);
  return result == KYTESTORE_OK ? closed : result;
}
```

#### Paths and logical usage

`GetScheme` returns `neofs`. `GetUri` identifies the filesystem. `GetHomeDirectory` returns its root, independent of the working directory. No local username or process environment is consulted. `ResolvePath` requires an existing entry. `MakeQualified` also works for a proposed output name.

The default C++ view returns fully qualified, percent-encoded URIs from `GetWorkingDirectory`, `ResolvePath` and all status APIs. A listing filter sees the same path as its visitor or iterator. For raw absolute paths, construct `neofs::sdk::hdfs::FileSystem fs(client, neofs::sdk::hdfs::PathFormat::kAbsolute)`. Both views accept relative, absolute and same-filesystem qualified inputs. Native path results remain absolute.

C string queries for home, working directory and resolved paths also return URIs. In C, fixed-size status records and filters carry raw absolute paths so that an escaped name always fits. To obtain the URI, call `neofs_hdfs_make_qualified` with the record path, a null buffer and zero capacity. On `OUT_OF_RANGE`, allocate the returned number of bytes including the terminator and repeat the call.

`Mkdir(path)` requires an existing parent and accepts an existing directory. `Mkdirs(path)` also creates missing ancestors. A regular file at the requested path returns `ALREADY_EXISTS`. `GetUsed(path, bytes)` sums logical lengths under a path. The overload without a path uses the same sampled total as `GetStatus`. C callers can use `neofs_hdfs_get_status` for that total or pass `"/"` to `neofs_hdfs_get_used` for a recursive walk. A walk can observe concurrent changes.

#### Opening and changing files

`CreateNewFile(path)` creates an empty file exclusively. Its boolean overload and `neofs_hdfs_create_if_absent` return `created=false` on collision. **HDFS `Create(path, stream)` and `neofs_hdfs_create` overwrite by default.** This matches Hadoop [FileSystem.create](https://hadoop.apache.org/docs/stable/api/org/apache/hadoop/fs/FileSystem.html#create-org.apache.hadoop.fs.Path-). Replacement allocates a fresh inode. Open readers and hard links retain the old inode. To reject a collision, use `Create(path, false, stream)` or `neofs_hdfs_create_with_overwrite(client, path, 0, &stream)`. Both `Create` and `CreateNewFile` make missing parents. `CreateNonRecursive` requires an existing parent and defaults to exclusive creation in C++. Native creation defaults are unchanged.

The [owner](src/index/filesystem.cc) normally publishes the replacement and first lease in one edit. For a foreign inode after a move or link, the SDK opens a temporary `.neofs-create-` file in the destination directory. An identity-checked [rename transaction](src/transaction/manager.cc) checks the victim's writers during prepare. Publication changes only metadata. Run matching owner and SDK versions. The temporary name can appear during a listing or remain after a crash. Quiesce creators and inspect the inode before removing a leftover. Never automatically delete the destination after a lost reply.

`Append` opens an existing writable file. The owner returns the initial EOF with the lease. Each sequential write takes its actual offset from the owner and advances the stream to the end of that write. HDFS output streams request `WriterMode::kExclusive` through the [native client](include/neofs/sdk/client.h). An existing writable descriptor blocks `Append` or overwrite with `BUSY`. Concurrent readers are allowed. `Truncate` checks for extension on the inode owner, permitting only a shorter or equal length. Native `Client::Truncate` also supports sparse extension. Truncation changes all hard links to the same file.

Large HDFS reads and writes use native `ReadStream`, `PReadStream` and `Write(data, confirmed)`. Each write RPC carries up to 256 KiB. The [stream reader](src/sdk/io/stream.h) can group up to four 256 KiB fragments of a single read in one handle-range request. It respects `max_reads_per_rpc` and stops at EOF. Positioned reads request only caller ranges. Sequential reads can use the stream window. A smaller `Open` buffer or an NM without handle batches keeps one fragment per request. Native single-request APIs retain their original limits. Failed reads leave the cursor and result unchanged. `neofs_hdfs_write_progress` reports the acknowledged prefix even on error. A later fragment may have committed without acknowledgement. Do not blindly replay it. The complete write spans multiple independent commits. An aligned write can acknowledge the CS append before metadata publication. `Flush` drains buffered bytes and pending descriptors and can issue RPCs. `HFlush` and `HSync` check the lease on the owner. A barrier cannot settle an earlier `OUTCOME_UNKNOWN`. Inspect native state before retrying an uncertain write or replacement. An abandoned writer blocks other writers until lease expiry or explicit recovery. Atomic multi-file concatenation is unavailable.

#### Direct writes and publication

An automatically renewed exclusive file handle can batch metadata for aligned, full-block `PWrite` and `PWriteAsync` calls. A stream is shared by files in the same SDK and inode shard. Each stream has one ordered publisher. The NM pools up to two ready Data Blobs per recently active shard. The SDK can request the next append handle while the current stream is still accepting writes. On first use of a token in that stream, the NM checks the SDK identity, live token and active grant after the Blob append session opens. Later writes using that token reuse the check.

A successful append lets the caller reuse its buffer. Each append carries at most 64 full blocks. The SDK retains the 24-byte reverse headers and seals publication batches at up to 1,024 blocks (4 MiB of payload), on a 5 ms timer, on rollover or at a barrier. Before submitting another burst, the SDK retires old acknowledgements as needed to limit a stream to eight outstanding receipts and 8 MiB of unpublished payload. Intermediate parts of a sequential write can stay together until a 100 ms timer. These timers schedule work and do not bound visibility during congestion.

The SDK queues `SyncBlobMetaAsync` in append order, then sends the confirmed end offset and descriptors to the NM. A subsequent append can proceed during that NM RPC. Up to eight batches per stream can wait for confirmation within the SDK's background budget. A full queue applies backpressure. A barrier waits for the last batch containing the requested file. Another file with an admitted token on the same shard can still append during this wait. The NM checks the starting position and the writer grants, applies the last address per block, then journals the new extents, live-byte count and end position together. A repeated acknowledgement cannot skip a gap. A read using the same writer grant drains its already appended records. Wait for outstanding futures before issuing dependent reads or mixing queued and synchronous writes. Other readers can lag until publication and token refresh.

Path-based writes, shared handles, partial blocks, append-at-EOF operations and `MultiPWrite` keep their synchronous publication semantics. A first sparse overwrite may need to convert an inline prefix synchronously. A write too large for one Data Blob uses the regular multi-part path.

#### Queued positioned writes

Use [`PWriteAsync(handle, offset, bytes)`](include/neofs/sdk/client.h) or `neofs_pwrite_async`. The SDK copies at most 256 KiB per call before returning. In C, call `neofs_future_get` and check the status of its single result row. Client destruction drains accepted work. Use an explicit barrier to observe publication errors.

```cpp
// file is an open, exclusive writer. first and second are 4 KiB buffers.
auto a = client.PWriteAsync(file, 0, first);
auto b = client.PWriteAsync(file, 4096, second);
auto s1 = a.get();
auto s2 = b.get();
auto published = client.FSync(file);
if (!s1.ok()) return s1;
if (!s2.ok()) return s2;
return published;
```

The [queue](src/sdk/io/write_queue.cc) dispatches one group per inode shard at a time. Independent shards can run concurrently. A worker gathers only writes that are already waiting. Once the NM has admitted the exclusive grants on the active stream, a group can include aligned writes to several files on that shard. The worker submits up to four ordered [AppendAsync](src/sdk/io/blob_io.h) calls, each carrying up to 256 KiB of payload. Each user write stays in one append. First use, rollover, partial writes and shared handles follow the per-file path.

The worker waits for every accepted callback and verifies the returned offsets and lengths before publishing the group. For a deferred write the caller can receive the CS acknowledgement before publication. Each sealed prefix queues `SyncBlobMetaAsync` on its Blob handle. The [publisher](src/sdk/io/publish_window.h) can send consecutive, already confirmed prefixes on that Blob as one descriptor list, up to 1,024 blocks (24 KiB of reverse headers). It never waits for a longer list. A missing receipt, an error, a gap or a Blob change stops the group. The partial-prefix timer bounds unpublished work. An explicit flush or close seals without waiting for that timer.

At the NM, the [shard FIFO](src/server/group.h) groups up to 16 queued deferred publishes from distinct streams within the descriptor and byte limits. The first request remains indivisible. There is no delay to fill a group. Each sender, grant and offset is validated separately. A duplicate stream, a read, a lease operation or any other intervening operation ends the group. Successful edits share a journal sync. The NM returns the replies only after that sync and the ownership check. An uncertain commit fails the group conservatively. Each participating SDK can retry its exact descriptor list against the stream receipt.

For foreground appends, a partially accepted group can return `OUTCOME_UNKNOWN`. The SDK never replays that group automatically. Check the affected files after recovery. A failed preflight check can fall back to individual handles only before the first submission.

- `Options::async_write_depth` bounds queued and running calls, from 1 to 4,096. The default is 64 calls per budgeted CPU, capped at 16 CPUs and one call per 256 KiB of memory budget. Owned inputs also have a separate byte limit of one eighth of the SDK foreground budget.
- `Options::async_write_workers` starts at zero for automatic sizing. The queue can grow to one writer per IO worker with a minimum target of two, within its call, RPC, depth and stack budgets. Set 1–32 to override the target. An admission refusal returns `BUSY` and does not enqueue the request. Inspect `async_writes`, `write_groups` and `write_rejected` via `GetClientStats()`.
- `Flush`, `FSync`, `FDataSync` and `CloseFile` wait for accepted submissions across duplicates, even after the caller drops a future. A completed future has the same acknowledgement semantics as `PWrite`. Keep checking each result, since a request refused at admission never reaches a barrier.
- A failed deferred append or publication stops renewal of the affected grants. The SDK remembers their errors until the handles are discarded. A different grant on the same shard can continue. Recover and verify the affected file before writing through a new grant.

#### Recovering an abandoned writer

Use `IsFileClosed(path, closed)` or `neofs_hdfs_is_file_closed` to check for live writable opens. Read-only streams may remain open. The result is a point-in-time observation. A missing file returns `NOT_FOUND`. A directory returns `INVALID_ARGUMENT`.

Only a trusted caller should use `RecoverLease(path, recovered)` or `neofs_hdfs_recover_lease`. **Recovery can stop a healthy writer immediately.** Neither `Append` nor overwrite triggers it automatically. The [native client](src/sdk/lease/recovery.cc) observes the inode and its exclusive grant, then requests removal of that exact grant. It resolves the parent once. With no pending stream, a local inode needs two owner RPCs and at most one metadata publication. An already closed file needs only the query. A foreign inode adds a redirect per operation.

A [durable writing row](src/index/direct.cc) identifies the SDK and Blob in each inode shard. Recovery drains the outstanding streams of that SDK on that shard before removing its grant. The [owner](src/index/recover_data.cc) acquires an exclusive Blob append session, reads only the unacknowledged suffix and [installs](src/index/aligned.cc) its addresses without rewriting payloads. An NM restart resumes this work from the committed catalog cursor. The NM can finish startup while it waits for an old append session to expire. A still active writer can finish publishing after an NM restart until explicit recovery begins.

| Result | Action |
| --- | --- |
| Success with `recovered = true` | The observed writer has been revoked or the file was already closed. Inspect previously uncertain writes before appending. Call `Append` separately and handle competing opens. |
| `BUSY` | When NM is fencing an append session or replaying a tail, retry the same recovery after a delay. Shared writable descriptors cannot be revoked. Wait for close or expiry. Concurrent recovery of one path on the same client also returns this status. |
| `CONFLICT` | The name now resolves to another inode or a different exclusive writer holds the file. Stop and reassess ownership. A new recovery decision could revoke that writer. |
| `OUTCOME_UNKNOWN` | Retry with the same client and normalized absolute path. The [client](src/sdk/lease/recovery.h) retains the original target across HDFS views and transient retry failures. |

The output flag changes only on success. Up to 64 concurrent or unresolved paths can be tracked per client. At capacity a new path returns `BUSY`. A different client, a different hard link or a process restart starts a new path-based decision. For retries across those boundaries, retain the native ID described below.

The inode owner orders recovery with writes, renewals and opens. Operations committed first remain visible. Writes, renewals and synchronization barriers using the fenced handle return `CLOSED`. Existing readers keep their pins. Recovery does not establish the outcome of an earlier uncertain write. Deploy matching NeoFS MetaServer and SDK builds before using the new RPCs.

#### Reading ranges and planning work

* `HasPathCapability` recognizes append, truncate, recoverable leases and virtual block locations. Unknown capabilities return false. `HasCapability` reports `in:readvectored` and `in:pread` on open input streams, `hflush` and `hsync` on open output streams.
* HDFS `ResolvePath` verifies the entry exists. Use native `ResolvePath` or `MakeQualified` for purely local normalization. Positive HDFS `Seek` verifies the current EOF with one handle query. Seeking past EOF fails with `READ_PAST_END` and leaves the position unchanged.
* `ListStatusIterator` accepts an optional path filter and page size from 1 to 512. `ListFiles(path, recursive, iterator)` uses one page per depth. Call `Next` with an optional `FileStatus` or `LocatedFileStatus` until it is empty. C callers use `neofs_hdfs_iterator_next` and `neofs_hdfs_iterator_free`. A single file yields one entry. The `FileStatus` block-location overload uses its captured length without a new lookup. `ListStatus` also accepts multiple paths. Filters on listings and globs use the selected path format.

* `GetVisibleLength` uses the open inode through `FStat` and leaves the cursor in place. It follows the same inode after rename or unlink. `Available` reports the logical bytes remaining at the observed EOF. `Skip` stops at EOF. It returns zero without moving for nonpositive counts or a position beyond EOF. Positive skips share the native cursor lock with sequential IO.
* `ReadFully` reads one exact range. `ReadVectored` and `neofs_hdfs_read_vectored` read 1–4,096 nonempty, non-overlapping ranges from one open file, up to 16 MiB total. The [planner](src/sdk/io/exact_ranges.h) splits large inputs into 256 KiB pieces. The existing handle RPC batches up to 1 MiB of replies within the configured item limit. All ranges use the open inode even after a rename. Each result occupies its input slot. A short read returns `READ_PAST_END`. Errors leave every destination and the sequential position unchanged. Multiple RPCs can see different concurrent writes.
* `GetFileBlockLocations` returns whole logical blocks intersecting the requested interval, clipped at EOF. Empty intervals and directories have no blocks. `ListLocatedStatus` computes the same layout directly from each page. Use `blocks.count` and `blocks.At(i)` or `neofs_block_at`. The descriptor takes constant space even for a sparse file. It gives input splits for parallel processing. NeoFS does not expose CS hosts, rack affinity or physical extent locations.

#### Matching, moving and deleting paths

* `GlobStatus` accepts `*`, `?`, bracket expressions, escaped characters and nested brace alternatives within one path component. The [matcher](src/sdk/path/glob.h) bounds expansion to 256 alternatives per component. An unmatched pattern succeeds without callbacks. An absent literal returns `NOT_FOUND`. Each level reuses directory identities and returns results in absolute path byte order. For very broad matches the client returns `REQUEST_TOO_LARGE` when the estimated entries at one level exceed a quarter of its work budget. Use paginated `ListFiles` for larger walks.
* `Rename(source, destination, mode)` always uses an exact target. Use `RenameMode::kReplace` for atomic replacement and `kNoReplace` for collision detection. C callers use `neofs_hdfs_rename_exact`.
* `Rename(source, destination)` selects the original basename inside an existing destination directory. Otherwise it targets the exact new path. The [native move](src/sdk/directory.cc) captures the cwd once, resolves the destination and applies one no-replace rename, including across shards. The final name edit is atomic. Path traversal has no global snapshot. A collision returns `ALREADY_EXISTS`. Moving a file to its own path succeeds. Moving a directory into itself fails.
* `Delete(path, false)` removes a regular file or an empty local or striped directory. Nonempty directories return `BUSY`. `Delete(path, true)` [removes a tree in pages](#deleting-a-directory). Both forms reject the filesystem root. A failure during recursion can leave partial progress. Before retrying by path, verify that the path still denotes the original tree.

Use `Rename(source, destination, renamed)` and `Delete(path, recursive, removed)` for Hadoop-style boolean results. The C names end in `_with_result`. A missing source or parent and a destination collision return success with `renamed=false`. An initially missing delete target returns success with `removed=false`. The original status-only overloads retain the specific error codes. Both forms propagate invalid paths, a nonempty directory on nonrecursive deletion, failures during a tree walk and uncertain outcomes. Read the boolean only on success.

### Paths and directory handles

Use `sdk.Stat("/train/part-00", info)` to read the type, size and identity of one entry. When you need the contents, call `ReadFile`, `PRead` or `OpenFile` directly. The SDK passes the final name to that operation without a preliminary file lookup.

Each SDK starts in `/`. Working directory changes are local and can precede directory creation. A queued request captures the current directory before returning. The [path normalizer](src/sdk/path/paths.h) collapses internal repeated slashes, trailing slashes, `.` and `..`. It rejects traversal above the root, ambiguous leading `//`, embedded NUL and foreign authorities. A qualified URI uses `neofs://<cluster>-<namespace>-<filesystem>/path`. Raw paths preserve filename bytes. URI components use percent encoding. The absolute path limit is 4,096 bytes and each raw component is 1–255 bytes. Parent/name overloads always take one raw component. A non-directory ancestor returns `INVALID_ARGUMENT`, a missing ancestor returns `NOT_FOUND`. A multi-component walk has no snapshot across requests.

For a single batch, pass the directory path once, for example `sdk.StatMany("/train", names, results)`. For repeated batches reuse a handle.

```cpp
neofs::sdk::Status InspectTrain(neofs::sdk::Client& sdk, neofs::sdk::FileInfo& first,
                           std::vector<neofs::sdk::StatResult>& entries) {
  neofs::sdk::DirectoryHandle train;
  auto s = sdk.OpenDir("/train", train);
  if (!s.ok()) return s;
  s = sdk.Stat(train, "part-00", first);
  if (!s.ok()) return s;
  return sdk.StatMany(train, {"part-01", "part-02"}, entries);
}
```

Check the call status and each item status. A handle identifies the resolved directory across moves. It is copyable across threads and SDKs using the same formatted filesystem. It needs no renewal or close and does not keep a removed directory alive. Reopen the path to follow its current binding after a rename or replacement. The SDK retains no implicit path cache across calls.

| Request | SDK to NM attempts with local file attributes and no retries |
| --- | --- |
| `Stat("/")`, `OpenDir("/")` | 0 |
| `Stat("/train/images/a")` | 3, one per component |
| `OpenDir("/train/images")` | 2, paid once |
| `Stat(images, "a")` | 1 |
| `StatMany(images, names, results)` | One per owner-local frame of up to `max_lookups_per_rpc` distinct names (256 at 128 MiB) |

The installed [C++ SDK](include/neofs/sdk.h), [value types](include/neofs/sdk/types.h) and [C ABI](include/neofs/c/sdk.h) form the application interface. The [path resolver](src/sdk/path/path.h) translates paths into directory identities. The [internal client](src/sdk/rpc/inode_client.h) implements `Lookup`, `LookupMany`, routing and peer calls. Its headers stay in the source tree. Recompile existing prototype callers and replace raw parent inode arguments with paths or `DirectoryHandle` values.

### Operation reference

| Operation | Semantics |
| --- | --- |
| `OpenDir`, `Stat` | Resolve a directory path to a handle or read the attributes of one entry. The returned inode is informational. |
| `OpenDir`, `ReadDir`, `RewindDir`, `CloseDir` | Open a paged stream by path or directory handle. `ReadDir` returns an empty optional at EOF. |
| `GetDirHandle`, `TellDir`, `SeekDir` | Get the resolved directory or save and restore a position within one open stream. |
| `Exists`, `MkdirAll`, `Remove` | Check a path, create missing parents or remove a file or empty ordinary directory. |
| `Mkdir`, `CreateFile` | Exclusive creation by path or by a directory and one name. |
| `Mkstemp`, `Mkdtemp` | Exclusively create a named file or ordinary directory from a template ending in `XXXXXX`. |
| `ReadFile`, `WriteFile` | Whole-file binary IO up to `kMaxFileBytes` (4 KiB). A write replaces the complete value. A larger read returns `REQUEST_TOO_LARGE`. |
| `PRead`, `PWrite`, `Append`, `Truncate` | Sparse, 64-bit file offsets. Use successive requests of up to 256 KiB for large files. |
| `PRead(parent, names, out)` | Complete files up to 4 KiB each. Individual larger files return `REQUEST_TOO_LARGE`. |
| `ReadFileAsync`, `PReadAsync`, `MultiPReadAsync` | Submit the corresponding read and receive a future that owns the result. |
| `MultiPRead` | 1–4,096 named ranges for one parent, up to 256 KiB per range and 16 MiB per call. Results preserve input order. |
| `OpenFile`, `RenewFile`, `CloseFile` | Open, optionally create or truncate, and retain the inode through unlink or replacement while the handle is valid. |
| `Dup`, `GetFileFlags`, `SetAppend` | Duplicate a handle for independent close, inspect its access mode or change the shared append flag. |
| `Read`, `Write`, `Seek`, `Tell` | Sequential IO with one position per open. Seek by offset, EOF, data or hole. |
| `ReadV`, `WriteV`, `PReadV`, `PWriteV` | Transfer one continuous range using up to 1,024 memory regions and 256 KiB total. |
| `MultiPWrite` | Atomically publish 1–64 positioned changes to one open file, up to 256 KiB total. |
| `CopyFileRange` | Copy between open files using explicit offsets and bounded SDK memory. |
| `GetWriterLease`, `IsFileClosed`, `RecoverLease` | Inspect writable opens and revoke an exclusive writer using a checked ID or a path. |
| `FStat`, `FSync`, `FDataSync` | Query the open inode or wait for its owner to confirm the lease after preceding commits. |
| `FSync(DirectoryHandle)` | Check the inode owner and all shards that hold the directory's entries. |
| `Link` | Add a hard link by path or parent and name. Only regular files within the same filesystem qualify. |
| `Unlink`, `Rmdir` | Unlink removes one regular-file name. Rmdir rejects a nonempty directory with `BUSY`. |
| `Rename` | Atomic per name pair, including across shards. Default is exclusive. `RenameMode::kReplace` can replace a file or an empty ordinary directory of matching type. |
| `RenameMany` | 1–65,536 name pairs with common source and destination parents. Atomic per pair. Check results in input order. |
| `ListFiles`, `ListShard` | Direct children only. Request 1–512 entries. Start with an empty cursor, then pass back the last successful binary cursor. Empty `next` ends the walk. A failure preserves the caller's previous output. |
| `StatPaths` | Full paths grouped by parent, using one working directory and up to 4,096 inputs per window. |
| `StatMany` | 1–4,096 names for one parent. Repeated names share one result. No snapshot across RPCs. |
| `StatFS`, `FStatFS` | Query shard zero for reachable Meta and Data Blob bytes and a replicated physical estimate. `FStatFS` first verifies an open file. |
| `GetFilesystemInfo` | Cached identity, format version and immutable geometry. No network access. |
| `GetDirectoryShards` | Compute logical shard IDs in listing order locally after resolving the directory. |
| `GetClientStats` | Local total Peer attempts, read and create subsets, duplicate read names, admission rejections and effective queue limits. |
| `CreateFiles`, `WriteFiles`, `UnlinkMany` | 1–64 inputs for one parent. Results preserve input order. Check both the call status and each per-item status. |
| `IngestFiles` (local paths or callbacks) | Exclusive creation of 1–4,096 distinct components under one parent. Independent requests may complete out of order. Results follow the input order. |
| `DirectoryHash`, `ShardFor` | Compute the name hash or locate the logical shard after resolving the parent. |
| `GetStats` | Live and retained bytes, cache hits, read groups, delta records, Append and Sync groups, cleaning, replay and timing. Counters reset on owner restart or journal reopen. |

For a temporary route cache miss or an explicit Peer rejection before execution, the SDK retries against the local route snapshot while background refresh runs. For example, during a cross-shard rename, a participant can reject a queued file operation before it starts. This releases the Peer worker so that the transaction can finish. Ordinary writer conflicts still return `BUSY`. The [dispatch loop](src/sdk/rpc/dispatch.h) permits at most 12 attempts and 1,515 ms of backoff in total, in addition to time spent inside transport calls. A known vacant shard returns `UNAVAILABLE` immediately. An application error, a timeout or an ambiguous send ends the attempt. Check the outcome of a mutation before deciding whether to retry it.

### Reading during a shard handoff

The SDK uses the current local routing snapshot. It discards a late reply if the MS grant has changed. When a stream or vectored read spans several requests, the SDK checks the grant before publishing the combined bytes. A failed refill preserves the application's stream position. Unread bytes from the previous grant are discarded before the next read, skip or availability check.

* On `UNAVAILABLE` or `IO_TIMEOUT`, retry a side-effect-free read at the original offset within the application deadline. Use bounded backoff with jitter. The SDK does not wait for recovery.
* On `CLOSED`, discard the stale handle and buffered input. An ordinary read-only handle can lose its pin during recovery on the same NM, a process restart, takeover or return to the preferred NM. The SDK never silently reopens the name. Open a fresh handle, compare the filesystem ID and `FStat` inode with the saved identity and verify the expected version against a manifest or checksum. An inode can change in place. Only then resume from the last confirmed position. If the name is missing or refers to a replacement, stop and identify the original input.
* On `BUSY`, reduce outstanding reads before retrying. For a batch, inspect both the call status and individual rows. Keep valid rows and retry only the affected reads when possible.
* Keep publication failures, expired handles, checksum errors and confirmed missing files visible to the caller. Reconcile writes with unknown outcomes before issuing more writes.

### POSIX compatibility

The optional [FUSE client](bindings/fuse) mounts an existing namespace in the foreground. Pass [`--mount-target=~/neofs`](../../docs/guides/plugin-neofs.md#mount-neofs-on-linux) to select an empty directory. The default read/write mount supports [shared and private mappings and close-to-open visibility](../../docs/guides/plugin-neofs.md#page-cache-and-visibility). Use the native C++ API or Linux calls on the mount. Native paths never follow links.

Use [neofs_training](bench/README.md#measure-small-file-training-io) to measure per-sample lookup, open, read and close latency alongside NM RPC and WAL counts.

Use [neofs_fio](../../docs/guides/plugin-neofs.md#compare-native-and-mounted-io) to compare equivalent native, mounted and mapped operations. Independent writable inodes use bounded concurrency on SDK workers. An open, sync or release waits for pending writes on its inode. After a mutable reopen the mount invalidates the SDK extent maps for that inode, including hard-link aliases.

The [mount writer table](src/adapters/posix/writers.h) keeps one data lease per writable inode and separate descriptor pins for offsets and locks. A pin can acquire a writer only through the same SDK peer. The NM checks the pin and conflicting leases in one edit. Ordinary writes use the exclusive SDK path. See [mounted writer behavior](../../docs/guides/plugin-neofs.md#writers-on-a-mutable-mount) for contention, append, locking and release.

The dispatcher submits reads on read-only and read/write descriptions to the native [read queue](src/sdk/io/read_queue.cc). Its read window uses the lower of the resolved SDK read depth and the number of pairs of maximum-size ranges that fit in the work budget, with a minimum of one. No time is reserved for batching. Handle release waits for its own replies. Directory enumeration streams pages of up to 512 entries. When the kernel requests attributes with a page, local files carry their mode and timestamps in the same reply. Directories and moved files can require additional owner lookups. For training on fixed data, `--immutable-dataset=true` enables a read-only mount with 60-second name and attribute caching and requests `readdirplus` when available.

C++ `Symlink(target, path, out)` stores the target verbatim in the link inode. `ReadLink(path, target)` retrieves it. Native `Stat` and listings expose `FileInfo::symlink`. Native paths never follow links. The target can be 1 to 4095 bytes without a NUL. The NM commits the new name and inode together. Only Linux resolves the target on a mounted path. New volumes carry a superblock feature bit. Earlier binaries refuse such volumes, and the new binaries keep earlier volumes usable with symbolic link creation disabled.

The [POSIX file adapter](src/adapters/posix/file.cc) acquires an inode pin per open description. It checks the inode observed at lookup before truncating an existing file. Directory lookups bind a child handle from the same SDK result. A lookup alone holds no lease. An open after an external rename can fail with `ESTALE` or `ENOENT`. After open, IO uses the leased handle. A lost reader pin can surface as `ESTALE`. Close the old descriptor, verify the reopened file and remap it if needed. Existing page-cache entries and `mmap` regions may remain readable. An uncertain write returns `EIO` without replay.

| POSIX area | SDK support | What full support requires |
| --- | --- | --- |
| Open, close and `fcntl` flags | Creation, exclusive open, truncation, access modes, append, `Dup`, `GetFileFlags` and `SetAppend`. The opening SDK renews live handles by default. | Numeric file descriptors, `dup2`, `dup3` and close-on-exec need a process descriptor table. |
| File IO and synchronization | Sequential, positioned, vectored and sparse IO. Shared handle writes wait for publication. File and directory barriers check the relevant owners. | Applications must order concurrent calls and reconcile ambiguous writes. There is no filesystem-wide snapshot or global write barrier. |
| Name lookup and iteration | Qualified, relative and absolute paths, directory handles, opaque positions, named temporary objects and hash-ordered listings. Rename requires explicit `kReplace` for replacement. | Replacement requires an empty destination directory, including across stripes. The mount does not support exchanging two names or creating a whiteout. |
| Links and special files | The mount supports hard links, symlinks and special inode types. The Linux kernel resolves symbolic links. | A FIFO or Unix socket communicates locally on one mount. `nodev` prevents using device nodes. |
| File attributes and `xattr` | `GetAttributes` and `SetAttributes` read and edit per-inode attributes. `Stat` and `FStat` can return the corresponding mode and timestamps. The mount supports `user.*`, `utimensat` and millisecond timestamps. | Explicit atime only. The encoded attribute record is limited to 4 KiB in total. Directory timestamps and child counts can lag during a shard outage. |
| Permissions and ownership | Linux checks numeric UID, GID and mode bits with `default_permissions`. Create and mkdir use the caller's masked mode. The mount supports `access`, `chmod` and `chown`. | All clients must be trusted. Native SDK users can bypass Linux access checks. No POSIX ACLs or distributed identity service. |
| Advisory locks | Independent BSD and process-associated POSIX locks. The inode owner commits grants to its normal WAL and expires them with open handles. Linux waiters can be interrupted. | No OFD lock contract or distributed deadlock detector. Lock requests are independent of the HDFS exclusive writer lease. |
| Space accounting and allocation | `AllocateRange` supports sparse extension, hole punching and zeroing, including partial blocks. Linux `SEEK_DATA` and `SEEK_HOLE` find extents and gaps. | No physical reservation, collapse or insert range. A later write can still run out of space. |
| `mmap` and `msync` | Linux FUSE supports shared read/write and private mappings. Flush dirty mappings with `msync(MS_SYNC)` and check `fsync` before publishing. | Coordinate overlapping writers and truncation. Reopen and remap to follow remote changes. |

### Temporary objects

Pass a mutable path such as `/scratch/part-XXXXXX` to `Mkstemp(path, handle)` or `Mkdtemp(path)`. The [SDK](src/sdk/path/temporary.cc) replaces the last six characters with random filename characters and tries exclusive creation directly. It retries only a confirmed name collision, up to 128 attempts. On success the path names the new object. On `OUTCOME_UNKNOWN` it names the candidate to inspect before retrying. Other errors preserve the template.

Use a fresh file handle. Close and unlink the file or remove the empty directory when finished. These helpers provide unique names without user isolation. Anyone with access to the namespace may read or change the objects.

### Directory iteration and storage usage

`MkdirAll` accepts an existing directory and checks the winner if another client creates a component concurrently. The selected stripe count applies only to a new final directory. Existing directories keep their width. Intermediate creations are separate commits and can survive a later failure. `Exists` translates a missing entry to `false` and propagates all other errors. Use exclusive creation to reserve a name.

Pass a `DirectoryStream` to `OpenDir(path, stream, page_size)` to read one entry at a time. The SDK fetches 128 entries per page by default, with a range of 1–512. Serialize access to the stream. `RewindDir` drops buffered rows and restarts the scan. `CloseDir` releases the page locally. Iteration has the same order and concurrency guarantees as `ListFiles`. Concurrent directory edits can affect later pages.

Use `GetDirHandle(stream, dir)` to open another independent stream via `OpenDir(dir, other)`. The handle survives closing the stream. `TellDir(stream, position)` saves the next unread position, including the initial position or EOF. `SeekDir(stream, position)` discards the buffered page and resumes from that point on the next read. Both calls run locally. A bookmark survives a rewind. Closing or reopening the stream invalidates it. A different stream rejects it even when both walks refer to the same directory.

`FSync(dir)` checks each participating owner through its normal request queue, including the directory inode owner when it falls outside the stripe. The root covers every shard. A missing owner or a removed directory fails the call. Completed directory edits are already durable. The check issues no extra storage flush, does not sync child files and does not prevent concurrent namespace changes.

#### Filesystem space reports

Set `--capacity-bytes=1099511627776` on the initial `mkfs` for a 1 TiB target. The target covers file lengths before replication. Writes continue above it and remaining space stays at zero. The target reserves no storage. Repeating `mkfs` with another target returns `CONFLICT`.

- Every NM reports absolute totals for its mounted shards to the owner of shard zero. The report carries the MS fencing token and a sequence. An old or repeated report cannot add usage twice or refresh its timestamp. A replacement owner starts with an empty table and peers resend their totals when they observe its new route.
- The NM updates file counters with inode mutations. Format v22 saves totals in the allocator row of each KyteTree batch so replay restores the counters with the data. Reports and scrapes add no foreground RPC. Reports include published changes and can lag a completed `Close` or `Fsync`.
- `GetSpaceUsage(usage)` reuses a complete result for up to 30 seconds on the same owner. Pass `0` as the second argument to query the owner again. This does not force new reports from the shards. Check `usage.Complete()` before using totals. The response retains the last values after three reporting periods and marks stale shards. An unavailable owner returns an error.
- `user_bytes` counts sparse holes and each linked file inode once. Directory totals include the root. The last unlink removes the file from these counters even if a handle still pins its data. `meta_bytes` counts published metadata lengths. `data_bytes` counts published Data Blob lengths minus confirmed discards. Physical estimates include replica copies and page rounding. They exclude the superblock, unpublished writes, orphan Blobs and retired Blobs awaiting collection. Check `obsolete_data_bytes` and `pending_gc_bytes` separately.

For capacity alerts and optional local SDK metrics see [Monitor NeoFS](../../docs/guides/cluster-admin.md#monitor-neofs). To correlate space queries, set `NEOFS_SPACE_TRACE_EVERY=100` in the SDK process and `--trace-every=100` on the NMs. Match `sdk_space` and `nm_space` by namespace, peer, NM and sequence. Use `1` at both ends during a short investigation to see every request. Cache hits use no RPC.

`StatFS` fetches the latest aggregate from shard zero, bypassing the SDK cache. `FStatFS(handle, usage)` first verifies the lease. Both return `UNAVAILABLE` for missing or stale reports and leave the output unchanged. Neither forces a new sample. Their logical total is `meta_bytes + data_bytes`. `GetStatus` uses `user_bytes` for the soft capacity. All three use `meta_physical_bytes + data_physical_bytes` for the physical estimate of the same sample.

For a separate inventory, the Blob SDK's `GetNamespaceUsage` scans names and published lengths. This can include the superblock, unswept names and the full length of sparse Blobs after Discard. Use CS disk metrics to check available space.

### Fixed directory width

Choose the width when creating each directory. For example, on a four-shard filesystem, distribute the entries in a nested training directory over three shards.

```cpp
neofs::sdk::Status CreateTrainingSet(neofs::sdk::Client& sdk, std::vector<uint16_t>& owners) {
  neofs::sdk::Entry project, train;
  auto s = sdk.Mkdir("/project", project);
  if (!s.ok()) return s;
  s = sdk.Mkdir("/project/train", train, {.stripe_count = 3});
  if (!s.ok()) return s;
  return sdk.GetDirectoryShards("/project/train", owners);
}
```

* The default width is the distinct NM count in the current cached CO writer snapshot, even when one NM serves several shards. It excludes SDK readers. Each newly created parent uses its own default. C callers can pass `NEOFS_AUTO_SHARDS`. Explicit width 1 keeps entries on the home shard and permits local directory mtime updates.
* Enter any width from one through the formatted shard count. Zero and oversized values fail before dispatch. A duplicate name returns `ALREADY_EXISTS` and keeps the original layout. Use `OpenDir` to reuse it. Each directory retains its width until removal. The root and the explicit `DirectoryLayout::kStriped` option use every shard.
* Each participating shard shares its existing append log across directories. Creating a directory does not reserve a set of private Blobs. Set the width for the expected peak live bytes, headroom for cleaning and concurrent workload. Index pages split locally as they grow. The directory keeps its logical shard IDs across NM failures and restarts.
* Prefer interleaved placement and a shard count divisible by the planned NM count. Any consecutive run of N shards then reaches all N preferred processes. Uneven assignments or takeovers can place multiple stripes on one NM. Full listings and directory removal contact all participating shards. A single hot name, a large file and names repeatedly hashed into the same stripe can still skew work.

The low 16 bits of a non-root inode identify its home shard. The next 47 bits hold a monotonic local sequence. The high bit marks a striped directory. [Placement](src/index/placement.h) encodes the immutable width in the sequence of a striped inode. With S ≥ 2 logical shards, width is `2 + (sequence - 1) % (S - 1)`. Allocation can skip up to S − 2 sequence numbers per striped directory. Files and local directories still use the next sequence. The format fixes S for the lifetime of this filesystem.

A partial width selects a [contiguous run of shard IDs](src/components/shard_range.h) starting at a hash of the inode and wrapping at S. Full width starts at shard zero. The logical shard for a component is `shards[DirectoryHash(name) % shards.size()]`. The SDK computes the same order for point operations, batch grouping, and enumeration. With an open directory handle, `GetDirectoryShards` and `ShardFor` compute placement locally without checking existence. A path argument first resolves the directory through its owners.

A participating owner checks the home shard on a miss in its [positive directory cache](src/index/parents.h). The home can be outside the stripe set. Recovery seeds this separate 1 MiB cache from live remote ranges. Eviction requires a new home confirmation. Deletion revokes positive entries, queued admissions and outstanding confirmations for the affected inode. A late positive reply cannot reinsert a removed directory.

`ListFiles` walks only the selected shards, in stripe order. `ListShard` rejects a nonmember and supports one independent scan per participating shard. Cursor checks bind the mode, namespace, shard count, directory, current shard and exclusive last name. Within a shard the order is reversed hash bits followed by the original bytes to break ties. Page splits preserve the position of stable names. Insertions and deletions may or may not appear during an ongoing walk. A rename can be observed under either or both names across requests. There is no snapshot or global lexical sort.

### File ranges and handles

`OpenFile` defaults to read/write access to an existing file. Pass the same `OpenOptions` to either the path overload or the directory-and-name overload. For example, create a file only if its name is free, write a record and read it back using the shared position.

```cpp
neofs::sdk::Status WriteRecord(neofs::sdk::Client& sdk, std::string_view path, std::string& bytes) {
  neofs::sdk::FileHandle file;
  auto s = sdk.OpenFile(path, file, {.create = true, .exclusive = true});
  if (!s.ok()) return s;
  s = sdk.Write(file, "record");
  uint64_t position;
  if (s.ok()) s = sdk.Seek(file, 0, neofs::sdk::SeekWhence::kSet, position);
  if (s.ok()) s = sdk.Read(file, 64, bytes);
  auto closed = sdk.CloseFile(file);
  return s.ok() ? closed : s;
}
```

| Option | Behavior |
| --- | --- |
| `access` | `FileAccess::kReadWrite` by default. `kReadOnly` rejects writes and truncation. `kWriteOnly` rejects reads, including `PReadAsync`. These constraints apply to this open only. |
| `create` | Create an empty file if absent. An existing regular file keeps its contents unless `truncate` is set. |
| `exclusive` | Requires `create`. An existing name returns `ALREADY_EXISTS` even if `truncate` is also set. |
| `writer_mode` | `WriterMode::kShared` by default. `kExclusive` requires write access and conflicts with all other writable opens of this inode. |
| `truncate` | Requires write access. Reduce an existing file to zero bytes in the same metadata commit as the new lease. |
| `append` | Requires write access. Every nonempty `Write` starts at the EOF assigned by the inode owner. `PWrite` still honors the supplied offset. |

For a file created through a directory handle, one owner RPC commits the name and inode and grants the requested handle. A writable grant commits with the creation. When a previously moved file has a remote inode, the name owner checks the create condition and forwards the lease mode to the inode owner. Opening does not issue a preliminary `Stat`. Use a fresh output handle for each open. Close the old handle before reusing it. A failed open leaves the supplied handle unchanged.

To request a single writer from C++, use `OpenFile(path, file, {.writer_mode = WriterMode::kExclusive})`. The last parameter of `OpenAppend` and `CreateOrReplace` accepts the same mode. In C, set `neofs_open_options_t.access` to `NEOFS_WRITE_ONLY | NEOFS_EXCLUSIVE_WRITER` or `NEOFS_READ_WRITE | NEOFS_EXCLUSIVE_WRITER` before calling `neofs_open_file` or `neofs_open_file_at`. An exclusive read-only request returns `INVALID_ARGUMENT`.

The [inode owner](src/index/handles.cc) checks for conflicting writers before any truncation or replacement. It grants a writer in the same edit as the open. While the lease is live, writes by name, including whole-file batches, positioned writes, appends and truncation, return `BUSY` for that inode. A reader can open the file and read published bytes. Renaming, linking or removing a name does not transfer the lease. A new inode at a reused name has its own lease. An independently opened writer conflicts even within the same process.

The existing opaque token distinguishes readers, shared writers and exclusive writers. Older untagged leases count as shared writers until closed or expired. At startup the owner scans open-file pages in bounded windows to rebuild a set of inodes with exclusive tokens. Writer deadlines stay in the lease table. An exclusive open of an existing file examines its writable leases. Other inodes incur no lease reads for path writes. Writes through a handle reuse the usual token check. No additional Blob or MS call is required for a writer lock.

For conditional recovery, call `GetWriterLease(path, info)`. Check `info.active` and `info.exclusive` before deciding to call `RecoverLease(path, info.lease_id)`. In C, use `neofs_get_writer_lease`, `neofs_is_file_closed` and `neofs_recover_lease(c, path, &info.lease_id)`. The remaining time is the longest observed writer lifetime in milliseconds. Renewal can extend it without changing the ID. Keep the **same** ID on retries. It identifies a particular open on this filesystem and inode across renames, hard links and owner restarts. It cannot authorize IO. A closed-file observation cannot revoke a subsequent open. No additional persistent fields or Blob SDK calls are needed.

Ordinary C++ copies of a `FileHandle` close together. To close independently, pass an unused handle to `Dup(original, duplicate)`. Both descriptors share one lease, position and append flag. Only the last close sends a release to the owner. An abandoned last descriptor leaves the lease to expire. `GetFileFlags` reports the access mode, writer mode and current append flag. `SetAppend` changes the flag on a writable open. These local operations neither validate nor extend the remote lease.

`OpenFile` starts at offset zero. `OpenAppend` starts at the observed EOF. The [SDK](src/sdk/lease/open_file.h) serializes sequential operations across all copies and duplicates of that open. `Read` advances by the returned length, including a short read at EOF. `Write` advances to the end of the bytes written. Both transfer up to `kMaxRangeBytes` (256 KiB) per call. Empty writes, failed operations, positioned IO, explicit `Append` and `Truncate` leave the position unchanged. `Tell`, `SeekWhence::kSet` and `kCurrent` use only local state and do not check remote lease expiry. `kEnd` fetches the current size via `FStat`. A negative result or signed 64-bit overflow returns `INVALID_ARGUMENT`. Seeking past EOF does not change the file size.

`SeekWhence::kData` and `kHole` use an absolute nonnegative starting offset. The owner checks the lease and searches the [extent index](src/index/extent_index.cc) in one request. Allocated zero bytes count as data. Unmapped gaps count as holes. A search starting before EOF can return EOF as the final hole. Starting at or beyond EOF, or finding no later data, returns `NOT_FOUND` without changing the position. A hole search can cross many contiguous extents but never reads file payloads.

`FStat` checks the token directly on the inode owner. It returns an empty name since another client can change or remove the directory entry. `FSync` and `FDataSync` wait for any sequential IO on the same open and use this owner check as a barrier. For an exclusive writer, the barrier first drains pending extent descriptors, including any in-flight metadata publication. A failed background publication reaches the next barrier. Both sync calls have the same guarantee. Finish concurrent positioned writes before requesting the barrier. A barrier cannot resolve a previous `OUTCOME_UNKNOWN`. Reconcile the contents and position before retrying an ambiguous write.

`PRead`, `PWrite`, `Append` and `Truncate` address regular files by path, by directory and name, or by a leased `FileHandle`. The maximum logical size is `INT64_MAX`. Each range request transfers at most 256 KiB. Reads return the available prefix and an empty string at or beyond EOF. Gaps and re-extended truncated regions read as zero. Concurrent appends reserve their offsets in the inode owner's FIFO. The successful result contains the starting offset. A timed-out append may have committed. Inspect the file before retrying.

`ReadV` and `WriteV` share the sequential cursor. `PReadV` and `PWriteV` take an explicit offset. Pass an array or span of `iovec` descriptors. Empty regions are valid. A short read fills only the returned prefix. Each write concatenates the regions for one owner mutation, including when appending.

For scattered writes within one file, pass a span of `WriteRange` entries. Each entry borrows its data through return. The following call overwrites two regions in a single commit.

```cpp
neofs::sdk::Status Patch(neofs::sdk::Client& sdk, const neofs::sdk::FileHandle& file) {
  const neofs::sdk::WriteRange edits[] = {{8192, "tail"}, {0, "header"}};
  return sdk.MultiPWrite(file, edits);
}
```

All entries must be nonempty. Later entries take precedence on overlap. The owner checks the handle once and publishes the entire edit together. An `OUTCOME_UNKNOWN` applies to the whole call. Check contents before retry. Positioned writes leave the cursor unchanged, even on an append handle.

`CopyFileRange` reads and writes through the SDK in chunks of up to 256 KiB, stopping at EOF. Neither cursor moves. It rejects overlapping ranges on the same inode and append destinations. Chunks commit independently. On error, `copied` counts only acknowledged bytes. Concurrent source edits can affect later chunks.

Use a read pin or a shared native handle to retain access across a rename, replacement or unlink. For example, this function retains access to an unlinked file and releases it after the read.

```cpp
neofs::sdk::Status ReadAfterUnlink(neofs::sdk::Client& sdk, neofs::sdk::DirectoryHandle parent,
                              std::string_view name, std::string& data) {
  neofs::sdk::FileHandle file;
  auto s = sdk.OpenFile(parent, name, file);
  if (!s.ok()) return s;
  s = sdk.Unlink(parent, name);
  if (s.ok()) s = sdk.PRead(file, 0, neofs::sdk::kMaxRangeBytes, data);
  auto closed = sdk.CloseFile(file);
  return s.ok() ? closed : s;
}
```

The [shard owner](src/index/handles.cc) keeps ordinary read-only pins in [memory](src/lease/readers.h). Opening an existing file, renewing its ordinary read pin and closing it require no per-handle WAL record. The owner reserves up to 65,536 sequence numbers in one WAL update before acknowledging the first grant in a batch. A replacement skips the unused tail, so a stale token cannot identify a new reader. Opening a file still contacts the owner. A pin by itself never authorizes reuse of an Extent.

Writer grants and FUSE writable descriptor pins remain durable. When a reader [acquires an advisory lock](src/index/advisory_locks.cc), the owner persists its pin and lock in the same edit. A query, unsuccessful request or unlock cannot promote an ordinary reader. Recovery honors unexpired durable pins. Keep clocks synchronized across hosts. See [read recovery](#reading-during-a-shard-handoff) for ordinary readers.

By default one [renewal worker](src/sdk/lease/token_renewal.cc) per SDK renews live open descriptions approximately every 20 seconds. It groups up to 64 tokens by home shard. Duplicates share one registration and one slot in the [renewal queue](src/components/deadline_queue.h). Closing the last descriptor removes the registration even when a renewal is in flight. A late reply cannot renew a closed handle. Keep the opening SDK alive while using its handles, even when passing them to another SDK. With `auto_renew_files=false` the caller must use `RenewFile` before the 60-second deadline. Ordinary IO does not renew a handle. A long outage can expire a lease even with automatic renewal. A closed, expired or lost reader pin returns `CLOSED`. A new SDK process must acquire its own handles. Set `NEOFS_TEST_IDLE_LEASE=1` when running `test-cluster.sh` to include an idle test longer than one lease. Rebuild applications against the matching SDK. Upgrade all owners before using sparse seeks or directory sync.

### Hard links

Use `Link(existing_path, new_path)` to give a file another name. Both parent directories must already exist. Reuse open directory handles with `Link(source_parent, source_name, target_parent, target_name)`. The SDK checks that both handles belong to this filesystem. Directory links, cross-filesystem links and linking an unfinished upload are unavailable.

```cpp
neofs::sdk::Status ShareSample(neofs::sdk::Client& sdk, neofs::sdk::FileInfo& info) {
  auto s = sdk.Link("/dataset/a.jpg", "/training/b.jpg");
  if (!s.ok()) return s;
  return sdk.Stat("/training/b.jpg", info);
}
```

The two names have the same `inode` and `nlink`. A write or truncate through either name changes the shared file. Create a separate temporary file and use `RenameMode::kReplace` to replace just one name. Replacing one alias with another alias of the same inode succeeds and leaves both names intact. The default `kNoReplace` rejects an existing different name. `Link` always returns `ALREADY_EXISTS` for an occupied target, including a repeated request. After an uncertain response, compare both identities before deciding whether to retry. Coordinate with concurrent renames or name reuse when reconciling.

The [local operation](src/index/link.cc) adds the target and increments the inode count in one journal edit. If the inode home or a name is remote, a [namespace edit](src/index/namespace_edit.cc) verifies the source binding, absence of the target and live inode under participant locks. The count change shares its commit with the participant's replay marker. The source name, extent index and Data Blobs stay in place. One-name files need no additional stored bytes. Counts above one use a variable-length integer. The maximum is `UINT32_MAX`, after which `Link` returns `METADATA_LIMIT_EXCEEDED`.

`Unlink` drops exactly one name. A surviving hard link preserves the writer grant. The last unlink revokes a native exclusive writer in the same edit, so renewals and further writes with that token return `CLOSED`. A mounted writer with a live writable pin from its own peer retains the old inode and its grant. Read pins and shared native handles also keep the old inode with `nlink == 0`. Recreating the path allocates a different inode. After the last pin disappears, [maintenance](#segment-cleaning-and-recovery) can reclaim the original mappings. The hidden upload token pins an unpublished inode until publication or expiry. Directory counts are unspecified and reported as zero.

### Deleting a directory

Local and striped directories have the same deletion contract. The root is permanent. An ordinary empty directory with a local name and home can be removed in one owner edit. For striped or moved directories, shard zero coordinates the name owner, parent home, directory home and all stripes. A home can lie outside the directory's placement. Each stripe checks its ordered page index for any child. Empty checks read no file contents.

```mermaid
sequenceDiagram
    participant S as NeoFS SDK
    participant C as NM shard 0
    participant H as Directory home
    participant P as Other participating NMs
    S->>C: Remove the observed directory
    C->>C: Save preparing decision
    C->>H: Prepare and stop new confirmations
    H-->>C: Durable reservation
    C->>P: Reserve the name and check every stripe
    alt Nonempty or conflicting
        C->>H: Release without applying
        C->>P: Release without applying
        C-->>S: Busy or conflict
    else All participants ready
        C->>C: Persist commit
        C->>P: Apply name removal first
        C->>H: Retire directory metadata
        C->>P: Release after all apply acknowledgements
        C->>H: Release
        C-->>S: Removed
    end
```

When the name and directory are local to the same owner they change in one edit. [Scoped reservations](src/index/directory_transaction/intents.h) protect the affected names and inodes. Unrelated reads and sibling edits keep running on those shards. A pure directory removal preserves cached file extents. Shard zero has 16 concurrent removal slots and a separate slot for ordered moves and links. A completed participant retains a serial per slot to reject delayed messages. Recovery aborts undecided operations and finishes committed ones before reusing their slots. Upgrade all NMs together before enabling these operations.

`RemoveTree` and recursive HDFS deletion use a [paged walk](src/sdk/path/remove.cc).

1. Freeze the directory's inode and its exact name in its parent. Each participant journals this state. New children, incoming and outgoing moves, links, open-with-create and upload publication in that directory return `BUSY`. Existing file IO can continue until the corresponding link is removed. Descendants freeze as the walk reaches them.
2. Keep one page of up to 64 entries per ancestor. Remove files in batches and descend into each child directory. Each removal checks the inode observed on that page. A changed binding returns `CONFLICT`.
3. Remove empty directories from the bottom up. Each final removal clears its freeze. Data reclamation follows the usual open-handle and GC rules.

Each name removal commits independently. A crashed SDK can leave a partially deleted tree. NMs recover pending transactions, while a new SDK must resume the walk with `RemoveTree` or recursive HDFS deletion. A freeze has no expiry. A fresh path call resolves the path again, so avoid reusing a job path until the original deletion is confirmed. If a path may have been reused, compare its inode with the saved identity and coordinate with its owner before retrying.

### Moving a directory or file

`Rename` changes a name or moves it to a new parent. When both parents are paths, the SDK resolves their shared prefix once per call, including for `RenameMany`. The inode, its home, the width of a directory and the addresses of file data stay fixed. Children are keyed by their parent inode. An ordinary file move touches no child entries and rewrites no source Extents. Replacing a different existing file may release that victim's mappings. Replacing an empty striped directory includes the victim’s home and all its stripes. An occupied stripe aborts the replacement without moving the source.

For a local batch of regular files with `kNoReplace`, the [owner](src/index/rename.cc) gathers both directories' index pages together. It copies each distinct leaf once, applies the name changes in order and stages the combined changes once. Missing files and existing destinations keep their individual errors. If a directory needs a new parent or the combined changes exceed capacity, the owner discards the private edit before processing pairs individually. This preserves directory cycle checks and lets individual moves that fit succeed.

A local file move uses one journal edit. A parent change for a directory in a multi-owner filesystem always goes through the [coordinator on shard zero](src/transaction/manager.cc), including cases where both names share an owner. This serializes ancestry checks. Cross-owner links and moves, replacement of foreign victims and unlink of a foreign file follow the same protocol. Here the coordinator is a NeoFS owner. KyteStore CO only supplies peer routes.

```text
SDK             NM shard 0                 participating NMs
 |-- move --------->|--- inspect names ---------->|
 |                  | persist intent              |
 |                  |--- prepare ---------------->| check names, capacity, parents
 |                  |<-- durable locks -----------|
 |                  | check ancestry              |
 |                  | persist commit decision     |
 |                  |--- apply ------------------>| edits + applied marker
 |                  |<-- all acknowledged --------|
 |                  |--- release ---------------->| persist high-water mark
 |<-- result -------| clear decision              |
```

The [transaction manager](src/transaction/manager.h) belongs to the NM holding the Shard 0 grant. It borrows the NM runtime and sends commands through the local Shard FIFO or the existing Peer RPC path. The [namespace plan](src/index/namespace_plan.cc) checks names, orders participants and verifies directory ancestry. The [namespace executor](src/index/namespace_executor.cc) checks local preconditions and stages the edit. The transaction manager has no dedicated threads or additional log.

Each Shard uses its existing KyteTree and WAL. The coordinator stores one decision per slot. Each [participant](src/transaction/participant.cc) stores its last serial and phase per slot. Apply stages the business rows and the `Applied` receipt in one local edit. The FIFO completes the WAL barrier before acknowledging that edit. A released receipt retains the serial so a delayed Prepare cannot run again.

| Durable decision at recovery | Action |
|---|---|
| `Preparing` | Release reservations without applying the proposed change. |
| `Committed` | Replay Apply until every participant confirms it, then release reservations. Repeated Apply does not repeat a link count change. |
| `Idle` | No remaining work for this slot. Retain the serial for the next edit. |

An acknowledged operation has passed the release and decision cleanup barriers. A lost response after a possible commit can return `OUTCOME_UNKNOWN`. Check both names and inode identities before retrying a mutation. An unrelated request that never reached its participants can return `BUSY` while the old decision recovers. A stale route can return `UNAVAILABLE` until the participant learns the new coordinator grant. The [coordinator fence](src/transaction/authority.h) remembers the highest confirmed grant and its owner on this NM. This pair can reject a delayed command while a route is missing. Execution always requires an exact match in the current route.

Slot 0 still serializes cross-owner moves, replacements and links. An offline participant can hold up other edits using that slot, including edits on disjoint Shards. Removals use slots 1 through 16. A participant reserves individual names for removal and directory replacement. During a remote unlink, the removed name and its parent listing can return `BUSY` until the inode owner has applied the link count change. Other coordinated moves and links retain the participant-wide lock for ancestry and link checks. No transaction spans multiple rename pairs or an entire directory walk.

The directory's home shard keeps its [parent inode](src/index/parents.h) in memory. After staging an Apply, the home updates that one link if the parent changed. The home of a replaced empty directory removes its link. A same-parent rename can still move a name off its home shard, so the journal records the parent explicitly when needed. [Recovery](src/storage/journal.cc) reconstructs links from local names and these explicit records, then verifies that each local parent exists. A live move checks the affected links and the destination ancestry without scanning unrelated directories.

### Batches

`StatMany` and `PRead` accept up to 4,096 names under one parent. The directory argument can be a path or a handle. `StatMany` defaults to `ReadOrder::kDirectoryHash` for page reuse across large random windows. Pass `ReadOrder::kInput` to retain the original request packing. `PRead` defaults to input order and can use hash order for files from the same `IngestFiles` window.

```cpp
std::vector<neofs::sdk::StatResult> entries;
auto status = sdk.StatMany("/train", names, entries);
```

The SDK resolves a path once per batch and validates the complete input before dispatching its items. The [batch planner](src/components/batch_plan.h) partitions distinct names by owner, sorts only the positions of groups spanning multiple requests when requested, and schedules one slice per owner before the next slice for any owner. Results and per-item errors keep their original positions. Repeated names share a lookup and receive independent copies. Separate requests may observe different commits.

A moved file may keep its attributes on a different shard. After the name requests finish, [the SDK](src/sdk/io/lookup.h) groups all such files by inode owner across the entire `StatMany`, whole-file `PRead` or `MultiPRead` window. Three directory shards pointing to one other inode owner can therefore require just four requests. Each owner receives bounded requests in parallel. A failed frame marks its own items as failed. Check individual statuses even if another frame failed. A point `Stat` and a `StatMany` batch both decode inline bytes in place on the NM and read no external file contents.

Set `Options::max_lookups_per_rpc` before `Client::Open` to limit metadata lookups per owner to 1–256 names or inode IDs. At 128 MiB the default is 256. Try 64 or 128 if point lookup latency rises under concurrent batch traffic. A lookup larger than 128 items runs alone in the owner queue.

Set `Options::max_reads_per_rpc` before `Client::Open` to send 1–256 whole files or ranges per owner request. With a 128 MiB SDK budget, the default of 128 bounds each whole-file reply to 512 KiB of file contents plus framing. A range request also has a separate 1 MiB limit on the sum of requested lengths. Try 256 for larger batches spanning several imports. A window of 256 consecutive 4 KiB files also contains record headers, so it can require two physical reads under the 1 MiB gather limit. For mixed workloads compare point latency as well as throughput. Upgrade owners first or set both SDK limits to 64 while older owners are serving.

When names are available together, pass them to `PRead` in one window. Concurrent `ReadFile` and positioned `PRead` calls on one SDK can also share requests automatically. Reuse an `OpenDir` handle across threads to avoid repeated path walks. The [owner queue](src/server/group.h) can combine up to 16 adjacent requests from either interface for the same parent, even across clients. It never waits for more reads and stops at a mutation, a different parent or an incompatible operation. Each caller receives a separate reply. The NM derives the group size and physical read window from its effective memory budget.

`CreateFiles`, `WriteFiles` and `UnlinkMany` accept up to 64 items and execute in input order on each owner. Two exclusive creates of one name can return success followed by `ALREADY_EXISTS`. A conflicting item leaves independent successes intact.

The [dispatcher](src/components/fanout.cc) shares a limit on extra coroutines across concurrent plans. Every caller participates and joins all its tasks, including after a callback throws. A nested call can finish on its current worker if the helper or stack budget is exhausted. A read queue that cannot start its first lane returns `BUSY` before taking the request. With `Options::batch_parallelism = 0` the SDK automatically chooses up to eight lanes based on available CPUs and the memory budget. Use 1 for serial dispatch or request up to 16, subject to the same budgets. By default the Peer pool covers all admitted callers, shared helpers and token renewal. The Peer membership heartbeat validates routes about every three seconds. Unchanged routes need only a revision acknowledgement. The local snapshot expires after six seconds and misses can request an earlier refresh.

`PRead` returns the inode, name, size and contents for each successful file. A directory yields an individual `INVALID_ARGUMENT`. One wire response holds at most 256 × 4096 data bytes plus headers. A complete 4,096-file result can hold 16 MiB of data plus names and object storage. Both lookup and read batches deduplicate directory ranges. The owner then gathers missing file contents by Blob and physical offset. Mutations use one private copy per touched page, apply input items in order and split the changed ranges once. If a single RPC fails admission for lack of space, that request has changed no page or inode counter. Other requests in the same SDK call can still succeed. A whole-file read larger than 4 KiB returns an individual `REQUEST_TOO_LARGE`.

The [rename planner](src/sdk/io/rename.h) validates all names and both parents before sending any request. A `RenameMany` call accepts up to `kMaxRenameBatch` pairs (65,536). The SDK reserves 1 MiB plus 384 bytes per pair, or 25 MiB at the limit. The caller owns the input strings and the returned results. Requests to one owner carry up to 64 pairs.

* When each pair stays on its owner, different owners can run in parallel. Each owner processes its pairs in input order, including dependencies that span requests.
* When any pair crosses owners, the SDK walks the input in order. With `kNoReplace`, it combines consecutive local pairs on the same owner, including moves between two directories. Each cross-owner pair runs separately through shard zero. In a mixed call, `kReplace` still submits one pair at a time.
* After resolving the two parents the SDK can group moves by name. It needs no file type lookup. When changing parents, a name reused within a group starts a new request so that a directory redirect can finish before a dependent move. For 64 independent files, one cross-owner move followed by 63 moves local to one owner takes two SDK requests without retries. A cross-owner move between two such runs takes three.
* The SDK only redirects a local operation to shard zero after an explicit placement rejection. There is no transaction across pairs. Always inspect both the call status and the per-pair results. A failed request can leave earlier and later requests committed. Reconcile uncertain outcomes before retrying any pair.

A batch has independent outcomes across shards. A transport failure can leave successful writes on other shards. Invalid arguments leave the output unchanged. For accepted input the returned vector identifies which operations need reconciliation. Check `OUTCOME_UNKNOWN` through lookup and content checks before retrying. A conflicting later writer can make reconciliation ambiguous. The protocol has no exactly-once replay.

### Reading multiple ranges

Use `MultiPRead` for shuffled training samples and sequential windows. Each result has its own status, inode, full file size and binary data. At EOF a successful read can be short or empty. Directories return `INVALID_ARGUMENT` and missing files return `NOT_FOUND`. Check the call status and the individual results.

```cpp
std::vector<neofs::sdk::BatchResult> spans;
auto status = sdk.MultiPRead(parent, {{"part-00", 128, 4096}, {"part-01", 0, 8192},
                                     {"part-00", 128, 4096}}, spans);
```

The [SDK](src/sdk/io/ranges.h) combines identical name, offset and length triples. It sends up to `max_reads_per_rpc` ranges and 1 MiB of requested data per RPC. It groups reads of moved files by the original inode owner. A single window may observe different versions across RPCs. Use a leased file handle with `PRead` when a range must follow an opened inode across unlink or replacement.

### Asynchronous data reads

Use the [WEKA native client](https://docs.weka.io/weka-system-overview/weka-client-and-mount-modes) as a reference for the POSIX file model. NeoFS exposes a C++ API. Positioned reads use a byte offset and return a short result at EOF. Whole-file windows, multi-file ranges and futures are NeoFS extensions.

```cpp
// images is a DirectoryHandle returned by OpenDir.
auto sample = sdk.ReadFileAsync(images, "label");
auto header = sdk.PReadAsync(images, "part-00", 0, 4096);
auto files = sdk.PReadAsync(images, {"a", "b"}, neofs::sdk::ReadOrder::kDirectoryHash);
auto slices = sdk.MultiPReadAsync(images, {{"part-00", 4096, 8192}, {"part-01", 0, 4096}});

// Submit independent requests first. Inspect both the call and every item.
auto label = sample.get();
auto prefix = header.get();
auto small = files.get();
auto parts = slices.get();
for (const auto& row : parts.rows) {
  if (row.status.ok()) {
    // row.data contains the requested bytes. row.entry.size is the full file size.
  }
}
```

Single reads return `std::future<ReadResult>` with `status` and `data`. Batch reads return `std::future<ReadBatchResult>` with `status` and `rows`. An invalid request, an unopened SDK or a full queue can return an already completed error. If dispatch fails, check successful rows before retrying the failed items. Inputs can be released after submission. Destroying the SDK drains admitted work. Results can outlive the SDK. Dropping a future does not cancel the operation.

An isolated synchronous name read runs on its caller. The [SDK read queue](src/sdk/io/read_queue.cc) groups overlapping name reads that have the same parent, operation and scheduling key. The queue examines at most four times `max_reads_per_rpc` pending jobs for a group. It skips other scheduling keys while preserving selection order within each key. A group shares a path walk, if needed. A single slice of distinct names can go directly to one owner. Duplicate names and multi-slice requests use the full batch planner. A [batch index](src/components/batch_index.h) stores input positions and compares the original names on collisions. Range deduplication also compares the offset and length. Only pending jobs can join and there is no timer. A new group resolves paths again so it can observe replaced directories.

`PReadAsync(FileHandle, offset, length)` checks the local Extent index before contacting the inode owner. Submit multiple reads before waiting on their futures to allow [the queue](src/sdk/io/read_queue.cc) to group pending reads for the same shard. A group takes at most `max_reads_per_rpc` items (128 at 128 MiB, maximum 256) and 1 MiB of requested data. It adds no batching timer. Set the limit to 1 to send individual requests. On a cache miss an isolated `PRead(FileHandle, ...)` goes directly to the owner. Concurrent blocking reads up to 4 KiB can share a range request. Larger blocking reads and configurations with a single queue slot or one read per RPC bypass this grouping. The owner decodes the same inode once per group and checks every lease token independently.

[Data reads](src/sdk/io/data_reader.cc) merge overlapping extents and adjacent records before assigning work to the shared dispatcher. A Blob request carries up to 128 distinct ranges. Independent windows can run concurrently, including on the same Blob. A single merged scatter list runs directly in the existing Photon coroutine. Individual reads and parallel windows use Blob completion callbacks. A retired address can trigger a fresh lookup only after all readers finish. An integrity failure fails the read.

The SDK checks the owner's advertised capability in its cached topology. It uses individual asynchronous reads with older owners, including after a route change. Invalid replies fail with `PROTOCOL_ERROR`. Each range carries its own inode and lease token. A closed or expired token fails only its own read, even if another token for the same inode succeeds. Keep the lease valid through completion. Wait for a dependent read before closing its handle or issuing a conflicting write. Requests can finish in any order.

| SDK option | Default | Effect |
| --- | --- | --- |
| `async_read_depth` | automatic | 1–4,096 queued and running submissions, including overlapping synchronous point reads. Explicit windows consume one submission each. |
| `async_read_workers` | 0 | Grow on demand. At up to four logical cores, automatic sizing targets one reader per 64 slots or the configured RPC width if smaller, with a minimum target of two readers. Larger CPU budgets also target one reader per 16 slots up to the smaller of 16 and the Blob IO worker count. A deep queue or a narrow RPC limit can raise this to two readers per IO worker. The runtime reserves capacity for other operations. Explicit 1–32 remains bounded by call slots, queue depth, CS RPCs and shared task slots. |

With at least four readers, an asynchronous handle read of up to 4 KiB can lead a group of 16–32 requests, subject to the smaller `max_reads_per_rpc` limit. The target uses the queue depth divided by the reader count. The SDK dispatches available work immediately. See `small-handle-batch` in the effective configuration and `kytestore_neofs_sdk_small_handle_batch_limit` in metrics. A group led by a blocking caller, a larger read or a named lookup retains its usual limits.

Concurrent blocking reads by name and eligible handle reads use the asynchronous read queue. Each blocking caller waits on its own stack. For a named point read led by a blocking caller, the read coroutine waits for its own peer completion. For queued handle reads and groups led by asynchronous callers, an owner-local group can [suspend](src/components/batch_queue.h) while the Blob SDK receives the reply. The worker can dispatch another group or process a completed response. Queued and suspended reads retain their admission credits. The [read window](src/sdk/rpc/read_rpc.cc) overlaps independent slices of a larger request using native `PeerConnection::CallAsync`. The SDK hands each receive buffer to the decoder by ownership transfer. Responses can arrive in any order. Each submitted batch returns rows in input order, including partial failures. On Photon, path lookups and route retries also yield while waiting. A first Blob open has one leader per cached entry. Other readers wait for its result without blocking the worker. An exclusive-handle read still waits for earlier writes to publish.

The queue also caps estimated input memory at one eighth of the foreground budget. Saturation returns `BUSY`. Drain existing requests before retrying. Consume completed futures promptly because the application owns their results. The ordinary per-operation limits still apply during execution.

On a multi-shard filesystem, the [scheduler](src/components/batch_queue.h) reserves the last available group slot for a different scheduling key when at least two slots are available. A directory handle or a name under the root lets the SDK compute the target shard locally. Unresolved paths and explicit windows spanning several shards share a separate key. An operation can still wait on a failed inode owner after a redirect. A single worker waiting on a path walk or a multi-owner batch can delay other jobs. Use handles and independent requests for unrelated shards when progress during an outage matters.

Inspect `GetClientStats().grouped_reads`, `read_groups` and `queue_rejected` to distinguish SDK aggregation from owner-side grouping. `peer_rpcs` counts actual calls, including path walks, redirects and retries. `async_peer_rpcs` counts the subset admitted by the asynchronous Peer client.

### Ingesting files

Both `IngestFiles` overloads exclusively create files under one existing parent. A window accepts 1–4,096 distinct names. Multiple callers can share one SDK. A striped parent spreads work across owners. The SDK computes placement locally and sends each owner its own requests without a preliminary lookup for each file.

#### From local files

```cpp
std::vector<std::string> paths{"/data/train/part-00", "/data/train/part-01"};
std::vector<neofs::sdk::BatchResult> results;
neofs::sdk::IngestOptions options;
options.rpc_buffer_bytes = 4u << 20;
options.max_files_per_rpc = 256;
auto status = sdk.IngestFiles(parent, paths, results, options);
for (size_t i = 0; i < results.size(); ++i) {
  const auto& r = results[i];
  if (r.status.ok()) {
    std::printf("%s inode=%llu\n", r.entry.name.c_str(), static_cast<unsigned long long>(r.entry.inode));
  } else {
    std::fprintf(stderr, "%s status=%d\n", paths[i].c_str(), r.status.code);
  }
}
if (!status.ok()) std::fprintf(stderr, "ingest status=%d\n", status.code);
```

The [local reader](src/sdk/io/local_file.cc) takes the basename of each regular file. Paths can be relative or absolute. A missing file, directory, final symlink, invalid name or duplicate basename rejects the window before dispatch. Keep paths and contents stable until return. The reader checks identity, size and change times around reads, including the identity of empty files. It holds at most one descriptor per active thread. A detected change, open error or short read during dispatch fails that item. These checks cannot provide a snapshot of a concurrently changing local filesystem.

#### From callbacks

```cpp
std::vector<neofs::sdk::FileSource> sources{
    {"part-02", 8ull << 20,
     [](uint64_t offset, uint32_t count, std::string& out) -> neofs::sdk::Status {
       out.assign(count, static_cast<char>(offset >> 18));
       return {};
     }},
    {"empty", 0, {}}};
std::vector<neofs::sdk::BatchResult> completed;
auto status = sdk.IngestFiles(parent, sources, completed);
```

Each source declares a name and exact byte count. A nonempty source needs a reader. The [sender](src/sdk/io/source.h) asks for at most 256 KiB per callback, in increasing offset order within each file. The submitting thread supplies input, including local file reads. Different files can upload concurrently. A slow input callback can delay other files in the same invocation. Fill the supplied reusable string with exactly the requested bytes and keep the source stable until return. An exception or wrong length yields `IO_ERROR` for that file. An explicit callback error reaches the corresponding result. Empty files require no callback.

#### Selecting batch sizes

The two per-file limits are independent. Both include the boundary and take byte counts. The CLI accepts either the hyphenated flags below or `--rpc_merge_filesize_upper_limit` and `--inlined_filesize_upper_limit`. This naming change keeps the v4 superblock layout. Existing filesystems retain their RPC merge limit. Set the inline limit at owner startup.

A 4 KiB file fits a merged request and uses one Data Blob record at the default limits. With a 128 MiB SDK budget, the 256-file limit caps one such request at 1 MiB of file contents, even with a 4 MiB payload budget. A file of exactly 1 KiB fits in its inode. The directory entry holds the inode ID in either case.

| Control | Default | Effect |
| --- | --- | --- |
| `mkfs --rpc-merge-filesize-upper-limit` | 256 KiB | Inclusive, persistent threshold. The SDK reads `FilesystemInfo::rpc_merge_filesize_upper_limit` at open. At 128 MiB, up to 16 files of this size fit in the default payload. |
| `IngestOptions::rpc_buffer_bytes` | automatic | Per-call payload budget from 256 KiB through 4 MiB. Framing and names are extra. The SDK allocates for actual contents. |
| `IngestOptions::max_files_per_rpc` | automatic | Per-call limit from 1 through 256. Bounds editing work even for tiny or empty files. |
| `Options::batch_parallelism` | Automatic | Up to eight lanes including the caller by default, bounded by CPU and memory. Set 1–16 to tune a shared SDK. |
| NM `--inlined-filesize-upper-limit` | 1 KiB | Controls inode placement independently of request packing. Set 0–1024. |
| NM commit items and bytes | Automatic, up to 512 and 4 MiB | Combine queued create batches for the same directory on one owner. A single request can exceed a lower target. |

For throughput, start with 1,024–4,096 file names per call. For example, 1,024 files of 4 KiB on one owner fit in four full requests. Each additional owner can have a partial final request. Reduce the byte budget if callers compete for memory or other clients need shorter queue waits. A lower file-count limit helps bound work for cold, scattered directory edits. Measure `create_rpcs`, data and metadata Syncs and latency with the [benchmark](bench/README.md).

The [planner](src/sdk/io/batch.h) rejects duplicates before dispatch and sorts each owner's inputs by directory hash and full name. It separates large files before packing small files so a large input cannot fragment a run of small ones. The SDK packs a local batch, removes any item whose input read failed and sends external file content directly through the Blob SDK. It checks each name and stages the directory, inode and data addresses together. Inline files need no Data Blob append. Non-inline files share a packed Data Blob append when the active segment has room. The SDK syncs each Data Blob before the NM publishes metadata. The 4 KiB whole-file limit still applies to `CreateFiles`, the complete-file overload of `PRead` and `WriteFiles`.

Files above the smaller of the RPC merge file size limit and the call's byte budget use individual uploads. The SDK gathers up to 16 consecutive 256 KiB callback reads into one frame. The limit is the request budget rounded down to a multiple of 256 KiB, up to 4 MiB. Only the final frame may have a shorter last range. Test segments below 1 MiB use 256 KiB frames. Segments below 4 MiB and owners without the large upload capability otherwise cap frames at 1 MiB. The SDK checks the cached owner again before sending a large frame. If ownership changes to an older server while a frame is being filled, an oversized frame returns `UNSUPPORTED` before dispatch.

A single upload waits for the acknowledgement of each frame before starting the next one. Other files may progress concurrently. Larger frames reduce the number of places where another file can interrupt a continuous write. Use a lower `rpc_buffer_bytes` to bound per-worker memory, reduce time between acknowledgements or allow other writers more frequent turns.

For multi-frame uploads the [owner](src/index/direct.cc) binds a hidden inode to the parent, name and declared size. Each acknowledged nonfinal prefix extends its lease by 60 seconds. The final edit checks name availability again before publishing the complete file. A competing create can win. The original live SDK can continue after owner recovery if the acknowledged prefix and binding survive. A lost producer cannot resume by name. An expired upload is reclaimed by inode even after name reuse.

#### Recovering an interrupted ingest

Pass a fresh result vector. Validation and local admission failures leave it unchanged. The SDK waits for all dispatched slices and reports the first failed slice in plan order. A successful call can still have rejected files. No other slice rolls back. A gap can occur anywhere in the original input.

| Observation | Action |
| --- | --- |
| Fresh result vector is still empty | No dispatch. Fix the input or reduce concurrency on local `BUSY`. |
| Item is `OK` | Keep its inode and skip it when resuming. |
| Item is `OUTCOME_UNKNOWN` or the client exited before saving results | Check the original parent and verify contents with `PRead` or `MultiPRead` for larger files. An interrupted Sync can leave all or none of a request's successful creates visible. |
| Item is `ALREADY_EXISTS` | Verify the existing file against the expected contents and identity. Report conflicts. |
| Confirmed missing file | Resubmit only the missing files after the owner recovers. A failed read or an unavailable parent cannot confirm absence. |

Keep the input manifest outside the SDK for crash recovery. The SDK has no durable job cursor or exactly-once operation ID. Coordinate with other writers before reconciling a mutable directory. For atomic publication on one shard, ingest under a private ordinary directory, verify the results, then rename that directory to its final unused name. Readers should open only the published name.

### Removing many files

For a known set of independent files, group names by parent and `ShardFor`. Within each group, sort by `DirectoryHash(name)` and then by the original name **before** dividing the work into batches of at most 64 for `UnlinkMany`. Nearby names can share one directory page rewrite. Sorting an already formed batch cannot reduce the number of pages it touches. Keep the original positions to map results back to the caller.

When clearing a directory with no concurrent changes, use the order returned by `ListFiles` or `ListShard` directly. Request up to 512 entries, save the continuation, and delete the regular files in groups of 64. Check each result before advancing. The listing is not a snapshot. A concurrent rename or replacement can change which file a name refers to. Coordinate with writers before using this procedure to empty a directory.

## Storage and publication

Each shard on an NM has one [filesystem instance](src/index/filesystem.cc), FIFO, KyteTree and data log. Multiple directories use the same shard logs. No directory reserves a private set of Blobs. The formatted shard count and directory widths are fixed. Only the index pages split as entries arrive.

| Index | Ordered key | Contents |
| --- | --- | --- |
| Directory | parent inode, reversed name hash, complete name | Stable child inode and directory flag. Full-name comparison resolves hash collisions. Order is independent of locale. |
| Inode | home inode ID | Logical size, regular-file link count and either inline bytes or the first extent if block zero is allocated. |
| Extent | inode ID, first logical 4 KiB block | Data Blob ID, first payload offset and logical byte length. Unmapped bytes read as zero. |
| Data catalog | Blob ID | Committed end and exact referenced bytes, including record headers. |
| Parent links | directory inode | Parent when the name lives outside its home shard. |
| Transactions and open files | role or inode and token | Last decision, participant marker and handle expiration. |

[Tables](src/index/tables.cc) stages all domains in a single [KyteTree](../../src/core/kytetree/README.md) batch. The [NM adapter](src/storage/tree/index.cc) stores allocator and usage counters with the rows. Directory bindings also update a small directory-only index. Non-home owners maintain counts of local names under striped directories. [Recovery](src/storage/tree/recovery.cc) can restore parent links and populated stripes without enumerating every file or contacting the directory home. An empty stripe requires a fresh confirmation.

The shard FIFO drives the tree on the existing Blob SDK runtime. Each operation sees its private changes and the preceding successful operations in the group. Preview and rejected edits have no effect on the group. After all Data Blob receipts succeed, [commit](src/storage/commit.cc) appends one WAL frame and synchronizes the Meta Blob. A lost receipt requires recovery. Reopening validates the published head, replays the durable suffix, reconstructs the data catalog and acquires a fresh append target before serving requests.

The [WAL writer](src/server/wal.cc) handles deferred SDK publications. It posts one coroutine per active commit and leaves no waiting task on an idle shard. While one frame is in flight, the FIFO can stage the next compatible prefix on its private root. Only the current frame may advance the durable head. Reads, maintenance, token changes, ordinary writes, transactions and pressure checkpoints retain their serial barriers. A failed frame invalidates the following private edits. The NM returns an unknown outcome for affected requests and either reopens from confirmed storage or stops serving the shard.

The [shared budget](src/server/wal_budget.h) charges 8 KiB per outstanding publication plus 1 KiB per block for descriptors, edit buffers and WAL work. The estimate excludes the Blob and Peer transport buffers. It limits total admitted work across all preferred and takeover shards to 1/64 of effective memory. Waiting for space suspends the request before it takes the shard mutex. The target per group is one block per 32 KiB of that limit, clamped to 256–4,096 blocks. A single request always stays intact. Small experimental segments keep the smaller group target. Groups also respect the existing payload limit, 16-request ceiling and one receipt per stream.

Check `nm_publish_wal_groups`, `nm_publish_overlap_groups`, `nm_publish_overlap_requests` and `nm_publish_discarded_requests` together with `nm_wal_queue_limit_bytes`, `nm_wal_queue_used_bytes`, `nm_wal_queue_peak_bytes` and `nm_wal_queue_waits`. The [NM benchmark](bench/nm/README.md) explains how to isolate the impact of the publication width and the page cache.

Names use an ODH-style hash order. Numeric keys use big-endian components, keeping an inode's offsets together. The [resident directory](../../src/core/kytetree/index/directory.h) maps lower bounds to base pages and newer deltas. A normal name in the creating shard needs one SDK-to-owner RPC. A moved regular file can add a second RPC to the inode home. Lists and lookups group foreign attributes by inode home up to `Options::max_lookups_per_rpc`. Whole-file reads use `Options::max_reads_per_rpc` on both hops. Range reads keep their 64-item limit.

### File contents and reads

Blob protects the superblock, metadata and file contents with its storage CRC. KyteTree also checksums its own frames. Data Blob records have no additional payload CRC. It still checks format versions, bounds, identities, references and lengths. A Blob `CRC_FAILED` is an error and cannot be treated as a missing file or a successful GC copy. Changes made before Blob computes its CRC, including a wrong source buffer, require application-level verification when end-to-end integrity matters.

Files up to `--inlined-filesize-upper-limit` at creation live in their inode page. A larger file uses immutable [Data Blob records](src/storage/data.cc). Each record holds up to 4 KiB and has a 24-byte [reverse pointer](src/format/back_pointer.h) with format magic, inode and logical block. Ordinary records carry their length. Replayable records always contain 4 KiB and use the length field and spare bits for the exclusive grant. A 256 KiB write has 64 headers totaling 1,536 bytes. The fixed stride keeps a single block independently readable, reclaimable and replayable. A partial overwrite reads at most two boundary blocks. A full-block replacement needs no old data read.

The [extent index](src/index/extent_index.cc) stores one [mapping](src/index/extent.h) per contiguous range. The key supplies the first logical block. The value encodes the 16-byte Blob ID, an 8-byte offset to the first payload and a variable-length integer for logical bytes. Every block except the last must be full. The first range lives in the inode if it covers block zero. A contiguous 2 MiB file then needs one mapping for 512 blocks, including when it arrived in separate appends.

On insert the owner checks both neighbors, including adjacent pages. A join requires the same inode and Blob, consecutive logical blocks, a full preceding block and consecutive physical records including their headers. Interleaved writes, holes and Blob rotation can leave separate ranges. An overwrite preserves references to untouched prefixes and suffixes. The owner publishes changed page boundaries, the inode and Blob usage together. Truncation releases the removed ranges synchronously. Its work depends on the number of affected mappings.

For a random read at byte offset `x`, the owner computes `block = x / 4096`. It first checks the inode range. Otherwise it finds the greatest start at or below the block for this inode. The tree can continue into a previous leaf when the current interval contains only tombstones or larger keys. It verifies coverage, including a short last block, before returning the mapping or bytes. For a covered byte the Data Blob offset is

```text
first_payload_offset + (block - first_block) * (4096 + 24) + (x % 4096)
```

A read spanning multiple blocks reuses that mapping until the end of the range. Logical byte counts exclude reverse pointers. The Data catalog includes them. The [extent tests](tests/extent_index.cc) cover joins across page boundaries, interleaved files, partial overwrites, sparse reads, GC and restart.

A [range gather](src/index/ranges.cc) shares the same FIFO and handle checks as a single read. The NM combines up to 16 adjacent queued requests of the same kind within 1 MiB of requested bytes. Multiple `MultiPRead` frames can share lookups for up to 256 ranges. Each caller still receives a separate reply. A writer, a different directory or a change of addressing mode ends the group. Each point lookup decodes only selected rows of a compact page. Long scans reuse whole decoded extent leaves. Different read protocols use separate FIFO groups.

### Direct reads from Data Blobs

The SDK checks the inode owner's advertised capabilities on its cached Peer route. Both sides enable direct reads automatically when they support the new frames. A capable owner checks the file handle or resolves the name, clips the read at EOF and looks up the extents. It returns inline data in the reply. For external data, even on an NM cache hit, it supplies immutable Blob IDs, offsets, lengths and positions in the result. Clients must be able to reach the ChunkServers. No extra daemon or configuration is required.

```text
SDK                    NeoFS metaserver                     ChunkServers
 |---- read ranges ----->|                                       |
 |                       | check tokens, resolve file offsets    |
 |<--- bytes or map -----|                                       |
 |---- Blob SDK PRead or MultiPRead for mapped ranges ---------->|
 |<--- file bytes -----------------------------------------------|
 | assemble rows and holes in caller order                       |
```

The [SDK reader](src/sdk/io/data_reader.cc) checks the map against the mounted cluster, namespace, segment bounds and requested rows. It merges duplicate, overlapping and adjacent records and reads independent Blobs in parallel within the existing SDK budget. It retains a bounded set of read-only Blob handles. Direct reads bypass the owner's content cache on a miss.

#### Reader tokens and cached Extents

By default the [SDK index](src/sdk/io/extent_cache.cc) caches mappings for positioned reads, including asynchronous and multi-range reads. It stores Blob IDs, contiguous ranges and the inode attributes needed for batch replies. File contents still come from the Blob SDK. When every slice of a batch has a cached mapping and fits in the available lanes, [the SDK](src/sdk/rpc/read_rpc.cc) uses idle workers to fetch them in parallel. The caller receives results and errors in plan order. The limit defaults to one eighth of the effective SDK memory budget after host limits. An 8 GiB client can retain up to 1 GiB of mappings by default. The index allocates space on demand.

Each file identity has one slot in a segmented LRU. Name lookups use the parent and component. Handle lookups use the inode and its open token. The shard owner and its metadata head bound the lifetime of both keys. The ordered index groups all open tokens for one inode together. Only path entries store name bytes. A new revision replaces the previous mapping in the same slot. A single range lives inline. Fragmented files use a [sorted interval index](src/components/interval_index.h) with 24 bytes per allocated range slot. Each index leaf holds up to 128 ranges. A range can span many 4 KiB blocks. Ranges coalesce only when their logical blocks and physical records in the same Blob agree. The byte count includes allocated slots, file keys, batch attributes and eviction nodes. Allocator overhead and transient request buffers are outside this counter.

Each independent open has its own cached mapping. `Dup` shares the original mapping. Closing the last duplicate or receiving a definitive owner rejection of the reader pin releases those cached Extents. A late read reply cannot refill them. If the application abandons a descriptor, queued writes retain the registration until they finish. The SDK also checks the local lease deadline on every handle hit and fill.

Set `Options::extent_cache_capacity_bytes` to change the limit for the entire SDK. The following configuration allows a 2 GiB index within an 8 GiB client.

```cpp
neofs::sdk::Options options;
options.coordinator_endpoints = "127.0.0.1:9000";
options.resources = {4, 8ull << 30};
options.extent_cache_capacity_bytes = 2ull << 30;
```

Zero selects automatic sizing. A larger allocation reduces the budgets for foreground requests, the queue and Blob IO proportionally. Leave at least 56 MiB for these budgets and runtime state. An oversized request fails with `INVALID_ARGUMENT` before connecting. A smaller limit preserves the default IO settings. `GetClientStats().settings.extent_cache_capacity_bytes` gives the effective ceiling and `GetClientStats().extent_cache_bytes` gives current usage. C applications can pass a byte limit to `neofs_open_with_extent_cache(&options, capacity_bytes, &client)` and query `neofs_get_extent_cache_stats`. Ordinary `neofs_open` selects automatic sizing.

Disable reuse with `Options::cache_extents = false` or `neofs_options_t.cache_extents = 0` for workloads that need the owner to check each positioned read. Disabling reuse takes precedence over a configured capacity. The native and HDFS adapters share the same SDK setting.

```text
SDK                           NM for shard S                 ChunkServers
 |-- SyncTokens or RenewFile -->|                                 |
 |<-- owner revision for S -----|                                 |
 |-- PRead on index miss ------>|                                 |
 |<-- contiguous block run -----|                                 |
 |-- Blob PRead / MultiPRead ------------------------------------>|
 |-- next PRead in same run, directly to Blob -------------------->|
 |-- periodic SDK heartbeat --->|                                 |
 |<-- revision + changed inodes-|                                 |
 | drop handles for those files, or all of S on a history gap      |
```

The [SDK heartbeat](src/sdk/lease/client_tokens.cc) polls active shards about once per second and stops polling after ten idle seconds. If the SDK loses a grant during an active scan, a subsequent read can advance the next background poll once at least 100 ms have passed since the last successful attempt started. The SDK coalesces requests for the same shard. A failed heartbeat keeps the normal polling interval. A missing block within a valid grant does not accelerate renewal. When a batch of open tokens is due it can carry the reader refresh. The mapping proof is separate from the open pin. The NM keeps no subscriber list and performs no write for a mapping poll alone. It returns the last relevant committed metadata head and offset under the same FIFO as writes, GC and lease recovery. Reopening the owner publishes a new head. Renewing an unchanged open description does not revoke readers. Only a successful heartbeat can extend the deadline.

When both peers support targeted invalidation, the SDK includes its previous revision on renewal. A positioned read that already needs an NM lookup can request the same information using its previous offset. The SDK checks the returned head, offset and starting point before applying a change list. It can use a newer mapping immediately within the existing deadline. A lookup alone cannot renew it. Neither path adds an RPC.

* A successful write, append or truncation through a handle invalidates all locally cached open tokens for that inode, including opens through hard links. A deferred write invalidates at local acknowledgement and again at publication. The [NM](src/server/reader_history.h) records each distinct changed inode at its last committed offset. Other SDKs learn about those changes on a heartbeat or an intervening lookup. Handles for other files keep their mappings. Name-based entries and in-flight fills are fenced together on edits.
* When [GC](src/gc/cleaner.cc) relocates live data, the NM reports the inodes whose forward addresses changed after the journal commit. Open handles to unrelated files keep their cached mappings while the metadata head stays the same. A checkpoint that replaces the head invalidates the shard.
* The NM retains up to 128 distinct changed inodes per shard in a 2 KiB array allocated on first use. Repeated writes to one file use one slot. If the interval is incomplete, the owner sends only the new revision. The SDK then discards the shard's mappings. A miss without complete history suspends reuse until the next heartbeat. Peers without the extension use the original shard-wide revision check.
* A failed Data Blob read evicts the participating handles still mapped to that source. A delayed failure cannot discard a replacement on another Blob. A retired source permits one owner lookup for the entire request. Integrity errors still reach the caller.

The SDK checks the locally cached CO owner on every lookup. A changed owner or metadata head, a failed poll, or three seconds without fresh proof invalidates the shard. Unknown edit outcomes and operations without a complete set of affected inodes also use shard-wide invalidation. A coordinated cross-shard file edit drops all local authorizations. Late lookup and heartbeat completions cannot restore an invalidated generation. The index can cover one read with multiple runs in different Blobs when every logical block is present in the same file revision. The SDK checks the open token for each handle and keeps each run's physical address separate. Holes, inline data, short final blocks and incomplete batches go back to NM. Data headers are skipped at every block boundary. Handles without an active local renewal registration use the owner.

`GetClientStats()` reports `extent_cache_hits`, `extent_cache_misses`, `extent_cache_bytes`, `extent_invalidations`, `token_heartbeats`, `token_renewal_batches` and `token_failures`. Counts for an incomplete batch include all ranges submitted to the owner. Foreground `peer_rpcs` exclude background renewals. `extent_invalidations` counts discarded shard grants. Removing individual handles leaves that counter unchanged.

Published Data Blob addresses are immutable. An overlapping overwrite or truncate can leave the original bytes readable and the read can finish against the mapping selected by the owner. Readers on a different SDK can still observe the previous version until their next successful refresh or local token expiry. Synchronize competing readers and writers explicitly if a workload requires immediate visibility. A Reader token cannot authorize a write. A successful Blob checksum alone says nothing about the current file version. There is no snapshot across separate RPCs or shards.

If GC retires a Blob before open (`NOT_FOUND`) or after open (`CHUNK_DELETED`), discards a cached range (`RANGE_DISCARDED`), or a range is short, the SDK drains pending reads, discards the entire owner reply and requests fresh locations once with the original handle or name. The SDK reads the new locations directly from CS and returns an error if those locations also retire. This also rechecks an expired handle. The SDK and NM use the same 1,500 ms Blob read timeout per attempt. Transport timeouts and unavailability permit two retries at the same immutable address. A plain `BUSY` from a Blob read can occur while CS protects a chunk during Trim. It uses the same retry budget, yielding for 8 ms and 16 ms. A persistent `BUSY` reaches the caller. A persistent integrity or protocol error fails the read. The ordinary [owner reader](src/storage/content.cc) remains available for older peers, and internal operations. It keeps at most `segments` idle readers in LRU order.

### Memory accounting

Each owner reserves one eighth of the configured page budget for [immutable Data Blob reads](src/storage/content_cache.h), with at least one 8 KiB page when caching is enabled. KyteTree shares the rest between dirty images and its clean page cache. The dirty working set has a 64 KiB floor. A single admitted batch may exceed this floor temporarily. The owner checkpoints oversized batches before returning. With `--cache-pages=0`, clean page and file contents are discarded.

The retained page budget excludes routing entries, [Folly parent links](src/index/parents.h), writer and peer state, active read views, private edits, replay buffers and checkpoint workspace. Leave process memory for these allocations. A checkpoint serializes the full routing directory. Its directory and segment map must fit in one Meta Blob.

### Ordered commits

The [SDK writer](src/sdk/io/data_writer.cc) owns a FIFO per active shard. It reuses a Data Blob granted to its Peer identity and the Blob SDK append handle for that Blob. A file handle carries a separate durable writer token. The data lease alone cannot authorize a change to an inode. Path-based positioned writes, appends and non-inline single-file replacements open a temporary writer and close it after the operation. Keep an open handle for repeated IO.

```text
SDK                       NM owner                  MS                    CS
 |-- OpenFile ------------->|                        |                     |
 |<-- inode, writer token --|                        |                     |
 |-- AllocateData --------->|-- refill on miss ----->|                     |
 |<-- private segment ------|                        |                     |
 |-- Blob SDK append with reverse pointers ------------------------------->|
 |<-- replica acknowledgments ---------------------------------------------|
 |-- SyncBlobMeta ---------------------------------->|                     |
 |<-- confirmed length ------------------------------|                     |
 |-- PublishData ---------->|-- StatBlob ----------->|                     |
 |                          | check grant, offsets, token and old mappings |
 |                          | stage locations and retire old records       |
 |                          | commit and sync the Meta Blob                |
 |<-- committed result -----|                        |                     |
```

The diagram shows a full publication. An [eligible PWrite](#direct-writes-and-publication) can return at the replica acknowledgement and share the remaining steps across several appends. A sync or close waits for any outstanding publication. Up to 64 queued single-block writes on the same shard can share an append, a sync and a publication. The leader never waits to fill a group. Overwrites of the same block in the same inode start a new group. An append or partial write first requests the EOF and boundary mappings with `InspectData`. The SDK reads any old blocks directly, applies overlapping writes in input order and sends the old addresses with the new locations. The owner checks them again before publication. An inline prefix can require a second plan when a sparse overwrite first moves it out of the inode.

[Publication](src/index/direct.cc) validates the sender and the exact MS-confirmed prefix of each segment, including mid-batch rollover. The owner checks the token at publication and returns success after the metadata commit and ownership check. A stale grant that failed before commit permits a fresh allocation. A lost commit reply returns `OUTCOME_UNKNOWN`. Reconcile the file before retrying an append. A failed close cannot undo a committed write. Expired or superseded writer tokens cannot publish new data.

`WriteFiles` resolves names in one batch per shard and rechecks the inode bindings and writer exclusion at commit. Only the last value for a repeated destination survives. Local results share one edit. Moved files on other owners require separate edits. `CreateFiles` and `IngestFiles` reserve inode numbers for reverse pointers. A rejected name consumes no live data space. The catalog counts the bytes of rejected records as garbage. Tiny inline content remains part of the metadata protocol. The SDK and NM must both support direct publication.

The [NM write group](src/storage/write_group.h) still handles internal copies, cleaning and older incoming payload frames. The owner protects active SDK streams from normal GC and a head sweep. A release, idle expiry after 60 seconds or a forced collection can end the grant. Reopening the shard invalidates all volatile stream grants. Committed mappings and file tokens recover from the journal.

### Segment cleaning and recovery

Both streams use three-replica Blobs under `neofs.shard.<id>.segment.<fence>.<serial>`. Data names end in `.data`. Only an NM with a live ownership lease can publish the shard head. The [storage adapter](src/storage/tree/store.cc) writes immutable page Blobs, synchronizes a fresh head containing their mapping and the tree manifest, then publishes it with the existing shard lease. The WAL follows the manifest. A [checkpoint](../../src/core/kytetree/maintenance/checkpoint.cc) can retain both base and delta pages. An unused generation can remain reachable until the next publication. The Data catalog participates in the same checkpoint. After confirmed publication the [Blob backend](src/storage/blob.cc) sweeps unreachable older objects in its own prefix. On an ambiguous publication the owner leaves the old objects in place. A failed unlink is retried by a later sweep.

The [Data cleaner](src/gc/cleaner.cc) tracks exact live record bytes. Overwrites update addresses and accounting together. On the last unlink or replacement, a file protected by ordinary readers gets one durable [orphan marker](src/index/unlink.cc) in the same edit. A coordinated removal of the last link to a regular file also includes this marker so preparation and application have the same footprint. After replay, the owner can protect previous mappings for [3 seconds](src/lease/readers.h). The marker delays reclamation and grants no file access.

[Maintenance](src/index/handles.cc) removes the marker when reader protection ends. Other durable pins still retain the inode. If the marker is the final protection, that edit releases files up to 4 KiB and queues larger files for retirement. For a final unlink or durable close with no such marker, the immediate limit is 1 MiB. Each subsequent maintenance turn releases up to 256 whole extents across at most 64 Data Blobs. If the WAL edit would exceed its budget, the owner retries with a smaller batch. The same edit removes the mappings and updates live bytes. The final edit also removes the inode and its queue entry.

The cleaner checks the current mapping before relocating a record. If the inode has no links and is queued for retirement, the cleaner leaves the Blob intact and revisits it after the mappings change. Open handles and unfinished uploads can also have zero links. They remain eligible for normal relocation while they have no retirement entry.

With automatic GC enabled, a sustained unlink backlog gives the Data cleaner one turn after 16 release edits. The next pending turn waits 2 ms on an idle owner or 20 ms after queue contention. A restart resumes from the surviving mappings, independent of reuse of the original name.

* A completely dead Blob needs no payload read. Up to 32 can be removed in one catalog edit. Ordinary relocation needs at least 25% garbage after subtracting confirmed holes. Among candidates in a scan window, the owner favors the highest reclaimed bytes per byte of IO. An unchanged idle pass avoids further catalog scans until a new release.
* For a partially live Data Blob, GC first tries `DiscardBlob` when at least 4 MiB of new garbage is covered by complete runs of 4 MiB or more. Runs include record headers. An SDK writing grant excludes the Blob. The owner closes its own append handle, records the sparse format in the usage row and checkpoints the exact gaps. The next maintenance turn checks ownership and coverage again, then submits only the checkpointed ranges. It leaves the surviving offsets and Blob EOF unchanged.
* An acknowledged discard reduces the stored-byte estimate. Any later release can extend or merge a gap. Gaps of at least 4 MiB stay in the bounded catalog even if an RPC result is lost. A restart can resubmit their union safely. MS ignores ranges it already recorded, schedules physical work and rounds inward to complete reclaimable clusters. A request exceeding MS limits falls back to ordinary relocation. Missing or small hints never authorize a discard.
* A growing, partially live foreground Blob of at least 256 KiB gets three seconds after its last observed growth. New appends can defer it further until rotation. Fully dead Blobs and forced collection bypass this delay. Only one growing Blob per owner is eligible for deferral.
* The usage row remembers up to 64 disjoint invalidated ranges. At most four of these can be smaller than 64 KiB, limiting the metadata cost of sparse overwrites. Clean segments have no range payload. The owner can skip these record-aligned gaps. Forgotten gaps still go through normal forward-address checks. Each FIFO turn handles at most 128 records with a read window of 527,360 bytes including headers. The [window decoder](src/gc/window.h) collects inode IDs so the owner can gather cold inode pages together. The scanner retains unused read-ahead and checks the forward address and length against each back pointer before relocation. A Blob read error aborts the move.
* Within each scan window, the cleaner orders live descriptors by inode and logical block. It can put the previous output's continuation first. The bytes remain in the scan buffer until append. Before changing the index, the owner verifies each original address again. Fully live Blobs stay in place, so fragmentation alone triggers no extra data IO.
* Relocated records use a separate append stream under the same ownership and publication rules. This can leave one additional partly filled Blob per shard. It keeps stable survivors away from new short-lived files. Adjacent victims can share a checkpoint. Pending retirements flush at the end of a pass, at the 16-victim threshold or when the journal rotates.
* GC never zeroes records in place. A crash may repeat a scan. Physical space can remain occupied after logical deletion, and this mechanism provides no secure erase guarantee.

The optional [startup audit](src/gc/audit.cc) derives referenced bytes and the furthest used offset from the Inode and Extent pages before publishing a new head. A missing row, invalid address, retired range intersecting a live extent or mismatched live count stops startup. This check reads metadata and does not scrub the entire payload. The Data reader limit and the number of live Data Blobs are independent. Recovery rebuilds the space counters during the existing catalog walk. Each admitted table edit updates them on the owner FIFO. `GetStats` performs no Blob reads and reports `data_live_bytes`, `data_storage_bytes`, `data_segments`, `data_gc_scanned`, `data_gc_bytes` and `data_gc_retired`. `pending_unlinks` counts the remaining large files and `data_gc_pending` counts retired Blobs awaiting a checkpoint. `data_gc_read_bytes` includes read-ahead. `data_gc_skipped` counts bytes jumped over via hints. `data_gc_catalog_scans` counts actual searches. Meta counters retain their original units. These are logical stored bytes per copy. A successful retirement records loss of reachability, independent of the timing of physical reclamation by CS.

### Inspecting GC and space usage

The [data policy](src/gc/policy.h) selects Data Blob victims, orders the copy window and decides when to publish. KyteTree controls metadata repacking. It receives the current inventory, budgets and time as inputs. The shard FIFO owns the [scan position](src/gc/cleaner.h) and one read buffer. Recovery may discard both. A durable catalog removal remains safe across a restart because only a confirmed head permits the [sweep](src/gc/sweep.h). A failed sweep leaves unreachable names for a later publication.

Use `GetStats(shard, stats)` for a local sample. Each NeoFS MetaServer emits a `NeoFS gc` line for each mounted shard at startup and on the first reporting cycle after each minute. The sample uses its own FIFO and performs no namespace scan. `StatFS` aggregates the same scope across shards. A shard sample and the filesystem report can have different timestamps.

| SDK metric | Interpretation |
| --- | --- |
| `stats.ReachableUsage().logical_bytes` | Reachable Meta and Data Blob lengths minus confirmed discards, counted once before replication. Includes framing, retained versions and open unlinked files. Two names of the same inode share data. Sparse holes do not allocate data. |
| `stats.ReachableUsage().physical_bytes` | Sum of `meta_physical_bytes` and `data_physical_bytes`. The Blob SDK estimates allocation for each Blob after page rounding and three-way replication. CS repair copies and delayed device reclamation can differ. |
| `stats.ObsoleteDataBytes()` | Data storage minus live records, including reverse headers. Only relocation needs space for survivors. Discard preserves their addresses. Meta deltas can encode a live page compactly, so subtracting live image sizes from stored Meta bytes is unreliable. |
| `pending_unlinks`, `data_gc_pending_bytes` | File mappings queued for removal and remaining bytes of dropped Data Blobs waiting for a checkpoint. A growing backlog can indicate delayed maintenance or publication. |
| `data_gc_steps`, `data_gc_errors`, `data_gc_us` | Cleaner turns, failures and scan/staging time before the commit barrier. Compare deltas with bytes fetched, skipped and copied over the same interval. |
| `data_gc_retired_bytes` | Cumulative remaining source bytes retired by checkpoints, excluding previously confirmed holes. This is gross retirement. Subtracting copied payload alone ignores headers and metadata. |
| `gc_sweep_unlinks`, `gc_sweep_errors` | Acknowledged name removals and failed list or unlink operations since backend startup. Check `NeoFS gc_sweep` logs and the writer lease if errors rise. The namespace can also contain the superblock and unswept segments. |

The NM exposes the following OpenMetrics series with the `kytestore_neofs_` prefix. Process counters reset on NM restart. Scraping reads in-memory samples and performs no Blob requests.

| Series | Interpretation |
| --- | --- |
| `live_data_bytes`, `gc_backlog_bytes` | The shard-zero owner reports live Data records including headers. Backlog adds obsolete records in reachable Blobs to bytes of retired Blobs waiting for checkpoint publication. It excludes live data pinned by open handles and later MS or CS cleanup. |
| `local_gc_backlog_bytes`, `local_gc_backlog_age_ms` | Local backlog and the longest time a mounted shard has continuously reported nonzero backlog. Age starts at the first such sample and resets on drain or remount. Check sample freshness before using it. |
| `nm_gc_grant_skips_total`, `nm_gc_discard_active`, `nm_gc_discard_{calls,ranges,errors}_total` | Repeated observations of protected Blobs, current RPCs and completed work. An attempt that loses ownership counts as an error. |
| `nm_gc_discard_{requested_bytes,committed_bytes}_total` | Requested interval lengths include repeated holes and retries. Committed bytes count only newly confirmed gaps after the local WAL commit. |
| `nm_gc_discard_{wait_ms,us}_total` | Cumulative time from plan selection to submission in milliseconds, including the checkpoint, and time inside the backend call in microseconds. The first interval excludes the preceding SDK grant delay. |
| `nm_gc_sweep_active`, `nm_gc_sweep_{calls,lists,entries,unlinks,errors,us}_total` | Concurrent sweeps and totals for passes, catalog list calls, names scanned, acknowledged removals, errors and elapsed microseconds. Passes include interrupted scans. |

Use `NeoFS gc_discard` to correlate shard, Data Blob, ranges, candidate bytes, requested bytes, wait time, RPC time and status. A successful RPC can precede the WAL commit. Compare deltas of `kytestore_chunkserver_reclaim_unmapped_bytes_total` on the replicas with `kytestore_chunkserver_disk_free_bytes`. Only complete physical clusters can be unmapped. These disk-level counters include activity from other filesystems.

**Upgrade** — Existing usage rows remain readable. Once a shard has written a sparse usage row, older NMs and offline checkers reject it. Use a matching NM and `neofs_fsck` for recovery.

The [standalone GC tests](tests/gc_policy.cc) run without a database, network, SDK library or storage engine. After building the plugin, run `ctest --test-dir plugin/neofs/build -R 'neofs_(gc_policy|discard|direct|hardlink)_ut' --output-on-failure` from the repository root. The hard-link model reconciles every visible name with an independent inode count after each edit. A separate [cluster check](tests/link_audit.h) lists the tree after writers stop and reconciles every visible inode across shards. It is intentionally outside the recovery and GC paths.

A process crash after Sync and a complete cluster power loss have different durability requirements. NeoFS inherits KyteStore's `SyncBlobMeta` and device-cache guarantees. The tests cover process and service failures on local disks. They cannot establish a power-loss durability guarantee.

## Validation

### Standalone components

Start a reusable data structure in [src/components](src/components) with standard C++ types and an independent reference test. Keep the filesystem codec, placement and durability decisions in [src/index](src/index) and [src/storage](src/storage). Integrate a candidate after checking its allocation and lookup costs, then repeat the storage and recovery tests. Run the component checks and optional microbenchmarks from the repository root with a C++20 compiler. The default is Clang 16 with libc++. Set `CXX` to select another compiler.

```sh
plugin/neofs/tests/components.sh --bench
```

Omit `--bench` for checks alone. This command needs no Blob SDK, database or running services. The benchmark compares restart intervals, private edits with and without a memory arena, and predecessor searches over sorted blocks. The [cluster benchmark](bench/README.md) measures end-to-end requests.

### SDK scheduling

The [runtime](tests/sdk/shared_runtime.cc), [read](tests/sdk/async_read.cc), [write](tests/sdk/async_write.cc) and [token](tests/sdk/tokens.cc) tests use one actual Photon worker. They cover nested dispatch, exhausted task slots, failed startup, out-of-order completions, write barriers, renewal retries, timer wakeups and shutdown. Run them repeatedly after building the plugin with tests enabled.

```sh
ctest --test-dir plugin/neofs/build -R '^neofs_(sdk_runtime|async_read|async_write|token)_ut$' --repeat until-fail:100 --output-on-failure
```

The four-shard [cluster test](tests/integration/sdk_cluster.cc) also constrains one SDK to a single Blob IO worker. It reads back concurrent uploads and checks each exclusive overwrite immediately through the same handle.

### Filesystem tests and IO counts

Run the [public SDK workload](bench/README.md#every-public-sdk-method) to measure each method, including positioned IO through leased file handles, both listing modes, cross-shard moves, and small buffered and callback imports. The second command in that guide records MS and CS request counts with the owner cache disabled.

The [filesystem tests](tests/filesystem.cc) cover sparse writes, truncate and re-extension, two inline thresholds, handle expiry, Blob checksum failures, relocation and an inconsistent catalog. The [IO model](tests/io_model.cc) verifies exact barrier counts with an in-memory backend. Run `plugin/neofs/build/neofs_io_model --full` for 4,096 files per configuration. The output measures owner CPU and local test backend work. It excludes transport, device and replication costs.

For 4,096 independent 2 KiB files in a 128 MiB segment, one file per commit requires 4,096 Data Appends and 4,096 Meta Syncs. With groups of 128, both counts become 32. For 1 KiB files at the default inline threshold, grouping by 128 uses 32 Meta Syncs and zero Data Appends. The [randomized model](tests/model.cc) checks the NM against an independent namespace and content model through remounts and changing cache budgets. The [storage tests](tests/storage.cc) run the same KyteTree adapter as the server. They check page read failures, head validation and Data Blob retention after a failed checkpoint. See the [operator guide](../../docs/guides/plugin-neofs.md#check-metadata-commits-with-nm_bench) for a full mapping check.

### Plugin and cluster tests

Run the [optional Java ecosystem tests](tests/ecosystem/README.md) separately with `./plugin/neofs/test-ecosystem.sh`. Select individual libraries with `--suite` and separate compilation from execution with `--build-only` and `--test-only`.

After the plugin build, use a matching KyteStore test tree with PostgreSQL, Photon and SPDK. The scripts create a private database and four disposable AIO disk images. The example uses the standard build directory name.

```sh
plugin/neofs/test-cluster.sh build-release-libcxx-ut plugin/neofs/build --installed --limited
plugin/neofs/test-cluster.sh build-release-libcxx-ut plugin/neofs/build --tokens-only --limited
plugin/neofs/test-cluster.sh build-release-libcxx-ut plugin/neofs/build --tail-only --limited
plugin/neofs/test-cluster.sh build-release-libcxx-ut plugin/neofs/build --takeover-only --limited
plugin/neofs/test-chaos.sh build-release-libcxx-ut --report /tmp/neofs-chaos.jsonl
plugin/neofs/tests/sanitize.sh
plugin/neofs/tests/sanitize.sh --thread
```

With `--with-fuse`, run `./plugin/neofs/test-cluster.sh build-release-libcxx-ut plugin/neofs/build --fuse-only --limited` on a Linux host that allows FUSE mounts. Add `--installed` to use the installed mount and NM. The [mount test](tests/fuse/smoke.py) creates an isolated filesystem, seeds it through the SDK, checks directory edits, open files across replacement and unlink, space reporting and sparse IO across unmount and remount, reads the result through a fresh SDK and runs offline fsck. Two mounts compete for the same extended attribute and exercise BSD and POSIX locks, concurrent append, shared writable mappings, empty-directory replacement and links across owners. The test also covers pagination, concurrent positioned reads and the read-only dataset mount. Mount failures fail this test. The regular build runs its unit tests without mounting.

The [page-cache checks](tests/fuse/page_cache.py) compare actual bytes across independent mounts, including same-length writes with a restored mtime, cross-shard hard links, truncation and atomic replacement. The [fault scenario](tests/chaos/fuse_coherence.py) keeps both mounts and old mappings alive through takeover, return, loss of both NMs and recovery. Check that both shards advance their fences, fresh opens fail during the outage and the final offline check reports `clean`.

```sh
./plugin/neofs/test-chaos.sh build-release-libcxx-ut --build plugin/neofs/build --fuse-coherence --disk-mib 512
```

To include [CPU training workflows](tests/fuse/training.py) on two independent mounts, install matching PyTorch and torchvision packages with Gloo, Pillow, NumPy, safetensors and filelock in your test Python environment. Run the same test with `--fuse-pytorch` in place of `--fuse-only`.

```sh
./plugin/neofs/test-cluster.sh build-release-libcxx-ut plugin/neofs/build --fuse-pytorch --limited
```

The test uses [file locks](tests/fuse/locking.py) and a Gloo file rendezvous across two mounts. It covers checkpoint replacement and reload, mapped PyTorch checkpoints, a safetensors slice, three generations of memory-mapped NumPy samples, two epochs of ImageFolder reads through symlinks with 0, 2 and 4 workers and two distributed checkpoint rounds. The standard build and `--fuse-only` run without PyTorch.

The [six-shard takeover test](tests/integration/takeover.py) measures the same surviving NM while its assignment changes from two shards to three, back to two and finally to six. It limits this process to one Blob IO worker. Each round checks direct SDK reads, requests file contents from the NM across multiple Data Blobs and removes striped directories. The test compares Linux thread counts and checks that the shared runtime completed more work in each round without rejecting a task. It also verifies that the shared writer survives each handoff and an ordinary reader must reopen.

The [`--tokens-only` check](tests/integration/tokens.cc) holds readers through a cross-shard replacement, last unlink and name reuse. After one NM restarts, its old reader must return `CLOSED`. The other shard's reader still sees its original bytes. The [handoff client](tests/chaos/handoff_client.cc) checks stale replies, explicit reopen and stream position across repeated ownership changes.

The `--tail-only` check pauses NM after a first confirmed publication. A second aligned 256 KiB write must complete while NM is paused. It kills the SDK before publication and verifies exact bytes from another SDK, first with the same NM and then with a restarted NM.

The [native contract tests](tests/sdk/filesystem_contract.cc) cover time encoding, replay and batched renewal with a mix of expired, closed and live leases. The cluster script runs the [native C client](tests/c_api/native.c), [native C++ checks](tests/integration/filesystem.cc), [mixed C client](tests/c_api/hdfs.c) and [mixed C++ checks](tests/hdfs/filesystem.cc) on four owners. Set `NEOFS_TEST_IDLE_LEASE=1` for the full 60-second lease check. It compares 70 idle auto-renewed handles with a manual lease and a discarded duplicate.

The [SDK tests](tests/sdk/client.cc) cover path validation and partial failures during attribute resolution. The [four-owner test](tests/integration/sdk_cluster.cc) checks RPC counts, directory reuse, cross-SDK renames, competing exclusive opens, concurrent append positions and handle access after unlink using the public interface. The [internal ingest tests](tests/integration/probe.cc) race two clients on 4,096 distinct names, check the winning values, fill only missing files after an owner outage and verify a renamed directory across owner restarts. The [storage tests](tests/storage.cc) check Blob error propagation, torn appends, missing dependencies, failed head switches and scattered overwrites across restarts. The integration test checks concurrent clients, forced rotation, forced shutdown, stale-owner fencing, duplicate owners, striped listing, partial batch results and installed package consumption. It also moves files between directories with a destination owner offline, checks both directories after restart and retries only the confirmed missing move. The [service tests](tests/service.cc) exercise the FIFO with the real wire codec and a controllable storage backend. They cover failed commits, lost replies, stale prefixes, concurrent remote checks and repeated same-name races. The sanitizer script uses GCC with AddressSanitizer and UndefinedBehaviorSanitizer on the service, components, storage and model tests. It requires the installed SDK headers. The separate `--thread` mode runs the component and service tests under ThreadSanitizer.

The [layout tests](tests/layout.cc) run format validation, truncation, failed Sync, lost Sync response, full-segment and mixed-size move cases in the standard suite. Run the optional 320,000-entry check after building the plugin

```sh
plugin/neofs/build/neofs_layout_ut --scale
```

The optional scale test moves a 320,000-entry directory through the NM with the page cache disabled. It repeats the move in both directions, reports WAL bytes and checkpoint traffic separately, reopens the shard and enumerates every child. The first move can trigger a checkpoint for the preceding creates. The [cluster probe](tests/integration/probe.cc) separately exercises real SDKs, three replicas, sparse IO, cross-shard directory moves and two clients reading a moved file. It validates a three-way directory on four shards before and after an unrelated owner goes offline, then after replay.

### Regression tests for observed failures

The [Blob contract tests](tests/blob_contract.cc) use link-time wrappers around the C ABI in the test binary. They execute the production Blob adapter and verify actual call counts, offsets, lease identity and error propagation. The service tests use a separate in-memory backend to control which bytes and head changes survive a failure. Neither mechanism changes the installed SDK or server.

| Failure | Repeatable tests | Required result |
| --- | --- | --- |
| Independent closes race after `Dup` | [`Descriptors`](tests/integration/sdk_cluster.cc) | Plain copies close together. The last independent close issues exactly one owner release. |
| A temporary object creation loses its reply | [`TemporaryNames`](tests/sdk/client.cc) | Expose the candidate path for reconciliation. Retry only confirmed collisions. |
| A bookmark crosses a listing page or shard | [`DirectoryBookmarks`](tests/integration/sdk_cluster.cc) | Resume at the saved entry. Reject bookmarks after reopening and across independent streams. |
| A directory sync encounters an offline shard | [`DirectoryBarriers`](tests/integration/sdk_cluster.cc), [`DirectoryBarrier`](tests/filesystem.cc) | Fail the root barrier. A directory whose inode and entries are on healthy shards remains usable. |
| Sparse offsets approach the signed limit or a seek reply is malformed | [`SeekHoles`](tests/extent_index.cc), [`SeekContract`](tests/ranges.cc) | Discover allocated data without payload reads. Reject an invalid position before changing the cursor. |
| Formatter borrows an expired name or loses a reply | `VerifyCatalog`, simultaneous `mkfs` in the cluster test | Match every byte of the fenced name. Never unlink a published or uncertain candidate. |
| A replacement loses its Sync reply or ends in a torn frame | `FailedMove`, `LocalMoves` | Replay every truncated prefix. Only the complete frame changes both parent entries. Check both inode IDs and contents. |
| The owner starts while MS is down or discovery is unavailable | `VerifyCatalog`, `cluster.py` with a 5.5 s outage | Retry transient failures within a bounded budget. Return format errors immediately. |
| The coordinator dies before or after each of its six local durable writes | `CoordinatorBoundaries` | Only the durable commit decision permits moving either name. |
| Eight callers append during cleaning | `ConcurrentAppends` | All 512 successful ranges agree with their returned offsets on replay. |
| A striped directory is removed during a fault | [Directory transactions](tests/directory_transaction.cc) | Hold Prepare, lose replies, restart both owners, reject stale confirmations, resume frozen trees and check last-link writer revocation. |
| A directory with a fixed stripe count moves to another name owner | `CrossStripedDirectory` | Preserve its layout, reject descendant cycles and reopen the original children. |
| A link, unlink or replacement races a failover | `InterruptedLinks`, `LinkRaces`, `HardLinks` | Lose prepare, apply and release replies on either owner. Restart, reconcile counts, preserve aliases and reject a stale source or occupied target. |
| GC moves a multiply linked file | `ColdRelocation`, `LastPin`, `CheckLocalDirectories` | Recheck counts and bytes across relocation, handle expiry, process failures and cold replay. |
| A cross-shard participant reply is lost | `InterruptedCrossMove` | Prepare aborts without a decision. A durable commit is reapplied. Replay after release cannot delete or move the same inode twice. |
| A moved ancestor would produce a cycle | `CrossDirectory`, `PublishDirectory` | Check each link at its home and reject the cycle. |
| Two full create RPCs share a commit and repeat a name | `SharedIngestCommit` | One data and one metadata publication. Retain the earlier value after restart. |
| An ingest group forces a multi-part checkpoint | `IngestCheckpoint` | A lost Data Blob receipt prevents even the first checkpoint append. Reopen the previous head. |
| A group crosses three Data Blobs | `DataBarriers` | Drain accepted work after rejection, append failure or lost publication reply. Never expose an incomplete group after reopening. |
| Data and metadata Sync fail independently | `DurableUnknownBatch` | Never expose uncommitted data. Resolve an ambiguous metadata Sync from the durable prefix. |
| Truncation races an interrupted Data GC scan | `Cleaning`, `GcFailure` | Recheck forward addresses after restart and preserve live data. |
| Sustained name reuse and an open inode through restart | `Churn` | Ten rounds of 256 files. Cross the 32-Blob retirement boundary, retain the old handle until close and verify every retired data ID disappears from the test backend. |
| Multiple dead Data Blobs | `BatchRetirement` | Retire ten objects with one checkpoint and no data reads. |
| Relocation fails before the mapping changes | [`RetryRelocation`](tests/hardlink.cc) | Recheck the current address after writing through another name. Retain the new bytes on restart. |
| A sweep cannot list or unlink | [`SweepRetry`](tests/blob_contract.cc) | Keep the confirmed head. Retry only obsolete names and report failed operations separately. |
| Wrong live count in a valid metadata page | `AuditBeforeSweep` | Refuse recovery before a new publication when verification is enabled. |
| A move encounters a full segment | `NoCopy`, `FullHead` | Retain old payload addresses through rotation or refuse before applying the move. |
| Blob session closes or conflicts during a group | `FailedWriter`, `FailedAppend`, `ClosedBatchWriter` | No retry on an active tail. Preserve the confirmed files and discard uncommitted entries. |
| One CS drops during append and the new checkpoint hits an unavailable placement | `AppendReceipts`, `LostReplicaDuringCommit`, `BadReceipts` | Bound retries, verify the exact receipt and preserve the previous data. |
| MS stops before the next renewal | `MetaserverOutageBeforeRenewal`, `PublishedHead`, `test_commit_can_fail_closed_before_renewal` | A failed Stat cannot create an empty directory. Distinguish an early commit failure from an expired lease. |
| The middle of three ingest requests fails before Append or loses its Sync response | `InterruptedIngest` | Report uncertain items in input order, retain both neighboring commits and reconcile after restart. |
| A directory replacement loses its commit response or fails before Append | `InterruptedDirectoryMove` | Check both parent names, inode identities, file bytes and cycle checks after restart. |
| A remote name changes parents or gets replaced | `DirectoryParentModel`, `StaleDirectoryVictim` | Compare current parents with a seeded model and cold replay. Reject a stale victim parent during Prepare. |
| A directory replacement loses a Prepare, Apply or Release reply | `InterruptedDirectoryReplace` | Check abort or replay on both owners, removal of the victim and preservation of descendants and cycle checks. |
| A directory link has no local parent record | `RecoverParentLinks` | Reject an orphan on recovery while accepting a parent owned by a different shard. |
| An open reader lost its source chunk during GC | `Relocation`, `FaultsAndValidation`, `neofs_token_cluster` | Drop all stale slices, refresh the mapping once, then read directly. Keep integrity failures visible. |
| Checkpoints run under changing cache budgets | `TreeStorage`, `TreePageFailure` | Verify every file after remount and preserve the authoritative head on a page read failure. |
| A replacement head fails to publish | `RestoreForeignData`, `ValidateHead` | Keep the previous head and referenced Data Blob usable. Reject damaged head records. |
| A direct range timed out during concurrent unaligned reads | `TransientFailures`, `neofs_data_reader_ut` | Retry the same immutable location twice and never treat a checksum failure as relocation. |
| A paused parent directory owner blocked all HDFS path probes | `test_paused_parent`, `pause` in the mixed workload | Keep checking healthy shards through the open directory while path lookups wait. |
| The NM moves a directory containing 8,192 files with page caching disabled | `LargeDirectoryRename` | Use one small WAL frame, avoid Data Blob writes and verify child identities after restart. |
| An owner receives four consecutive renewal `BUSY` replies during ingest | `RenewalBackoff` | A fifth attempt can succeed before the original deadline. Reject late replies and changed fences. |
| A replacement hits a serialization conflict | `SerializationRetry`, `LeaseAcquisition`, `RenewalBackoff` | Distinguish a backend abort from a held lease and keep the same owner identity. |
| An exclusive writer races renewal, expiry, replacement or a lost recovery reply | `WriterRecovery`, `RecoveryBoundary`, `UncertainRecovery`, `RecoveryRace`, `ConcurrentRecoveries` | Preserve committed bytes and readers, retry against the original grant and reject a successor. |
| Sync or head publication loses its reply | `DurableUnknownBatch`, `SyncFailureAndLeaseLoss`, `UncertainPublish` | Never replay the operation. A lost publication requires a new owner to resolve the durable head. |
| Short, missing or corrupt published log | `RejectRollback`, `ReopenFailure`, `BoundedReopen` | Reject rollback and stop after the recovery limit. |
| Competing clients or delayed confirmation | `ContendedFile`, `ConcurrentAdmission` | One creator and remover win. Reads see a complete value. A late callback cannot use a detached directory. |

Run all standalone tests again with `ctest --test-dir plugin/neofs/build --output-on-failure`. Add a deterministic failing case here for each new chaos incident before accepting its fix.

### Large-file crash and reclamation tests

```bash
./test-chaos.sh --discard-gc
./test-chaos.sh --stream-rounds 24 --interrupt-ingest --interrupt-reap --segment-bytes 67108864 --cache-pages 64
```

The [discard scenario](tests/chaos/discard_chaos.py) truncates a 32 MiB file to 16 MiB on a four-CS cluster. A second SDK reads the last retained 4 KiB through an open handle during the trim. The driver checks all three replica mappings and the non-owner, restarts a replica and both owners, checks the surviving content and runs offline fsck. A live SDK grant can delay collection by up to its normal expiry.

The separate [stream workload](tests/chaos/stream_chaos.py) kills a producer after 2 MiB, restarts an owner at an acknowledged boundary, interrupts an in-flight batch, verifies all names and retries only confirmed misses. It continuously checks unaligned single and grouped reads of a stable file during repeated mixed-size imports and deletes. It then waits for the abandoned lease to expire, checks the live record count and drains pending retirements. With `--interrupt-reap` the test creates 4,096 sparse extents, holds a handle across unlink and name reuse, then kills the owner after a partial release. Offline `neofs_fsck` must find one valid pending retirement. After both owners restart, the test checks a surviving hard link and the replacement file before and after the queue drains. It finishes with a listing and byte comparison. The space check uses reachable Data Blob bytes per copy. The separate timed matrix below checks faults in the storage services.

### Cross-shard transaction recovery

Build the plugin with `BUILD_TESTING=ON` and run from `plugin/neofs`. Use a new report path for each run.

```bash
ctest --test-dir build -R 'neofs_(directory_transaction|transaction_)' --output-on-failure
./test-chaos.sh ../../build-release-libcxx-ut --transactions acknowledged --disk-mib 512 --report /tmp/neofs-ack.jsonl
./test-chaos.sh ../../build-release-libcxx-ut --transactions slot --disk-mib 512 --report /tmp/neofs-slot.jsonl
./test-chaos.sh ../../build-release-libcxx-ut --transactions visibility --disk-mib 512 --report /tmp/neofs-visibility.jsonl
./test-chaos.sh ../../build-release-libcxx-ut --transactions handoff --disk-mib 512 --report /tmp/neofs-txn-handoff.jsonl
```

The [manager tests](tests/transaction/manager.cc) inject failures before and after delivery of each command. The [participant tests](tests/transaction/participant.cc) interrupt the real KyteTree WAL barrier with a simulated device. The [recovery tests](tests/transaction_recovery.cc) use independent Shard backends and real service FIFOs. The default suite includes the strict remote unlink check. Run `./build/neofs_transaction_recovery_ut --visibility` to isolate it.

The [test coordinator](tests/chaos/transaction_fault.cc) intercepts selected Peer messages in a test-only NM. The [runner](tests/chaos/transaction_recovery.py) starts three NMs, two shards each, and uses a fresh SDK process for each operation or check. It leaves CO placement, MS grants and the on-disk format untouched.

| Scenario | Checks |
|---|---|
| `acknowledged` | Exit the SDK after success, kill all three NMs, restart in different orders, and check names, inode identities, bytes and link counts without reissuing the mutation. |
| `slot` | Compare an offline NM with and without an unfinished edit. Interrupt Apply and Release separately. Check unrelated operations, coordinator restart and lost replies. |
| `visibility` | Hold the inode update for a remote unlink and look up the removed name before checking the surviving link count. |
| `handoff` | Kill the coordinator at transaction boundaries, exercise takeover and handback, reject a delayed request and lose a second owner during recovery. Probe both participants with a no-replace rename onto an existing name. |

The runner checks the recovered namespace before and after a cold restart with the standard NM and runs offline `neofs_fsck` both times. A `verified_all` record includes any transient inconsistencies observed earlier. Only a final `complete` record and exit code zero indicate success. Never replay an ambiguous mutation based on the offline check alone.

### Single-shard isolation chaos

```bash
./test-chaos.sh ../../build-release-libcxx-ut --build build --shard-isolation --disk-mib 512 --report /tmp/neofs-isolation.jsonl
./test-chaos.sh ../../build-release-libcxx-ut --build build --shard-handoff --disk-mib 512 --report /tmp/neofs-handoff.jsonl
```

The [isolation scenario](tests/chaos/shard_isolation.py) runs one four-shard NM. A test-only executable submits a mismatched fence for one grant to MS, then for shard zero. Two other shards serve 4 KiB Data Blob writes and inline writes with immediate readback through both failures. The test checks admission, isolation metrics, loss of the whole renewal batch, a wrong WAL receipt and a failed checkpoint read. It restarts the normal NM with fresh grants, verifies the data from a new SDK and requires a clean four-shard offline check. The [test hooks](tests/chaos/renewal_fault.cc) are linked only into the test executable.

### Read availability during takeover

Run from `plugin/neofs` with fresh report paths. Each [test client](tests/chaos/read_failover.cc) reads 4 KiB files through synchronous reads, asynchronous handle reads and duplicate-name batches. The runner withdraws shard 1, keeps shard 4 healthy and brings back the preferred NM after 18 seconds. Three NMs serve six shards.

```bash
./test-chaos.sh ../../build-release-libcxx-ut --build build --read-failover on --report /tmp/neofs-raw.jsonl
./test-chaos.sh ../../build-release-libcxx-ut --build build --read-failover on --caller-retry --report /tmp/neofs-retry.jsonl
./test-chaos.sh ../../build-release-libcxx-ut --build build --read-failover off --caller-retry --report /tmp/neofs-off.jsonl
```

`--caller-retry` enables backoff in the test application only. It starts at 25–50 ms and doubles up to 250–500 ms with a 15 second budget per logical read. The handle lane counts lost pins in `closed` and explicit fresh opens in `reopened`. It checks the original inode before resuming. Compare `sdk_errors` (failed SDK attempts including lost pins), `retries` (additional calls), `recovered` (logical reads rescued) and `errors` (final failures). Check `max_us` and `gap_us` for the longest call and interval without success. Use `--read-workers 1` to exercise a single consumer. With `--read-failover healthy`, add `--read-reference PATH` to alternate versions of the test client against the same files without fault injection.

### Writer recovery chaos

```bash
./test-chaos.sh ../../build-release-libcxx-ut --build build --writer-rounds 2 --report /tmp/neofs-writers.jsonl
```

The [writer test](tests/chaos/writer_chaos.py) uses two NM processes and rotates the affected shard. It pauses NM or MS after warming an append stream, checks the CS acknowledgement and blocks the publication barrier. It also kills two SDKs, kills an NM with a surviving SDK and kills both writers and the NM. It verifies fencing, recovery from a fresh process and reuse of the same SDK after a failed publication. Repeated overwrites span a Data Blob rollover and mix aligned and partial requests. The final check kills both NMs and compares every byte from new SDK processes. Use a separate invocation for stream or mixed faults.

### Extended chaos run

Run [test-chaos.sh](test-chaos.sh) from a checkout with the test tree and plugin already built. The default workload runs for 20 minutes plus startup and cold verification. Allow at least 8 GiB for the four disk images plus database and log space. The script uses a private PostgreSQL instance, one CO, one MS, four CS processes, two NeoFS owners and two SDK clients in a separate workload process. The workload creates a nested directory with a fixed width of two and checks its identity after both owners restart. Each owner and the workload process has a two-CPU and 1 GiB address-space limit. The plugin uses three replicas. The test creates its own cluster and destroys it on exit.

The mixed run also forces a closed cached Data Blob during setup on both shards. The second SDK must see the exact bytes after replanning. The writer run stops both NMs with two abandoned SDK streams. It requires exit 3 from the independent checker before normal recovery and exit 0 after cold verification.

Each mixed, writer and large-file run checks the published state before cold restart, verifies that a live owner blocks inspection, then stops both owners and requires a clean two-shard scan. The JSON lines with `event=fsck` include the check point, exit code and coverage counts. The SDK verifies bytes against its external reference independently.

The seeded schedule uses `--takeover=off` to measure availability with no replacement and rotates through the following failures. The [six-shard integration test](tests/integration/takeover.py) exercises automatic takeover, stale fences and handback with live SDKs. Run it separately by appending `--takeover-only` to the cluster test command. Each injection requires fresh progress on both shards after recovery. During an owner outage, two samples after lease expiry must show no successful reads or writes on the offline shard before replacement. A failure aborts the run. The JSON Lines report must use a new path and finish with a `passed` event.

| Action | Required evidence |
| --- | --- |
| `disk` | Stop one CS process, rotate the victim each time and verify both shards can read and write before restarting that CS. |
| `kill`, `pause` | Kill or suspend a shard owner for 11 seconds. Its peer must keep serving. A suspended owner must exit with an ownership or lease diagnostic after its replacement takes over. |
| `both` | Kill both owners, wait for their tickets to expire and reopen both shards. |
| `ms` | Stop MS for 11 seconds. When injecting this fault the fixture starts MS with a 4-second CO heartbeat, so its previous endpoint registration expires within 8 seconds. Other workloads keep the production heartbeat. Require a lease or ownership loss diagnostic from each owner. A busy writer can stop earlier if the same outage causes a logged MS storage error followed by a failed commit. Record that separately as `ms_stop`. A read-only workload always requires fencing. |
| `co_partition` | Isolate one NM from CO while the other shard serves reads and writes. Check fencing and no successes on the isolated shard before replacement. |
| `co_reply` | Drop one CO reply on a single NM connection and require both owners to keep serving beyond a full ticket lifetime. |
| `restart` | Require a clean exit before restarting one owner. |

[Direct-write tests](tests/direct.cc) exercise forward and backward clock changes and interrupted recovery across multiple WAL groups. A live shard advances its lease clock with elapsed time during wall-clock rollback. Keep host clocks synchronized across restarts and transfers. [Service tests](tests/service.cc) inject insufficient space at Data Blob, WAL and checkpoint writes without filling the host disk.

The short MS outage tests lease expiry and recovery after the old registration has expired. In production, the default 60-second MS heartbeat can leave a dead endpoint registered for up to 120 seconds. Reusing its address sooner can leave a replacement temporarily unable to register. Check the MS log for `another control service instance holds this endpoint` and verify the new instance in CO before relying on it. An NM that loses its lease stops serving and needs a restart.

Eight workers share two clients. Four use the open directory for shard-local operations. The other four also sample HDFS path lookups. A suspended parent directory owner can stall those path probes for the full 15-second Peer timeout. During an 11-second pause, the runner still requires independent progress on each healthy shard. The workers create, ingest, overwrite, rename, unlink and read files, including batches of up to 16 names on one shard. A concurrent cursor walk checks ordering and the immutable subset across page boundaries. A separate worker repeatedly creates nested striped directories, ingests 133 files and uses another SDK for recursive cleanup. The runner checks the deleted path before reuse and after a cold restart. The report records completed trees and cleanup retries. A failed mutation is compared with its exact before and after states without issuing another write. The all-or-none assertion applies to the test's same-shard, single-commit batches with known valid preconditions. Other callers must handle per-item errors and independent shard outcomes.

The runner samples HDFS file types and attributes during faults and checks the HDFS listing, logical blocks, exact range reads and stream positions after recovery and again after a cold restart. An independent client revokes a writer on each shard, opens a successor and checks that a stale recovery retry leaves it writable. The cold restart verifies the committed bytes and absence of writers. It compares both names, inode identity, size, file contents and the full listing against a separate reference, including a 4,096-name hash-ordered metadata lookup and a whole-file read with duplicates and misses. It then kills both owners and repeats verification with a new client process. `read_errors` counts transient SDK failures, including expected outages. Each `read_failure` event records the API, elapsed milliseconds, call latency in microseconds, status and cause. `unknown` counts ambiguous mutation calls and must match `unknown_resolved` after verification. Reconciled before and after counts are per item. The [contract tests](tests/chaos/chaos_contract.py) reject missing evidence, stalled shards, wrong fencing diagnostics and partial reconciliation.

Override the seed, duration, fault cycle or storage options through the script. For example, these shorter runs isolate replica availability and lease expiry. Use `--per-mille 0` for read-only traffic after population and `--interval 0` for a run without fault injection.

```sh
plugin/neofs/test-chaos.sh build-release-libcxx-ut --seconds 140 --faults disk --cache-pages 0
plugin/neofs/test-chaos.sh build-release-libcxx-ut --seconds 140 --faults ms,pause --per-mille 0
```

Process termination and CS restarts do not emulate physical media loss, host power loss or independent network partitions. The seed controls the schedule and operation choices. Completion order depends on scheduling and storage latency.
