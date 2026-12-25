# Inspect effective configuration

Each process and SDK instance resolves its own settings. Use the same binary and environment as the deployment. The examples below assume a build with FoundationDB support, the server executables on `PATH`, and a checkout at the current directory.

## Check before starting a service

```sh
kytestore_coordinator --config config/coordinator.yml --check-config
kytestore_metaserver --config config/metaserver.yml --physical-claim-workers=8 --physical-max-inflight=4 --dump-config=json
```

The second command reports `physical-claim-workers` with a requested value of `8`, an effective value of `4`, a default of `1` and a limiting reason of `physical-max-inflight`. Raising the worker setting alone would leave the same cap in place.

| Switch | Result |
| --- | --- |
| `--help` | Show the role's registered keys, descriptions, units, defaults and constraints. |
| `--generate-config` | Print a template without loading the current credentials. For CS, MS and Coordinator, fill in the required YAML fields and provider-specific values. Leave unused optional fields commented. |
| `--check-config` | Resolve and validate the local candidate. Exit with a nonzero status on error. |
| `--dump-config` | Print the validated configuration in the same line format as startup logs. |
| `--dump-config=json` | Print a versioned JSON object with one row per setting in `settings`. |

Use one diagnostic switch per invocation. Checks do not start listeners, register membership, apply schema or format storage. A CS preflight inspects existing directories and the AIO image. It can fail on CPU affinity, file descriptor limits or memory budget. A successful local check does not establish database connectivity, cluster health or the availability of the requested port.

For MS and Coordinator, select one MetaStore provider. Supply a cluster file for FoundationDB or the database and account for a SQL deployment. Only the selected provider's options apply. Use the service account's protected environment for credentials. Keep the generated template free of secrets.

AdminServer uses JSON and keeps the existing `configure` workflow. Inspect it with `kytestore-admin serve --config admin.json --dump-config=json`. Generate the empty JSON template with `kytestore-admin serve --generate-config`. The saved private configuration contains the database URI. Restrict access to its owner.

For NeoFS, use the flags accepted by the installed `neofs_metaserver`. Its generated template is a reference for CLI options. Choose `mkfs --help` for format-only parameters. For example, inspect the plan for one member of a two-NM deployment with eight logical shards.

The [offline NeoFS checker](plugin-neofs.md#check-published-metadata-and-file-data-offline) accepts `--coordinator`, `--namespace`, `--cpus` and `--memory-mib`. Inspect `neofs_fsck --coordinator=127.0.0.1:9000 --dump-config=json` to see its link census limit without contacting the cluster.

```sh
neofs_metaserver --coordinator=127.0.0.1:9700 --cpus=2 --memory-mib=1024 --shards=8 --nm-id=1 --nm-count=2 --dump-config=json
```

The preferred shard IDs are `1,3,5,7`. The planner applies host limits, sizes caches and connections, and validates overrides. Inherited superblock values are marked `at mount`. The successful startup log records the resolved geometry. Per-connection RDMA negotiation and ephemeral port assignment also require a running instance.

## Read a snapshot

For registered inputs, explicit arguments win over supported environment variables, which win over configuration files. A declared automatic setting uses its resolved dependencies. If the calculation reports no result, the static default applies. An invalid explicit value fails validation. Duplicate keys and a key plus its alias in the same input layer are errors.

| Field | How to interpret it |
| --- | --- |
| `name`, `group`, `description` | Canonical option, owning group and operational purpose. |
| `type`, `unit`, `range` | External representation and declared limits. Related constraints are checked together by the owning module. |
| `default`, `requested`, `value` | Declared default, winning input when supplied, and effective value in display units. Values are strings. Unspecified requests are JSON null. |
| `source`, `reason`, `dependencies` | Origin, any sizing or limiting rule, and the inputs to that rule. |
| `dynamic` | The component has a live update handler. Only supported CS settings can be changed through the existing CS admin interface. |
| `sensitive` | Values and requested inputs are reduced to presence markers. Treat even redacted diagnostics as private management data. |

Open **Configuration** on the [process dashboard](process-dashboard.md) or select the process in [AdminServer](cluster-admin.md). Search by name, group, description or source. **Overrides only** narrows the list to supplied values and runtime changes. Refresh after an online change. Expired or replaced process registrations invalidate the displayed snapshot. Expand **AdminServer configuration** on **Cluster** to inspect the console itself.

The process dashboard serves `GET /api/config/details`. The compact `GET /api/config` array remains available. AdminServer uses its existing per-process management route with the `config-details` suffix. The console's own snapshot is at `GET /api/v1/config`. These interfaces are read-only. Expose them only on a trusted management network.

## Size a ChunkServer and control backpressure

Set the CPU count and managed memory budget **per disk process**. For a prepared disk image in `/data`, inspect a plan with four logical CPUs and 4 GiB of managed memory before starting the service.

```sh
kytestore_chunkserver 19000 --disk-data-dir=/data --disk-meta-dir=/meta \
  --cpus=4 --memory-limit-mib=4096 --dump-config=json
```

One CS process owns the disk and advertises one identity and endpoint. Formatting fixes the hash partitions. At each startup the server assigns those partitions to run-to-completion (RTC) workers.

- **New SPDK AIO disk.** Divide the image size by `partition-target-gib` (default and minimum 256 GiB), round down and clamp the count to 1–12. A 1,788 GiB image gets six partitions, a 2 TiB image gets eight and a 4 TiB image gets twelve. All partitions share the entire disk, including the remainder. A smaller image still gets one partition.
- **Explicit partition count.** Set `partition-count` to 1–256 at format time to bypass automatic sizing. Use either a positive count or a sizing unit. A zero count selects automatic sizing for a new disk. On restart the stored count takes precedence, including counts above twelve. A conflicting explicit count fails startup.
- **Automatic RTC count.** Set `cpus` and `memory-limit-mib` on a TCP-only SPDK AIO server. The plan reserves one CPU for helpers or the number explicitly listed in `helper-cpus`. It chooses at most six RTCs, limited by the remaining CPU budget, one RTC per GiB of managed memory and the partition count. Startup also applies physical core availability and other disks' reservations, then recalculates the dependent memory and queue sizes. With no CPU budget the default is one RTC.
- **Explicit RTC count.** Set `rtc-workers` to 1–64 to override the automatic limit. Each worker needs a partition and sufficient CPU, memory and I/O resources. An explicit count is strict. Startup fails if the server cannot place the requested workers.

For example, on an isolated 8-vCPU host with four physical cores and two hardware threads per core, `cpus=8` with automatic placement and enough partitions selects three RTCs and one helper core. Use `rtc-smt=true` to permit additional RTCs on siblings. Compare CPU time per operation and throughput on your workload before enabling it.

| CPUs per CS | Managed memory | RTCs | SPDK pool | Request DMA | Total I/O depth |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 4 | 4 GiB | 3 | 768 MiB | 384 MiB | 96 |
| 7 | 8 GiB | 6 | 1,536 MiB | 768 MiB | 120 |
| 13 | 16 GiB | 6 | 1,536 MiB | 768 MiB | 120 |

These examples assume enough partitions and physical cores, default batch size and one helper. The queue depth is split evenly across RTCs. The automatic plan rounds down to a multiple of the worker count. Set `rtc-workers`, `io-depth`, `spdk-memory-mib` or `request-dma-mib` to override individual values. The server validates the DMA available to **each** RTC against an unaligned 8 MiB call. Linux AIO uses completion events by default. Use `--spdk-aio-interrupts=false` to compare polling.

On the six-partition disk above, this command selects three RTCs **after formatting**.

```sh
kytestore_chunkserver 19000 --disk-data-dir=/data --disk-meta-dir=/meta \
  --cpus=4 --memory-limit-mib=4096 --listen-transports=tcp
```

- Reserve a separate helper core. A positive `cpus` must cover the RTCs and helpers. A zero CPU budget keeps static I/O defaults. [Automatic placement](#place-chunkserver-threads) applies in both cases.
- An existing single-store disk continues with one RTC. Changing the hash domain requires migrating data to a newly formatted disk. Never reformat a disk to change the worker count.
- Use TCP with an updated SDK on multi-RTC disks. A single RTC can use the existing RDMA or dual listener. Multi-RTC clients open additional TCP connections on demand under the same disk endpoint.
- Keep the entire data and metadata directories together. Sparse image lengths overlap in the disk budget. Use allocated bytes and the disk space metrics instead of summing file lengths. Reserve filesystem headroom for metadata and other processes.
- Check the effective `partition-count` and `rtc-cpus` in the startup report. Inspect `kytestore_chunkserver_rtc_data_requests_total`, `kytestore_chunkserver_rtc_data_bytes_total` and `kytestore_chunkserver_rtc_connections` by `worker` in the CS metrics. A single Chunk always uses the same RTC until restart.

A positive `cpus` enables automatic sizing of the backend depth, request DMA, connection count, local metadata and tail caches, and hard limits on concurrent requests and bytes. The initial read and write QPS limits are disabled in this profile. Explicit limits take precedence, including an explicit `io-depth` when calculating the default `max-inflight`. Review settings with source `derived` in the startup report or dashboard. With no CPU budget the static defaults remain in effect.

| `backpressure` | Effect on foreground reads and appends |
| --- | --- |
| `off` | Apply only the configured hard limits. Default with no CPU budget. |
| `observe` | Measure pressure and count requests that would have waited. |
| `auto` | Suspend the requesting Photon fiber until capacity becomes available or its wait expires. Default with a positive CPU budget. |

Each RTC controls its own queue. On a dual listener both transports share that RTC. The process divides connection, DMA, I/O depth and in-flight budgets across workers. The controller samples allocation failures, managed memory usage and backend queue delays every 20 ms while requests arrive. It increases concurrency when demand is high and reduces it under sustained pressure. Waiting precedes payload allocation and acquisition of a Chunk writer lock. Each completion can wake the next waiter. Each request can wait up to 20 ms or one quarter of its remaining deadline, whichever is shorter. The queue holds at most 256 requests and one `max-inflight-bytes` budget. A full queue or an expired wait returns `Busy` before execution. Control operations bypass the adaptive window and can use the last slot when the hard limit is greater than one. When the hard limit is full they wait separately, so a large queued read cannot block them. The server also bounds concurrent Chunk creation using the storage backend’s creation limit. Waiting for a create slot does not block other control requests. Repair traffic retains separate limits.

Change modes online with a form field such as `backpressure=observe` or `backpressure=auto` in `PUT /config` on the local CS admin port. Inspect `GET /stats` and the `kytestore_chunkserver_backpressure_*` metrics. Compare completed operations, tail latency and rejections under the same client concurrency. The admission trace stage includes queue time. A saturated RTC owner or network link can limit throughput even with an empty queue.

## Place ChunkServer threads

Give all disk processes on a host access to the same storage CPU set. Keep other services and their SMT siblings outside that set if you need isolation. ChunkServers coordinate at startup only. Plugin and SDK threads keep their own placement policies.

- With `cpu=auto`, each RTC binds to one logical CPU. The server checks the NUMA node of the data device, falling back to the CPU running startup if the device has no locality information. It selects unused physical cores in ascending CPU order on that node, then tries other nodes.
- With `helper-cpus=auto`, the first disk on a node reserves a physical core from the high end. Other disks on that node share it for checkpoint, scheduling, metrics and runtime threads. Partitioned disks submit journal records on the owning RTC. A remote helper core can be used if needed. Its entire sibling group is excluded from RTC placement.
- By default, RTCs reserve whole physical cores. Set `rtc-smt=true` on participating CS processes to allow free hardware threads of other opted-in RTCs after all eligible physical cores have been tried. Two RTCs never use the same logical CPU.
- To pin explicitly, set `cpu` to one logical ID and `helper-cpus` to a comma-separated list. IDs must be permitted by Linux affinity. RTC and helper lists must occupy distinct physical cores. An explicit `numa-node` selects the preferred node and requests memory binding on the selected node. A fixed `cpu` must belong to the requested node.

On a single NUMA node with five single-threaded cores numbered 0 through 4, four disk processes can run on CPUs 0 through 3 with background work on CPU 4. A fifth fails with `no free RTC CPU` before storage initialization. Expand the permitted CPU set or stop a competing CS before retrying.

All CS processes must open the same local `cpu-lock-file` (default `/dev/shm/kytestore-cs.cpu.lock`) with read and write access. Use a common service account. Containers with private shared memory need a shared host mount. Linux releases the reservations on process exit, including `SIGKILL`. Leave the file in place while processes are running. These locks coordinate participating CS processes only.

`--check-config` and `--dump-config=json` preview the placement without reserving CPUs. Concurrent starts may change the selection. Check the running process dashboard or the startup log fields `owner_cpu`, `helper_cpus`, `preferred_numa_node`, `numa_node` and `rtc_sibling_busy` for the actual placement.

### Verify the disk configuration

Run [`cs_bench local`](../../tools/bench_tool/README.md#single-disk-chunkserver) in an empty scratch directory on the target filesystem. The local workload uses the server resource planner. Pass the production partition count to match an existing disk. Use `cs_bench local --directory "$KYTE_TEST_DATA" --cpus 4 --memory-limit-mib 4096 --partition-count 7 --dump-config=json` to inspect workload settings without mounting storage. This isolated workload ignores server environment variables. Use `cs_bench pread` against a running test CS to include its RPC queues and admission policy.

## Size Blob SDK workers

Set two fields per SDK instance to let the SDK size one shared pool for requests, parallel tasks and CS connections. In a Blob SDK configuration file, use

```yaml
coordinator-endpoints: "127.0.0.1:9700"
cpu-budget: 4
max-memory-bytes: 536870912
```

The C++ equivalents are `SdkOptions::cpu_budget` and `SdkOptions::max_memory_bytes`. C callers pass the CPU count to `kytestore_blob_client_init_with_resources` and set `max_memory_bytes` in the SDK options. In Java use `BlobClient.Options.DEFAULT.withResources(4, 512L << 20)`.

Check `worker-limit`, `control-threads`, `io-threads` and `io-workers-per-disk` in the configuration snapshot. This example runs up to four Photon workers. Control RPCs share the pool and `control-threads` reports zero. An explicit `io-threads` setting must fit the CPU, memory and RPC budgets. Without a CPU budget the defaults are two Photon workers and one dispatcher per disk.

With four resolved Photon workers, the example allows up to 24 concurrent RPC lanes per disk. A 24-CPU budget with sufficient memory allows 24 Photon workers. With the default lane limit, each disk can use up to eight of those Photon workers for its 24 lanes. Requests, parallel tasks, network operations and writer timers share these workers. The SDK creates lanes on demand and shares them across handles. Omitting `connections-per-disk` or setting it to zero selects six per worker up to 24 with a CPU budget, or eight without one. A positive setting overrides this calculation. In both cases `max-inflight-rpcs` caps the result.

When upgrading, account for every SDK instance in the process. Older releases charged only network workers against `cpu-budget`. Reusing a small network-only value can reduce throughput. Start with a budget for the entire SDK and leave `io-threads` and `connections-per-disk` on automatic. For concurrent small reads, increase the budget at a fixed queue depth. Keep the smallest budget that meets the throughput and tail-latency targets. A larger pool can split queued reads into smaller RPCs. To use fewer workers under a larger CPU allocation, set `io-threads` explicitly.

Set `connection-idle-timeout-ms` to adjust the reuse window. The default is 1,000 ms, including when set to zero. An idle secondary RTC socket can close while another RTC is busy. An idle lane releases its primary connection, remaining sockets and stack. A new request reopens the lane automatically. Check `kytestore_sdk_blob_disk_stream_handlers` and `kytestore_sdk_blob_disk_rtc_extra_sockets` for actual usage. The lane ceiling and socket count can differ on multi-RTC disks.

In C++ set `connections_per_disk` and `connection_idle_timeout_ms` in `SdkOptions`. In C use `kytestore_blob_client_init_with_connection_pool` with `io.connections_per_disk` and the timeout in milliseconds. In Java call `options.withConnectionPool(0, 5000)` for automatic sizing and a five-second window.

Check `kytestore_sdk_blob_worker_threads` against `kytestore_sdk_blob_worker_limit` at runtime. The budget includes writer maintenance and optional SSD caching. Allow additional capacity for application threads, independently started Peer endpoints, stream stacks and sockets. See the [SDK resource model](../design/sdk.md) for sizing and metrics.

## Inspect an embedded client

Call the accessor after initialization and before closing the instance. It reads local state without contacting a server or starting a management listener. In typed APIs, an explicit value equal to the initialized default can be indistinguishable from omission.

| Instance | C++ | C | Java |
| --- | --- | --- | --- |
| Blob SDK | `Sdk::GetConfigJson(text)` | `kytestore_blob_config_json` | `BlobClient.configJson()` |
| NeoFS SDK | `Client::GetConfigJson(text)` | `neofs_get_config_json` | `NeoFileSystem.getConfigJson()` |
| KiteCache | `KiteCache::GetConfigJson(text)` | — | — |
| RocksDB plugin | `Database::GetConfigJson()` | — | — |

For the C accessors, first query with a null buffer and zero capacity. The required byte count includes the trailing NUL. Blob returns `KYTESTORE_OK` on the size query and NeoFS returns `KYTESTORE_OUT_OF_RANGE` in keeping with its text API. Allocate that size and repeat the call. The RocksDB plugin reports its own open options and the resolved MANIFEST limit. The application controls access to embedded client diagnostics. The metrics endpoints continue to serve counters only.

## Check a NeoFS mount

The [Linux mount](plugin-neofs.md#mount-neofs-on-linux) uses the SDK's registered Coordinator, namespace, peer and resource settings. `--namespace-id` is an alias for `--namespace` (default 1). Specify the directory with `--mount-target=~/neofs` or an explicit path. The program expands a leading `~/` using the mounting user's absolute `HOME`. It rejects positional paths and `~user`. Run `output/neofs/bin/neofs_mount --coordinator=127.0.0.1:9000 --cpus=2 --memory-mib=256 --mount-target=~/neofs --dump-config=json` to inspect the resolved path and resource plan offline. Only a live mount checks that the directory exists and is empty.

`--allow-other` defaults to `false`. Enable it only for trusted users on a host that permits FUSE sharing and a volume with [inode attributes](plugin-neofs.md#mount-permissions-and-compatibility). Linux checks numeric identities and mode bits on this mount.

The default read/write mount supports [shared and private mmap and close-to-open consistency](plugin-neofs.md#page-cache-and-visibility). Linux manages file pages separately from the SDK memory budget. For a stable training dataset, `--immutable-dataset=true` allows unconditional page reuse and skips close-to-open validation. This mounts the filesystem read-only and lets Linux reuse returned names and attributes for up to 60 seconds. Other clients must leave the dataset unchanged during use. The default is `false`. On a private writable mount, `--metadata-ttl-ms` defaults to 10,000 ms and accepts 0–10,000. Linux can reuse eligible single-link file names and attributes and non-root directory attributes. Each new read-only open validates the file with the NM. For immediate path attribute checks set `--metadata-ttl-ms=0`. Shared writable mounts disable this metadata reuse. The mount reuses the SDK's asynchronous read queue and workers for reads and independent writes. `--cache-extents=true` is the default. Disable it to diagnose extent mapping misses. Linux may still serve cached pages.

For the [small-file training benchmark](../../plugin/neofs/bench/README.md#measure-small-file-training-io), run `output/neofs/bin/neofs_training --check-config --coordinator=127.0.0.1:9000 --cpus=2 --memory-mib=256 --files=4096 --workers=4 --batch-size=8` to check the SDK budget and workload offline. Each worker needs at least one batch. The optional `--stat-on-open=true` uses the C++ `OpenRead` API and requires `--engine=sdk --lookup=false`. The default is `false`. The combined call is timed under Open. The mount automatically combines compatible directory attribute queries before dispatch. Check `metadata_merged` in its shutdown log.

The mount flag `--profile-dispatch=true` enables [FUSE stage timing](plugin-neofs.md#ch14) until unmount. The default is `false`. Use [the local training runner](../../plugin/neofs/bench/README.md#profile-fuse-dispatch) with `--with-fuse --profile-dispatch` to sample dispatcher and process CPU as well.

Use [neofs_fio](plugin-neofs.md#compare-native-and-mounted-io) to compare SDK, mounted and mapped access. For example, validate the benchmark offline with `output/neofs/bin/neofs_fio --check-config --coordinator=127.0.0.1:9000 --cpus=2 --memory-mib=256 --engine=all --mount-target="$HOME/neofs"`. The benchmark and mount have independent SDK budgets and cache settings.

## Size KiteCache

Set `KiteCacheOptions::resources` to the per-handle CPU budget, total managed memory and physical CS RPC ceiling. Use `KiteCache::PlanResources` before connecting and `GetResourcePlan` after opening. The [KiteCache sizing guide](plugin-kitecache.md#size-one-kitecache-instance) explains the shared RocksDB cache, borrowed SDK accounting and optional Linux process limits.

## Size the Blob SDK

Set `cpu-budget` and `max-memory-bytes` on the Blob SDK. Leave `max-inflight-rpcs` at zero for automatic sizing. With a CPU budget the SDK allows 32 physical CS RPCs per resolved IO worker, capped at 4,096 and one per 2 MiB of managed memory. Without a CPU budget the default is 128. A positive override applies across the SDK's handles and disks. Control and Peer RPCs have separate limits. Compare the effective configuration with the current and peak in-flight counters before increasing the limit.

## Inspect KyteTree settings

Run `kyte_tree_bench --dump-config=json` in a build with Photon and benchmarks enabled. The [local metadata driver](../../tools/bench_tool/README.md#kytetree-local-metadata) shares its tree settings with `kytestore::tree::Options`. Use `--memory-bytes` for decoded pages and `--cpus` for the SDK runtime in the driver. Reserve at least eight pages. Include snapshot, routing and recovery memory separately when sizing the process. Keep `--page-bytes` unchanged when reopening an existing tree.

The local driver accepts `--batch-blocks` from 1 to 4,096, with a default of 256. Use `--interval=0` if the batch size does not divide the sampling interval. A larger batch amortizes one durable WAL sync over more operations and increases the latency of a single commit. Increasing `--checkpoint-bytes` reduces repeated page writes under random overwrites and permits a longer WAL replay after failure. Dirty memory can still trigger an earlier checkpoint.

The [KyteTree Blob backend](../../src/core/kytetree/README.md#choose-a-storage-backend) takes an
existing SDK, namespace ID and tree name. Register `kytestore::tree::BlobOptions` alongside the tree
options. The SDK owns the worker and RPC budgets. The tree's page budget does not cap process RSS.

| Registry key | API field | Default | Scope |
| --- | --- | --- | --- |
| `tree-lease-ms` | `lease_ms` | 30,000 ms | Exclusive MS lease, 300 to 86,400,000 ms. Renew every third of the TTL. |
| `tree-replicas` | `replicas` | 3 | Copies of new metadata Blobs, 1 to 64. Existing Blobs retain their original layout. |

Run `./nm_bench.sh --tree=local --dump-config=json` from `plugin/neofs` to check the effective
settings offline. The [paired replay](../../plugin/neofs/bench/nm/README.md#compare-kytetree-backends)
uses `--tree=both` with a disposable cluster. The default `--tree=off` runs only the NM benchmark.
