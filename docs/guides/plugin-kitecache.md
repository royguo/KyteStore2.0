# KiteCache Plugin

KiteCache is a distributed key-value cache for data that an application can regenerate. It runs inside the application process. One KyteStore business namespace holds one cache. Writers share ownership of the key space and forward requests to each other over TCP. A client can read or update any key through an active writer.

A successful `Put` makes the value visible at the owner. With WAL disabled, a crash can lose recent changes or expose a previously published value. Keep an authoritative copy in the source application.

## Architecture

![SDK A serves Shard 0 and buckets 0, 2, 4 and so on. SDK B serves Shard 1 and buckets 1, 3, 5 and so on. The purple arrows show a read from A to B and the reply from B to A.](images/kitecache-plugin-architecture.png)

The diagram shows the first six of 128 buckets. With two active shards and explicit placement, SDK A is the writer for Shard 0 and serves the 64 even-numbered buckets. SDK B is the writer for Shard 1 and serves the 64 odd-numbered buckets. Each bucket has its own RocksDB instance. A [replacement writer](#routing-and-ownership) must explicitly register the same shard.

For `Get("user:225")`, SDK A hashes the key to Bucket 3. Its local routing table maps Bucket 3 to Shard 1 and identifies SDK B as the active writer. A sends the request directly to B over TCP. B checks its lease, reads from memory or fetches a cold block from a ChunkServer, then returns the value or status to A. A handles reads for its own buckets locally.

Below the Blob SDK, blue lines show metadata RPCs and green lines show Blob I/O. The three storage nodes illustrate available placements. A user data file has just one copy by default.

## Run the example

Use a KyteStore cluster with Coordinator, MetaServer (MS) and at least three writable ChunkServer placements. Create a dedicated [business namespace](../../README.md#blob-namespaces) first. The example below assumes that its ID is 7. It creates a persistent cache configuration with 1 GiB of user capacity, one shard and eight buckets. The peer endpoint uses loopback for this single-host example.

Install the [build prerequisites](../design/build.md) including the Snappy development package with CMake support. From the checkout root, build the SDK once, then build KiteCache separately.

```sh
./build.sh
./build.sh --plugin kitecache
./plugin/kitecache/examples/run.sh 127.0.0.1:9700 7
```

Replace the last two arguments with the Coordinator endpoint and test namespace ID. The [example](../../plugin/kitecache/examples/example.cc) links against the installed packages, inserts a key with a 60-second TTL, reads it, extends its lifetime, flushes, inspects usage, reads the published value through a separate Follower registration, deletes the key and flushes again. Look for `value=hello`, `follower=hello` and `exists_after_delete=false`. Run the same command again to reopen the instance. Its descriptor and empty bucket directory can outlive the process.

The driver installs the header, static archives and CMake package under `output/kitecache/`. For a custom installation set `KYTESTORE_SDK_ROOT` and `KITECACHE_ROOT` to the matching prefixes when running the example. An external application can use [the example CMake project](../../plugin/kitecache/examples/CMakeLists.txt) as a starting point.

## Open a distributed instance

Pass Coordinator seeds and `kytestore::kitecache::KiteCacheOptions` to `KiteCache::Initialize`. The cache sizes and owns its Blob SDK. You can also supply an initialized `kytestore::Sdk` and keep it alive through `Close`. Serialize initialization and shutdown with application calls. An ordinary Blob SDK client opens no peer listener. KiteCache starts its listener, bounded connection pool and route refresh during initialization. Use mutually trusted hosts on a private network.

```cpp
#include <kytestore/kitecache/kitecache.h>

kytestore::Status Join(std::string_view coordinator, uint32_t local_ipv4, uint16_t shard,
                       kytestore::kitecache::KiteCache& cache) {
  kytestore::kitecache::KiteCacheOptions options;
  options.namespace_id = 8;
  options.capacity_bytes = 64ULL << 30;
  options.shard_count = 2;
  options.shard_ids = {shard};
  options.bucket_count = 128;
  options.resources = {4, 1ULL << 30, 0};  // CPU cores, total managed bytes, automatic CS RPC limit.
  options.peer.advertise_ipv4 = local_ipv4;
  return cache.Initialize(coordinator, options);
}
```

Call `Join` with shard 0 on one host and shard 1 on the other. Use the same pre-created namespace and a reachable host-order IPv4 address on each host. The default port is ephemeral. Coordinator assigns the SDK IDs. Each writer serves 64 buckets with 512 MiB of user capacity each.

**Upgrade** — Deploy MS and the Blob SDK with batch renewal support first. Use SDK ABI 19, Coordinator topology protocol 4 and KiteCache peer format `KCV3` together. Upgrade all KiteCache clients together. The `KiteCache/6` descriptor selects `KiteCacheFiles/5` directories with immutable Blob IDs. Opening a version 4 or 5 descriptor returns `UNSUPPORTED` and leaves the old data intact. Start in a fresh namespace and warm the cache from the application source.

| Setting | Contract |
|---|---|
| `namespace_id` | One instance per existing namespace. Omission or zero selects `default`, ID 1. Renaming a namespace preserves its ID. |
| `capacity_bytes` | Required positive limit on live, uncompressed user key plus value bytes. Remainder bytes go to the lowest bucket IDs. Each bucket evicts independently. |
| `shard_count` and `bucket_count` | Required positive counts. The shard limit is 65,535. Both counts are immutable. |
| `replica_type`, `replica_count` and `ec` | Immutable protection of Data SST and separated value files. The default is one copy. For replicated data, set `replica_count` to 1–64. For `EcAw` or `EcUaw` leave the count at zero and set the EC geometry. |
| `run_as_read_follower` | Defaults to `false` for a writer. Set to `true` for a read-only follower serving published data. |
| `shard_ids` | Required for both roles. Specify at least one distinct zero-based ID below `shard_count`. To subscribe to every shard, list each ID explicitly. |
| `follower.max_open_buckets` | Local reader startup limit, default 64. Must be positive and cover every bucket in the requested shards, including empty buckets. Writers ignore it. |
| Other `follower` options | Background refresh interval, staleness bound and optional writer fallback. |
| `publish_interval_ms` | Optional writer timer for dirty buckets. Default 0 disables the timer. Native publication and explicit `Flush()` still work. |
| `peer.max_message_bytes` | Default 1 MiB, maximum 16 MiB. Use the same limit everywhere. A remote request needs 30 bytes plus the key and any Put value. A Get reply must fit the entire value. |
| `peer.lease_ms` | Default 9 seconds. One worker renews MS grants in batches every 3 seconds by default. The whole writer stops if it cannot confirm all grants within its 8-second local window. |

A writable opener uses a named lease to publish the instance descriptor. Concurrent initializers reuse the winning descriptor. A capacity, count or protection mismatch returns `CONFLICT` before peer registration. A reader cannot create the instance. If the listener fails after publication, fix its endpoint and reopen with the same configuration. Use a fresh namespace for KiteCache when moving from the earlier experimental Cache plugin. Build all participants against matching SDK and plugin versions.

### Choose shard placement

Use the same `KiteCache::Initialize` entry point on all hosts. For example, in a four-shard instance, configure one writer and one reader on separate hosts as follows. Each host also needs its own advertised address and the same instance settings.

```cpp
options.shard_count = 4;
options.shard_ids = {0, 2};
options.run_as_read_follower = false;
```

```cpp
options.shard_count = 4;
options.shard_ids = {1, 3};
options.run_as_read_follower = true;
```

The writer serves shards 0 and 2. The reader subscribes to 1 and 3. To accept writes for 1 and 3, start another writer covering them. Multiple readers may subscribe to any shard. Set only `run_as_read_follower` for a reader and leave `peer.read_only` at zero.

| Event | Result |
|---|---|
| Reader requires more buckets than `follower.max_open_buckets` | Initialization returns `INVALID_ARGUMENT` with the required and configured counts before any MS lookup or Coordinator registration. |
| Any requested shard already has a writer | The whole writer registration fails with `CONFLICT`. No subset becomes active. |
| No live writer for a shard | Mutations return `UNAVAILABLE` once cached routes expire. Subscribed readers can still use published views. |
| Writer exits | Start a replacement with explicit IDs after shutdown or lease expiry. No other process changes its list. |
| One writer grant is lost | All shards on that writer stop serving. The peer stops renewing its Coordinator registration. [Diagnose and restart the writer](#restart-a-stopped-writer). |

## Size one KiteCache instance

`options.resources` applies to one handle and all its Shards and Buckets. Keep `capacity_bytes` separate. It limits live user data in the distributed cache. Reopening with different local resource settings leaves the namespace descriptor and data readable.

| Input | Default | Scope |
|---|---:|---|
| `resources.cpu_cores` | 4 | Logical CPUs for sizing Blob workers, Peer handlers and Writer compaction. |
| `resources.memory_bytes` | 1 GiB | Total managed bytes. Minimum 64 MiB. |
| `resources.max_inflight_rpcs` | 0 | Automatic physical CS RPC depth across all disks. A positive value sets a ceiling. |

Call `KiteCache::PlanResources(options, plan)` to check the managed configuration offline. It validates the usual geometry, Shard IDs and advertised address. After opening, `GetResourcePlan(plan)` and `GetConfigJson(text)` report the applied limits without network calls. Check host affinity, cgroup v2 quotas and the address-space limit if the effective budget is smaller than requested.

With 4 cores and 1 GiB available, the managed Writer normally gets two Blob IO workers, one concurrent compaction and four Peer handlers. The handlers can wait for IO. Thread count can exceed the CPU budget. Each target can use up to eight lazy TCP connections in this example. The application call window covers local and forwarded operations. Incoming handlers run independently so that peers can serve each other at saturation. Exceeding a window can return `BUSY` before execution.

| Memory share | Managed Writer | Writer borrowing a 512 MiB SDK |
|---|---:|---:|
| Blob SDK including transport | 256 MiB | 512 MiB |
| Request and reply allowance | 128 MiB | 128 MiB |
| Shared RocksDB cache | 640 MiB | 384 MiB |
| MemTable target per CF, included in RocksDB | 128 MiB | 96 MiB |

The managed SDK takes one quarter of the total with a 32 MiB minimum. Exchanges get one eighth up to 256 MiB. The remaining memory backs one shared RocksDB block cache. Its write buffer manager charges MemTables to that same cache and starts flushing at half the RocksDB share. A Follower uses the cache for reads and schedules no Writer compactions. A borrowed SDK counts at its full planned allocation on each handle. Budget other handles in the process separately. Reduce the SDK's limits before creating it if they leave too little room. Incompatible settings fail before cache creation or Peer registration.

RocksDB pins, temporary IO, thread stacks, open database state and caller-owned results can increase process memory above these targets. Leave headroom. Use cgroups for process-wide CPU and resident memory isolation. A dedicated Linux application can also call `kytestore::process::SetLimits({4, 2ULL << 30})` from `<kytestore/cpp/process_limits.h>` before starting any threads. Check the returned status. This restricts inherited CPU affinity and lowers the hard virtual address-space limit for the entire process, including the application and RocksDB. Ordinary initialization never applies these process-wide changes.

Inspect `kytestore_kitecache_rocksdb_cache_usage_bytes` against `kytestore_kitecache_rocksdb_memory_budget_bytes`. MemTable usage is already charged to the cache. Compare `active_calls`, `max_calls` and `admission_rejections_total` under the same prefix when diagnosing `BUSY`.

## Routing and ownership

See [KiteCache routing and writer authority](../design/kitecache.md) for the relationship between registration, effective placement and MS grants. A writer serves only while it holds every configured grant. A cached Coordinator entry can briefly outlive that authority.

`KiteCache::BucketForKey` hashes the binary key with FNV-1a and reduces it modulo `bucket_count`. Bucket `i` always belongs to shard `i % shard_count`. Only a writer that holds the MS grant and the bucket binding can publish data.

```mermaid
sequenceDiagram
    participant App as Application
    participant A as Origin SDK
    participant B as Selected peer
    participant Coordinator
    loop Background refresh
        A->>Coordinator: Load registered endpoints and shard lists
        A->>A: Build and install local routes
    end
    App->>A: KV operation, age 0
    A->>A: Compute bucket and shard, look up cached endpoints
    alt Local writer or subscribed reader
        A->>A: Apply locally under a grant or read a published view
    else No eligible peer
        A->>A: Set UNAVAILABLE
    else Forward once
        A->>A: Choose writer for mutations or rotate read targets
        A->>B: TCP request with bucket and age 1
        B->>B: Validate age, role and local coverage
        alt Accepted
            B-->>A: Local result
        else Stale or unavailable
            B-->>A: Error without another hop
        end
    end
    A-->>App: Result or error
```

Routing uses a local snapshot. Background membership refresh can lag behind a change. A forwarding origin sends one `KCV3` request at most. A peer rejects an age other than 1. Stale routes, unavailable views and interrupted requests return directly to the caller. A lost mutation response can mean `OUTCOME_UNKNOWN`. Cold file reads can still fetch Blob data.

- `Info()` returns the SDK ID and first registered shard. `Topology()` copies the cached peer membership. `TopologySnapshot::Shards(id)` lists Coordinator roles. `BucketOwner()` reports a writer endpoint only when the peer snapshot and local routing table agree. This hint cannot guarantee remote readiness.
- `LocalShard()` reports configured `shard_ids`, active writer `grants` and writable `buckets`. Readers have no grants. Compare each grant with its own shard ID and fence.
- A temporary timeout keeps the old deadline and triggers a retry. A stale fence or an expired deadline stops all local KV calls, forwarding and publication on this writer. Other writers and readers keep their roles.

## Restart a stopped writer

The writer retries a temporary failure only while the previous lease is still valid locally. A `kitecache_renew_failed` warning can be followed by a successful retry. Look for `event=kitecache_writer_stopped` on the application's standard error stream to confirm that the writer has stopped. The application and its Blob SDK stay alive for diagnosis. Unpublished writes can be lost.

For example, a writer with 257 shards sends two MS requests per round, covering up to 256 grants each. If the first reply arrives after the local deadline, the writer stops all 257 shards. The following event is shown on several lines for readability.

```text
event=kitecache_writer_stopped namespace_id=2 sdk_id=1 shard_id=0 fence=1 shard_count=257
reason=lease_expired code=10 status=deadline_exceeded cause=0 cause_status=ok
lease_ms=9000 last_confirmed_send_age_ms=8154 last_step=ms_renewal
coordinator_heartbeat=stopped action=restart_writer
```

Here 8,154 ms have elapsed since the start of the last fully confirmed round. That exceeds the default 8,000 ms local limit. An explicit rejection identifies the failing shard. On a timeout during an MS request, `shard_id` identifies the first shard in that batch. Check the whole assignment.

Use the terminal event's `reason` to choose the first check.

| Reason | First check |
|---|---|
| `ms_renewal` or `ms_inspection` | Compare the logged owner and fence with the current MS grant. Look for a rejected heartbeat or a changed publication. |
| `lease_expired` | Compare `last_confirmed_send_age_ms` with the local cutoff. Use `last_step` to distinguish a Coordinator membership check, MS renewal or waiting for the next round. Check process pauses, MS latency and Coordinator route freshness. A timeout can occur before a failed reply arrives, so `cause_status=ok` can accompany `status=deadline_exceeded`. |
| `coordinator_membership` | Check the registered endpoint, SDK ID and shard list from another live SDK. |
| `ms_publication` | Verify the published bucket after restart. A lost publication reply can hide a committed update. |
| `bucket_failure` | Check application memory pressure and the logged status before restarting. |

### Restore service

1. Inspect `LocalShard()` and `GetMetricsText()` on the stopped writer. The configured `shard_ids` remain visible, `grants` and `buckets` are empty, and `kytestore_kitecache_active_writer` is zero. New KV calls and `Flush()` return `CONFLICT`.
2. Stop new application calls and let in-flight calls finish. Call `Close()` and then `Initialize(sdk, options)` with the same namespace and intended `shard_ids`. To keep the old process for diagnosis, start a separate writer after the old registrations and grants expire.
3. If startup returns `CONFLICT` or `BUSY`, check the [KiteCache dashboard](cluster-admin.md#investigate-a-writer-outage-or-stale-follower) and the topology on another live SDK. Coordinator membership and MS grants expire independently. If another writer already serves the shards, use it. Otherwise retry initialization with backoff.
4. Before resuming traffic, verify that `LocalShard()` reports a grant for every requested shard and the active writer gauge is one. Other SDKs learn the new endpoint during background refresh. A request using an old route can still fail during that interval.

There is no automatic restart or reader promotion. A delayed successful heartbeat cannot restore the old instance. To limit the number of shards affected by a single process failure, distribute fixed shard sets across more writer instances.

## Choose a read path

| Client | Where Get and Exist run | During a writer outage |
|---|---|---|
| Writer | Locally owned bucket or one hop to the registered writer or a subscribed reader. | Other writers keep their own shards. Readers can serve published data. |
| Read follower | Local published view on subscribed shards. Otherwise one hop to a writer or serving follower. | The reader can keep serving published data while MS confirms the bucket heads. If confirmation stops, the local deadline applies. |

For each nonlocal read, writers and followers rotate across the effective writer and the readers covering the assigned shard. Each origin keeps an independent round-robin cursor per logical shard. A departed reader can still be selected until its membership expires and the local routes refresh. That request can return `UNAVAILABLE` even when the writer is healthy. A route failure does not establish whether the key exists. Different peers may return different versions. A writer can see pending writes while a follower reads only a published version. Repeated reads can go backwards. Use immutable versioned keys when this matters.

For training workers that can tolerate delay, use two processes with the same instance settings as in `Join`. Configure each process's own advertised address. On **each writer**, insert `options.publish_interval_ms = 2000;` before initialization to publish small batches periodically. In **each reader**, insert the following before initialization.

```cpp
options.run_as_read_follower = true;
options.shard_ids = {0, 1};
auto& read = options.follower;
read.refresh_interval_ms = 1000;
read.max_staleness_ms = 5000;
read.max_open_buckets = 128;  // Both shards in Join, each with 64 buckets.
read.fallback_to_writer = false;
```

The example subscribes to both shards of a 128-bucket instance. With the default limit of 64, this reader would fail at startup. A reader subscribing to just one of those shards can keep the default. Include empty buckets in the count because the writer can publish to them later. If the split is uneven, the lowest shard IDs receive one extra bucket each. For example, 10 buckets across 3 shards give 4, 3 and 3 buckets. A reader on shards 0 and 2 needs a limit of at least 7.

If `Initialize` fails, inspect `Status::message`. Increase the limit to cover the requested shards or select fewer shards for that reader. This setting is local to each SDK and can change on restart without changing the instance descriptor.

Keep clocks synchronized for TTL. Readers join an existing instance, reject mutations and never run compaction, eviction or cleanup. Restart a writer explicitly to restore writes. `GetBucketUsage` still queries the owner.

```mermaid
sequenceDiagram
    participant W as Writer
    participant MS as MetaServer
    participant F as Follower
    participant CS as ChunkServers
    W->>CS: Append immutable files and bucket directory
    CS-->>W: Write receipts
    W->>MS: SyncBlobMeta for each completed Blob
    MS-->>W: Published EOF
    W->>MS: Publish directory ID under live fence
    MS-->>W: Head committed
    F->>MS: Check all assigned bucket heads in batches
    MS-->>F: Published IDs, including empty slots
    alt Same head or empty bucket
        F->>F: Refresh confirmation time
    else First publication or replaced MANIFEST
        F->>CS: Read published directory and open Data inputs
        F->>F: OpenAsSecondary and verify live files
    else Same MANIFEST with new edits
        F->>CS: Read published directory
        F->>F: Reuse file bindings and append the MANIFEST suffix in memory
        F->>F: TryCatchUpWithPrimary
        F->>CS: Open newly referenced Data files
        F->>F: Verify live files and confirm head
    end
    F->>F: Get or Exist checks head confirmation age and TTL
    opt Block absent locally
        F->>CS: Fetch immutable block
    end
```

The reader builds its bucket list once at startup. The existing maintenance thread checks all assigned heads every `follower.refresh_interval_ms` (default 1,000 ms). A single bucket uses the lease head. Multiple buckets use [read-only head batches](../design/plugin-runtime.md#multiple-independent-heads-on-one-lease) of up to 1,024 IDs. Empty buckets need only a confirmed head. An unchanged head skips directory and file reads.

Each published bucket keeps a RocksDB secondary for the Data CF. On a changed head, the reader fetches the complete directory and MANIFEST. It can open files by Blob ID without looking up each name or issuing a separate stat per file. Normal catch-up reuses unchanged inputs. The first open, MANIFEST replacement or file number reuse can require opening all current Data files. RocksDB may read table metadata and verify BlobDB files before the first application read.

A successful `Initialize` starts background loading. A read can return `UNAVAILABLE` before the first confirmation or `BUSY` while the secondary applies an update to that bucket. `Get` and `Exist` check the local confirmation deadline and TTL. They never initiate catch-up or fetch heads. `GetFollowerStats(stats).views` counts confirmed buckets, including empty ones. Check `oldest_check_age_ms` and `errors` for stale confirmations or failed updates.

Budget for per-database memory, open file handles and one internal RocksDB reclamation thread per open secondary in the bundled version. A replacement can temporarily coexist with the previous secondary. The bucket limit constrains the assignment at startup and does not cap memory usage.

**Visibility.** Small writes may stay in a writer MemTable indefinitely with the timer off. For a training epoch boundary, flush every owner and wait for readers to observe the new sample versions. Shorter timers can create more small SSTs. Publication time, refresh delay and storage I/O all contribute to lag. The staleness limit measures time since confirmation of the published pointer. It cannot bound the age of an unflushed write. An updated or deleted key can still appear in an earlier view. A writer crash can discard unpublished changes.

**Failure handling.** During an MS outage, the reader can use a previously confirmed view until its staleness deadline. A missing input or an incomplete file set prevents the reader from confirming the new head. The background worker retries the open. A file read failure invalidates the affected bucket and returns `UNAVAILABLE`. A missing or expired key returns `NOT_FOUND` for Get or false for Exist. Optional writer fallback applies only to unavailable or busy local views at the origin. An incoming peer request always terminates locally, even with fallback enabled.

## Monitor a process

`GetFollowerStats` and `GetMetricsText` read local state without issuing an RPC. To serve the metrics over HTTP, include `<kytestore/kitecache/metrics_endpoint.h>` and retain a `kytestore::kitecache::MetricsEndpoint` for the life of the cache. After successful initialization check the status of `endpoint.Start(cache, 0x7f000001u, 9108)`. Call `endpoint.Stop()` before `cache.Close()`. The listener is off by default. Use a private host-order IPv4 address for a remote collector. The endpoint has no TLS or authentication.

The exporter reports `kytestore_kitecache_shard_count` and `kytestore_kitecache_bucket_count` for the Namespace. Each process also reports its `assigned_shards` count and `shard_assignment` samples with the same metric prefix. The `shard_ids` label lists up to 128 comma-separated IDs or inclusive ranges per sample, such as `0-2,5`. Each value counts the IDs in that sample. The complete set describes the fixed subscription. A Writer serves that set only while `active_writer` is 1. Request counters and histograms are per SDK, including on a multi-Shard Writer.

Blob SDK metrics are available separately through `Sdk::GetMetricsText`, `kytestore_blob_metrics_text` or Java `BlobClient.metrics()`. An application can expose that OpenMetrics document on its own management route. The KiteCache listener and AdminServer plugin scrape job cover only the plugin.

Follow [Monitor KiteCache applications](cluster-admin.md#monitor-kitecache-applications) to register the endpoints and inspect the plugin dashboard. Compare the oldest head check age with your staleness limit. Correlate refresh failures, writer changes and cleanup events with stderr logs using `namespace_id`, `shard_id` and `sdk_id`.

## Bucket storage and eviction

Each active bucket uses its own embedded RocksDB. MemTables, blocks and separated values share a writer memory budget. RocksDB's filesystem streams SSTs and separated values directly to and from KyteStore Blobs. The writer CPU runs compaction. No local database directory, SSD or staging copy is required.

| Stored object | Contents | Protection |
|---|---|---|
| Data SST | Escaped user key, optional expiration deadline, key footer, inline value or BlobDB reference | User selection, one copy by default |
| BlobDB value file | Large values from Data | Same as Data |
| Policy SST | Key lookup, LRU rank, expiration ordering and byte accounting | Always three replicas |
| Bucket directory | CURRENT, committed MANIFEST prefix and immutable file bindings for both column families | Always three replicas |
| Instance descriptor | Namespace, size limits, shard and bucket counts, data layout | Always three replicas |

The virtual Policy path selects its own layout before the first output fragment. No EC padding is charged to Policy files. The directory records each file's role so reopen, garbage collection and size estimates use the same layout.

| Call | Owner behavior |
|---|---|
| `Put(key, value, ttl_ms)` | Insert or replace in one cross-column-family WriteBatch. TTL is in milliseconds from the owner clock. Zero disables expiration. |
| `Get(key, value)` | Reject expired entries, return `NOT_FOUND` on miss and promote a hit in the bucket's LRU. |
| `Exist(key, found)` | Check visibility without promoting the key. A miss returns `false`. |
| `Touch(key, ttl_ms)` | Change a live key's deadline and promote it. Zero removes its deadline. Missing or expired keys return `NOT_FOUND`. |
| `Delete(key)` | Remove the value and policy entries together. Repeating the deletion succeeds. |
| `Flush()` | Wait for publication of prior local batches. Each bucket commits separately. Flush a forwarded mutation on the owner. |

One eviction worker starts automatically on each active writer. It visits up to 64 buckets per second by default and removes up to 256 keys per periodic visit. It reclaims expired keys first. At 95% occupancy it trims toward 90% in LRU order. A Put under pressure can wake the worker immediately. A single item larger than its bucket returns `NO_SPACE`. A compaction filter can discard expired data while the worker retires its policy records.

`GetBucketUsage` queries the owner. `user_written_bytes` includes live unflushed user bytes. `logical_bytes` and `physical_bytes` estimate the latest published directory and its files, excluding temporary outputs and pending deletions. `Sdk::GetNamespaceUsage` includes other Blobs in the namespace. Physical usage can exceed user capacity. `GetEvictionStats` returns process-local counters including expired keys, evictions, compactions and bucket rebuilds.

### House Cleaner

Eviction removes keys from the cache. RocksDB compaction rewrites files to discard obsolete versions. The House Cleaner unlinks remote files that are no longer in use. It runs automatically on the active writer's shard controller thread and shares that thread with directory publication.

On startup, the writer checks the committed directory pointer (head) for each bucket. Before opening a bucket with no head, it can clear abandoned files under that bucket's private prefix. Once the bucket is open, even a bucket awaiting its first publication can have live files. The cleaner protects the published directory, all files it references and files pinned by the running engine, including uploads. It checks the lease after listing and unlinks by exact Blob ID and name. An uncertain publication suspends cleanup until the writer reacquires ownership and resolves the head.

A paused former writer can finish creating a file after the first scan. The cleaner checks again after startup and periodically revisits buckets, including idle buckets with no open database. It also responds to publication and file retirement. Failed scans are retried. The interval is a target. A slow page can delay publication and other shard control work. An interrupted takeover must recheck ownership before it can retry. Physical space returns asynchronously after the last name is unlinked.

Set these positive fields on `options.house_cleaner` before `Initialize`. Each writer can tune them independently.

| Field | Default | Effect |
|---|---|---|
| `interval_ms` | 300,000 | Target interval between periodic checks of a bucket, in milliseconds. |
| `startup_delay_ms` | 10,000 | Delay in milliseconds before the follow-up check after startup. |
| `buckets_per_round` | 4 | Maximum buckets visited per background round. |
| `page_size` | 64 | Names per listing, up to 256. |
| `unlink_concurrency` | 8 | Maximum concurrent unlinks when clearing an unopened bucket, up to 64. |

Call `GetHouseCleanerStats(stats)` with a `HouseCleanerStats` object. The counters accumulate across local writer grants until the cache closes. Compare `scans` started, listing `pages` processed, names `unlinked` and `failures` over time. A scan with zero unlinks is normal when all files are still in use.

### Writer tuning

These settings can change at reopen. All sizes are bytes in the [public options](../../plugin/kitecache/include/kytestore/kitecache/kitecache.h).

| Field | Default | Effect |
|---|---|---|
| `memtable_bytes` | Auto | One quarter of the RocksDB share up to 128 MiB per CF. Overrides must fit half the share. |
| `max_memory_bytes` | Auto | Optional RocksDB sublimit within the total, at least 4 MiB. |
| `num_levels` and `sst_bytes` | 4 levels and 128 MiB | L0 through L3 and file size target. Preserve all populated levels on reopen. |
| `compression` | `Compression::kSnappy` | Compress new data, policy and separated values. `kNone` disables compression. |
| `blob_threshold_bytes` | 16 KiB | Separate values at or above this size on flush. Zero keeps new values inline. |
| `l0_file_trigger` and `compaction_threads` | 8 and auto | L0 threshold per column family and a shared Writer job limit. Automatic sizing uses one job per four CPU cores, at least one. RocksDB selects files by overlap and deletion density. |
| `eviction` | 1,000 ms interval and 30,000 ms delete flush interval | Control visits, batch size, watermarks and how often idle deletes request publication. |

## Recovery and retries

`RecoveryPolicy::kBestEffort` reopens the last usable remote state by default. WAL is disabled. A crash can lose an acknowledged Put or Delete before publication. `RecoveryPolicy::kCleanStart` clears a one-shard, one-bucket cache once during exclusive writer initialization. `Close` attempts a final local publication while the writer still holds all its grants. Call `Flush` explicitly to check its result.

```mermaid
sequenceDiagram
    participant R as Caller
    participant W as Bucket owner
    participant CS as ChunkServers
    participant MS as MetaServer
    W->>CS: Read referenced input
    alt Temporary failure
        CS-->>W: Busy, unavailable or timeout
        W-->>R: Retryable error, preserve published head
    else Writer classifies the failure as permanent
        W-->>R: Affected bucket unavailable
        W->>W: Stop that bucket and drain native jobs
        W->>CS: Write and sync a new empty directory
        W->>MS: Publish with current shard fence
        alt Publication confirmed
            MS-->>W: New head committed
            W->>W: Reopen bucket and reclaim old files
        else Lease expired or outcome unknown
            W->>W: Stop writer and wait for an explicit restart
        end
    end
```

A missing key alone never triggers recovery. Losing a required file can invalidate the pairing of Data and Policy. KiteCache resets the entire affected bucket, including any of its otherwise readable keys. It keeps healthy sibling buckets available under the same live grant. A failed directory write leaves the damaged bucket closed until a successful retry. The three-copy control files still require enough healthy placements to publish. A missing or invalid instance descriptor fails initialization and requires operator attention.

If RocksDB reports corruption during compaction, the writer pauses that bucket, drains its background jobs and reopens the last published directory. A failed read of an unpublished output leaves the published keys intact. When the directory references the failed Blob, the writer rechecks the same byte range on a fresh handle. If RocksDB alone detected corruption, the writer checks the published SSTs and reads live BlobDB values before restarting compaction. This check can take longer on a large bucket. Writes still in memory can be lost. A manual `Flush` that performs recovery reports an error.

A transient restore error keeps the bucket closed for retry. Two independent restore attempts that report permanent input loss trigger a fenced rebuild of that bucket. If one directory replica fails its checksum while others time out, the Blob SDK reports `UNAVAILABLE` with a temporary cause. The writer preserves the published head and retries. Other buckets on the same shard can continue serving requests while that bucket is closed. Keep an authoritative copy of the data outside KiteCache and monitor the bucket rebuild count during a storage outage.

During restart or recovery, back off on `BUSY`, `CONFLICT` or `UNAVAILABLE` and refresh application state if necessary. A lost mutation reply returns `OUTCOME_UNKNOWN`. The operation may already have run. Check the current key against the source of truth before issuing another mutation.

## Verify a build

The plugin driver builds and runs `kitecache_ut` separately from core UT. With the default release build directories and local PostgreSQL prerequisites, run the following from the checkout root.

```sh
./plugin/kitecache/test-chaos.sh
./plugin/kitecache/test-chaos.sh --large-files
```

The first command starts a private cluster and exercises forwarding, writer conflicts, explicit restarts, eviction, file cleanup and recovery. The second uses four 2 GiB disk images to exercise a 160 MiB flush, cold reopen and secondary reads after deletion. On a shared filesystem, include those 8 GiB when checking free space. Run this case separately if concurrent ChunkServer tests would reach their 90% disk write watermark. Select `--forwarding`, `--house-cleaner` or `--recovery` for a focused run. With custom directories, pass the core UT build and KiteCache build as the first two arguments. See the [test catalog](../../tests/README.md) and [shared SDK, Coordinator and MS interfaces](../design/plugin-runtime.md).

Run `./plugin/kitecache/test-chaos.sh --follower` to check incremental opens, deleted keys, writer restarts and read availability after file reclamation. For repeated training worker failures, select a new report path and run the following on one development host.

```sh
./plugin/kitecache/test-chaos.sh --training --followers 8 --samples 256 --seconds 60 --seed 17001 --report /tmp/kitecache-training.json
```

The [training driver](../../plugin/kitecache/tests/chaos/training.py) launches independent SDK processes and checks deterministic sample bytes through writer and reader failures. It interrupts a writer during publication, replaces readers, takes all writers offline, cold-opens a Follower and restores writers. A correlated failure also removes one writer, a single-shard reader and half the full-coverage readers before starting replacement SDKs. It finishes a complete fault cycle even if the time target has passed. After each replacement the driver verifies two full read rotations from each writer. It checks the exact destination IDs, one outbound call per probe and the sample bytes. Steady-state checks begin after both rotations converge.

| JSON field | Interpretation |
|---|---|
| `status` and `faults` | A successful run reports `passed` after exercising all five failure types. |
| `counts.verified_route_cycles` | Complete rotations across the other writer and all readers subscribed to the destination shard. |
| `counts.follower_head_batches` and `counts.follower_head_slots` | Number of batched lookups and requested heads on full-coverage readers, including unchanged heads. These counters measure SDK calls before any internal retries. |
| `counts.vacant_writes_rejected` | Writes refused by a surviving writer when the requested shard has no writer. |
| `counts.departed_read_targets` | Transition probes that still selected a departed SDK and failed. The field can be absent when zero. |
| `latency_ms.read_routes_converged` | Time spent probing until both writer rotations passed. It excludes the earlier wait for writer ownership. |
| `counts.interrupted_lost` | Loss of the private test key whose upload was interrupted before acknowledgement. The published corpus is checked separately. |

These are local fault simulations. Validate throughput and skew separately on the intended training network.
