# KiteCache Plugin

KiteCache is a distributed key-value cache for data that an application can regenerate. It runs inside the application process. One KyteStore business namespace holds one cache. Writers share ownership of the key space and forward requests to each other over TCP. A client can read or update any key through an active writer.

A successful `Put` makes the value visible at the owner. With WAL disabled, a crash can lose recent changes or expose a previously published value. Keep an authoritative copy in the source application.

## Architecture

![SDK A serves Shard 0 and buckets 0, 2, 4 and so on. SDK B serves Shard 1 and buckets 1, 3, 5 and so on. The purple arrows show a read from A to B and the reply from B to A.](images/kitecache-plugin-architecture.png)

The diagram shows the first six of 128 buckets. With two active shards and default placement, SDK A is the writer for Shard 0 and serves the 64 even-numbered buckets. SDK B is the writer for Shard 1 and serves the 64 odd-numbered buckets. Each bucket has its own RocksDB instance. [Reassignment or failover](#routing-and-ownership) can change which writer serves a bucket.

For `Get("user:225")`, SDK A hashes the key to Bucket 3. Its local routing table maps Bucket 3 to Shard 1 and identifies SDK B as the active writer. A sends the request directly to B over TCP. B checks its lease, reads from memory or fetches a cold block from a ChunkServer, then returns the value or status to A. A handles reads for its own buckets locally.

Below the Blob SDK, blue lines show metadata RPCs and green lines show Blob I/O. The three storage nodes illustrate available placements. A user data file has just one copy by default.

## Run the example

Use a KyteStore cluster with RootServer (RS), MetaServer (MS) and at least three writable ChunkServer placements. Create a dedicated [business namespace](../../README.md#blob-namespaces) first. The example below assumes that its ID is 7. It creates a persistent cache configuration with 1 GiB of user capacity, one shard and eight buckets. The peer endpoint uses loopback for this single-host example.

Install the [build prerequisites](../design/build.md) including the Snappy development package with CMake support. From the checkout root, build the SDK once, then build KiteCache separately.

```sh
./build.sh
./build.sh --plugin kitecache
./plugin/kitecache/examples/run.sh 127.0.0.1:9700 7
```

Replace the last two arguments with the RS endpoint and test namespace ID. The [example](../../plugin/kitecache/examples/example.cc) links against the installed packages, inserts a key with a 60-second TTL, reads it, extends its lifetime, flushes, inspects usage, reads the published value through a separate Follower registration, deletes the key and flushes again. Look for `value=hello`, `follower=hello` and `exists_after_delete=false`. Run the same command again to reopen the instance. Its descriptor and empty bucket directory can outlive the process.

The driver installs the header, static archives and CMake package under `output/kitecache/`. For a custom installation set `KYTESTORE_SDK_ROOT` and `KITECACHE_ROOT` to the matching prefixes when running the example. An external application can use [the example CMake project](../../plugin/kitecache/examples/CMakeLists.txt) as a starting point.

## Open a distributed instance

Pass an initialized `kytestore::Sdk` and `kytestore::kitecache::KiteCacheOptions` to `KiteCache::Initialize`. Keep the SDK alive through `Close`. Serialize initialization and shutdown with application calls. An ordinary Blob SDK client opens no peer listener. KiteCache starts its listener, bounded connection pool and route refresh during initialization. Use mutually trusted hosts on a private network.

```cpp
#include <kytestore/kitecache/kitecache.h>

kytestore::Status Join(const kytestore::Sdk& sdk, uint32_t local_ipv4,
                       kytestore::kitecache::KiteCache& cache) {
  kytestore::kitecache::KiteCacheOptions options;
  options.namespace_id = 8;
  options.capacity_bytes = 64ULL << 30;
  options.shard_count = 2;
  options.bucket_count = 128;
  options.peer.advertise_ipv4 = local_ipv4;
  return cache.Initialize(sdk, options);
}
```

Run this configuration on two application hosts using the same pre-created namespace and a reachable host-order IPv4 address on each. An ephemeral port is selected by default. Each active writer normally serves 64 buckets. Each bucket has 512 MiB of user capacity in this example. The SDK receives its SDK and shard IDs from RS.

| Setting | Contract |
|---|---|
| `namespace_id` | One instance per existing namespace. Omission or zero selects `default`, ID 1. Renaming a namespace preserves its ID. |
| `capacity_bytes` | Required positive limit on live, uncompressed user key plus value bytes. Remainder bytes go to the lowest bucket IDs. Each bucket evicts independently. |
| `shard_count` and `bucket_count` | Required positive counts. The shard limit is 65,535. Assignment changes can move buckets between shards without changing either count. |
| `replica_type`, `replica_count` and `ec` | Immutable protection of Data SST and separated value files. The default is one copy. For replicated data, set `replica_count` to 1–64. For `EcAw` or `EcUaw` leave the count at zero and set the EC geometry. |
| `run_as_read_follower` | Defaults to `false` for a writer. Set to `true` for a read-only follower serving published data. |
| `shard_ids` | Optional distinct IDs in `[0, shard_count)` for either role. An empty vector requests one automatic writer shard or subscribes a follower to all shards. |
| `takeover_vacant_shards` | Defaults to `true`. Allow this process to cover gaps in its own role. Set to `false` for strictly fixed local coverage. |
| `follower` | Local read view cache, refresh interval, staleness bound and optional writer fallback. |
| `peer.read_only` | With follower mode off, setting this to 1 selects a forwarding-only proxy for reads from the current writer. |
| `publish_interval_ms` | Optional writer timer for dirty buckets. Default 0 disables the timer. Native publication and explicit `Flush()` still work. |
| `peer.max_message_bytes` | Default 1 MiB, maximum 16 MiB. Use the same limit everywhere. A remote request needs 38 bytes plus the key and any Put value. A Get reply must fit the entire value. |
| `peer.lease_ms` | Default 9 seconds. The writer renews its MS grant separately from RS membership. Its local admission window closes before expiry. |

A writable opener uses a named lease to publish the instance descriptor. Concurrent initializers reuse the winning descriptor. A capacity, count or protection mismatch returns `CONFLICT` before peer registration. A reader cannot create the instance. If the listener fails after publication, fix its endpoint and reopen with the same configuration. Use a fresh namespace for KiteCache when moving from the earlier experimental Cache plugin. Build all participants against matching SDK and plugin versions.

### Choose shard placement

Use the same `KiteCache::Initialize` entry point on all hosts. For example, in a four-shard instance, configure one writer and one reader on separate hosts as follows. Each host also needs its own advertised address and the same instance settings.

```cpp
options.shard_count = 4;
options.shard_ids = {0, 2};
options.run_as_read_follower = false;
options.takeover_vacant_shards = false;
```

```cpp
options.shard_count = 4;
options.shard_ids = {1, 3};
options.run_as_read_follower = true;
options.takeover_vacant_shards = true;
```

The writer serves Shards 0 and 2 locally. To accept mutations for 1 and 3, start another writer covering those shards. Without one, those mutations return `UNAVAILABLE` even when a reader covers both. With 128 buckets and no overrides, the writer owns 64 buckets. The reader subscribes to 1 and 3. It can temporarily cover 0 or 2 when those shards have no reader. The reader still needs previously published data to return a hit. Set `takeover_vacant_shards = false` on the reader as well to restrict it to 1 and 3. Duplicate and out-of-range IDs fail before descriptor creation. One SDK uses one RS registration, one TCP endpoint and one connection pool across its roles.

| Gap in the cached topology | Temporary coverage | When a fixed member returns |
|---|---|---|
| No writer on a shard | Elected writers allowing takeover share the vacant buckets. The new owners need live MS grants. | Writers transfer the buckets back under fencing. |
| No reader subscribed to a shard | One willing reader takes its subscription. Empty shards rotate across willing SDK IDs. | The temporary reader drops that subscription and retires unused views. |
| No writer or reader available for the request | Return `UNAVAILABLE` without sending a packet. | A later background refresh can make new requests routable. |

Read coverage and write ownership change independently. A reader never acquires a write lease, publishes data or runs cleanup. Multiple readers may subscribe to the same shard. One all-shard reader already covers every read subscription.

## Routing and ownership

See [KiteCache routing and writer authority](../design/kitecache.md) for the relationship between registration, effective placement and MS grants. An SDK can be registered for several shards but hold only some of their grants.

`KiteCache::BucketForKey` hashes the binary key with FNV-1a and reduces it modulo `bucket_count`. Bucket `i` initially belongs to shard `i % shard_count`. Committed bucket moves change this logical assignment. The oldest live writable SDK on each shard wins that election. A writer can be active on one shard and on standby on another. Standbys may submit forwarded requests. Only the destination with the bucket and a valid MS grant can execute mutations.

```mermaid
sequenceDiagram
    participant App as Application
    participant A as Origin SDK
    participant B as Selected peer
    participant RS as RootServer
    loop Background refresh
        A->>RS: Load membership and bucket assignments
        A->>A: Build and install local routes
    end
    App->>A: KV operation, age 0
    A->>A: Hash the key and look up the cached assignment
    alt Local writer or subscribed reader
        A->>A: Apply locally under a grant or read a published view
    else No eligible peer
        A->>A: Set UNAVAILABLE
    else Forward once
        A->>A: Choose writer for mutations or rotate read targets
        A->>B: TCP request with bucket, revision and age 1
        B->>B: Validate age, role and local coverage
        alt Accepted
            B-->>A: Local result
        else Stale or unavailable
            B-->>A: Error without another hop
        end
    end
    A-->>App: Result or error
```

Routing uses a local snapshot. Background membership refresh and periodic assignment reconciliation can lag behind a change. A forwarding origin sends one `KCV2` request at most. A peer rejects an age other than 1. Stale assignments, unavailable views and interrupted requests return directly to the caller. A lost mutation response can mean `OUTCOME_UNKNOWN`. Cold file reads can still fetch Blob data.

- `Info()` returns the SDK ID and first registered shard. `Topology()` copies the cached peer membership. `TopologySnapshot::Shards(id)` lists RS roles. `BucketOwner()` reports the effective writer for a bucket.
- `LocalShard()` reports configured `shard_ids`, active writer `grants`, writable `buckets`, effective follower `read_shard_ids` and the assignment revision. Empty configured IDs on a follower mean all shards. Use the per-role grant list for fences.
- `ReassignBuckets()` atomically changes up to 1,024 logical assignments using the expected revision and a unique request ID. Replay the identical assignment request after an ambiguous response. Each process adopts the revision asynchronously.
- The writer renews a separate MS grant per elected shard on one thread. Admission covers the complete local set. A changed set or revoked grant can temporarily pause all local buckets while the SDK drains, binds and restores them. Each bucket publishes independently under its parent grant. A previous grant cannot publish over its successor.

## Choose a read path

| Client | Where Get and Exist run | During a writer outage |
|---|---|---|
| Writer | Locally owned bucket or one hop to an elected writer or serving follower. | Another writer may take over. A follower can serve published data. |
| Read-only proxy | One hop to the effective writer, including unflushed values and normal LRU behavior. | Returns an error if no writer is available. |
| Read follower | Local published view on subscribed shards. Otherwise one hop to a writer or serving follower. | Published views remain usable until the local confirmation deadline. |

For each nonlocal read, writers and followers rotate across the effective writer and the readers covering the assigned shard. Each origin keeps an independent round-robin cursor per logical shard. A departed reader can still be selected until its membership expires and the local routes refresh. That request can return `UNAVAILABLE` even when the writer is healthy. A route failure does not establish whether the key exists. Different peers may return different versions. A writer can see pending writes while a follower reads only a published version. Repeated reads can go backwards. Use immutable versioned keys when this matters.

For training workers that can tolerate delay, use two processes with the same instance settings as in `Join`. Configure each process's own advertised address. On **each writer**, insert `options.publish_interval_ms = 2000;` before initialization to publish small batches periodically. In **each reader**, insert the following before initialization.

```cpp
options.run_as_read_follower = true;
auto& read = options.follower;
read.refresh_interval_ms = 1000;
read.max_staleness_ms = 5000;
read.max_open_buckets = 64;
read.fallback_to_writer = false;
```

These are the reader defaults. Keep clocks synchronized for TTL. Readers join an existing instance, reject mutations and never run compaction, eviction or cleanup. Use a writable standby if you need a replacement writer. `GetBucketUsage` still queries the owner.

```mermaid
sequenceDiagram
    participant W as Writer
    participant MS as MetaServer
    participant F as Follower
    participant CS as ChunkServers
    W->>CS: Sync immutable files and bucket directory
    W->>MS: Publish directory ID under live fence
    MS-->>W: Head committed
    F->>MS: Check opened buckets in batches
    MS-->>F: Published IDs, including empty slots
    alt Head changed
        F->>CS: Open new directory and Data files
        F->>F: Replace complete read view
    else Same head
        F->>F: Refresh confirmation time
    end
    F->>F: Get or Exist checks view age and TTL
    opt Block absent locally
        F->>CS: Fetch immutable block
    end
```

The background worker warms subscribed buckets up to `max_open_buckets`, checks resident heads on its timer and replaces a view only after opening the new directory. A cold call records demand for a later refresh and returns `UNAVAILABLE`. A hot Get or Exist checks the local view deadline and TTL. It never inspects a head or waits for an open. A single bucket uses the lease head. Multiple buckets use [read-only head batches](../design/plugin-runtime.md#multiple-independent-heads-on-one-lease) of up to 1,024 IDs. A local LRU limits the number of resident views. A reader can observe different publications across buckets.

**Visibility.** Small writes may stay in a writer MemTable indefinitely with the timer off. For a training epoch boundary, flush every owner and wait for readers to observe the new sample versions. Shorter timers can create more small SSTs. Publication time, refresh delay and storage I/O all contribute to lag. The staleness limit measures time since confirmation of the published pointer. It cannot bound the age of an unflushed write. An updated or deleted key can still appear in an earlier view. A writer crash can discard unpublished changes.

**Failure handling.** During an MS outage, the reader can use a previously confirmed view until its staleness deadline. A lost input invalidates that view and the background worker retries the open. A missing or expired key returns `NOT_FOUND` for Get or false for Exist. Optional writer fallback applies only to unavailable or busy local views at the origin. An incoming peer request always terminates locally, even with fallback enabled.

## Monitor a process

`GetFollowerStats` and `GetMetricsText` read local state without issuing an RPC. To serve the metrics over HTTP, include `<kytestore/kitecache/metrics_endpoint.h>` and retain a `kytestore::kitecache::MetricsEndpoint` for the life of the cache. After successful initialization check the status of `endpoint.Start(cache, 0x7f000001u, 9108)`. Call `endpoint.Stop()` before `cache.Close()`. The listener is off by default. Use a private host-order IPv4 address for a remote collector. The endpoint has no TLS or authentication.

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

On takeover, the writer checks the committed directory pointer (head) for each bucket. Before opening a bucket with no head, it can clear abandoned files under that bucket's private prefix. Once the bucket is open, even a bucket awaiting its first publication can have live files. The cleaner protects the published directory, all files it references and files pinned by the running engine, including uploads. It checks the lease after listing and unlinks by exact Blob ID and name. An uncertain publication suspends cleanup until the writer reacquires ownership and resolves the head.

A paused former writer can finish creating a file after the first scan. The cleaner checks again after takeover and periodically revisits buckets, including idle buckets with no open database. It also responds to publication and file retirement. Failed scans are retried. The interval is a target. A slow page can delay publication and other shard control work. An interrupted takeover must recheck ownership before it can retry. Physical space returns asynchronously after the last name is unlinked.

Set these positive fields on `options.house_cleaner` before `Initialize`. Each writer can tune them independently.

| Field | Default | Effect |
|---|---|---|
| `interval_ms` | 300,000 | Target interval between periodic checks of a bucket, in milliseconds. |
| `takeover_delay_ms` | 10,000 | Delay in milliseconds before the follow-up check after takeover. |
| `buckets_per_round` | 4 | Maximum buckets visited per background round. |
| `page_size` | 64 | Names per listing, up to 256. |
| `unlink_concurrency` | 8 | Maximum concurrent unlinks when clearing an unopened bucket, up to 64. |

Call `GetHouseCleanerStats(stats)` with a `HouseCleanerStats` object. The counters accumulate across local writer grants until the cache closes. Compare `scans` started, listing `pages` processed, names `unlinked` and `failures` over time. A scan with zero unlinks is normal when all files are still in use.

### Writer tuning

These settings can change at reopen. All sizes are bytes in the [public options](../../plugin/kitecache/include/kytestore/kitecache/kitecache.h).

| Field | Default | Effect |
|---|---|---|
| `memtable_bytes` | 128 MiB | Target per column-family buffer. |
| `max_memory_bytes` | 512 MiB | Shared soft budget, at least twice the buffer size. Pinned data and in-flight work can exceed it. |
| `num_levels` and `sst_bytes` | 4 levels and 128 MiB | L0 through L3 and file size target. Preserve all populated levels on reopen. |
| `compression` | `Compression::kSnappy` | Compress new data, policy and separated values. `kNone` disables compression. |
| `blob_threshold_bytes` | 16 KiB | Separate values at or above this size on flush. Zero keeps new values inline. |
| `l0_file_trigger` and `compaction_threads` | 8 and 2 | L0 threshold per column family and a shared per-writer job limit. RocksDB selects files by overlap and deletion density. |
| `eviction` | 1,000 ms interval and 30,000 ms delete flush interval | Control visits, batch size, watermarks and how often idle deletes request publication. |

## Recovery and retries

`RecoveryPolicy::kBestEffort` reopens the last usable remote state by default. WAL is disabled. A crash can lose an acknowledged Put or Delete before publication. `RecoveryPolicy::kCleanStart` clears a one-shard, one-bucket cache once during exclusive writer initialization. `Close` attempts a final local publication. Call `Flush` explicitly to check its result.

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
            W->>MS: Reacquire and inspect committed heads
        end
    end
```

A missing key alone never triggers recovery. Losing a required file can invalidate the pairing of Data and Policy. KiteCache resets the entire affected bucket, including any of its otherwise readable keys. It keeps healthy sibling buckets available under the same live grant. A failed directory write leaves the damaged bucket closed until a successful retry. The three-copy control files still require enough healthy placements to publish. A missing or invalid instance descriptor fails initialization and requires operator attention.

If RocksDB reports corruption during compaction, the writer pauses that bucket, drains its background jobs and reopens the last published directory. A failed read of an unpublished output leaves the published keys intact. When the directory references the failed Blob, the writer rechecks the same byte range on a fresh handle. If RocksDB alone detected corruption, the writer checks the published SSTs and reads live BlobDB values before restarting compaction. This check can take longer on a large bucket. Writes still in memory can be lost. A manual `Flush` that performs recovery reports an error.

A transient restore error keeps the bucket closed for retry. Two independent restore attempts that report permanent input loss trigger a fenced rebuild of that bucket. If one directory replica fails its checksum while others time out, the Blob SDK reports `UNAVAILABLE` with a temporary cause. The writer preserves the published head and retries. Other buckets on the same shard can continue serving requests while that bucket is closed. Keep an authoritative copy of the data outside KiteCache and monitor the bucket rebuild count during a storage outage.

During handoff or recovery, back off on `BUSY`, `CONFLICT` or `UNAVAILABLE` and refresh application state if necessary. A lost mutation reply returns `OUTCOME_UNKNOWN`. The operation may already have run. Check the current key against the source of truth before issuing another mutation.

## Verify a build

The plugin driver builds and runs `kitecache_ut` separately from core UT. With the default release build directories and local PostgreSQL prerequisites, run the following from the checkout root.

```sh
./plugin/kitecache/test-chaos.sh
./plugin/kitecache/test-chaos.sh --large-files
```

The first command starts a private cluster and exercises forwarding, reassignments, eviction, file cleanup and recovery. The second uses four 2 GiB disk images for 160 MiB flush and reopen cases. Select `--forwarding`, `--house-cleaner` or `--recovery` for a focused run. With custom directories, pass the core UT build and KiteCache build as the first two arguments. See the [test catalog](../../tests/README.md) and [shared SDK, RS and MS interfaces](../design/plugin-runtime.md).

For a focused reader check, run `./plugin/kitecache/test-chaos.sh --follower`. For repeated training worker failures, select a new report path and run the following on one development host.

```sh
./plugin/kitecache/test-chaos.sh --training --followers 8 --samples 256 --seconds 60 --seed 17001 --report /tmp/kitecache-training.json
```

The [training driver](../../plugin/kitecache/tests/chaos/training.py) launches independent SDK processes and checks deterministic sample bytes through writer, proxy and Follower failures. It interrupts a writer during publication, replaces readers, takes all writers offline, cold-opens a Follower and restores writers. A correlated failure also removes one writer, the proxy and half the Followers before starting replacement SDKs. It finishes a complete fault cycle even if the time target has passed. After each replacement the driver verifies two full read rotations from each writer. It checks the exact destination IDs, one outbound call per probe and the sample bytes. Steady-state checks begin after both rotations converge.

| JSON field | Interpretation |
|---|---|
| `status` and `faults` | A successful run reports `passed` after exercising all five failure types. |
| `counts.verified_route_cycles` | Complete rotations across the other writer and all current followers. |
| `counts.departed_read_targets` | Transition probes that still selected a departed SDK and failed. The field can be absent when zero. |
| `latency_ms.read_routes_converged` | Time spent probing until both writer rotations passed. It excludes the earlier wait for writer ownership. |
| `counts.interrupted_lost` | Loss of the private test key whose upload was interrupted before acknowledgement. The published corpus is checked separately. |

These are local fault simulations. Validate throughput and skew separately on the intended training network.
