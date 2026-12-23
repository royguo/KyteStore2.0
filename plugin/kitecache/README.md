# KiteCache Plugin

KiteCache runs a distributed key-value cache inside application processes. Each namespace has independent members, routes and storage. Read the [user guide](../../docs/guides/plugin-kitecache.md) for deployment, API semantics, recovery and writer tuning.

## Build and link

Install the Snappy development package with its CMake config, build the core SDK, then run `./build.sh --plugin kitecache`. The driver compiles and tests the plugin against the installed SDK and installs the static library, public header and CMake package in `output/kitecache/`. When using a host-linked SDK without a package manifest, use the same C++ standard library flags as the application. An ordinary KyteStore build leaves KiteCache disabled.

An application links `KyteStore::kitecache` from `find_package(KiteCache CONFIG REQUIRED)`. Supply both the SDK and KiteCache install prefixes to CMake. The application also needs the Snappy development package. Pass Coordinator seeds to let KiteCache size and own a Blob SDK. When supplying an existing SDK, keep it alive through `KiteCache::Close()`.

```cpp
#include <kytestore/kitecache/kitecache.h>

kytestore::Status OpenOrders(std::string_view coordinator, kytestore::kitecache::KiteCache& cache) {
  kytestore::kitecache::KiteCacheOptions options;
  options.namespace_id = 1;
  options.capacity_bytes = 1ull << 30;
  options.shard_count = 2;
  options.shard_ids = {0};
  options.bucket_count = 128;
  options.resources = {4, 1ULL << 30, 0};  // CPU cores, total managed bytes, automatic CS RPC limit.
  options.peer.advertise_ipv4 = 0x7f000001;  // Loopback for one host. Set a reachable IPv4 for multiple hosts.
  return cache.Initialize(coordinator, options);
}
```

Use `KiteCache::PlanResources(options, plan)` before connecting. See [resource budgets](../../docs/guides/plugin-kitecache.md#size-one-kitecache-instance) for the Blob, Peer and RocksDB shares and optional process limits.

## Initialize and route requests

See [routing and writer authority](../../docs/design/kitecache.md) for the division of work between Coordinator membership, SDK routing and MS leases.

Create the business namespace beforehand. A writable opener can create the instance. Only Data SSTs and separated BlobDB values use the selected data layout. They default to one replica. Policy SSTs, bucket directories and the descriptor always use three replicas, including when the user selects EC. Provide at least three writable placements. Capacity, shard count, bucket count and redundancy must match on every open. Capacity limits the live, uncompressed key and value bytes, divided evenly among buckets. Lower bucket IDs receive the remainder bytes. Conflicting configurations return CONFLICT before registration. Use `DescriptorId()` for the descriptor Blob ID, `Info()` for the SDK ID and first registered shard, and `LocalShard()` for the effective grants, buckets and reader subscriptions.

Writers and readers use `KiteCache::Initialize` and must specify `options.shard_ids`, for example `{0, 2}` in a four-shard namespace. Set `options.run_as_read_follower = true` for a reader. Each shard admits one writer and many readers. A conflicting writer fails the entire registration. A vacant shard waits for an explicit writer restart. See [shard placement](../../docs/guides/plugin-kitecache.md#choose-shard-placement). Use a fresh namespace for the version 6 descriptor and the bucket directories with immutable Blob IDs.

Writers renew up to 256 MS grants per RPC. Loss of one grant stops all shards on that writer, including forwarding and the Coordinator heartbeat. The process stays available for diagnostics. See [restart a stopped writer](../../docs/guides/plugin-kitecache.md#restart-a-stopped-writer) for the log fields and recovery steps.

A writer accepts `Put`, `Get`, `Delete`, `Exist` and `Touch`. A read follower accepts `Get` and `Exist`. Remote mutations go to the effective writer. Remote reads rotate across that writer and serving followers using cached topology. Requests carry a one-hop budget. A writer can see unpublished data, so two targets can return different versions. The writer applies TTL, LRU and capacity checks. `Flush` covers local buckets only.

Set `options.follower.max_open_buckets` (default 64) to cover every bucket assigned to the reader, including empty ones. An oversized subscription fails at initialization with `INVALID_ARGUMENT` and the required and configured counts in `Status::message`. The reader keeps one RocksDB secondary per published bucket. Its maintenance thread calls `OpenAsSecondary` on the first publication and `TryCatchUpWithPrimary` when the MANIFEST advances. An unchanged head only refreshes the confirmation time. Configure `publish_interval_ms` on writers or call `Flush()` on each owner to publish small writes. Reads can return `UNAVAILABLE` during the initial load or `BUSY` while the secondary applies an update. See [read modes and visibility](../../docs/guides/plugin-kitecache.md#choose-a-read-path) and [process monitoring](../../docs/guides/plugin-kitecache.md#monitor-a-process).

Use the same `peer.max_message_bytes` on all members. The default is 1 MiB and the limit is 16 MiB. Allow 30 bytes plus the binary key and Put value for requests, and the entire value for Get replies. Rebuild all members together for the KCV3 peer format. A restart can return `BUSY`, `CONFLICT` or `UNAVAILABLE`. A lost write reply returns `OUTCOME_UNKNOWN`. Reconcile that key before issuing a new mutation.

Only use KiteCache for data you can regenerate. A confirmed loss of an immutable input can reset its entire bucket. Unpublished changes can disappear on a crash. Check `EvictionStats::bucket_rebuilds` through `GetEvictionStats` to monitor automatic recovery.

## Background maintenance

Active writers start both maintenance workers automatically. The Eviction Worker removes expired keys and evicts least recently used keys under capacity pressure. RocksDB compacts the resulting versions and deletions. The [House Cleaner](../../docs/guides/plugin-kitecache.md#house-cleaner) runs on the shard controller thread and unlinks obsolete remote files, including abandoned uploads from former writers. Tune it through `KiteCacheOptions::house_cleaner` and monitor it with `GetHouseCleanerStats`.

## Source map

| Directory | Responsibility |
|---|---|
| [Public C++ header](include/kytestore/kitecache/kitecache.h) and [entry point](src/kitecache.cc) | API, lifecycle, validated settings, descriptor and peer initialization |
| [Follower](src/follower/) | Fixed reader bucket list, batched head checks and [RocksDB secondary catch-up](src/bucket/secondary.cc) |
| [Monitoring](src/monitoring/) | Local counters, structured logs and optional HTTP metrics |
| [Shard](src/shard/) | Key placement, lease renewal, ownership changes and single-hop forwarding |
| [Bucket](src/bucket/) | Data and Policy column families, capacity, publication and bucket recovery |
| [Blob filesystem](src/bucket/blob_fs/) | Remote readers, streamed writers, per-file layout and lifetime tracking |
| [Eviction](src/eviction/) | Rotating TTL and LRU sweeps and pressure admission. RocksDB selects compactions. |
| [House Cleaner](src/house_cleaner/) | Grant-scoped startup, event-driven and periodic recovery of unreferenced remote files |
| [Unit tests](tests/ut/) and [Chaos tests](tests/chaos/) | Standalone `kitecache_ut` and `kitecache_chaos_client` binaries |

[Run the example](../../docs/guides/plugin-kitecache.md#run-the-example) · [Run the tests](../../docs/guides/plugin-kitecache.md#verify-a-build) · [Shared SDK protocol](../../docs/design/plugin-runtime.md)
