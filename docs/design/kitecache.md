# KiteCache routing and writer authority

[Use KiteCache](../guides/plugin-kitecache.md) covers configuration and the public API. This page describes how one process serves multiple shards and what happens when a member or grant expires.

## Three decisions for one key

| Decision | State | Where it is made |
|---|---|---|
| Which logical shard owns the bucket? | FNV-1a of the key modulo the bucket count, then `bucket_id % shard_count` | [Key hash](../../plugin/kitecache/src/shard/plan.cc) and [fixed stripes](../../plugin/kitecache/src/shard/shard.cc) |
| Which SDK can take the request? | Cached member roles, exclusive writers and explicit follower subscriptions | [Blob SDK peer routes](../../src/sdk/peer/routes.cc) and [KiteCache read routes](../../plugin/kitecache/src/shard/read_routes.cc) |
| Which writer can publish the bucket? | A live MS parent lease with a matching owner, fence and bucket binding | [KiteCache ownership](../../plugin/kitecache/src/shard/ownership.cc) and [MS lease decisions](../../src/metaserver/lease/lease.cc) |

A process registers one endpoint and a fixed, nonempty set of shards in the namespace's `kitecache` group. RS assigns one SDK ID. Registration is atomic across the entire list. KiteCache uses the [generic directory](plugin-runtime.md) for membership only. It keeps no bucket assignments in RS. The independent resource group API remains available to other plugins.

With four shards, writer A on {0, 2} and writer B on {1}, bucket 7 belongs to shard 3. Until a writer starts on shard 3, writes to bucket 7 fail. A reader on {1, 3} can still open the last published head for bucket 7. A new writer requesting {2, 3} conflicts with A and reserves neither shard.

## One-hop routing

[PeerConnection](../../include/kytestore/cpp/peer.h) refreshes membership in a background watcher. [Shard maintenance](../../plugin/kitecache/src/shard/shard.cc) reads this cache and installs a new routing table under a local gate. A membership change affects destinations only. The SDK never expands its own shard set. `BucketOwner` checks the installed writer against the peer cache and returns `UNAVAILABLE` during disagreement. The receiver validates a mutation's sender against its cached writer entry for the claimed source shard.

```mermaid
sequenceDiagram
    participant App as Application
    participant A as Origin SDK
    participant B as Selected peer
    participant RS as RootServer
    App->>A: Get a nonlocal key
    A->>A: Select a destination from the installed plan
    alt No eligible destination
        A-->>App: UNAVAILABLE
    else One destination
        A->>B: KCV3 request with bucket and age 1
        alt Peer is absent or rejects the route
            B--xA: Transport failure or route refusal
            A-->>App: Return the error
        else Peer can serve the bucket
            B->>B: Execute against local writer or follower state
            B-->>A: Local result
            A-->>App: Return the result
        end
    end
    A->>RS: Background refresh on its own schedule
    RS-->>A: Membership snapshot for later calls
```

Each origin rotates nonlocal reads across the effective writer and covering followers. Its cursor is per logical shard and survives plan replacement. A follower with a usable local view reads locally. The optional fallback to the writer applies only to a locally originated read with an unavailable or busy view. A mutation always targets the effective writer. [The handler](../../plugin/kitecache/src/shard/forwarding.cc) never calls the router on an incoming request. [The codec](../../plugin/kitecache/src/shard/wire.cc) accepts exactly one hop.

A killed follower can remain selectable until membership expiry and propagation through both caches. Writer registration can already be stable during this interval. A selected endpoint can also be alive with a cold view. In both cases an application can receive an error even when another replica could serve the key. A new application request has a fresh hop budget. Reconcile an ambiguous mutation against the source of truth before issuing another one.

## Writer admission and retirement

The [controller](../../plugin/kitecache/src/shard/shard.cc) enumerates each configured stripe, starting at the shard ID and incrementing by `shard_count`. It acquires one named MS grant per shard, including shards without buckets. For one shard with one bucket the grant holds the head directly. Other configurations bind persistent bucket slots in batches of up to 1,024. The controller starts one renewal thread before opening local stores.

Admission requires the complete set of grants and matching RS membership. A failed acquire or bind releases the acquired grants, closes the peer and returns an error. A transient file error during multi-bucket recovery can leave that bucket temporarily unavailable while its restoration retries. Closing the SDK drains work and attempts to publish healthy buckets before releasing grants and leaving RS. Each bucket publishes independently. A crash can lose private updates.

| Event | Behavior |
|---|---|
| Renewal succeeds | Only the matching [lease window](../../plugin/kitecache/src/shard/ownership.h) advances from its RPC start. A 9-second lease uses an 8-second local window and a 3-second renewal interval. |
| Renewal fails transiently | The worker visits the remaining shards and retries within the old deadline. An ambiguous response cannot extend the window. |
| A grant expires, MS rejects its fence, or publication has an uncertain outcome | The shard stops admitting local reads and writes. Other valid shards continue. A manual `Flush` visits healthy buckets and reports a conflict for incomplete coverage. |
| One published input is permanently lost | The writer can rebuild that bucket under a valid grant. [Recovery](../guides/plugin-kitecache.md) keeps the other buckets available. |
| The process exits or its membership expires | The registered set becomes vacant. Readers may continue using published heads. Replacement requires a new process configured for the desired shards. |

RS membership and MS publication authority have different lifetimes. A running process can retain its registration after losing an MS grant. Close that instance before replacing it. The controller never reacquires lost grants or promotes readers. If the entire RS lease expires, renewal can no longer confirm any writer in the process.

## Follower visibility and diagnostics

Before opening the descriptor or joining RS, a reader checks the total number of buckets in its selected shards against `follower.max_open_buckets` (default 64). [Plan::StripeSize](../../plugin/kitecache/src/shard/plan.cc) counts the fixed assignment, including empty buckets, without enumerating the global bucket range. An oversized request fails with `INVALID_ARGUMENT`. A reader never drops part of its assignment.

The [follower](../../plugin/kitecache/src/follower/follower.cc) checks the heads of all assigned buckets in batches on the shard maintenance thread. An empty bucket needs no database. On the first publication, the reader restores CURRENT and MANIFEST in a private memory filesystem and opens the Data CF with [RocksDB OpenAsSecondary](../../plugin/kitecache/src/bucket/secondary.cc). The writer runs without a WAL. Only data in the published files is visible to readers.

When a head changes, the [bucket directory](../../plugin/kitecache/src/bucket/file_directory.cc) supplies the full MANIFEST, file sizes, tokens and immutable Blob IDs. The [filesystem](../../plugin/kitecache/src/bucket/blob_fs/filesystem.cc) retains unchanged file bindings and opens new inputs by ID when RocksDB requests them. The reader compares the local MANIFEST prefix, appends the new bytes to the same file and calls `TryCatchUpWithPrimary`. It checks the resulting Data SST and BlobDB names and sizes using local RocksDB metadata before confirming the head. This catches recovery to an earlier point after file loss. A new MANIFEST, a rewritten prefix or reuse of a live file number requires a separate secondary and memory filesystem.

[Get and Exist](../../plugin/kitecache/src/follower/view.cc) check the local confirmation deadline and TTL. They leave writer LRU order unchanged. The previous publication remains readable during directory I/O within its freshness limit. Applying and validating a MANIFEST takes exclusive access to that bucket. Concurrent requests can return `BUSY`. Failed refreshes of changed heads disable reads from that bucket until a successful reopen. A failed batch lookup leaves the last confirmation in force until its deadline. A late file error from an older head cannot invalidate an already confirmed newer head. Reading an uncached block can require Blob I/O. Losing every writer leaves published heads available for read-only inspection.

Call `cache.Topology(snapshot)`, then `snapshot.Shards(sdk_id)` on the [topology snapshot](../../include/kytestore/cpp/topology.h) to inspect registrations. Call `cache.LocalShard(local)` to inspect the installed set. Compare `shard_ids`, `grants` and `buckets` separately. The [dashboard](../guides/cluster-admin.md#monitor-kitecache-applications) aggregates per process and labels it with its first registered shard.

[Placement tests](../../plugin/kitecache/tests/ut/placement_test.cc) cover vacancy, lease windows and reader selection. [Forwarding Chaos](../../plugin/kitecache/tests/chaos/forwarding_chaos.py) exercises delayed packets and explicit restarts. The [training harness](../../plugin/kitecache/tests/chaos/training.py) probes two complete read rotations from each writer after replacements before asserting steady-state reads.
