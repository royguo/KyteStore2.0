# KiteCache routing and writer authority

[Use KiteCache](../guides/plugin-kitecache.md) covers configuration and the public API. This page describes how one process serves multiple shards and what happens when a member or grant expires.

## Three decisions for one key

| Decision | State | Where it is made |
|---|---|---|
| Which logical shard owns the bucket? | FNV-1a of the key modulo the bucket count, then `bucket_id % shard_count` | [Key hash](../../plugin/kitecache/src/shard/plan.cc) and [fixed stripes](../../plugin/kitecache/src/shard/shard.cc) |
| Which SDK can take the request? | Cached member roles, exclusive writers and explicit follower subscriptions | [Blob SDK peer routes](../../src/sdk/peer/routes.cc) and [KiteCache read routes](../../plugin/kitecache/src/shard/read_routes.cc) |
| Which writer can publish the bucket? | A live MS parent lease with a matching owner, fence and bucket binding | [KiteCache ownership](../../plugin/kitecache/src/shard/ownership.cc) and [MS lease decisions](../../src/metaserver/lease/lease.cc) |

A process registers one endpoint and a fixed, nonempty set of shards in the namespace's `kitecache` group. Coordinator assigns one SDK ID. Registration is atomic across the entire list. KiteCache uses the [generic directory](plugin-runtime.md) for membership only. It keeps no bucket assignments in Coordinator. The independent resource group API remains available to other plugins.

With four shards, writer A on {0, 2} and writer B on {1}, bucket 7 belongs to shard 3. Until a writer starts on shard 3, writes to bucket 7 fail. A reader on {1, 3} can still open the last published head for bucket 7. A new writer requesting {2, 3} conflicts with A and reserves neither shard.

## One-hop routing

[PeerConnection](../../include/kytestore/cpp/peer.h) refreshes membership in a background watcher. [Shard maintenance](../../plugin/kitecache/src/shard/shard.cc) reads this cache and installs a new routing table under a local gate. A membership change affects destinations only. The SDK never expands its own shard set. `BucketOwner` checks the installed writer against the peer cache and returns `UNAVAILABLE` during disagreement. The receiver validates a mutation's sender against its cached writer entry for the claimed source shard.

```mermaid
sequenceDiagram
    participant App as Application
    participant A as Origin SDK
    participant B as Selected peer
    participant Coordinator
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
    A->>Coordinator: Background refresh on its own schedule
    Coordinator-->>A: Membership snapshot for later calls
```

Each origin rotates nonlocal reads across the effective writer and covering followers. Its cursor is per logical shard and survives plan replacement. A follower with a usable local view reads locally. The optional fallback to the writer applies only to a locally originated read with an unavailable or busy view. A mutation always targets the effective writer. [The handler](../../plugin/kitecache/src/shard/forwarding.cc) never calls the router on an incoming request. [The codec](../../plugin/kitecache/src/shard/wire.cc) accepts exactly one hop.

A killed follower can remain selectable until membership expiry and propagation through both caches. Writer registration can already be stable during this interval. A selected endpoint can also be alive with a cold view. In both cases an application can receive an error even when another replica could serve the key. A new application request has a fresh hop budget. Reconcile an ambiguous mutation against the source of truth before issuing another one.

## Writer admission and retirement

The [controller](../../plugin/kitecache/src/shard/shard.cc) enumerates each configured stripe, starting at the shard ID and incrementing by `shard_count`. It acquires one named MS grant per shard, including shards without buckets. For one shard with one bucket the grant holds the head directly. Other configurations bind persistent bucket slots in batches of up to 1,024. The controller starts one renewal thread before opening local stores.

Admission requires the complete set of grants and matching Coordinator membership. A failed acquire or bind releases the acquired grants, closes the peer and returns an error. A transient file error during multi-bucket recovery can leave that bucket temporarily unavailable while its restoration retries. Closing the SDK drains work and attempts to publish healthy buckets before releasing grants and leaving Coordinator. Each bucket publishes independently. A crash can lose private updates.

| Event | Behavior |
|---|---|
| Renewal succeeds | All batches must succeed before the [writer deadline](../../plugin/kitecache/src/shard/ownership.h) advances. It starts at the first send of the round. A 9-second lease uses an 8-second local window and a 3-second renewal interval. |
| Renewal fails transiently | Keep the previous deadline. Retry the round after at most 250 ms. Bound each RPC by the smaller of the renewal interval and the remaining window. |
| A grant expires, MS rejects a fence, Coordinator confirms the registration is gone, or publication has an uncertain outcome | Stop the entire writer. Reject local work and forwarding, stop MS and Coordinator renewals, and retain local diagnostics. A delayed success cannot reactivate this instance. |
| One published input is permanently lost | The writer can rebuild that bucket under a valid grant. [Recovery](../guides/plugin-kitecache.md) keeps the other buckets available. |
| The process exits or its membership expires | The registered set becomes vacant. Readers may continue using published heads. Replacement requires explicit initialization with the desired shards. |

The worker submits up to 256 distinct resource names per [MS heartbeat](plugin-runtime.md#named-resource-leases). There is one independent MS fence per shard and one local deadline for the writer. A partial success at MS leaves the local deadline unchanged. Foreground calls check the shared deadline in constant time without calling MS. Bucket publication still validates the individual fence at MS. A slow or failed bucket restore can be retried independently while all grants remain valid.

```mermaid
sequenceDiagram
    participant W as Writer SDK
    participant MS as MetaServer
    participant Coordinator
    participant P as Other SDKs
    W->>MS: BatchRenewLeases for all assigned shards
    alt All grants renewed in time
        MS-->>W: OK for each fence
        W->>W: Advance the common deadline
    else One fence rejected or old deadline reached
        W->>W: Close admission and stop all renewals
        W->>W: Log the cause and keep diagnostics available
        Coordinator->>Coordinator: Expire the last registration
        P->>Coordinator: Refresh membership in the background
        Coordinator-->>P: No route to the old writer
    end
```

The first observer of a terminal failure calls `PeerConnection::StopHeartbeat()` once. Coordinator needs no knowledge of MS leases. Its last membership deadline and each MS lease can expire at different times. Old routes can still fail while snapshots refresh. An application can explicitly restart the writer after expiry, even if the previous process stays alive for diagnosis. An old instance never reacquires grants or promotes readers. See the [multi-batch unit test](../../plugin/kitecache/tests/ut/ownership_test.cc) and [restart scenarios](../../plugin/kitecache/tests/chaos/shard_chaos.py).

## Follower visibility and diagnostics

Before opening the descriptor or joining Coordinator, a reader checks the total number of buckets in its selected shards against `follower.max_open_buckets` (default 64). [Plan::StripeSize](../../plugin/kitecache/src/shard/plan.cc) counts the fixed assignment, including empty buckets, without enumerating the global bucket range. An oversized request fails with `INVALID_ARGUMENT`. A reader never drops part of its assignment.

The [follower](../../plugin/kitecache/src/follower/follower.cc) checks the heads of all assigned buckets in batches on the shard maintenance thread. An empty bucket needs no database. On the first publication, the reader restores CURRENT and MANIFEST in a private memory filesystem and opens the Data CF with [RocksDB OpenAsSecondary](../../plugin/kitecache/src/bucket/secondary.cc). The writer runs without a WAL. Only data in the published files is visible to readers.

When a head changes, the [bucket directory](../../plugin/kitecache/src/bucket/file_directory.cc) supplies the full MANIFEST, file sizes, tokens and immutable Blob IDs. The [filesystem](../../plugin/kitecache/src/bucket/blob_fs/filesystem.cc) retains unchanged file bindings and opens new inputs by ID when RocksDB requests them. The reader compares the local MANIFEST prefix, appends the new bytes to the same file and calls `TryCatchUpWithPrimary`. It checks the resulting Data SST and BlobDB names and sizes using local RocksDB metadata before confirming the head. This catches recovery to an earlier point after file loss. A new MANIFEST, a rewritten prefix or reuse of a live file number requires a separate secondary and memory filesystem.

[Get and Exist](../../plugin/kitecache/src/follower/view.cc) check the local confirmation deadline and TTL. They leave writer LRU order unchanged. The previous publication remains readable during directory I/O within its freshness limit. Applying and validating a MANIFEST takes exclusive access to that bucket. Concurrent requests can return `BUSY`. Failed refreshes of changed heads disable reads from that bucket until a successful reopen. A failed batch lookup leaves the last confirmation in force until its deadline. A late file error from an older head cannot invalidate an already confirmed newer head. Reading an uncached block can require Blob I/O. Losing every writer leaves published heads available for read-only inspection.

Call `cache.Topology(snapshot)`, then `snapshot.Shards(sdk_id)` on the [topology snapshot](../../include/kytestore/cpp/topology.h) to inspect registrations. Call `cache.LocalShard(local)` to inspect the installed set. Compare `shard_ids`, `grants` and `buckets` separately. The [dashboard](../guides/cluster-admin.md#monitor-kitecache-applications) aggregates per process and labels it with its first registered shard.

[Placement tests](../../plugin/kitecache/tests/ut/placement_test.cc) cover vacancy, lease windows and reader selection. [Forwarding Chaos](../../plugin/kitecache/tests/chaos/forwarding_chaos.py) exercises delayed packets and explicit restarts. The [training harness](../../plugin/kitecache/tests/chaos/training.py) probes two complete read rotations from each writer after replacements before asserting steady-state reads.
