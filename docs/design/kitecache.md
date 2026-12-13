# KiteCache routing and writer authority

[Use KiteCache](../guides/plugin-kitecache.md) covers configuration and the public API. This page describes how one process serves multiple shards and what happens when a member or grant expires.

## Three decisions for one key

| Decision | State | Where it is made |
|---|---|---|
| Which logical shard owns the bucket? | FNV-1a of the key modulo the bucket count, then the committed override or `bucket_id % shard_count` | [Placement plan](../../plugin/kitecache/src/shard/plan.cc) and [RS resource assignments](plugin-runtime.md) |
| Which SDK can take the request? | Cached member roles, per-shard writer elections, takeover flags and follower subscriptions | [Blob SDK peer routes](../../src/sdk/peer/routes.cc) and [KiteCache read routes](../../plugin/kitecache/src/shard/read_routes.cc) |
| Which writer can publish the bucket? | A live MS parent lease with a matching owner, fence and bucket binding | [KiteCache ownership](../../plugin/kitecache/src/shard/ownership.cc) and [MS lease decisions](../../src/metaserver/lease/lease.cc) |

One SDK opens one peer endpoint and obtains one membership ID for the namespace. RS tracks the registered shard set and an opaque capability byte. KiteCache uses the capability to identify followers that can serve local reads. A forwarding-only proxy is ineligible as a destination. The same writer process can win the election on one shard and be a standby on another.

For example, suppose SDK A is elected on shards 0 and 2, SDK B on shard 1, and shard 3 has no writer. An eligible writer can take a share of shard 3's buckets. If A covers one of those buckets through its shard 2 grant, the bucket still logically belongs to shard 3. A follower subscribed to shard 3 continues to read its published head. The head is bound to A's shard 2 grant until released or expired and rebound. A committed reassignment changes logical subscriptions, while temporary write coverage leaves them intact.

## One-hop routing

[PeerConnection](../../include/kytestore/cpp/peer.h) refreshes membership in a background watcher. [Shard maintenance](../../plugin/kitecache/src/shard/shard.cc) reads the cached membership, loads the assignment revision for multi-shard instances and installs the resulting routing plan under a local gate. Membership churn can change destinations without changing the assignment revision.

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
        A->>B: KCV2 request with age 1 and assignment revision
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

A killed follower can remain selectable until membership expiry and propagation through both caches. Writer election can already be stable during this interval. A selected endpoint can also be alive with a cold view. In both cases an application can receive an error even when another replica could serve the key. A new application request has a fresh hop budget. Reconcile an ambiguous mutation against the source of truth before issuing another one.

## Writer admission and retirement

The [controller](../../plugin/kitecache/src/shard/shard.cc) builds a target map of elected roles to buckets, including roles with no buckets. It acquires a separate MS grant per role and binds each bucket to exactly one parent. For a single shard with a single bucket the lease itself holds the head. All other configurations bind sorted batches of at most 1,024 bucket IDs. Partial acquisition or restoration cannot expose a partial local set.

The writer starts its renewal thread after acquiring the grants and before restoring the directories. It checks the target again after multi-shard restoration. The final local swap makes the complete set available together. Remote publication is atomic per bucket. A successful local Put can remain private until publication. A crash can lose those changes.

| Event | Current behavior |
|---|---|
| A renewal round succeeds | The shared local deadline advances from the time the round started. The default 9-second TTL gives an 8-second local window and a 3-second renewal interval. |
| A transient renewal failure occurs | The round stops at the first failed role. The controller retries within the previous deadline. An ambiguous response cannot extend the local window. |
| One role loses election, its lease is rejected, or a head switch returns an uncertain outcome | The shared window closes. All local writer roles stop admitting work. The controller retires the set without a final publication under a lost grant. |
| A nonempty target changes while grants are valid | The controller waits for a second matching observation, drains active work, attempts a final publication and releases the old set before installing the replacement. |
| One published input is permanently lost under a valid grant | The writer can rebuild that bucket. Other buckets can continue while [bucket recovery](../guides/plugin-kitecache.md) runs. |

The [lease window](../../plugin/kitecache/src/shard/ownership.h) and local admission gate currently span all writer roles in a process. With A serving shards 0 and 2, losing only shard 2 can interrupt service on shard 0 and require its grant to be reacquired. MS still fences each parent independently. A process losing its RS membership loses eligibility across all of its registered shards.

## Follower visibility and diagnostics

The [follower](../../plugin/kitecache/src/follower/follower.cc) warms subscribed buckets, batches head checks and opens changed immutable directories on the maintenance thread. Foreground Get and Exist check the local confirmation deadline and key TTL. A cold lookup queues demand for a future refresh. Reading an uncached file block can still require Blob I/O. Follower reads do not promote writer LRU entries. Losing every writer leaves published heads available for read-only inspection.

Call `cache.Topology(snapshot)`, then `snapshot.Shards(sdk_id)` on the [topology snapshot](../../include/kytestore/cpp/topology.h) to inspect registrations. Call `cache.LocalShard(local)` to inspect the installed set. Compare `grants`, `buckets` and `read_shard_ids` separately. The [dashboard](../guides/cluster-admin.md#monitor-kitecache-applications) aggregates per process and labels it with its first registered shard.

[Placement tests](../../plugin/kitecache/tests/ut/placement_test.cc) cover election, vacancy and reader selection. [Forwarding Chaos](../../plugin/kitecache/tests/chaos/forwarding_chaos.py) exercises delayed packets and handoffs. The [training harness](../../plugin/kitecache/tests/chaos/training.py) probes two complete read rotations from each writer after replacements before asserting steady-state reads.
