# Plugin runtime acceptance

| Component | Decision it owns | Public boundary | Source |
|---|---|---|---|
| MetaServer named lease | Exclusive grant, monotonic fence and atomic head publication | Blob SDK lease calls | [MS lease](../../src/metaserver/lease/lease.cc) |
| Coordinator topology | Namespace-local registration, lease expiry, member IDs and exclusive shard registration | PluginTopology and its C ABI | [Coordinator directory](../../src/coordinator/topology/directory.cc) |
| Coordinator resource groups | Versioned, atomic ownership changes and durable retry decisions | ResourceTopology and its C ABI | [Coordinator transactions](../../src/coordinator/topology/assignments.cc) |
| Blob SDK peer connections | Optional TCP listener, bounded pool and opaque payload dispatch | PeerConnection and its C ABI | [Peer runtime](../../src/sdk/peer/runtime.cc) |

A client may use any of these capabilities independently through the installed Blob SDK. MS validates leases and published Blob IDs. Coordinator stores registration and resource ownership in separate scopes. An application chooses its mapping between resources, owner groups and shard IDs. Neither server needs the application's key format, placement rules, storage engine or request protocol.

## Reproduce acceptance

Run the [unit suite](../../tests/README.md) with the default empty `KYTE_SDK_PLUGINS` selection. The `metaserver_service` case checks leases and persistent heads. `directory_host` exercises C and C++ SDK requests and peer traffic over TCP. `resource_topology` verifies durable, idempotent transfers. `postgres_metastore` checks independent store handles against a private PostgreSQL instance. All of these run independently of any plugin build.

## Blob SDK peer connections

An external plugin explicitly opens [PeerConnection](../../include/kytestore/cpp/peer.h) with its topology scope, explicit shard set, advertised IPv4 address, limits and a binary request handler. The [C ABI](../../include/kytestore/c/peer.h) provides the same lifecycle. Opening binds a TCP listener, joins the Coordinator directory and starts renewal. A crashed process can leave a port registered at Coordinator after the OS has freed it. On an explicit endpoint collision the SDK tries up to three automatically assigned ports in total. A fixed port fails on the first collision. An ambiguous registration never triggers a new identity. Plain Blob SDK initialization starts none of these. A process can open several isolated instances. Addresses are host-order IPv4 integers. Supply a routable advertised address for a multi-host deployment.

The [peer runtime](../../src/sdk/peer/runtime.cc) checks the physical cluster, business namespace, group, destination and live local grant before dispatch. A short-lived Coordinator snapshot resolves sender and destination IDs. Routes and leases are scoped to the instance. The protocol assumes mutually trusted hosts on a private network. Application authentication is outside this trusted-network protocol.

The [outbound pool](../../src/sdk/peer/pool.cc) owns reusable sockets independently of Coordinator, MS and CS connections. Total and per-destination limits bound concurrent calls. Saturation returns BUSY. The [listener](../../src/sdk/peer/listener.cc) uses one-shot epoll readiness, bounded workers and an independent inbound limit. Idle sockets release their slots. Each versioned, length-delimited response matches one request ID. After a possible send, a timeout or broken stream returns OUTCOME_UNKNOWN and closes the socket. A plugin that chooses to retry a mutation needs its own idempotency mechanism.

Handlers can run concurrently. The application quiesces outbound calls before closing a peer and keeps its callback context alive until close returns. The runtime joins its handlers, renewer and best-effort departure. Coordinator expires abandoned members independently. The [SDK test](../../tests/ut/sdk/peer_connection_test.cc) uses real TCP sockets with plugins disabled, checking binary payloads, routing isolation, pool saturation, idle reclamation, lost replies, graceful departure and lease expiry.

A plugin can permanently withdraw one peer with `PeerConnection::StopHeartbeat()` or `kytestore_blob_peer_stop_heartbeat`. This stops Coordinator heartbeats and route refreshes, interrupts the listener and drops idle connections. An outgoing request already in progress can finish. The call is idempotent and safe inside a handler. A renewal already sent can still commit, so other members may see the registration until its last Coordinator deadline and their next refresh. The SDK owner still calls `Close()` to join workers and attempt an explicit leave. Other peers sharing the Blob SDK are independent.

## Coordinator plugin topology

A plugin selects a group in a business namespace and supplies its fixed shard count (1 through 65,535). Coordinator allocates one monotonically increasing SDK ID per registration. A member has one endpoint and one membership lease covering all its shards. Store time determines expiry. A shard can have zero or one live writer and multiple readers. Readers remain readers for their entire registration.

`PluginTopology::Join`, `PeerConnection::Open` and `OpenWithBackgroundRoutes` require `ShardPlacement` for both roles. Supply a nonempty vector of distinct IDs below the shard count, such as `kytestore::ShardPlacement{{0, 2}}`. The lowest ID appears on the ticket. `capabilities` is an opaque byte for application use. Replaying the same request with reordered IDs is idempotent. Changing the set, role or flags conflicts. Any overlap with a live writer rejects an entire new writer registration with `CONFLICT`. A vacant shard stays vacant until a new writer registers for it.

The SDK and Coordinator share [versioned protocol types](../../src/protocol/topology/types.h). The Coordinator alone links the durable member codec and placement decisions. Its [directory](../../src/coordinator/topology/directory.cc) applies membership changes in a serializable transaction against SQL or FoundationDB. SQL List reads the group header and member rows in one repeatable-read snapshot. A poll can overlap renewals without establishing a serializable dependency on the entire group. Only a successful Join grants membership. Both store the scope configuration, registration receipts and individual member rows. The permanent high-water mark prevents reusing an SDK ID after all members have left. Join retries reuse a private incarnation, and retrying a renewal sequence never extends a lease twice. Renew and leave access only that member. Join and list scan the group. The limit is 65,535 live members per group, and registration receipts consume storage for the lifetime of the group.

The [public topology facade](../../include/kytestore/cpp/topology.h) exposes Join, Renew, Leave and List. A snapshot contains one row per SDK. `snapshot.Shards(sdk_id)` returns the registered roles, sorted by ID. Multiple roles share one bounded bitmap and one membership renewal. `snapshot.Writer(shard)` returns a null pointer for a vacancy. A membership describes endpoints and roles. It does not move resources. Use a fenced MS lease at publication when exclusive durable writes are required.

`OpenWithBackgroundRoutes` primes the directory and refreshes it on a separate thread. `CachedWriter(shard, id)` returns `NOT_FOUND` for a known vacancy and preserves the caller's ID. `CachedWriters(first, ids, count)` copies a contiguous range from one snapshot in shard order. A zero slot means no eligible writer. Use `CachedWriterMembers(first, members, count)` when placement matters. Each item includes the registered writer and its flags from the same snapshot, with a zeroed member for a vacancy. Use `CachedTopology(snapshot)` to copy the full membership, including readers and their placement flags. These lookups use local memory and return `UNAVAILABLE` if the snapshot expires. The connection watcher refreshes it independently of the membership heartbeat. A plugin can compute a new routing table on its maintenance thread while serving requests from the previous table. On-demand peers return `UNSUPPORTED`.

C applications pass the required placement to `kytestore_blob_topology_join` or `kytestore_blob_peer_open`. The latter takes a background refresh flag. Use `kytestore_blob_peer_cached_writer_members` or `kytestore_blob_peer_cached_topology` for local lookups. Release a full snapshot with `kytestore_blob_topology_snapshot_free`. SDK ABI 18 and Coordinator use topology protocol version 4 (`KPT4`, `KPR4`, `KPM4`) and member records `KTM4`. Upgrade together and rebuild applications and plugins. Close old members before upgrading. For a group containing legacy rows use a fresh group or namespace.

The [SQL fault test](../../tests/ut/coordinator/plugin_topology_sql_test.cc) forces a serialization failure during commit and exercises receipt, lease and member corruption. A damaged row fails the snapshot with `CORRUPTION`. A Coordinator still checking its schema reports an endpoint-scoped error so another ready Coordinator can be tried.

The [two-provider contract](../../tests/ut/common/plugin_topology_contract.h) reads and writes through two independent Coordinator store handles. The [socket test](../../tests/ut/sdk/plugin_topology_test.cc) exercises the public SDK with plugins disabled, namespace isolation, writer succession, shard vacancies and renewal replay.

## Resource ownership and atomic transfers

A resource group is a stable logical owner in a physical cluster, business namespace and optional named directory. An empty directory selects the namespace's default map. Each 64-bit resource ID, including zero, belongs to at most one group. A successful first assignment establishes the destination group. Transferring or releasing its last resource leaves an existing group visible with an empty set. Group names and holdings survive SDK departures and Coordinator restarts.

External plugins can use the installed C or C++ Blob SDK with Coordinator alone. `ResourceTopology::ReadAssignments` returns a single revision. `snapshot.ResourcesOf("B")` returns B's sorted holdings, an empty vector for a known empty B, or a null pointer for an unknown group. `snapshot.OwnerOf(5)` returns the current owner or an empty view. Plugins choose how group names relate to their own execution roles. [Public C++ API](../../include/kytestore/cpp/resource_topology.h) · [C ABI](../../include/kytestore/c/resource_topology.h)

For example, given A holding 1–4 and B holding 5–7 at revision 1, the following single operation leaves A holding 1–7 and B holding an empty set at revision 2.

```cpp
kytestore::ResourceTopology topology(sdk, 42, "orders");
uint64_t committed = 0;
auto status = topology.TransferResources(1, "transfer-17", "B", "A", {5, 6, 7}, committed);
```

An empty source claims an unassigned resource. An empty destination releases it. The source must differ from the destination. `ApplyAssignments` can mix multiple source and destination groups in one batch. Each resource can appear once. The current limit is 1,024 resources per atomic request. Directory and group names accept up to 128 bytes. Request IDs accept 1–32 bytes and must be unique per logical operation in that map. All identifiers are byte-exact and exclude ASCII control characters.

Coordinator verifies the expected revision and all expected source groups, then persists the owner roles, changed holdings, new revision and request receipt in one serializable transaction. A version or source conflict records the rejection and preserves every group's holdings. After a lost reply, retry the same request ID, expected revision and changes in any order. Even after further transfers, the original success returns its original revision and the original conflict stays a conflict. Reusing the ID for a different operation returns `CONFLICT`. Receipts and known groups are retained for the lifetime of the map.

SQL and FoundationDB use the existing Coordinator topology storage. An owner group and a resource each have their own record. Coordinator streams groups and resource IDs in bounded pages. The Blob SDK pins later pages to the first revision and returns `CONFLICT` if it changes during the read. The caller's previous snapshot stays intact. Resource ownership describes routing. A plugin protecting persistent side effects can fence them at publication.

The independently runnable `kytestore_ut --case resource_topology` exercises two Coordinator instances and two public Blob SDK clients with a mock transactional store. The backend contract and the two-Coordinator process test cover persistent decisions, simultaneous moves, dropped replies, empty groups and restart. [SDK and Coordinator test](../../tests/ut/coordinator/resource_topology_test.cc) · [Process test](../../tests/ut/integration/coordinator_resource_topology.py)

## Named resource leases

The MS names a resource by business namespace and an opaque resource name. A successful acquisition increases its permanent fencing token. Acquire and renew measure TTL in milliseconds on the metastore clock. The owner and token must both match for renewal, release or publication. Expiration takes effect at the exact deadline. The last published Blob pointer and token survive release, expiry and restart.

[Lease decisions](../../src/metaserver/lease/lease.cc) use the existing serializable MS catalog transaction. Acquire, release and publish retain their operation receipts. A receipt describes a historical decision. The guarded publication validates the current grant in the same transaction that changes the pointer. A caller can finish an immutable Blob before publishing it and inspect the head after losing a reply. Releasing the same grant again succeeds until another acquisition. A failed release after publishing leaves the head intact. Other Blob writes have their usual writer semantics.

Renewals use one replaceable receipt per named resource in the MS catalog. The first successful renewal binds an SDK issuer for that fence. Serialize renewals through that SDK. The SDK allocates a new sequence for each public call and reuses the sequence on transport retries. MS checks the owner, fence and store deadline before replay. An identical retry of the latest heartbeat returns its original expiry and head, even if the owner has since published a new head. An older sequence, a changed TTL for the same sequence or a different issuer on that grant returns `CONFLICT`. Release and reacquire to switch issuers.

`Sdk::BatchRenewLeases` and `kytestore_blob_batch_renew_leases` renew 1 to 256 distinct resources in one namespace per RPC. Each request carries a name, owner and fence. The TTL and positive RPC timeout in milliseconds apply to the batch. The timeout caps the SDK's existing control deadline across retries. MS locks parents in record-key order before loading their receipts. It samples the store clock once and commits all successful renewals in one transaction. The reply preserves input order. Check every result for `OK` or `CONFLICT` even when the overall RPC succeeds. An expired or superseded fence leaves its row unchanged without preventing other grants from renewing.

A malformed batch, including repeated names, fails as a whole. A failed call leaves the output unchanged. An ambiguous result may already have committed. Keep the previous local deadline until confirmation. Single and batch calls share the issuer and replay rules above. Split larger lists in the caller. Each batch has its own transaction.

MS reads the lease and renewal rows as a pair and commits both updates together. The next fence reuses the same receipt slot. The space bound applies to new heartbeats and scales with distinct resource names. Existing general operation records remain in place because they can also represent other durable decisions. SQL and FoundationDB use the same logical record format.

**Deployment.** Batch renewal appends an opcode to MS wire version `KBI23`. Deploy MS with batch support before starting callers that use it. Existing message layouts and stored receipts are unchanged. Upgrade all MS instances and their clients together, including embedded SDKs and tools. Drain old participants before switching. Mixed `KBI22` and `KBI23` binaries reject each other's messages.

External consumers use the [public C ABI](../../include/kytestore/c/lease.h) or the lease methods on the [C++ SDK](../../include/kytestore/cpp/sdk.h). The [service contract](../../tests/ut/metaserver/lease_test.cc) exercises expiry, replay, takeover, stale publication and restart. The [host contract](../../tests/ut/coordinator/directory_host_test.cc) exercises the public operations through the SDK, Coordinator discovery and MS TCP protocol.

### Multiple independent heads on one lease

`BindLeaseHeads` binds a sorted set of 1 to 1,024 distinct 64-bit IDs in a named directory to one live parent grant. Directory scope includes cluster and business namespace. A competing live binding rejects the entire batch with `BUSY`. Results follow input order and contain zero for a never-published slot. A lease renewal covers all its bound IDs. The plugin determines how to handle work spanning several batches.

`PublishBoundHead` switches one previously bound pointer in a transaction that checks the parent name, owner, fence and deadline. A new grant must bind the slot again even for the same parent. The last published ID survives grant expiry and rebinding. The caller finishes the referenced Blob before publication. The protocol does not inspect Blob contents. The public C entry point for both operations is `kytestore_blob_change_lease_heads`.

`Sdk::InspectLeaseHeads` and `kytestore_blob_inspect_lease_heads` read 1 to 1,024 strictly increasing IDs from a directory in one read-only transaction. No owner, active grant or binding change is required. A never-published slot returns an all-zero ID. Separate batches can observe different commits. A lookup does not pin referenced files. Readers must handle reclamation and retry with a fresh pointer if a file disappears.
