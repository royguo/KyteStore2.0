# Plugin runtime acceptance

| Component | Decision it owns | Public boundary | Source |
|---|---|---|---|
| MetaServer named lease | Exclusive grant, monotonic fence and atomic head publication | Blob SDK lease calls | [MS lease](../../src/metaserver/lease/lease.cc) |
| Coordinator topology | Namespace-local registration, lease expiry, member IDs and exclusive shard registration | PluginTopology and its C ABI | [Coordinator directory](../../src/coordinator/topology/directory.cc) |
| Coordinator resource groups | Versioned, atomic ownership changes and durable retry decisions | ResourceTopology and its C ABI | [Coordinator transactions](../../src/coordinator/topology/assignments.cc) |
| Blob SDK execution | Worker placement, stack admission and cooperative waits for shared plugin tasks | BlobSdkRuntime and its C ABI | [SDK runtime](../../src/sdk/runtime/) |
| Blob SDK peer connections | Optional TCP listener, bounded pool and opaque payload dispatch | PeerConnection and its C ABI | [Peer runtime](../../src/sdk/peer/runtime.cc) |

A client may use any of these capabilities independently through the installed Blob SDK. MS validates leases and published Blob IDs. Coordinator stores registration and resource ownership in separate scopes. An application chooses its mapping between resources, owner groups and shard IDs. Neither server needs the application's key format, placement rules, storage engine or request protocol.

## Reproduce acceptance

Run the [unit suite](../../tests/README.md) with the default empty `KYTE_SDK_PLUGINS` selection. The `blob_runtime` case checks single-worker reads, local child tasks, cancellation, overload and lifetime. The `metaserver_service` case checks leases and persistent heads. `directory_host` exercises C and C++ SDK requests and peer traffic over TCP. `resource_topology` verifies durable, idempotent transfers. `postgres_metastore` checks independent store handles against a private PostgreSQL instance. All of these run independently of any plugin build.

## Sharing a Blob SDK runtime

Use the installed [C++ API](../../include/kytestore/cpp/runtime.h) or [C ABI](../../include/kytestore/c/runtime.h) with an existing SDK instance. `Sdk::PlanRuntime(options, plan)` computes the worker, RPC, disk and plugin limits without contacting a server. Use the same options to initialize the SDK. Each call to `sdk.GetRuntime(runtime)` retains a reference to that instance. Merely acquiring it or inspecting `runtime.GetStats(stats)` leaves a lazy pool stopped. Two independently initialized SDKs have separate budgets. A build without Photon can still report the plan and use native events. Submitting coroutine work on that build returns `UNSUPPORTED`.

This C++17 example submits a child on the parent's worker and reports its result to the caller. The same code works with a single Photon worker. The native caller waits at most two seconds. Capturing events by value keeps their state alive even when the caller times out.

```cpp
#include <kytestore/cpp/sdk.h>

kytestore::Status RunPluginTask(const kytestore::Sdk& sdk) {
  kytestore::BlobSdkRuntime runtime;
  auto status = sdk.GetRuntime(runtime);
  if (!status.ok()) return status;
  kytestore::BlobSdkEvent finished;
  auto result = std::make_shared<kytestore_status_t>(KYTESTORE_OK);
  status = runtime.Post([runtime, result, finished](kytestore_status_t code) noexcept {
    if (code == KYTESTORE_OK) {
      auto child = runtime.Post([result, finished](kytestore_status_t child_code) noexcept {
        *result = child_code;
        finished.Signal();
      });
      if (child.ok()) return;
      code = child.code;
    }
    *result = code;
    finished.Signal();
  });
  if (!status.ok()) return status;
  status = finished.WaitFor(std::chrono::seconds(2));
  return status.ok() ? kytestore::Status{*result, {}} : status;
}
```

### Execution contract

- `Post(job, worker)` accepts a zero-based worker at ingress. An omitted worker uses round robin at ingress. A child submitted from the same runtime stays on its parent's worker. Selecting a different worker there returns `INVALID_ARGUMENT`. The worker index says where plugin code executes. Existing disk dispatchers still own their sockets and route physical RPCs.
- A rejected task never invokes its callable. An accepted task invokes it once, with `OK` when the coroutine is ready or `OUT_OF_MEMORY` when startup failed. Return promptly on startup failure. The callable must be `noexcept`. C callers retain the callback context until return.
- `BlobSdkEvent` broadcasts once, including to later waiters. `Wait()` and `WaitFor()` park only the calling coroutine on the SDK pool. Ordinary application threads can wait or signal too. Use `PostAfter(delay, cancel, job)` for a timer. Signaling the cancellation event completes a waiting timer with `CANCELLED`. A wait timeout leaves submitted work alive.
- Use `BlobSdkCondition::wait(lock, predicate)` for repeated changes such as new queue entries. Update the predicate under the same mutex and call `notify_all()`. In C, sample `kytestore_blob_event_sequence` while holding the predicate lock, release the lock, then call `kytestore_blob_event_wait_after`. Recheck the predicate under the lock. A signal between sampling and parking still wakes the waiter. For deadlines use `BlobSdkCondition::wait_until(lock, steady_clock_deadline)` or `kytestore_blob_event_timed_wait_after` with the remaining microseconds. Recompute the earliest deadline after each wakeup.
- Keep blocking system calls, native condition waits and long computation off these workers. Avoid holding a mutex across a cooperative wait. Drain accepted callbacks before unloading plugin code. A runtime reference keeps the SDK execution context alive. The plugin owns its files, callback captures and buffers.
- The plugin admission limit is one eighth of the SDK memory budget divided by a 256 KiB coroutine stack plus 512 bytes of allowance, rounded down. Accepted tasks including parked timers count toward the same limit. Stack reservations also count against the SDK memory budget. Saturated admission or a full queue returns `BUSY`. Memory reservation failure returns `OUT_OF_MEMORY`. Plugin jobs consume physical RPC permits only when they issue data IO.

Compare `stats.plugin_tasks` with `stats.plan.plugin_task_limit` and `stats.memory_reserved_bytes` with `stats.plan.max_memory_bytes`. The runtime reports callback returns and rejected submissions separately. The [scheduler](../../src/sdk/runtime/blob_scheduler.h) manages placement and stack lifetime. The [C entry points](../../src/sdk/runtime/api.cc) keep Photon and the private Chunk Client ABI out of plugin headers.

## Blob SDK peer connections

An external plugin explicitly opens [PeerConnection](../../include/kytestore/cpp/peer.h) with its topology scope, explicit shard set, advertised IPv4 address, limits and a binary request handler. The [C ABI](../../include/kytestore/c/peer.h) provides the same lifecycle. Opening binds a TCP listener, joins the Coordinator directory and starts renewal. A crashed process can leave a port registered at Coordinator after the OS has freed it. On an explicit endpoint collision the SDK tries up to three automatically assigned ports in total. A fixed port fails on the first collision. An ambiguous registration never triggers a new identity. Plain Blob SDK initialization starts none of these. A process can open several isolated instances. Addresses are host-order IPv4 integers. Supply a routable advertised address for a multi-host deployment.

Choose `PeerConnection::OpenOnRuntime` or `kytestore_blob_peer_open_on_runtime` to run the listener, asynchronous TCP reactor and membership heartbeat on the existing Blob SDK workers. The peer starts these [service loops](../../src/sdk/peer/worker.cc) before returning success. It uses background routes, so a miss requests a refresh and returns `UNAVAILABLE`. Socket readiness and partial messages suspend only the current coroutine. Coordinator heartbeats and on-demand resolution use the same runtime. A delayed response parks only the requesting coroutine.

In Photon builds the [listener](../../src/sdk/peer/listener.cc) starts a single readiness loop. Idle connections hold a socket and a session. A poll can dispatch up to 16 immediately ready sessions, bounded by remaining admission. A session runs on one worker until it has drained up to eight ready frames or yielded its socket back to the poller. Different connections can run concurrently. The listener never sleeps to fill a batch.

With cooperative callbacks, zero `workers` selects the smallest of 32, the inbound socket limit, eight times the Blob worker count and one slot per 16 MiB of managed Blob memory, with a minimum of one. An explicit limit must fit the inbound cap and the 32-handler implementation limit. A newly active connection stays near the reactor. Overlapping work spreads across IO workers at ingress. Once scheduled, an exchange resumes on the same worker after IO. Physical CS RPCs use a separate limit so a parked handler can still issue storage IO.

The SDK charges coroutine stacks and large inbound request buffers to its memory budget. Internal Peer tasks have their own admission and do not consume user plugin task slots. Close the peer outside its callbacks. `OpenOnRuntime` requires Photon and cooperative handlers. Ordinary `Open` and `OpenWithBackgroundRoutes` isolate potentially blocking application callbacks on native threads started as connections arrive, up to `workers` (default four). Their listener, outbound reactor, route resolver and renewals share Blob workers in Photon builds. Without Photon the ordinary API retains native service threads.

Read `PeerConnection::Ingress()`, `kytestore_blob_peer_ingress` or [Java `peer.ingress()`](../guides/java-sdk.md) for the actual handler ceiling, connections, active and peak exchanges, callback threads, dispatches, saturation events and rejections. One exchange can process multiple requests. This snapshot does not change the public Peer info structure or the wire format.

The [peer runtime](../../src/sdk/peer/runtime.cc) checks the physical cluster, business namespace, group, destination and live local grant before dispatch. A short-lived Coordinator snapshot resolves sender and destination IDs. Routes and leases are scoped to the instance. The protocol assumes mutually trusted hosts on a private network. Application authentication is outside this trusted-network protocol.

The [outbound pool](../../src/sdk/peer/pool.cc) owns reusable sockets independently of Coordinator, MS and CS connections. Synchronous and asynchronous calls share the total and per-destination socket limits. A synchronous call borrows a channel exclusively. Asynchronous requests can pipeline on a busy asynchronous channel. Saturation returns `BUSY` at admission or completion. The [listener](../../src/sdk/peer/listener.cc) uses one-shot epoll readiness, bounded workers and an independent inbound limit. Idle sockets release their slots. Each versioned, length-delimited response matches one request ID. After a possible send, a timeout or broken stream returns OUTCOME_UNKNOWN and closes the socket. A plugin that chooses to retry a mutation needs its own idempotency mechanism.

`PeerConnection::CallAsync` and `kytestore_blob_peer_call_async` submit opaque bytes. Keep request bytes and the completion alive through `Done`. Successful admission gives exactly one callback, which may run before submission returns. A rejected submission never invokes the callback. Opening a peer starts its [TCP reactor](../../src/sdk/peer/async.cc). On-demand routing uses a separate resolver loop for cold routes. Background peers consult their local snapshots. Neither the submitter nor the reactor waits for Coordinator I/O.

The reactor gathers borrowed request headers and payloads with `sendmsg`. It can have up to 16 requests in flight on each connection, capped at 4,096 per instance. The existing listener processes a connection in order and checks for up to eight immediately available frames per turn. Each response must carry the oldest outstanding request ID on that connection. Different connections can complete in any order. A stalled handler can delay later calls on the same stream. If that stream breaks or expires, every unresolved transmitted frame gets `OUTCOME_UNKNOWN`. Unsent frames receive a local error. The SDK never automatically replays these requests.

The reactor receives directly into the buffer returned by `Done(Status, PeerResponse)`. Move that response to keep it, and consume `View()` while its owner lives. C callers release the corresponding bytes with `kytestore_blob_peer_bytes_free`. The synchronous C++ overload accepting `PeerResponse&` provides the same ownership. A C handler can use `kytestore_blob_peer_reply_take` to loan a response through the last write. The release hook runs once after a successful transfer of ownership, including on disconnect.

Keep completion callbacks brief and nonblocking. Stop submitting before calling `Close` outside handlers and completions. Close interrupts outstanding asynchronous calls and waits for their callbacks. A plugin needing a normal response should await it before closing. [Peer transport tests](../../tests/ut/sdk/peer_async_test.cc) cover pipelining, fragmented and mismatched replies, backpressure, expiration and shutdown.

Handlers can run concurrently. The application quiesces outbound calls before closing a peer and keeps its callback context alive until close returns. The runtime joins its handlers, renewer and best-effort departure. Coordinator expires abandoned members independently. The [SDK test](../../tests/ut/sdk/peer_connection_test.cc) uses real TCP sockets with plugins disabled, checking binary payloads, routing isolation, pool saturation, idle reclamation, lost replies, graceful departure and lease expiry.

A plugin can permanently withdraw one peer with `PeerConnection::StopHeartbeat()` or `kytestore_blob_peer_stop_heartbeat`. This stops Coordinator heartbeats and route refreshes, interrupts the listener and drops idle connections. An outgoing request already in progress can finish. The call is idempotent and safe inside a handler. A renewal already sent can still commit, so other members may see the registration until its last Coordinator deadline and their next refresh. The SDK owner still calls `Close()` to join workers and attempt an explicit leave. Other peers sharing the Blob SDK are independent.

## Coordinator plugin topology

A plugin selects a group in a business namespace and supplies its fixed shard count (1 through 65,535). Coordinator allocates one monotonically increasing SDK ID per registration. A member has one endpoint and one membership lease covering all its shards. Store time determines expiry. A shard can have zero or one live writer and multiple readers. Readers remain readers for their entire registration.

`PluginTopology::Join`, `PeerConnection::Open`, `OpenWithBackgroundRoutes` and `OpenOnRuntime` require `ShardPlacement` for both roles. Supply a nonempty vector of distinct IDs below the shard count, such as `kytestore::ShardPlacement{{0, 2}}`. The lowest ID appears on the ticket. `capabilities` is an opaque byte for application use. Replaying the same request with reordered IDs is idempotent. Changing the set, role or flags conflicts. Any overlap with a live writer rejects an entire new writer registration with `CONFLICT`. A vacant shard stays vacant until a new writer registers for it.

The SDK and Coordinator share [versioned protocol types](../../src/protocol/topology/types.h). The Coordinator alone links the durable member codec and placement decisions. Its [directory](../../src/coordinator/topology/directory.cc) applies membership changes in a serializable transaction against SQL or FoundationDB. SQL List reads the group header and member rows in one repeatable-read snapshot. A poll can overlap renewals without establishing a serializable dependency on the entire group. Only a successful Join grants membership. Both store the scope configuration, registration receipts and individual member rows. The permanent high-water mark prevents reusing an SDK ID after all members have left. Join retries reuse a private incarnation, and retrying a renewal sequence never extends a lease twice. Renew and leave access only that member. Join and list scan the group. The limit is 65,535 live members per group, and registration receipts consume storage for the lifetime of the group.

The [public topology facade](../../include/kytestore/cpp/topology.h) exposes Join, Renew, Leave and List. A snapshot contains one row per SDK. `snapshot.Shards(sdk_id)` returns the registered roles, sorted by ID. Multiple roles share one bounded bitmap and one membership renewal. `snapshot.Writer(shard)` returns a null pointer for a vacancy. A membership describes endpoints and roles. It does not move resources. Use a fenced MS lease at publication when exclusive durable writes are required.

Both background modes prime the directory on open. The membership renewal loop sends its cached revision to the Coordinator. An unchanged revision refreshes the deadline without sending the membership list. A changed revision returns the new snapshot on the same RPC. `CachedWriter(shard, id)` returns `NOT_FOUND` for a known vacancy and preserves the caller's ID. `CachedWriters(first, ids, count)` copies a contiguous range from one snapshot in shard order. A zero slot means no eligible writer. Use `CachedWriterMembers(first, members, count)` when placement matters. Each item includes the registered writer and its flags from the same snapshot, with a zeroed member for a vacancy. Use `CachedTopology(snapshot)` to copy the full membership, including readers and their placement flags. These lookups use local memory and return `UNAVAILABLE` if the snapshot expires. The [Coordinator cache](../../src/coordinator/topology/route_cache.cc) rechecks membership on joins, explicit exits and the earliest possible expiry, including changes committed by another Coordinator. Its capacity and lock wait are bounded. A cold or contended cache can decline the optional snapshot. The SDK honors the membership acknowledgement independently and falls back to List without extending the previous route deadline. A shorter explicit cache lifetime or routing miss can also trigger an early List. A plugin can compute a new routing table on its maintenance thread while serving requests from the previous table. On-demand peers return `UNSUPPORTED`.

C applications pass the required placement to `kytestore_blob_topology_join` or `kytestore_blob_peer_open`. The latter takes a background refresh flag. Use `kytestore_blob_peer_cached_writer_members` or `kytestore_blob_peer_cached_topology` for local lookups. Release a full snapshot with `kytestore_blob_topology_snapshot_free`. SDK ABI 19 and Coordinator use `KPT5` requests, `KPM5` member frames and `KTM4` member records. A response without position rows uses `KPR5`. A response containing position rows uses `KPR6` and includes a [fixed-width suffix](../../src/protocol/topology/positions.h) after the last member. Upgrade together and rebuild applications and plugins. Close old members before upgrading. For a group containing legacy rows use a fresh group or namespace.

A registered writer may call `PeerConnection::PublishPosition(shard, epoch, state)` for a fixed or temporary position. CO authenticates the member ticket. The plugin supplies an externally issued epoch. Only its storage authority can grant exclusive access. A position update leaves membership deadlines and reserved slots unchanged.

| State | Meaning for the reporting member at this position |
| --- | --- |
| `KYTESTORE_POSITION_READY` | The plugin completed recovery under this epoch. |
| `KYTESTORE_POSITION_RELEASED` | Service ended. The member may compete for a later grant. |
| `KYTESTORE_POSITION_WITHDRAWN` | Exclude the member from selection, including temporary assignments. |

CO accepts increasing epochs and forward transitions in this table. Identical retries succeed at the same revision. Older epochs and backward transitions return `CONFLICT`. [Position pages](../../src/coordinator/topology/position_store.h) contain at most 2,048 entries per member per page. The group limit is 1,048,576 declarations. Expired members disappear from snapshots immediately. Leave and subsequent joins remove obsolete pages. The counter and page change in one transaction.

A background Peer can call `CachedPlacement(known_revision, view)` with a fresh `PeerPlacementView`. Start at zero. The view contains the preferred writers and declarations from one local snapshot, or only the revision if it is unchanged. C callers use `kytestore_blob_peer_publish_position`, `kytestore_blob_peer_cached_placement` and `kytestore_blob_peer_placement_free`. Each plugin defines its own election and recovery policy.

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
