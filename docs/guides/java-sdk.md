# Use the Java Blob SDK

The `io.kytestore` package runs on Java 17 or later on Linux. JNI calls the public Blob C ABI. Build the SDK with a JDK that includes `javac`, `jar` and Linux JNI headers. Maven is optional.

## Size the network pool

```java
var options = BlobClient.Options.DEFAULT.withResources(4, 512L << 20);
try (var client = BlobClient.connect("127.0.0.1:9700", options)) {
    System.out.println(client.configJson());
}
```

The native SDK sizes one pool with four Photon workers for four CPUs and a 512 MiB managed-memory budget. The snapshot includes `io-threads`, `io-workers-per-disk`, `connections-per-disk` and `connection-idle-timeout-ms` before the first connection opens. With four Photon workers the default allows up to 24 concurrent RPC lanes per disk, shared across handles. The SDK opens lanes on demand and releases idle ones after one second. Chain `.withConnectionPool(0, 5000)` to keep automatic sizing and extend the window to five seconds. Use a positive first argument to set the per-disk limit explicitly. See [network worker sizing](configuration.md#size-blob-sdk-workers).

## Select RDMA queue settings

Build the SDK with `./build.sh --rdma --bindings=java` and enable the CS RDMA listener. `BlobClient.Options.DEFAULT` tries TCP first. Select `BlobClient.TransportProtocol.kRDMA` to try RDMA first and negotiate its scatter width and in-flight depth automatically. When the selected protocol is unavailable, the SDK tries the other advertised protocol for the same disk and logs the outcome. To override either value, call `withRdmaParams(maxSge, directDepth)` before connecting. Each zero selects automatic sizing.

```java
var options = BlobClient.Options.DEFAULT
    .withTransportProtocol(BlobClient.TransportProtocol.kRDMA)
    .withRdmaParams(0, 8);
try (var client = BlobClient.connect("127.0.0.1:9700", options)) {
    var qp = client.probeAndSetParams();
    System.out.println(qp);
}
```

The optional probe opens and retains one data connection. The result reports the CS's effective width and depth for each direction. Ordinary Blob I/O can establish the same connection on demand. [Transport configuration](../design/service-discovery.md#chunkserver-data-transports)

## Select a business namespace

Register the namespace once per physical cluster. The trailing ID on `create`, `lookup` and `list` selects that namespace. Omitting it selects `default` (ID 1). Use `listNamespaces(0, 64)` to start enumerating all records, including descriptions and soft-deletion flags. [Cluster topology and namespace lifecycle](blob-namespaces.md)

```java
client.createNamespace(42, "orders", "Order events");
var name = BlobName.of("events/today");
var id = client.create(name, BlobClient.CreateOptions.replicated(1 << 20, 1), 42);
var same = client.lookup(name, 42);
```

For byte-exact namespace names and descriptions, pass `BlobName` to `createNamespace` and `renameNamespace` and use `listNamespaceBytes`. The string methods decode UTF-8. Namespace IDs range from 1 to 65535. As in C++, `0` selects namespace 1 for Blob creation, lookup, listing, usage estimates, leases and topology. Namespace mutations and prefix deletion require an explicit positive ID.

## Estimate storage and enable the local Chunk cache

`BlobClient.estimateBlobUsage(client.stat(id))` computes a single Blob estimate from a stat. The calculation itself performs no RPC. `client.getNamespaceUsage(42)` scans the namespace through MetaServer and counts each Blob once, even with hard links. Concurrent changes may span pages. Both return retained `logicalBytes()` and estimated `physicalBytes()` including replicas or parity and allocation overhead. Poll namespace totals outside the I/O path.

The [local Chunk cache](sdk-chunk-cache.md) is off by default. This example shares a 10 GiB LRU budget across one client's handles on a writable filesystem with direct I/O. A zero block size selects the 8 MiB default.

```java
var cache = new BlobClient.ChunkCache(java.nio.file.Path.of("/mnt/local-ssd/kytestore"),
    10L << 30, 0, BlobClient.ChunkCache.Policy.LRU);
try (var client = BlobClient.connect(endpoints, BlobClient.Options.DEFAULT.withChunkCache(cache))) {
    System.out.println(client.getNamespaceUsage(42));
    System.out.println(client.metrics());
}
```

Look for `kytestore_sdk_chunk_cache_used_bytes` in the metrics. Closing the client ends that cache session.

## Unlink names by prefix

`unlinkByPrefix` requires an explicit namespace ID (1 through 65535) and a nonempty byte prefix. It unlinks each listed name from its observed Blob ID. Names outside the prefix stay bound to the same Blob. Removing the last name retires the Blob. Each page reads a separate snapshot, so pause writers and other name changes when you need to remove every match.

This example scans at most one page of 100 names with up to four concurrent unlinks.

```java
var prefix = BlobName.of("events/expired/");
var options = new BlobClient.UnlinkOptions(100, 4, 1, BlobName.EMPTY);
var result = client.unlinkByPrefix(42, prefix, options);
System.out.println(result);
```

Inspect `result.status().code()` and `causeCode()` even when `failed()` is zero. Native failures return a result with partial progress. The counts cover names removed by this call (`unlinked`), names already gone after listing (`missing`) and failed or unconfirmed removals (`failed`). An error stops further pages. Concurrent unlinks on the same page can succeed beyond the first failure.

When `hasMore()` is true, verify that the prefix still belongs to the intended workload before resuming. Reuse the same namespace and prefix and pass `result.nextAfter()` as the fourth option. This exclusive cursor stops before the first failure. Keep it as a `BlobName` to preserve the bytes. A completed scan returns an empty cursor.

The two-argument call `client.unlinkByPrefix(42, prefix)` uses the native defaults of 256 names per page, eight concurrent unlinks and unlimited pages. All pages share one control request timeout. Set a numeric option to zero to use its default. A page can contain up to 256 names and the concurrency limit is 64.

Pass a fourth argument of type `BlobClient.PageCheck` to check authority after listing each nonempty page and before unlinking any name on that page. Return a `BlobStatus` or throw `BlobException`. A non-OK status preserves progress and stops before the page. The check and deletion are separate operations. A different unchecked exception escapes the call. Keep the callback short and leave the client open.

## Use the plugin APIs

These APIs are part of the Blob JAR. They share the client's C ABI implementation. A plain `BlobClient` starts no Peer listener, heartbeat or connection pool. The Java interfaces keep native pointers private.

| C++ interface | Java entry point | What the caller manages |
| --- | --- | --- |
| `Sdk` lease methods | `client.leases(42)` | Named MetaServer grants, renewal deadlines and fenced Blob publication |
| `ResourceTopology` | `client.resourceTopology(42, directory)` | Coordinator ownership of resources by named groups in one assignment map |
| `PluginTopology` | `client.topology(42, group, shardCount)` | Coordinator registrations of SDK endpoints and their shard placements |
| `PeerConnection` | `topology.openPeer(...)` or `topology.openPeerWithBackgroundRoutes(...)` | An independent TCP pool, registration, automatic heartbeats and a concurrent binary handler |

Use `BlobName.of(...)` for UTF-8 identifiers or `BlobName.ofBytes(...)` for exact bytes. Java `long` carries all 64 bits of owner IDs, resource IDs, revisions and fences. Compare unsigned values with `Long.compareUnsigned`.

### Leases and published heads

Use a distinct nonzero owner ID for each holder. TTL is in milliseconds, up to 86,400,000. A successful acquisition returns the owner, fence, expiry on the metastore clock in microseconds and an optional Blob head. The example publishes an existing Blob in namespace 42.

```java
var leases = client.leases(42);
var resource = BlobName.of("catalog/writer");
var grant = leases.acquire(resource, ownerId, 30_000);
try {
    leases.publishHead(resource, grant, id);
} finally {
    leases.release(resource, grant);
}
System.out.println(leases.inspect(resource).head());
```

The published pointer survives release. A stale owner or fence cannot publish. Renew before expiry and serialize renewals for each grant through one client. Use the returned state from `renew`. For `batchRenew`, pass 1 to 256 distinct renewals, a common TTL and a positive RPC timeout. Check each result in input order. A conflict has no renewed state. An RPC failure throws and does not confirm any new deadlines.

Use `bindHeads` to bind 1 to 1024 strictly increasing unsigned slot IDs to a live grant, then `publishBoundHead` to replace a single pointer. `inspectHeads` reads a snapshot without acquiring a grant. Empty slots return `Optional.empty()`. Readers must tolerate reclamation of the referenced files.

### Resource assignments

Read `map.readAssignments()` to obtain the revision, owner groups, `resourcesOf(group)` and `ownerOf(id)`. To move resources 5, 6 and 7 together, use the observed revision and a unique request ID of up to 32 bytes.

```java
var map = client.resourceTopology(42, BlobName.of("training"));
var snapshot = map.readAssignments();
long committed = map.transferResources(snapshot.revision(), requestId, BlobName.of("B"), BlobName.of("A"), 5, 6, 7);
```

Use `BlobName.EMPTY` as the source to claim unassigned IDs or as the destination to release them. `applyAssignments` accepts different source and destination groups in one batch. A stale revision or wrong owner rejects the entire change. Retry an uncertain result with the same request ID, revision and changes.

### Membership and Peer calls

Fix the group's shard count at 1 to 65535. Each endpoint serves a nonempty set of distinct zero-based shards, with one writer and any number of readers per shard. For manual membership, create a `topology.ticket(ipv4, port, readOnly, ttlMs, placement)`, call `join()`, periodically `renew()`, and `leave()` or close it before closing the client. Retry an uncertain join using that same ticket. `topology.list()` returns a snapshot with `members()`, `find(sdkId)`, `shards(sdkId)` and `writer(shard)`.

A managed Peer registers itself. The following loopback example starts a writer and a reader with separate registrations on the same host. The handler echoes binary payloads. Use a reachable host-order IPv4 address when running on multiple machines. The full `PeerConnection.Options` constructor controls the bind address, port, lease, idle retention, timeout, route refresh, socket limits, worker count and maximum message size.

```java
var topology = client.topology(42, BlobName.of("echo"), 4);
var placement = new PluginTopology.Placement(java.util.List.of(0, 2), 0);
int loopback = 0x7f000001;
PeerConnection.Handler echo = (source, request) -> request;
try (var writer = topology.openPeer(new PeerConnection.Options(loopback, false), placement, echo);
     var reader = topology.openPeerWithBackgroundRoutes(new PeerConnection.Options(loopback, true), placement, echo)) {
    long destination = reader.cachedWriter(2);
    var first = reader.callAsync(destination, new byte[]{1, 2, 3});
    var second = reader.callAsync(destination, new byte[]{4, 5});
    byte[] reply = first.join();
    second.join();
    System.out.println(writer.info().sdkId() + " replied with " + reply.length + " bytes");
}
```

`callAsync` snapshots the input array and submits the request to the native TCP reactor. Rejected submissions throw immediately. Accepted requests return a `CompletableFuture<byte[]>` and report transport or handler failures through the future. Cancellation cannot retract bytes already sent. Await outstanding responses before closing if you need their results. A lost reply can leave the operation outcome unknown. The synchronous `call` remains available.

`openPeer` resolves routes on demand. The background variant loads routes before returning and refreshes them on a worker. Its `cachedTopology`, `cachedWriter`, `cachedWriters` and `cachedWriterMembers` use local snapshots. A vacant shard returns `NOT_FOUND` for a single lookup or a zero SDK ID in a range. Expired routes return `UNAVAILABLE`.

Use `peer.ingress()` to inspect the local inbound limit, open connections, active and peak exchanges, callback thread count, dispatches, saturation and rejections. One exchange can process several ready frames. An idle connection uses no handler slot. The listener and membership tasks share Blob SDK IO workers in Photon builds. Potentially blocking Java handlers run on separate native threads created on demand up to the configured limit.

Handlers can run concurrently. Throw `BlobException` to send a status and cause. Unexpected handler exceptions return `INTERNAL`. Use `stopHeartbeat()` for terminal withdrawal, including from a handler. Close outside handlers to drain calls, leave the group and release worker references. An open peer keeps its client busy.

## Run the installed example

Build from the source checkout and point `sdk` at the unpacked SDK, or at the prefix where you installed its archive.

```sh
./build.sh --release --bindings=java
sdk="$PWD/output/release/sdk"
```

Set `KYTE_COORDINATOR_ENDPOINTS` to a reachable Coordinator, and choose a new Blob name for each run. The source-file launcher below requires a JDK. It creates a single-replica Blob, waits for an asynchronous append, publishes its size and reads the bytes through a new handle. On success it prints `hello from Java`. The Blob remains available under the supplied name.

```sh
java -Djava.library.path="$sdk/libs" -cp "$sdk/bindings/java/*" \
  "$sdk/bindings/java/examples/BlobExample.java" "$KYTE_COORDINATOR_ENDPOINTS" examples/java-001
```

Put the JAR on your application's classpath and point `java.library.path` at the native libraries from the same SDK. A compiled application needs a Java 17+ runtime. The JNI library finds `libkytestore_sdk` and its dependencies beside it. A host-linked `--install-only` build uses `$sdk/lib` and the build host's dependency paths.

For Maven, install the supplied JAR and POM in your local repository and depend on `io.kytestore:kytestore-blob` at the SDK version. Configure the native library path when launching the JVM.

```sh
version=2.2.0
mvn install:install-file -Dfile="$sdk/bindings/java/kytestore-blob-$version.jar" \
  -DpomFile="$sdk/bindings/java/kytestore-blob-$version.pom"
```

## API and ownership

| Operation | Java interface |
| --- | --- |
| Initialize | `BlobClient.connect(endpoints)`, optionally with `BlobClient.Options`, or `BlobClient.fromFile(Path)` for an SDK YAML file |
| Names and IDs | `create`, `lookup`, `hardLink`, `rename`, `unlink`, `unlinkByPrefix`, `listNames`, `list`, `delete`. Use `BlobName.of(String)` for UTF-8 and `BlobName.ofBytes(byte[])` for a byte-exact cursor or name. `BlobId.parse` and `toString` preserve both unsigned words. |
| Discard | `client.discard(id, offset, length)` or `client.discard(id, ranges)` retires sealed replicated byte ranges. Drain old readers first and reopen for the new mapping. The SDK handles the map version. Reads intersecting holes fail with `RANGE_DISCARDED`. See [range semantics](../design/sdk.md). |
| Layout and metadata | `CreateOptions` supports replication, EC_AW and EC_UAW. `stat` returns the published absolute EOF and first retained offset. `truncate` cuts the tail and `ftruncate` returns the retained start after releasing whole chunks. `metrics` returns OpenMetrics text. |
| Data | `open(id, Mode.APPEND)`, `open(id, Mode.READ_ONLY)` or `open(id, Mode.READ_ONLY_ORDERED)`. A successful `append` returns the absolute offset and acknowledged length. `pread` returns the available prefix and an empty array at EOF. `multiPread` returns the overall status and a result for each input range, including successful ranges in a partially failed batch. |
| Publication | `syncBlobMeta()` returns the confirmed absolute EOF. `syncBlobMetaAsync()` returns `CompletableFuture<Long>`. Both keep the writer open. A successful `close()` or `closeAsync()` publishes the final EOF and releases the lease. |

Use nested try-with-resources for the client and its handles. Closing a client that has open handles reports `BUSY`. A failed handle close retains its state for a retry. Use `release()` to give up that local handle when the application abandons an unconfirmed close. It waits for admitted I/O and relinquishes local ownership without confirming publication.

The Java binding for SDK ABI 19 requires matching JAR, JNI and native libraries. A successful `syncBlobMetaAsync()` publishes the prefix confirmed before its FIFO position. Check each append result and the expected EOF. This operation performs no device flush. The control timeout includes time in the handle queue.

`closeAsync()` returns `CompletableFuture<Void>`. It stops new I/O at admission. Concurrent Java close calls share the pending attempt. A successful future includes release of the native handle. A failed attempt leaves the handle available for another close. Cancelling a future only affects that observer. The binding still releases the handle on success.

`appendAsync`, `preadAsync`, `multiPreadAsync`, `syncBlobMetaAsync` and `closeAsync` submit to the native handle and return a `CompletableFuture`. An admission error throws before a future is returned. A final single-operation failure completes the future exceptionally. Inspect both `BlobException.status().code()` and `causeCode()`, including the cause of a `CompletionException` from `join()`. An `OUTCOME_UNKNOWN` append may already have written bytes. Reconcile the published contents before issuing another append.

A `BlobClient.Mode.READ_ONLY` handle allows later reads to complete before earlier reads. Select `BlobClient.Mode.READ_ONLY_ORDERED` when the application depends on FIFO read delivery. Both modes allow parallel reads. The ordered binding also sequences asynchronous read results through the Java decoder pool. An exceptional read leaves later reads independent. An application can cancel its own observer at any time. An append handle keeps FIFO execution and publishes asynchronous append, read and metadata results in submission order. User continuations run on their chosen executors.

```java
try (var reader = client.open(id, BlobClient.Mode.READ_ONLY_ORDERED)) {
    var first = reader.preadAsync(0, 4096);
    var second = reader.preadAsync(8192, 4096);
    java.util.concurrent.CompletableFuture.allOf(first, second).join();
}
```

Append copies the input byte array before submission returns. Reads return new byte arrays. The binding owns the direct buffers and native descriptors until completion, even when the application cancels its future. Cancellation stops observation of the result and the native operation proceeds. Java continuations can safely call the SDK. The native callback enqueues a completion. The waiting caller or the Java asynchronous executor decodes the result. Data calls accept an optional timeout in milliseconds, with zero selecting the client's default. The native limit is 64 MiB per request and 128 ranges per batch.
