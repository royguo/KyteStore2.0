# NeoFS Java SDK

[Build and list a directory](../../../../docs/guides/plugin-neofs.md#use-the-java-sdk) on Linux with JDK 17 or newer. The client uses standard Hadoop types. The JAR is built against Hadoop 3.4.2 by default. Use the matching Java and native libraries in each JVM that performs IO.

```text
Hadoop FileSystem and LeaseRecoverable
             │
        NeoFileSystem
             │
     JNI (libneofs_java)
             │
    neofs_hdfs_* and neofs_stat_many (libneofs_c)
             │
    NeoFS SDK and its lease manager
```

## Configure one client

| Hadoop property | Default | Meaning |
|---|---|---|
| `fs.neofs.coordinator` | Required | Comma-separated Coordinator endpoints |
| `fs.neofs.cpu.cores` | Required | Positive logical CPU budget for one native client |
| `fs.neofs.memory.mib` | Required | Native SDK budget in MiB. Budget JVM heap and direct memory separately |
| `fs.neofs.namespace.id` | 1 | Existing namespace formatted by NeoFS |
| `fs.neofs.bind.address` | 127.0.0.1 | IPv4 address reachable by peer processes |
| `fs.neofs.bind.port` | 0 | TCP port. Zero selects a free port |
| `fs.neofs.peer.workers` | Automatic | Concurrent inbound handlers on the shared native Blob IO workers |
| `fs.neofs.connections.per.peer` | Automatic | Concurrent sockets to one peer in each outbound pool |
| `fs.neofs.peer.max.outbound` | Automatic | Total sockets per outbound pool |
| `fs.neofs.peer.max.inbound` | Automatic | Accepted sockets including idle connections |
| `fs.neofs.blob.io.threads` | Automatic | Network threads in the native Blob SDK |
| `fs.neofs.blob.max.inflight.rpcs` | Automatic | Outstanding physical ChunkServer requests |
| `fs.neofs.blob.connections.per.disk` | Automatic | Concurrent streams to a disk |
| `io.file.buffer.size` | 4096 | Initial Hadoop input buffer in bytes, capped at 256 KiB |
| `fs.neofs.read.ahead.bytes` | 65536 | Sequential read window after two cursor reads, up to 256 KiB. Zero disables growth |
| `fs.neofs.read.ahead.budget.bytes` | Automatic | Native bytes available for retained input across this client's open streams |
| `fs.neofs.write.buffer.bytes` | 262144 | Per-stream write aggregation target in bytes, a positive multiple of 4096 up to 256 KiB |
| `fs.neofs.write.buffer.budget.bytes` | Automatic | Native bytes available for pending output across this client's open streams |

The [C++ client](../../README.md#shared-stream-io) owns the read and write buffers. Each direction defaults to the smaller of 64 MiB and one quarter of the SDK work pool. An explicit budget for one direction can reduce the automatic budget for the other. Retained bytes count against the native work pool, including the first read window. A zero budget disables buffering in that direction. Java arrays, direct buffers and short-lived JNI transfers remain separate.

The output stream combines small fragments across calls even when a connector supplies a 4096-byte Hadoop hint. Large aligned spans can bypass the buffer. On append or after a partial flush, the stream completes the first 4 KiB extent before aggregating subsequent extents. A successful `write` can leave bytes in the native stream. Use `hflush`, `hsync` or `close` at application commit boundaries. A process exit can discard pending bytes. The stream never replays a failed submission on close.

Leave the [connection limits](../../README.md#connection-limits) unset or zero to size them from the effective CPU and memory budgets. Set individual positive values before opening a client. For example, `conf.setInt("fs.neofs.connections.per.peer", 12)` changes only the single-peer limit when the outbound pool already fits 12 sockets. Inspect `NeoFileSystem.getConnectionSettings()` for the resolved values. Conflicting limits fail during initialization.

Use `FileSystem.newInstance(uri, conf)` or `NeoFileSystem.connect(uri, conf)` for an independently owned client. Start with `neofs:///` to discover its identity. An explicit `neofs://<cluster>-<namespace>-<filesystem>/` must match the opened filesystem. Hadoop can reuse a cached `FileSystem.get` across configurations that share the same authority and user. Use qualified paths for tasks that resolve their own clients. Never close a shared instance while another task uses it.

## File access

* Use `getFileStatus`, `exists`, `resolvePath`, `mkdirs`, `listStatus`, `globStatus`, `listStatusIterator`, `listLocatedStatus` and `listFiles`. Iterators fetch up to 128 entries per JNI call. Exhaust them or close the returned iterator through `Closeable` when stopping early. A concurrent directory edit can change later pages. File blocks are logical input splits with no advertised hosts. `getContentSummary` counts entries by name, including hard links.
* When scanning a directory, reuse the attributes returned by the listing. For selected paths, `NeoFileSystem.getFileStatuses(Path[])` calls native `StatPaths` with up to 4,096 paths per JNI window. The C++ SDK groups siblings and dispatches `StatMany` requests. It returns attributes in input order, including duplicates and directories. A missing name fails the call. Each window resolves its own parents. There is no persistent path cache or multi-shard snapshot.
* `open` provides `FSDataInputStream` with sequential IO, seek and concurrent positioned reads. A nonempty read at EOF returns -1. Exact reads past EOF throw `EOFException`. Only sequential IO, skip and seek advance the cursor. The concrete `NeoFSDataInputStream.getVisibleLength()` follows the open inode across rename. Coordinate concurrent readers and writers when a stable file version is required.
* `readVectored` accepts disjoint file ranges in any order. One JNI batch holds up to 256 ranges and 4 MiB. The C++ SDK limits sparse owner RPCs to 128 ranges when less than a quarter of the span is useful. No batching timer delays submission. Larger individual ranges use bounded positioned reads. Workers start on demand, with at most four per client and a bounded queue. A saturated queue applies backpressure on the submitting thread. Wait for all range futures before closing the stream. A direct buffer lets the C API fill its memory without an intermediate JVM array. Allocators must return independent writable buffers. The release callback receives buffers whose results fail or are cancelled.
* Native queue consumers, metadata publishers, Peer IO and Token renewal share the [Blob SDK worker budget](../../README.md#resource-limits). The Java `readVectored` adapter runs allocator callbacks, JNI submissions and future completion on a separate bounded JVM executor. Each filesystem can start up to four daemon threads, capped by the effective CPU count. They retire after 30 seconds idle. A full queue runs the group on the caller. Include this JVM overhead when sizing the application.
* `mkdirs(path)` uses the current NM count for new directories. `NeoFileSystem.mkdirs(path, 3)` requests three logical shards for the final directory. Missing parents use automatic placement. An existing directory keeps its layout.
* `create` and `createNonRecursive` accept any positive block size in bytes as a hint, including the 256 MiB requested by ORC. NeoFS keeps the same storage layout and reports 128 MiB logical blocks for all files. Use the filesystem's default replication.
* `create(path)` overwrites by default. Use `create(path, false)` for exclusive creation and `createNewFile` for an atomic boolean claim. `append` starts at the leased EOF. `flush` drains the SDK buffer and pending extent descriptors. `hflush` and `hsync` also invoke the corresponding native lease barriers. Close explicitly to see errors. A failed write stops further submissions on that stream. If `NeoIOException.isOutcomeUnknown()` is true, check the committed state before retrying.
* Close files before publishing. `rename(src, dst)` moves into an existing directory and returns false on missing sources or name conflicts. Use the concrete class's `rename(src, dst, Options.Rename.NONE)` or `OVERWRITE` for an exact, atomic destination. A rename commits one name pair. Recursive delete freezes each local or striped directory before listing its children. If interrupted, retry on the same tree before reusing the path. Deleting the last name fences the old output stream. Its next flush or close may throw an IOException. A previously opened input stream keeps reading the old inode until close or lease expiry.
* Recover a failed writer only after deciding it must be fenced. Through `LeaseRecoverable`, call `recoverLease` and check `isFileClosed`. Recovery can revoke a live writer. Retry uncertain recovery on the same client and path. Under exclusive job ownership, truncate to the last confirmed offset and verify the position on append. Truncation supports shrinking only.

## Filesystem space and client metrics

`getStatus()` and `getStatus(path)` return the soft capacity, sampled logical bytes and remaining headroom. They throw `IOException` for incomplete reports. A filesystem formatted without a limit reports `Long.MAX_VALUE` capacity. The limit never rejects writes.

Use `getSpaceUsage()` for diagnostics. Pass `0` to bypass the 30-second client cache. A zero `capacityBytes()` means unlimited. Inspect `complete()`, `reportedShards()`, `totalShards()`, `staleShards()` and `oldestReportMs()` before using the estimate.

```java
var sample = fs.getSpaceUsage(0);
if (sample.complete()) {
    System.out.printf("user=%d metaPhysical=%d dataPhysical=%d%n",
        sample.userBytes(), sample.metaPhysicalBytes(), sample.dataPhysicalBytes());
}
```

`getUsed()` counts each linked file once. `getUsed(path)` walks the subtree and counts each name. `getContentSummary(path).getSpaceConsumed()` estimates replicated file lengths. Physical Blob usage also depends on metadata and GC. Concurrent cleanup can freeze a directory or remove a listed child. On `busy`, or a missing child after opening the root, the C++ SDK retries only the read-only summary from the same absolute root after 10, 20 and 40 ms, then propagates the error. It never retries a mutation this way. To monitor the local SDK, serve `getMetricsText()` from a private application endpoint as [OpenMetrics](../../../../docs/guides/cluster-admin.md#monitor-neofs).

## Scope and verification

The Java layer implements common file operations. Permissions are placeholders, and custom modes, ownership changes, per-file replication and atime updates are unsupported. Use `setTimes(path, mtime, -1)` for mtime changes. Framework code that checks for `DistributedFileSystem`, `HdfsDataInputStream` or the `hdfs` scheme needs an explicit adaptation. Flink 2.3.1 checks the scheme in its Hadoop recoverable writer. FileSource and filesystem checkpoint recovery work with qualified NeoFS paths. Use the [optional Flink adapter](../flink/README.md) for FileSink.

Recovery tools can call `getFileIdentity(path)` for the inode, length and directory flag from one native stat. Compare inodes only within the same qualified filesystem. `getExclusiveWriterLeaseId(path)` returns a copy of the opaque grant or null when there is no active exclusive writer. Save it with the checkpoint. `recoverLease(path, expected)` uses the native conditional recovery operation and rejects a new active writer or a replacement inode. Reuse the original bytes after an uncertain response. The ordinary Hadoop `recoverLease(path)` can revoke the writer active at the time of the call.

The build runs the Java unit tests when enabled. With a matching core UT build, `./plugin/neofs/test-cluster.sh` also exercises two independent JVM clients, a writer process exiting without close, lease recovery, concurrent range reads and validation after restarting all four metadata owners. Pass the core UT and plugin build directories as the first two arguments for custom paths. See the [plugin tests](../../README.md) for local cluster prerequisites.

The [optional Java ecosystem tests](../../tests/ecosystem/README.md) exercise Parquet, ORC, Iceberg, Flink, Paimon and Spark in separate JVMs against a private NeoFS cluster.
