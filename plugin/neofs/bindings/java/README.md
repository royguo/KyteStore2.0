# NeoFS Java SDK

[Build and list a directory](../../../../docs/guides/plugin-neofs.md#use-the-java-sdk) on Linux with JDK 17 or newer. The client uses standard Hadoop types. The JAR is built against Hadoop 3.4.2 by default. Use the matching Java and native libraries in each JVM that performs IO.

```text
Hadoop FileSystem and LeaseRecoverable
             │
        NeoFileSystem
             │
     JNI (libneofs_java)
             │
    neofs_hdfs_* (libneofs_c)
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
| `fs.neofs.peer.workers` | Automatic | Threads for incoming Peer requests |
| `fs.neofs.connections.per.peer` | Automatic | Concurrent sockets to one peer in each outbound pool |
| `fs.neofs.peer.max.outbound` | Automatic | Total sockets per outbound pool |
| `fs.neofs.peer.max.inbound` | Automatic | Accepted sockets including idle connections |
| `fs.neofs.blob.io.threads` | Automatic | Network threads in the native Blob SDK |
| `fs.neofs.blob.max.inflight.rpcs` | Automatic | Outstanding physical ChunkServer requests |
| `fs.neofs.blob.connections.per.disk` | Automatic | Concurrent streams to a disk |
| `io.file.buffer.size` | 4096 | Default Hadoop buffer in bytes. The client caps its small IO buffer at 256 KiB |

Leave the [connection limits](../../README.md#connection-limits) unset or zero to size them from the effective CPU and memory budgets. Set individual positive values before opening a client. For example, `conf.setInt("fs.neofs.connections.per.peer", 12)` changes only the single-peer limit when the outbound pool already fits 12 sockets. Inspect `NeoFileSystem.getConnectionSettings()` for the resolved values. Conflicting limits fail during initialization.

Use `FileSystem.newInstance(uri, conf)` or `NeoFileSystem.connect(uri, conf)` for an independently owned client. Start with `neofs:///` to discover its identity. An explicit `neofs://<cluster>-<namespace>-<filesystem>/` must match the opened filesystem. Hadoop can reuse a cached `FileSystem.get` across configurations that share the same authority and user. Use qualified paths for tasks that resolve their own clients. Never close a shared instance while another task uses it.

## File access

* Use `getFileStatus`, `exists`, `resolvePath`, `mkdirs`, `listStatus`, `globStatus`, `listStatusIterator`, `listLocatedStatus` and `listFiles`. Iterators fetch up to 128 entries per JNI call. Exhaust them or close the returned iterator through `Closeable` when stopping early. A concurrent directory edit can change later pages. File blocks are logical input splits with no advertised hosts. `getContentSummary` counts entries by name, including hard links.
* `open` provides `FSDataInputStream` with sequential IO, seek and concurrent positioned reads. A nonempty read at EOF returns -1. Exact reads past EOF throw `EOFException`. Only sequential IO, skip and seek advance the cursor. The concrete `NeoFSDataInputStream.getVisibleLength()` follows the open inode across rename. Coordinate concurrent readers and writers when a stable file version is required.
* `readVectored` accepts disjoint file ranges in any order. One JNI batch holds up to 256 ranges and 4 MiB. Larger individual ranges use bounded positioned reads. Workers start on demand, with at most four per client and a bounded queue. A saturated queue applies backpressure on the submitting thread. Wait for all range futures before closing the stream. A direct buffer lets the C API fill its memory without an intermediate JVM array. Allocators must return independent writable buffers. The release callback receives buffers whose results fail or are cancelled.
* `mkdirs(path)` uses the current NM count for new directories. `NeoFileSystem.mkdirs(path, 3)` requests three logical shards for the final directory. Missing parents use automatic placement. An existing directory keeps its layout.
* `create(path)` overwrites by default. Use `create(path, false)` for exclusive creation and `createNewFile` for an atomic boolean claim. `append` starts at the leased EOF. `flush` drains the Java buffer and pending native extent descriptors. `hflush` and `hsync` also invoke the corresponding native lease barriers. Close explicitly to see errors. A failed write stops further submissions on that stream. If `NeoIOException.isOutcomeUnknown()` is true, check the committed state before retrying.
* Close files before publishing. `rename(src, dst)` moves into an existing directory and returns false on missing sources or name conflicts. Use the concrete class's `rename(src, dst, Options.Rename.NONE)` or `OVERWRITE` for an exact, atomic destination. A rename commits one name pair. Recursive delete freezes each local or striped directory before listing its children. If interrupted, retry on the same tree before reusing the path. Deleting the last name fences the old output stream. Its next flush or close may throw an IOException. A previously opened input stream keeps reading the old inode until close or lease expiry.
* Recover a failed writer only after deciding it must be fenced. Through `LeaseRecoverable`, call `recoverLease` and check `isFileClosed`. Recovery can revoke a live writer. Retry uncertain recovery on the same client and path. Under exclusive job ownership, truncate to the last confirmed offset and verify the position on append. Truncation supports shrinking only.

## Scope and verification

The Java layer implements common file operations. Permissions are placeholders, and custom modes, ownership changes, per-file replication, nondefault block sizes and atime updates are unsupported. Read the default replication and logical block size from the filesystem. Use `setTimes(path, mtime, -1)` for mtime changes. Framework code that checks for `DistributedFileSystem`, `HdfsDataInputStream` or the `hdfs` scheme needs an explicit adaptation. Flink's built-in Hadoop recoverable writer performs such checks.

The build runs the Java unit tests when enabled. With a matching core UT build, `./plugin/neofs/test-cluster.sh` also exercises two independent JVM clients, a writer process exiting without close, lease recovery, concurrent range reads and validation after restarting all four metadata owners. Pass the core UT and plugin build directories as the first two arguments for custom paths. See the [plugin tests](../../README.md) for local cluster prerequisites.
