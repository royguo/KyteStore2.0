# NeoFS architecture and operations guide

<a id="contents"></a>

[简体中文](plugin-neofs_CN.md) · [Guide index](README.md) · [Plugin source](../../plugin/neofs)

**Choosing an interface?** Start with [capabilities](#ch02) and [limitations](#ch03). **Bringing up a cluster?** Follow [deployment](#ch05) through [first mount](#ch10). **Responding to an incident?** Start with [online diagnosis](#ch15) before stopping services.

| Plan and deploy | Access and consistency | Operate and verify |
| --- | --- | --- |
| [01. Introduction](#ch01) | [07. Filesystem Management](#ch07) | [13. Storage Management and Garbage Collection](#ch13) |
| [02. Features and Compatibility](#ch02) | [08. Native SDK](#ch08) | [14. Monitoring and Observability](#ch14) |
| [03. Limitations](#ch03) | [09. HDFS API and Java SDK](#ch09) | [15. Administration and Troubleshooting](#ch15) |
| [04. Architecture](#ch04) | [10. Linux FUSE](#ch10) | [16. Performance Benchmarks](#ch16) |
| [05. Installation and Deployment](#ch05) | [11. Application Integration](#ch11) | [17. Upgrade and Compatibility](#ch17) |
| [06. Configuration and Tuning](#ch06) | [12. Consistency and Reliability](#ch12) | [18. Technical Reference](#ch18) |

<a id="ch01"></a>

## 01. Introduction

NeoFS is a distributed filesystem built on KyteStore. A file can grow through appends, receive random overwrites and move between directories. Clients read and append external data directly on ChunkServers. NeoFS MetaServers (NMs) own the file index and publish the changes that make a write visible to other clients.

> NeoFS is under active development. Evaluate it on a dedicated namespace before entrusting it with the only copy of a dataset. Review [limitations](#ch03), [failure handling](#ch12) and [upgrade requirements](#ch17) first.

![Native applications, Linux mounts and HDFS clients use NeoFS SDK processes. Multiple NMs own shards. The SDK accesses Data Blobs directly and NMs journal metadata on Meta Blobs.](images/neofs/architecture.svg)

### Choose how to connect

| Workload | Start here | First decision |
| --- | --- | --- |
| Parallel import and random reads | [Native C++ and C](#ch08) | Use bounded concurrency. Choose C++ for the broader asynchronous API. |
| Data lake jobs | [HDFS adapters and Java](#ch09) | Adapt stream creation and commit handling in the application. |
| Training, model weights and checkpoints | [Linux FUSE](#ch10) and [application examples](#ch11) | Publish completed versions. Give each parallel writer its own file when possible. |

In a [five-node NVMe test](#ch16), 8 jobs writing 8 files reached 19,956 mounted 4 KiB random overwrite IOPS including final sync. The same 8 jobs sharing one file reached 5,227 IOPS. Choose a benchmark that matches how many files your application can write independently.

### First successful IO

1. [Build and start KyteStore](#ch05) or verify an existing cluster. Check that three eligible storage placements are available. Register a dedicated [Blob namespace](blob-namespaces.md).
2. On a **new, empty** namespace run [format and start](#ch07) once. On an existing filesystem start its matching NMs with the original placement. Wait for every shard to be ready.
3. [Mount](#ch10) or [open a native client](#ch08). Write a test file, check the close result, reopen and compare the bytes. Confirm the same filesystem ID and shard coverage in [AdminServer](#ch14).

[Contents](#contents) · [本章中文版](plugin-neofs_CN.md#ch01)

<a id="ch02"></a>

## 02. Features and Compatibility

Choose the [native SDK](#ch08) to control placement, batch operations and asynchronous writes. Use the [HDFS adapters](#ch09) for stream and directory APIs. Use the [Linux mount](#ch10) for applications that need file descriptors, advisory locks or memory mapping. All access paths share the same files and writer leases.

### Capability matrix

**Supported** means the interface implements the named operation. **Partial** identifies a restriction described below. **Unsupported** means that interface offers no such operation or rejects it. **Unverified** means the available tests do not establish the behavior. **—** means the question does not apply to that interface. Each column describes the public interface on a newly formatted volume.

| Capability | Native C++ | Native C | HDFS C++ | HDFS C | Java | FUSE |
| --- | --- | --- | --- | --- | --- | --- |
| Create, open, read, append and sync | Supported | Supported | Supported | Supported | Supported | Supported |
| Return file attributes with a read-only open (`OpenRead`) | Supported | Unsupported | Unsupported | Unsupported | Unsupported | Unsupported |
| Seek and positioned reads | Supported | Supported | Supported | Supported | Supported | Supported |
| Positioned writes | Supported | Supported | Unsupported | Unsupported | Unsupported | Supported |
| Shrink or extend by truncating | Supported | Supported | Partial | Partial | Partial | Supported |
| List directories and rename across shards | Supported | Supported | Supported | Supported | Supported | Supported |
| Create hard links | Supported | Supported | Unsupported | Unsupported | Unsupported | Supported |
| Create, read and follow symbolic links | Partial | Unsupported | Unsupported | Unsupported | Unsupported | Supported |
| Set mode, ownership and `user.*` attributes | Supported | Unsupported | Unsupported | Unsupported | Unsupported | Supported |
| BSD and POSIX advisory locks | Supported | Unsupported | Unsupported | Unsupported | Unsupported | Supported |
| Punch holes and zero ranges | Supported | Unsupported | Unsupported | Unsupported | Unsupported | Supported |
| Batch ingest and async positioned writes | Supported | Supported | Unsupported | Unsupported | Unsupported | — |
| Recover an exclusive writer lease | Supported | Supported | Supported | Supported | Supported | — |
| Block locations and replica hosts | Partial | Partial | Partial | Partial | Partial | — |
| Linux `mmap` and `msync` | — | — | — | — | — | Supported |
| End-to-end multi-host GPU training through the mount | — | — | — | — | — | Unverified |

Native C++ stores and reads link targets. Linux resolves them through FUSE. HDFS truncation can only shrink files or retain their length. Native and HDFS APIs report logical input splits without replica hosts. The C adapters share a client, so a C application can switch to the native API for positioned writes after closing the HDFS writer.

### Compatibility checks

Check the [native C++](../../plugin/neofs/include/neofs/sdk/client.h), [native C](../../plugin/neofs/include/neofs/c/sdk.h), [HDFS C++](../../plugin/neofs/include/neofs/hdfs/filesystem.h) and [HDFS C](../../plugin/neofs/include/neofs/c/hdfs.h) interfaces separately. The [Java binding](../../plugin/neofs/bindings/java/README.md) implements Hadoop `FileSystem` and `LeaseRecoverable` through JNI. Keep the JAR and native libraries from the same build together.

The [Java ecosystem tests](../../plugin/neofs/tests/ecosystem/README.md#coverage) exercise specific versions of Parquet, ORC, Spark, Flink, Iceberg and Paimon on local engines. The [mount tests](../../plugin/neofs/tests/fuse/training.py) cover dataset and checkpoint access. Before rollout, repeat the application's publish, reopen and recovery sequence on the intended hosts with the actual client versions.

[Contents](#contents) · [本章中文版](plugin-neofs_CN.md#ch02)

<a id="ch03"></a>

## 03. Limitations

### Scale and capacity

**Hard limits.** The [SDK constants](../../plugin/neofs/include/neofs/sdk/types.h), [client contract](../../plugin/neofs/include/neofs/sdk/client.h) and [request checks](../../plugin/neofs/src/sdk/rpc/inode_client.cc) distinguish the size of a file, a call and an individual RPC. Count names and paths in bytes after URI decoding.

| Scope | Limit | Consequence |
| --- | --- | --- |
| [Path](../../plugin/neofs/src/sdk/path/paths.h) and [name](../../plugin/neofs/src/protocol.cc) | 4,096 bytes for the native path including slashes, excluding the terminator. Each name is 1–255 bytes. A symlink target is 1–4,095 bytes. | A component cannot contain slash or NUL, or equal `.` or `..`. Relative paths must fit after resolving the working directory. Linux can impose a shorter limit. |
| [File length](../../plugin/neofs/src/index/files.cc) | `INT64_MAX` bytes (8 EiB minus 1 byte) including holes | A [write beyond this length](../../plugin/neofs/tests/filesystem.cc) fails with `INVALID_ARGUMENT`. Sparse growth reserves no physical space. |
| Whole-file calls | 4 KiB per file for `CreateFile`, `ReadFile` and `WriteFile` | Oversized inputs or reads return `REQUEST_TOO_LARGE`. Use streams, range IO or ingest for larger files. |
| Single native range | 256 KiB for `PRead`, `PWrite` or `Append`. Up to 1,024 [vector slices](../../plugin/neofs/src/sdk/io/vectored.cc) sharing 256 KiB per contiguous vector call. | Split larger requests. A stream can transfer more using multiple requests. |
| Multiple ranges | `ReadRanges` accepts 1–4,096 nonempty disjoint ranges totaling up to 16 MiB. `MultiPRead` accepts up to 4,096 named ranges, each up to 256 KiB and 16 MiB in total. | [Exact reads](../../plugin/neofs/src/sdk/io/exact_ranges.h) can span requests. A short exact read returns `READ_PAST_END`. Named reads can succeed with fewer bytes at EOF. |
| Directory pages and batch reads | 1–512 entries per page. Up to 4,096 names per `StatMany` or whole-file read window. Up to 256 items per lookup or read RPC and 1 MiB of read payload. | Continue with the returned cursor. Page size does not cap directory size. |
| POSIX metadata | Up to 64 names per `StatNode` RPC and 64 reader tokens per background close RPC. | Each call still has its own result. See [SDK batching](#ch08) and [mount behavior](#ch10). |
| Batch edits | 64 items per `CreateFiles`, `WriteFiles` or `UnlinkMany` call. Up to 65,536 pairs per `RenameMany`. | Check each result. Each source and destination pair commits separately. |
| [Ingest](../../plugin/neofs/src/sdk/io/batch.h) | 1–4,096 distinct files in one parent per call. Up to 256 files and 4 MiB of payload per merged RPC. | Larger files upload in parts. Check the status of each file even if the call succeeds. |
| [Inode allocation](../../plugin/neofs/src/index/placement.h) and [links](../../plugin/neofs/src/index/link.cc) | 47-bit sequence per shard. Up to `UINT32_MAX` names per linked file. | [Reader pins](../../plugin/neofs/src/index/handles.cc) reserve up to 65,536 numbers per batch. Recovery skips the unused tail. Writers share the sequence space. Striped directories can skip numbers. Sequence exhaustion returns `NO_SPACE`. Link overflow returns `METADATA_LIMIT_EXCEEDED`. |
| [Data Blob grants](../../plugin/neofs/src/storage/data_blob_manager.h) | Up to 4,096 Data Blobs open for writing per shard | [Allocation](../../plugin/neofs/src/storage/data_blob_manager.cc) returns `BUSY` at the limit. One Blob can serve many files. |
| [Topology](../../src/protocol/topology/types.h) | Up to 65,535 live members per [Coordinator group](../../src/coordinator/topology/directory.cc), including SDK peers and NMs | Leave membership capacity for clients. The [preferred NM count](../../plugin/neofs/src/server/node_options.h) cannot exceed the formatted shard count. |

**Settings and defaults.** A business namespace can hold one NeoFS filesystem. Choose the format settings before loading data. Conflicting geometry supplied at startup returns `CONFLICT`. Check the [format](../../plugin/neofs/src/format/superblock.cc), [server settings](../../plugin/neofs/src/server/registration.h), [defaults](../../plugin/neofs/src/storage/segment.h) and [resource plan](../../plugin/neofs/src/resources.cc) for the deployed build.

| Setting | When selected | Accepted range | Default |
| --- | --- | --- | --- |
| `--shards` | Format | 1–65,535 logical metadata shards | 1. SDK value 0 discovers the formatted count. |
| Directory width | Creation | 1 through the formatted shard count | Distinct NMs in the client's topology snapshot. Root spans all shards. |
| `--segment-bytes` | Format | 32 KiB–[128 GiB](../../include/kytestore/c/blob.h) per Blob including framing | 4 GiB |
| `--segments` | Format | 1–64 checkpoint generations before repacking, effective minimum 2. Also limits idle Data Blob readers. | 8 |
| `--rpc-merge-filesize-upper-limit` | Format | 4 KiB–1 MiB per file eligible for ingest merging | 256 KiB |
| `--capacity-bytes` | Format | Advisory user byte target | 0 means unlimited. Exceeding it does not reject writes. |
| `--inlined-filesize-upper-limit` | NM startup | 0–1,024 bytes | 1,024 bytes |
| Effective CPU and memory | Each NM or SDK | At least one logical CPU and 512 MiB per NM or 64 MiB per native SDK | Both required |
| [Async read and write depths](../../plugin/neofs/include/neofs/sdk/options.h) | SDK open | 1–4,096 each, including running and queued jobs | Automatic within the resource budget |

**Verified scope.** The [sparse file test](../../plugin/neofs/tests/sdk/filesystem_contract.cc) extends a file to 1 TiB, punches a hole and verifies the length and reads back zeros after restart. The [five-host writer run](#ch16) used one NM, four shards and three replicas. Neither establishes a production ceiling for stored bytes, files, names per directory or simultaneous clients. Test those dimensions with representative file sizes, directory layouts, churn and recovery time. A [checkpoint generation](../../plugin/neofs/src/storage/tree/store.cc) can span several Blobs. Budget separately for replicas, metadata, allocation rounding and delayed reclamation. Monitor [space reports](#ch13). The logical usage figure counts holes and counts each linked file once. A subtree summary counts every hard link.

The Data Blob grant limit applies to a shard. It gives no estimate of how many files a client can keep open. Size that workload separately. For FUSE, check the application’s file descriptor limit, the number of live leases and the resources available for renewal.

### Filesystem semantics

- Directory width stays fixed across NM changes. Entries arrive in stripe and hash order. Sort explicitly when an application needs lexical order.
- A [rename](../../plugin/neofs/tests/directory_transaction.cc) commits one pair within one filesystem, including across shards. Native `Rename` defaults to no replacement. Replacing a directory requires an empty destination directory. Open readers and hard links retain the old inode when a name is replaced.
- Recursive deletion freezes each directory before processing its children. A failure can leave part of the tree frozen indefinitely. Confirm the original inode before resuming. The root cannot be removed. Concurrent operations on a frozen directory can return `BUSY`.
- Holes read as zeros. A successful [`MultiPWrite`](../../plugin/neofs/tests/integration/sdk_cluster.cc) applies 1–64 nonempty ranges totaling at most 256 KiB to one open file atomically. Later ranges win overlaps. This guarantee does not extend across files.

The current [format](../../plugin/neofs/src/format/superblock.h) uses superblock version 9 and segment version 22. A version mismatch or unknown feature bit returns `UNSUPPORTED`. Existing volumes retain their feature flags. Use `GetFilesystemInfo` to check `symbolic_links` and `inode_attributes` before relying on symbolic links, attributes, special nodes or locks.

### Consistency and publication

A valid handle pins the inode. `OpenRead` reports its attributes at open time. Later reads can observe changes. A read overlapping a write or truncate can fail or return old data or a mixture of versions. A path walk, paginated listing or batch across owners has no common snapshot.

The [SDK cache](../../plugin/neofs/src/sdk/io/extent_cache.h) normally polls active shards every second. Cached inline bytes and mappings expire after three seconds without confirmation. An existing reader can see an older version until refresh. Disabling `cache_extents` forces an owner lookup for each SDK positioned read. Kernel and stream caches can still hold data.

An aligned write through an automatically renewed exclusive handle can return before metadata publication. Wait for and check every future, then check `FSync` and `CloseFile`. Publish a closed temporary file by rename. For a multi-file version, publish a manifest last and have consumers read it once. A directory sync does not flush open children.

### POSIX and FUSE

A new open validates a cached regular file against its name. A remote replacement can also change the **file type**. For example, Linux can reject a directory open with `ENOTDIR` before sending `OPEN` for a cached regular file. Retry after the metadata TTL or use `--metadata-ttl-ms=0` for trees that frequently change type. A truncating open checks identity before modifying the file. If the old name now resolves to a symlink, Linux must resolve the new target. Use `O_NOFOLLOW` to reject a final symlink.

On an already open descriptor, `fstat` can still return a cached **link count** after another mount replaces or unlinks the last name. The descriptor and its mapping remain tied to the original inode while its lease is valid. A link count of 1 does not prove the name still points to that inode. Use `--metadata-ttl-ms=0` to observe changes to the count immediately. The [checkpoint test](../../plugin/neofs/tests/fuse/checkpoint.py) checks descriptor identity, size and data immediately and verifies that the count reaches zero after cache expiry.

| Area | Boundary and action |
| --- | --- |
| [Path attributes](#ch10) | On a private writable mount, `stat` can lag a remote change by up to `--metadata-ttl-ms` (default 10,000 ms). Use `--metadata-ttl-ms=0` for polling. If a rename makes a cached binding ambiguous, `OPEN` may return `ESTALE`. Resolve the path again. Open the file and use `fstat` to inspect the object you will read. |
| [Writers](../../plugin/neofs/src/adapters/posix/writers.h) | Two mounts can open the same file for writing. A competing positioned write or truncate can receive `EBUSY` when acquiring the data lease. Append or a successful advisory lock on a writable descriptor selects shared writes until final release. |
| [Mappings](../../plugin/neofs/tests/fuse/mapped_write.py) | Check `msync(MS_SYNC)`, `fsync` and close for shared writes. Reopen and remap on other mounts after publication. Concurrent truncation can cause `SIGBUS`. Use `--immutable-dataset=true` only while publishers leave the data unchanged. |
| [Attributes](../../plugin/neofs/src/format/attributes.h) | Only `user.*` extended attributes, with names up to 255 bytes. All encoded inode attributes together must fit in 4 KiB. Timestamps have millisecond precision. Reads do not update atime. |
| [Locks](../../plugin/neofs/bindings/fuse/locks.cc) | BSD whole-file locks and POSIX process locks are independent. The limits are [128 grants per inode](../../plugin/neofs/src/format/advisory_lock.h) and 1,024 pending requests per mount. Excess requests return `ENOLCK`. Order locks in the application to avoid deadlock. |
| [Linux operations](../../plugin/neofs/bindings/fuse/directory.cc) | Rename exchange and whiteout return `EOPNOTSUPP`. Hole punching and zeroing are logical. Physical reservation, range collapse and insertion are unavailable. FIFO and Unix socket traffic stays local. |

In the [five-node test](#ch16), the mounted filesystem ran 238 Linux `pjdfstest` scripts. The suite recorded 8,770 passing checks and 28 failures marked `TODO` by the suite, 27 in `chown/00.t` and 1 in `unlink/08.t`. No other checks failed. These results cover the tested Linux configuration. They do not establish full POSIX conformance.

### HDFS API

NeoFS exposes Hadoop-style APIs under `neofs://`. Applications requiring the HDFS wire protocol, `DistributedFileSystem` or `HdfsDataInputStream` need adaptation. Block locations describe 128 MiB logical splits with no hosts or racks. The [Java client](../../plugin/neofs/bindings/java/src/main/java/io/kytestore/neofs/NeoFileSystem.java) accepts positive block-size hints and rejects custom replication, permissions, ownership, checksums and atime updates.

[`Create`](../../plugin/neofs/tests/hdfs/filesystem.cc) overwrites by default with a fresh inode. Pass `false` to reject an existing name. Create and append hold an exclusive writer lease. Extending by truncate returns `INVALID_ARGUMENT`. For buffered output, check [`HFlush` or `HSync`](../../plugin/neofs/src/adapters/hdfs/output_stream.cc) and close. Java [vectored reads](../../plugin/neofs/bindings/java/src/main/java/io/kytestore/neofs/VectorReads.java) group up to 256 ranges and 4 MiB per JNI batch. Wait for all futures before closing.

### Availability and failures

[Shard takeover](../../plugin/neofs/src/server/shard_manager.cc) needs an eligible NM, a new ownership lease and successful recovery. The default NM ownership lease is 15 seconds. [File leases](../../plugin/neofs/include/neofs/sdk/file.h) last 60 seconds with automatic renewal by default. Neither duration bounds downtime. Loss of shard 0 can also interrupt cross-shard transactions and global space reports. Other healthy shards can continue [independent operations](../../plugin/neofs/tests/chaos/isolation_client.cc).

The inode owner keeps ordinary [read-only handles](../../plugin/neofs/src/lease/readers.h) in memory. Recovery on the same NM, restart, takeover or return to the preferred owner can invalidate them before the lease expires. Writer grants and writable FUSE pins are durable. When the owner [grants an advisory lock](../../plugin/neofs/src/index/advisory_locks.cc) to a reader, it persists the reader pin with the lock. A lock query or failed attempt leaves it in memory. Reader memory grows with the number of open descriptions. Close each handle promptly. After a client crash, the owner reclaims expired registrations in batches.

- On `UNAVAILABLE`, retry a side-effect-free read at the same offset with bounded backoff. On `BUSY`, reduce concurrency or resolve writer contention. A failed read is never EOF.
- On `CLOSED` or FUSE `ESTALE`, stop using that handle. [Reopen and verify identity](#ch12) before resuming. Existing cached bytes and `mmap` pages can remain visible.
- On `OUTCOME_UNKNOWN`, stop dependent writes. Compare inode identities, lengths and expected bytes before replay. [FUSE](../../plugin/neofs/src/adapters/posix/file.cc) can report `EIO` for such a failure. Java exposes `NeoIOException.isOutcomeUnknown()`.
- Recovering an exclusive lease can revoke a live writer. Keep the observed lease ID for conditional recovery. After losing a lease, reopen and reacquire any required locks.

### Security and isolation

Use a trusted client network. The [mount](../../plugin/neofs/bindings/fuse/mount.cc) restricts access to the mounting user by default and uses `default_permissions`, `nosuid` and `nodev`. Sharing through `--allow-other=true` requires inode attributes and consistent numeric IDs. Native clients can bypass Linux mode checks. NeoFS provides no distributed POSIX ACL enforcement. Absolute symlinks can lead outside the mount. Restrict metrics and [unauthenticated metadata inspection](../../plugin/neofs/README.md#filesystem-initialization) to a private management network.

### Performance limits and mitigations

| Symptom | Likely cause | First change to test |
| --- | --- | --- |
| More writers add latency on one mount | Writes to the same inode serialize, including aliases | Give each worker a separate file and publish a manifest. |
| Random small writes lag | Partial blocks can require reading the original bytes and waiting for publication | Combine adjacent changes into aligned 4 KiB blocks where practical. Keep required sync points. |
| A directory dominates one NM | Its original width still limits placement | Create a wider directory and ingest new files there. Reuse listing attributes to avoid extra lookups. |
| Each sample requires a stat and a read-only open | Separate calls add a round trip and can resolve different inodes after a rename | Use C++ [`OpenRead`](#ch08) on a [compatible owner](#ch17). Compare [training IO](#ch16) with the same file sizes and cache settings. |
| Bursts return `BUSY` | [Admission limits](../../plugin/neofs/src/resources.cc) constrain jobs and bytes separately | Bound outstanding jobs and bytes. Check queue rejections before increasing depth. |
| Space use stays high after deletion | Open handles, obsolete records and pending GC delay reclamation | Close unused handles and track [space and GC](#ch13) across fresh reports. |

[Contents](#contents) · [本章中文版](plugin-neofs_CN.md#ch03)

<a id="ch04"></a>

<a id="architecture"></a>

## 04. Architecture

### Services and ownership

The [overview](#ch01) shows two clients and two NMs. Either client can use any ready shard. Each process has its own Blob SDK. All access paths ultimately use the native NeoFS client. A Linux mount embeds that client and adds a local kernel boundary. The HDFS adapters need no FUSE gateway.

| Component | Persistent responsibility | Request path |
| --- | --- | --- |
| Coordinator (CO) | Cluster directory and plugin membership through the shared MetaStore | SDKs and NMs use topology snapshots to find shard owners. |
| KyteStore MetaServer (MS) | Blob catalog, locations and grants | Protects shard ownership and confirms Blob metadata such as the published length. |
| NeoFS MetaServer (NM) | Names, inodes, extent maps, leases and transaction decisions in Meta Blobs | One active owner per shard. An NM can own multiple shards. |
| ChunkServer (CS) | Replicated Blob data on disks | Run-to-completion (RTC) workers handle disk partitions. Clients and NMs both access CS. |

[NeoFS placement](../../plugin/neofs/src/storage/blob.cc) uses **three replicas** for Meta Blobs and Data Blobs. [KyteStore EC](../design/sdk.md#redundancy-at-blob-creation) is a capability of the underlying Blob service. NeoFS does not offer EC as a filesystem format option.

### From a pathname to an extent

The physical cluster ID selects a cluster. A namespace ID selects an isolated naming scope inside it. One NeoFS [superblock](../../plugin/neofs/src/format/superblock.cc) records the filesystem identity and fixed geometry in that scope. An inode number is meaningful inside that filesystem. Keep the full cluster, namespace and filesystem identity with incident reports.

![Directory entries in two shards refer to one inode whose extents point to two Data Blobs.](images/neofs/placement.svg)

1. Resolve each name using the parent directory's [fixed placement](../../plugin/neofs/src/index/placement.h) and the component's hash rank. The root covers every logical shard. A name can refer to an inode on a different shard.
2. Follow the stable inode to its home shard. A hard link adds a name. Renaming a directory changes the parent relationship while its descendants keep their identities. Moving a file across shards changes metadata without copying external file contents.
3. Small values may fit in the inode, up to 1 KiB by default. Otherwise the [extent index](../../plugin/neofs/src/index/extent_index.cc) resolves logical ranges to Data Blob IDs and offsets. Contiguous mappings can coalesce. A file can span Blobs, and one Blob can contain records from many files. Sparse holes read as zeros.

### How each shard stores metadata

Each active shard has one [KyteTree](../../src/core/kytetree/README.md). Its [storage adapter](../../plugin/neofs/src/storage/tree/index.cc) locates base pages and deltas in Meta Blobs. A lookup combines the relevant changes. Hot decoded pages stay in memory. The page budget on an NM and the extent cache in each client are separate.

![The FIFO prepares a root. The WAL writer confirms the prefix before that root becomes visible. A checkpoint preserves later commits.](images/neofs/kytetree.svg)

#### Commit and restart

The [shard queue](../../plugin/neofs/src/server/group.h) selects a compatible prefix of already queued work. Deferred updates from different streams can share a group. At most one publication per stream enters it, preserving the last receipt for retries. Successful edits are ordered. Rejected edits add no changes.

The [WAL writer](../../plugin/neofs/src/server/wal.cc) runs on the shared Blob SDK coroutine runtime. During a WAL write the owner can stage one dependent group against the private root. Reads, lease changes, maintenance and transactions stop that overlap. Ordinary readers see only committed roots. Failure discards dependent work. If the storage outcome is uncertain the owner must resolve the published head before continuing.

The [shared admission budget](../../plugin/neofs/src/server/wal_budget.h) reserves up to 1/64 of effective NM memory for estimated WAL work across all shards. For example, 4 GiB allows 64 MiB. A caller can suspend before entering the shard queue. Monitor `wal-queue-bytes`, `wal-group-blocks`, `nm_wal_queue_peak_bytes` and `nm_wal_queue_waits`. This budget does not bound total process memory.

Under pressure, checkpointing writes page segments and synchronizes the replacement head before [publishing it under the shard lease](../../plugin/neofs/src/storage/tree/store.cc). On recovery, load that checkpoint and replay its committed WAL suffix. Existing pages can outlive multiple checkpoints. Never delete a segment by age.

For an existing file, the [inode owner](../../plugin/neofs/src/index/handles.cc) opens, renews and closes ordinary read-only handles in memory. It records the upper bound of each batch of up to 65,536 reader sequence numbers in the WAL before acknowledging the first grant. This prevents token reuse after recovery. Creating a file, granting a lock or removing the last link can still require a commit.

For a read-only open that returns attributes, the [shard queue](../../plugin/neofs/src/server/group.h) groups consecutive such opens separately from edits. The inode owner takes the attributes and optional [initial layout](../../plugin/neofs/src/format/open_layout.h) from the same inode. It returns the file revision after commit. A separate short-lived shard grant controls SDK reuse of the layout. The file revision controls Linux page reuse.

The SDK can combine [pending attribute requests](../../plugin/neofs/src/sdk/rpc/stat_window.h) before sending them to a name shard. On a mutable mount, a cached name can save a query, but each read-only `OPEN` still reaches the NM for a fresh pin and revision. After the last local read the mount can [release the pin](../../plugin/neofs/src/sdk/lease/reader_releases.h) in the background.

### From a system call to storage

![A cold lookup returns the mapping and a reader token. The SDK reads the external bytes from CS.](images/neofs/read.svg)

* **Read.** Linux can serve a mounted read or mapped access from the page cache. On a miss the mount calls the SDK. A valid [SDK cache](../../plugin/neofs/src/sdk/io/extent_cache.cc) hit supplies inline bytes directly or gives the SDK the addresses for a Data Blob read. Otherwise the SDK asks the NM. First-touch faults and readahead can fetch more than the requested range.
* **Write.** An overwrite appends new bytes and changes the mapping. [The SDK](../../plugin/neofs/src/sdk/io/data_writer.cc) can defer metadata publication on eligible exclusive writes. A Data Blob acknowledgement and a file publication barrier have different meanings. See [consistency](#ch12) for the exact handoff sequence.
* **Transactions.** Operations that need agreement across shards use the [transaction manager](../../plugin/neofs/src/transaction/manager.cc) and each shard's existing WAL. A move edits names and parent information. Payloads stay at their original locations.

[Contents](#contents) · [本章中文版](plugin-neofs_CN.md#ch04)

<a id="ch05"></a>

## 05. Installation and Deployment

### Configure the cluster

For an existing healthy KyteStore cluster, verify versions and placement, then skip to namespace registration. On a fresh cluster use separate Bash terminals or service units for the foreground commands. Examples use TCP, cluster `7401` and namespace `10`. Replace all addresses with your private IPv4 addresses.

### Size the deployment

![Five-node test topology. The client exchanges metadata with the NM and transfers data directly to three CS nodes. The metadata host is a single point of failure.](images/neofs/topology.svg)

This figure shows the measured setup in [chapter 16](#ch16). The commands below use smaller demonstration images and budgets.

| Layout | Process placement | Failure boundary |
| --- | --- | --- |
| Minimum for a functional test | One PostgreSQL database, Coordinator (CO), MetaServer (MS), NeoFS MetaServer (NM) and client can share a host. Provide three eligible ChunkServer (CS) nodes, one CS per disk. | A single NM serves shard 0. A single disk cannot satisfy the three-replica policy. |
| Five hosts | `10.0.0.10` runs PostgreSQL, CO, MS and NM. `.21`, `.22` and `.23` run CS. `.14` runs the application. | Separates client traffic from storage. The metadata host remains a single point of failure. See [measured configurations](#ch16) for different budgets and disks. |
| High availability | Use a highly available [MetaStore](../design/metastore.md), multiple CO and MS instances sharing the catalog and cluster ID, and [three NMs](#ch07) on `.11`–`.13` with six shards. Give each service and client multiple CO seeds. | Separate hosts and power domains. Keep spare eligible storage nodes for replacement and reserve NM CPU, memory and bandwidth for takeover. Test [failover](#ch12) before production. |

Budget for three copies of each 64 MiB logical Chunk, plus allocation overhead, storage metadata, unpublished versions, repair and delayed GC. Check actual disk occupancy separately. For instance, 16 × 8 TiB per node gives 128 TiB raw per node. Three such nodes give a 128 TiB logical upper bound before these deductions.

| TCP endpoint in this guide | Who needs access |
| --- | --- |
| PostgreSQL `5432`, CO `9000`, MS `9800` | CO and MS use PostgreSQL. Storage processes, NMs and clients must reach CO and discovered service addresses. |
| CS `19000`, local admin `19001` | MS, CS peers, NMs and SDKs need the data port. Run `chunk_tools` locally on loopback. |
| NM Peer `19100`, SDK Peer dynamic | Allow bidirectional Peer traffic on a trusted network. The default `--ip=127.0.0.1 --port=0` is local with an OS-selected port. Set explicit peer addresses and ports when filtering traffic. |
| Optional NM HTTP `9109`, AdminServer `9900` | Restrict to the [management network](#ch14). The NM listener has no authentication. |

### Build and install

From a fresh checkout on Ubuntu 24.04 x86-64, install Git, Ninja, CMake 3.20+, a C11/C++20 toolchain, Boost headers, Python and the [pinned dependencies](../design/build.md#prepare-a-linux-build). Use an empty dependency destination. Run the builds as an ordinary user. The tests start a private PostgreSQL instance.

```sh
sudo bash scripts/ci/install-ubuntu-deps.sh --with-tests
sudo apt-get install -y fuse3 libfuse3-dev
deps="$HOME/.local/kytestore-deps"
CMAKE_BUILD_PARALLEL_LEVEL=8 bash scripts/ci/build-ut-deps.sh "$deps"
export PHOTON_ROOT="$deps/photon" SPDK_ROOT="$deps/spdk" KYTE_FDB_ROOT="$deps/fdb/usr"
export LIBAIO_LIBRARY="/usr/lib/$(gcc -print-multiarch)/libaio.so"
export PKG_CONFIG_PATH="$SPDK_ROOT/dpdk/build/lib/pkgconfig:$PKG_CONFIG_PATH"
export KYTE_LICENSE_DIR="$deps/licenses" KYTE_BUILD_DIR="$PWD/build-release"
export CMAKE_GENERATOR=Ninja CMAKE_PREFIX_PATH="$deps/prefix:$CMAKE_PREFIX_PATH"
./build.sh --release
./build_plugins.sh --plugin neofs --release --with-fuse
export PATH="$PWD/output/release/server/bin:$PWD/output/release/server/tools:$PWD/output/neofs/bin:$PATH"
kytestore_coordinator --version
kytestore_metaserver --version
kytestore_chunkserver --version
grep KYTESTORE_VERSION_STRING output/release/sdk/include/kytestore/version.h
neofs_metaserver --help
```

The [plugin build](../../plugin/neofs/build.sh) initializes pinned Folly and runs tests before installation. Omit the FUSE packages and `--with-fuse` for a native build. Only `neofs_mount` requires libfuse3 ≥ 3.10. Add `--with-java` for [Hadoop](../../plugin/neofs/bindings/java/README.md) with JDK 17+. `--with-sdsl-test` only adds an experimental index test.

```text
output/
├── release/
│   ├── server/       bin/, libs/, tools/, manifest.json
│   └── sdk/          include/, libs/, share/, manifest.json
└── neofs/
    ├── bin/          neofs_metaserver, neofs_fsck, neofs_doctor, neofs_fio, neofs_training
    │                 neofs_mount when built with --with-fuse
    ├── include/      public SDK headers
    └── lib/          NeoFS libraries and CMake package
```

Deploy matching outputs from one revision. Copy the unpacked server package to storage hosts and the NeoFS and SDK trees to NM and application hosts. Preserve the relative directories, resolving any packaging symlinks when copying. Set `PATH` in each service shell. Compare the server and SDK manifests, C++ runtime and service versions. This checkout declares KyteStore 2.2.0 and NeoFS 0.1.0 in CMake. Record the revision too. The [storage versions](../../plugin/neofs/src/format/superblock.h) are superblock 9 and segment 22. See [upgrades](#ch17) before mixing releases.

### Bring up the storage services

For the five-host example, prepare PostgreSQL on `.10` with a new database and role. The role needs schema creation rights for initialization. Use the service's secret store for `KYTE_PG_PASSWORD`. For remote CO or MS use the same reachable, fenced database endpoint in place of loopback. [Database configuration](../design/metastore.md)

```sh
sudo apt-get install -y postgresql postgresql-client
sudo systemctl start postgresql
sudo -u postgres createuser --pwprompt kytestore
sudo -u postgres createdb --owner=kytestore kytestore
```

Set these variables on **both CO and MS**. The interactive prompt is for shells without a service-provided password. Keep the physical cluster ID stable. Apply each schema once during initial provisioning.

```sh
export KYTE_METASTORE_BACKEND=postgres KYTE_PG_HOST=127.0.0.1
export KYTE_PG_DATABASE=kytestore KYTE_PG_USER=kytestore
if [ -z "${KYTE_PG_PASSWORD:-}" ]; then
  read -rs -p "PostgreSQL password for kytestore " KYTE_PG_PASSWORD
  printf '\n'
  export KYTE_PG_PASSWORD
fi
export KYTE_COORDINATOR_CLUSTER_ID=7401 KYTE_COORDINATOR_ENDPOINTS=10.0.0.10:9000
```

Start CO and wait for `Coordinator membership ready`.

```sh
kytestore_coordinator schema apply
kytestore_coordinator serve --listen=10.0.0.10 --port=9000
```

Start MS and confirm `MetaServer bound cluster_id=7401`.

```sh
kytestore_metaserver schema apply --coordinator-endpoints="$KYTE_COORDINATOR_ENDPOINTS"
kytestore_metaserver serve --listen=10.0.0.10 --port=9800 --coordinator-endpoints="$KYTE_COORDINATOR_ENDPOINTS"
```

On `.21`, `.22` and `.23` set `CS_IP` to the local address. Mount a fresh persistent disk supporting direct IO at `/srv/kyte` and grant the service account write access. Use one [node configuration directory](../design/build.md#chunkserver-storage-target) per host. Each additional disk needs its own data and metadata directories and port pair.

```sh
export KYTE_COORDINATOR_ENDPOINTS=10.0.0.10:9000 CS_IP=10.0.0.21
export KYTE_DISK_DATA_DIR=/srv/kyte/data KYTE_DISK_META_DIR=/srv/kyte/meta KYTE_NODE_CONFIG_DIR=/srv/kyte/node
mountpoint -q /srv/kyte || exit 1
mkdir -p "$KYTE_DISK_DATA_DIR" "$KYTE_DISK_META_DIR" "$KYTE_NODE_CONFIG_DIR" || exit 1
test ! -e "$KYTE_DISK_DATA_DIR/device.img" || exit 1
fallocate -l 32G "$KYTE_DISK_DATA_DIR/device.img" || exit 1
kytestore_chunkserver 19000 --coordinator-endpoints="$KYTE_COORDINATOR_ENDPOINTS" \
  --listen-address="$CS_IP" --advertise-address="$CS_IP" --admin-port=19001 --format-spdk
```

**Use `--format-spdk` only on a new image.** This example allocates 32 GiB per disk. Wait for `registered node=`, run `chunk_tools status --admin 127.0.0.1:19001` locally and check [Topology](cluster-admin.md#read-the-cluster-overview) for three distinct live nodes accepting placement.

### Register the namespace

From an operator host choose an unused [namespace ID and name](blob-namespaces.md). Check the registry before creating the namespace, then verify its Blob listing succeeds and is empty. Namespace IDs separate catalogs and provide no access control. Reserve `neofs.superblock.` and `neofs.shard.` for the filesystem. Never mutate plugin-managed Blobs directly. Use separate namespaces for test workloads.

```sh
export KYTE_COORDINATOR_ENDPOINTS=10.0.0.10:9000
blob_tool namespace-list
blob_tool namespace-create --namespace-id 10 --name neofs --description "Training and analytics"
blob_tool list --namespace-id 10
```

Choose [resource budgets](#ch06) and [format once, start the NM and list the root](#ch07). Check a write and read with the [native SDK](#ch08) before serving jobs.

### Stop and restart safely

1. Quiesce jobs, wait for pending IO, verify sync and close results, unmount FUSE and close clients. Preserve any uncertain write offsets for [reconciliation](#ch12).
2. For a full outage, stop the NMs with `SIGTERM` or `Ctrl+C` and wait for exit. Stop CS, MS and CO in that order only if shutting down the entire storage cluster and all other users have drained. Stop the database last.
3. Restart the database, CO, MS and CS with their saved identities and directories. Run only the service commands without `--format-spdk`. Restart NMs without `mkfs`. Verify the same filesystem ID, all expected ready shards, a [healthy report](#ch15) and previously saved data.

[Contents](#contents) · [本章中文版](plugin-neofs_CN.md#ch05)

<a id="ch06"></a>

## 06. Configuration and Tuning

### Inspect the effective plan

Both `mkfs` and the NM require `--coordinator`, `--cpus` and `--memory-mib`. Supply `--namespace` explicitly because it defaults to 1. Use unique `--name=value` options. These commands validate settings and show their sources without opening the filesystem. Run them in the same container or service environment as the intended process.

```sh
neofs_metaserver mkfs --generate-config
neofs_metaserver --coordinator=10.0.0.10:9000 --namespace=10 --cpus=2 --memory-mib=1024 --check-config
neofs_metaserver --coordinator=10.0.0.10:9000 --namespace=10 --cpus=2 --memory-mib=1024 --dump-config=json
```

Read each `settings` row's `requested`, `value`, `source` and `dependencies`. Values marked `superblock` and `at mount` require an actual open. For an offline placement check add the expected `--shards`. Verify the mounted settings in stderr. [Configuration tests](../../plugin/neofs/tests/config_contract.py) distinguish flags from derived fields.

### Budget each process and client

The [planner](../../plugin/neofs/src/resources.cc) clips the request to visible CPU and memory limits, including Linux affinity, address-space limits and cgroup v2. It plans once at startup. Size every instance separately. Leave room for process stacks, mappings, page cache, the application and loader workers.

| Scope | Required budget | What it covers |
| --- | --- | --- |
| NM or formatter | At least 1 logical CPU and 512 MiB | Restricts CPU affinity and lowers soft and hard `RLIMIT_AS`. Virtual allocations can fail while resident memory is low. Start planning at 2 GiB per core for a loaded owner and measure during recovery. |
| Native SDK | `Options::resources = {cores, bytes}`, minimum 1 core and 64 MiB | Managed concurrency and memory per `Client::Open`. Application buffers and other SDKs are separate. `SetProcessLimits` is optional for a dedicated process before starting threads. |
| Java | `fs.neofs.cpu.cores` and `fs.neofs.memory.mib` per native client | Add JVM heap, direct buffers and executor threads. [Hadoop properties](../../plugin/neofs/bindings/java/README.md#configure-one-client) use MiB for the overall budget. |

These are [derived NM defaults](../../plugin/neofs/src/server/sizing.h) for effective budgets with automatic connection sizing. The embedded Blob SDK normally gets one quarter of the budget. [WAL admission](../../plugin/neofs/src/server/wal_budget.h) shares one sixty-fourth across mounted shards. The page cache reserves up to one quarter of its own pages for possible takeovers.

| NM setting | 1 CPU, 512 MiB | 2 CPUs, 1 GiB | 4 CPUs, 1 GiB |
| --- | ---: | ---: | ---: |
| Blob IO workers / physical RPCs / connections per disk | 1 / 32 / 6 | 2 / 64 / 12 | 4 / 128 / 24 |
| Peer handlers / read parallelism | 8 / 1 | 16 / 2 | 16 / 4 |
| Sockets per peer / outbound / inbound | 9 / 32 / 128 | 17 / 64 / 256 | 17 / 128 / 256 |
| Page cache / WAL admission | 64 / 8 MiB | 128 / 16 MiB | 128 / 16 MiB |
| Read window / group items | 32 / 128 | 64 / 256 | 64 / 256 |
| Commit payload / items | 2 MiB / 256 | 4 MiB / 512 | 4 MiB / 512 |

### Change one limit at a time

| NM startup option | Default and trade-off |
| --- | --- |
| `--max-inflight-rpcs` | Automatic shared physical CS RPC limit. Raising it may increase queueing on a saturated disk. |
| `--connections-per-peer`, `--peer-max-outbound`, `--peer-max-inbound` | Automatic. Outbound limits apply per transport pool. The per-peer limit must fit the pool. Inbound includes idle sockets. Each pool caps at 4,096. |
| `--cache-pages` | One eighth of memory in 8 KiB units, at most one quarter. Zero disables clean caching. Dirty work still requires memory. |
| `--inlined-filesize-upper-limit`, `--deltas` | 1,024 bytes (0–1,024) and `on`. Zero disables new nonempty inline writes. Turning deltas off consolidates changed leaves at checkpoint. WAL remains active. |
| `--gc-ms`, `--space-report-ms` | 1,000 and 60,000 ms. Zero stops periodic Data GC. Use the same reporting period across NMs (1,000–600,000 ms). |
| `--verify-on-open`, `--pack-on-open` | Both `off`. A forward-reference scan or a packed checkpoint adds startup IO. Reserve time and storage for maintenance. |
| `--lease-ms`, `--takeover` | 15,000 ms and `on`. Allow for renewal latency and pauses before changing [ownership policy](#ch12). |

`peer-workers`, `blob-io-threads`, `read-parallelism`, `read-window`, `read-group-items`, `commit-items` and `commit-bytes` are NM diagnostic fields. Passing them as NM flags fails. `--commit-wait-us` is obsolete. [Filesystem geometry](#ch07) belongs to the superblock.

For a client inspect `GetClientStats().settings`, `GetConfigJson(text)` or Java `getConnectionSettings()`. At 4 effective cores and 128 MiB, the [SDK defaults](../../plugin/neofs/include/neofs/sdk/options.h) allow 32 foreground calls, 128 reads or 256 lookups per RPC, 256 queued and running submissions per direction, and a 16 MiB Extent cache. Memory admission can reject work earlier. A larger mapping cache must leave 56 MiB for other allocations.

The [cache budget](../../plugin/neofs/src/resources.cc) covers both extent mappings and retained inline data. `extent_cache_capacity_bytes = 0` selects automatic sizing. The SDK prefetches the initial layout on eligible read-only opens by default. Setting either `auto_renew_files = false` or `cache_extents = false` skips this prefetch. The former requires manual [file renewal](#ch08). The latter disables the SDK extent cache.

For `neofs_mount`, [`--metadata-ttl-ms`](../../plugin/neofs/bindings/fuse/main.cc) accepts 0–10,000 ms. The default is 10,000 ms for a private writable mount. Zero or `--allow-other=true` disables this reuse on a mutable mount. The [immutable dataset mode](#ch10) has its own fixed policy. Changing this option does not change the SDK extent cache or Linux page validation.

The mount option `--profile-dispatch` defaults to `false`. Set it to `true` for a [small-file read test](#ch16) and inspect the [stage timings](#ch14) after clean unmount. Repeat with profiling disabled to check throughput without the extra clock samples.

For a short [kernel and mount trace](#ch14), set `--trace-requests=N` on a dedicated mount. Zero is the default. Nonzero values up to 65,536 enable profiling and preallocate a fixed buffer of up to 7.5 MiB on x86-64. Keep the log outside the mount.

### Starting points by workload

These are trial settings. Keep hardware, data and durability boundaries fixed. Compare the same interval before and after each change on a [disposable filesystem](#ch16). Revert changes that increase tail latency or recovery time without improving useful throughput.

| Workload | First trial | Watch |
| --- | --- | --- |
| Many small files | Start with inline writes enabled, automatic directory width and batched ingest. Reduce per-call files on `BUSY`. | Files/s, WAL waiters, create P99 and NM page reads |
| Sequential training reads | Keep the 64 KiB stream read-ahead. Try 256 KiB for long scans. For random ranges test `streams.read_ahead_bytes = 0`. | Useful bytes/s, extra Blob bytes, mapping hits and client CPU |
| Parallel checkpoints | Give each worker its own file, retain the 256 KiB stream write target, bound `async_write_depth` and verify final sync. | Pending bytes, publish failures, CS pressure and sync P99 |
| Metadata-heavy scans | Compare automatic page caching against a larger `--cache-pages` within budget. Allow headroom for takeover. | `page_hits`, `page_reads`, virtual size and restart time |

[Contents](#contents) · [本章中文版](plugin-neofs_CN.md#ch06)

<a id="ch07"></a>

## 07. Filesystem Management

### Start a filesystem

Use a [registered, unused namespace](#ch05) with three eligible storage nodes. Choose **either** the one-shard layout below **or** the six-shard layout later in this chapter. Both examples use namespace 10. Format once before starting any owners.

```sh
neofs_metaserver mkfs --coordinator=10.0.0.10:9000 --namespace=10 --shards=1 --cpus=4 --memory-mib=1024
```

Save the `NeoFS superblock id=` line. Check the cluster ID, filesystem ID, namespace, format version and shard count. On the five-host layout start the NM on `.10`. Use this same service command after a restart.

```sh
neofs_metaserver --coordinator=10.0.0.10:9000 --namespace=10 --ip=10.0.0.10 --port=19100 \
  --shard=0 --cpus=4 --memory-mib=1024 --metrics-ip=10.0.0.10 --metrics-port=9109
```

Wait for `NeoFS ready namespace=10 shard=0/1` with `role=preferred`, `peer` and `fence`. The HTTP endpoint can respond during recovery. From the repository root on the client host compile and run the [external C++ example](../../plugin/neofs/examples/list.cc).

```sh
plugin/neofs/examples/list.sh 10.0.0.10:9000 10.0.0.14 10 2 128 1
```

Pass CO seeds, local Peer IPv4, namespace, SDK cores, memory in MiB and optionally the expected shard count. An empty root gives exit 0 and no listing rows. Later rows show inode, type, size and name. For a custom installation set `NEOFS_ROOT` and `KYTESTORE_SDK_ROOT` first.

### Read the superblock

The [formatter](../../plugin/neofs/src/format/catalog.cc) writes a three-replica Blob, syncs its metadata, closes it and publishes its ID under an MS fence. The [superblock](../../plugin/neofs/src/format/superblock.cc) binds the filesystem to this ID, the cluster and namespace. It records the root inode, name hash algorithm, format and segment versions, feature flags and these settings.

| Format option | Default | Meaning |
| --- | ---: | --- |
| `--shards` | 1 | 1–65,535 logical shards. Changing the NM count does not reshard the filesystem. |
| `--capacity-bytes` | 0 | Soft limit on linked file lengths, unlimited at zero. Check [physical space](#ch13) separately. |
| `--segment-bytes` | 4,294,967,296 | Maximum bytes per Meta or Data Blob including framing, 32 KiB–128 GiB. |
| `--segments` | 8 | Checkpoint generations before repacking, 1–64 with an effective minimum of two. Also bounds idle Data Blob readers. One generation can span multiple Blobs. |
| `--rpc-merge-filesize-upper-limit` | 262,144 | Inclusive file size for merged ingest RPCs, 4,096–1,048,576 bytes. Larger files can still be ingested. |

`Client::Open` reads the superblock and `GetFilesystemInfo` returns the cached result. Leave `Options::shard_count` at zero to discover the count. An explicit count or supplied startup geometry must match. Only `mkfs` accepts `--capacity-bytes`. Repeating `mkfs` with the same geometry preserves the ID and data. Conflicting geometry or existing shards without a published superblock return `CONFLICT`. **Never format to repair or upgrade.** Restore access to the original metadata and check [compatibility](#ch17).

### Deploy multiple NMs

For a **fresh** six-shard filesystem, run the format command once. Each NM needs the same CO seeds. Here `.10` and `.15` run CO for the high-availability layout. Adjust the seed list to match the deployed services.

```sh
neofs_metaserver mkfs --coordinator=10.0.0.10:9000,10.0.0.15:9000 --namespace=10 \
  --shards=6 --cpus=4 --memory-mib=1024
```

Run the following on each NM host, setting `NM_IP` and `NM_ID` from the table. Each process takes the shards whose IDs modulo `--nm-count` equal its `--nm-id`.

```sh
export NM_IP=10.0.0.11 NM_ID=0
neofs_metaserver --coordinator=10.0.0.10:9000,10.0.0.15:9000 --namespace=10 \
  --ip="$NM_IP" --port=19100 --nm-id="$NM_ID" --nm-count=3 --cpus=4 --memory-mib=8192 \
  --metrics-ip="$NM_IP" --metrics-port=9109
```

| NM IP | NM ID | Preferred shards | After NM 0 fails and takeover completes |
| --- | ---: | --- | --- |
| `10.0.0.11` | 0 | 0, 3 | Offline |
| `10.0.0.12` | 1 | 1, 4 | 0, 1, 4 |
| `10.0.0.13` | 2 | 2, 5 | 2, 3, 5 |

For explicit placement replace **both** NM options with a list such as `--shard=0,3`. Assign every preferred shard exactly once. CO rejects overlapping claims. `--takeover=off` excludes that NM from temporary assignments. Wait for a ready line per shard, check [all NM reports](#ch15), then run the listing example with the new seeds and `6` as its final argument. See [ownership changes](#ch12) before moving owners.

### Choose a directory width

A width of 1 keeps names on the home shard. The root spans all logical shards. A new directory normally uses the number of distinct NM writers in the SDK's cached CO view. Directories created during an outage can remain narrower after recovery. Each missing parent created by `MkdirAll` uses automatic placement. The supplied width applies to the final directory. If names need to be redistributed, create a new directory with the required width, move the entries and verify them before retiring the original directory.

This C++20 example requests six stripes on the six-shard filesystem. Check the returned IDs even on success because an existing directory keeps its width. C uses `neofs_mkdir_all(c, "/job/staging", 6)` and Java uses `fs.mkdirs(new Path("/job/staging"), 6)`.

```cpp
#include <neofs/sdk.h>

neofs::sdk::Status PrepareStaging(neofs::sdk::Client& client, std::vector<uint16_t>& shards) {
  auto s = client.MkdirAll("/job/staging", {.stripe_count = 6});
  if (!s.ok()) return s;
  return client.GetDirectoryShards("/job/staging", shards);
}
```

For directories with many names, interleave the preferred shards and choose a shard count divisible by the planned NM count. Wider directories distribute names but add work to full listings and removal. `ShardFor` locates one name. `ListFiles` visits stripes in placement order and names within a stripe in hash order. Continue until the opaque cursor is empty, even after an empty page. A concurrent rename can change later pages. A [directory handle](../../plugin/neofs/include/neofs/sdk/directory.h) follows the inode across renames without pinning it against deletion.

### Remove a job directory

1. Stop producers and record the job directory's inode. For an empty directory use native `client.Rmdir("/job-42")` or HDFS `fs.Delete("/job-42", false)`. A nonempty directory returns `BUSY`. The root is protected.
2. For recursive deletion call `client.RemoveTree("/job-42")` or `fs.Delete("/job-42", true)`. The walk freezes each directory as it reaches it. Creates, moves, links and upload publication there can return `BUSY`. Removing the last link revokes an exclusive HDFS writer. Readers keep access while their handles are valid. [Owner recovery](#ch12) can end that access. Other hard links keep the file alive.
3. Each removal commits separately. After interruption a freeze can persist indefinitely. Once owners recover, compare the current inode with the saved one before resuming the same recursive call from a healthy SDK. An NM restart alone cannot resume the walk. Stop on a changed binding. Confirm the original path is absent before reuse. [Deletion and recovery protocol](../../plugin/neofs/README.md#deleting-a-directory)

[Contents](#contents) · [本章中文版](plugin-neofs_CN.md#ch07)

<a id="ch08"></a>

## 08. Native SDK

Use the [C++20 client](../../plugin/neofs/include/neofs/sdk/client.h) for explicit placement, batch ingest, asynchronous IO and lease control. The [C11 API](../../plugin/neofs/include/neofs/c/sdk.h) exposes opaque handles. Point CMake's `CMAKE_PREFIX_PATH` at both installation prefixes (`output/neofs` and `output/release/sdk` in this build), use `find_package(NeoFS CONFIG REQUIRED)` and link `NeoFS::neofs_sdk` or `NeoFS::neofs_c`. The [HDFS interfaces](#ch09) use the same libraries.

### Open a client and verify a write

Open one client and share it across application threads. Give each SDK its own [CPU and memory budget](../../plugin/neofs/include/neofs/sdk/options.h). When adapting the example, replace the CO address and set `options.ipv4` to a reachable local IPv4 address in host byte order. Leave `shard_count` at zero for discovery. Check `GetUri` and `GetFilesystemInfo` against the intended filesystem before starting production work.

This function targets namespace 10 on the [five-host cluster](#ch05). It creates a fresh file under `/train`, checks both write completion and publication, closes the writer and uses `OpenRead` to verify the inode and size before reading. Expect success and 4,096 bytes of `x`. Repeating it with the same name should return `ALREADY_EXISTS`.

```cpp
#include <neofs/sdk.h>

neofs::sdk::Status VerifySample() {
  using namespace neofs::sdk;
  Options options;
  options.coordinator_endpoints = "10.0.0.10:9000";
  options.ipv4 = 0x0a00000e;  // 10.0.0.14 in host byte order.
  options.namespace_id = 10;
  options.resources = {2, 256ull << 20};
  Client sdk;
  auto s = sdk.Open(options);
  if (!s.ok()) return s;
  s = sdk.MkdirAll("/train");
  if (!s.ok()) return s;
  DirectoryHandle dir;
  s = sdk.OpenDir("/train", dir);
  if (!s.ok()) return s;
  FileHandle file;
  s = sdk.OpenFile(dir, "sample-01", file,
                   {.create = true, .exclusive = true, .writer_mode = WriterMode::kExclusive});
  if (!s.ok()) return s;
  const auto written_inode = file.inode;
  const std::string expected(4096, 'x');
  auto pending = sdk.PWriteAsync(file, 0, expected);
  s = pending.get();
  if (s.ok()) s = sdk.FSync(file);
  auto closed = sdk.CloseFile(file);
  if (!s.ok()) return s;
  if (!closed.ok()) return closed;
  FileHandle reader;
  FileInfo info;
  s = sdk.OpenRead(dir, "sample-01", reader, info);
  if (!s.ok()) return s;
  std::string actual;
  if (info.inode != written_inode || info.size != expected.size())
    s = {KYTESTORE_IO_ERROR, "sample identity or size changed"};
  else
    s = sdk.ReadFully(reader, 0, expected.size(), actual);
  closed = sdk.CloseFile(reader);
  if (!s.ok()) return s;
  if (!closed.ok()) return closed;
  if (actual != expected) return {KYTESTORE_IO_ERROR, "sample mismatch"};
  return {};
}
```

The example returns the first error. In a service, log secondary close errors too. Stop new calls, collect outstanding results and close the files before destroying the client. In C, call `neofs_options_init` before filling in the seeds and budgets. Initialize output pointers to `NULL`, check `neofs_open`, consume each future once with `neofs_future_get` and call `neofs_close_file` before `neofs_file_free`. Release all wrappers, including partial batches, with the matching free function. Finish with `neofs_client_free`. See the [C lifecycle test](../../plugin/neofs/tests/c_api/native.c).

### Choose names, handles and IO operations

| Need | Operation and lifetime |
| --- | --- |
| Resolve a parent once | `OpenDir` returns a [DirectoryHandle](../../plugin/neofs/include/neofs/sdk/directory.h) that follows renames, holds no lease and requires no close. It cannot keep a deleted directory alive. Pass one raw child name per parent lookup. Native paths never follow symbolic links. |
| Walk a directory | Open a `DirectoryStream`, call `ReadDir` until success with an empty optional, then `CloseDir`. A failed fetch preserves the cursor. `TellDir` bookmarks work only on this open stream. Use separate streams or `ListShard` cursors for parallel scans. A walk can observe concurrent changes. |
| Manage names | `Mkdir(path)` accepts an existing directory. The overload returning an entry creates exclusively. `MkdirAll` can leave completed ancestors after failure. `Link` adds an alias, `Rename` defaults to no replacement and `Unlink` removes a name. See [directory operations](#ch07) before recursive removal. |
| Read or replace a small file | `CreateFile` requires an unused name, `ReadFile` reads the whole file and `WriteFile` updates an existing file. These calls have a 4 KiB bound. `CreateOrReplace` opens a fresh inode at the name. Readers and hard links to the previous inode keep that identity. |
| Keep a file open | `OpenFile` defaults to read/write on an existing file. Use `FileAccess::kReadOnly` for consumers. `FStat` follows the open inode. Ordinary C++ copies close together. `Dup` adds an independently closable descriptor sharing the lease, offset and append flag. Separate opens have independent offsets. |
| Open and inspect a regular file | C++ `OpenRead(path, reader, info)` or `OpenRead(dir, name, reader, info)` returns a read-only handle and `FileInfo` from the same grant. The SDK fills in the final component name. Close the handle with `CloseFile`. |
| Stream or seek | `Read` and `Write` advance a cursor. `Seek` and `Tell` manage it. `PRead`, `PWrite`, explicit `Append` and `Truncate` leave it unchanged. `Append` returns the owner-assigned offset. The append flag changes sequential writes only. Sparse holes read as zeros. |
| Transfer ranges | Individual positioned calls handle up to 256 KiB. A short read at EOF succeeds. `ReadFully` spans requests and returns `READ_PAST_END` on short input. `ReadRanges` accepts 1–4,096 disjoint nonempty ranges up to 16 MiB total. `MultiPWrite` makes one atomic edit on one open file, up to 64 ranges and 256 KiB total. Later ranges win overlaps. |

For an optional POSIX header, call [`OpenRead`](../../plugin/neofs/include/neofs/sdk/client.h) with `&fields` as the last argument. The [`InodeAttributes`](../../plugin/neofs/include/neofs/sdk/attributes.h) header includes mode, ownership and timestamps. It requires `inode_attributes`. The `extended` map is empty. Request `user.*` values separately with `GetAttributes(info.inode, fields)`. An [owner without open-time attribute support](#ch17) or a volume without the requested header returns `UNSUPPORTED`.

### Select the writer and completion boundary

[OpenOptions](../../plugin/neofs/include/neofs/sdk/file.h) separates `exclusive = true`, which requires `create` and rejects an occupied **name**, from `WriterMode::kExclusive`, which excludes other writers on the **inode** across hard links. The native default is `kShared`. Order overlapping writes in the application. Readers can coexist with either mode. The SDK renews live opens automatically by default. With `auto_renew_files = false` call `RenewFile` well before the 60-second lease expires.

* Submit independent `PReadAsync`, `ReadFileAsync` or `MultiPReadAsync` calls before waiting. Read results own their data. Check `status` and each batch row even after a successful call. For the callback form of `PReadAsync`, a successful submission invokes the callback once, possibly inline. A failed submission invokes none. Avoid blocking or reentering the SDK from the callback.
* `PWriteAsync` copies its input and orders accepted submissions on the handle. Inspect **every** future. Dropping it leaves the request active. Wait before a dependent read, rename or close. Tune `async_read_depth` and `async_write_depth` only after measuring queue rejections and memory. See the [read](../../plugin/neofs/tests/sdk/async_read.cc) and [write](../../plugin/neofs/tests/sdk/async_write.cc) tests.
* A shared or partial-block write waits for publication. With an automatically renewed exclusive handle, aligned whole 4 KiB blocks can complete `PWrite` or its future after CS append. `Flush` drains pending descriptors. `FSync` and `FDataSync` also check the lease. Require successful sync or `CloseFile` before other clients consume the data. Directory `FSync` checks the directory and placement shards without flushing child files. See [publication and recovery](#ch12).

### Ingest files and resume a job

1. Save a manifest with names, sizes and expected contents or checksums. Use a private directory. For each `IngestFiles` call, supply a fresh `std::vector<BatchResult>`. Each window accepts 1–4,096 distinct names under one existing parent. Ingest creates files exclusively.
2. Pass stable local regular files by path. Missing inputs, final symlinks and duplicate basenames fail preflight. Alternatively supply [FileSource](../../plugin/neofs/include/neofs/sdk/batch.h) callbacks that fill exactly the requested count, up to 256 KiB, at increasing offsets per file. Empty files need no reader.
3. Inspect the call and every result in input order. Independent requests can commit even if another fails. Keep verified successes. For collisions or uncertain outcomes, check the original parent, inode, length and bytes using `Stat` and `PRead` or `MultiPRead`. Retry only confirmed missing entries. An incomplete large upload remains unnamed and can expire. A replacement producer cannot resume it by name.
4. Verify the entire manifest, then rename the staging directory to an unused final name. This gives readers one publication point. For packing limits and sample code see [ingest options](../../plugin/neofs/README.md#ingesting-files), [local input validation](../../plugin/neofs/src/sdk/io/local_file.cc) and [ingest tests](../../plugin/neofs/tests/ingest.cc).

### Decide when to retry

Record `Status.code`, `message` and `cause_code` or the C thread-local `neofs_last_error` and `neofs_last_cause` before making more calls.

| Observation | Next action |
| --- | --- |
| Local queue admission returns `BUSY` | Drain futures, lower concurrency and resubmit only the rejected work. |
| Writer contention or a frozen directory returns `BUSY` | Check `GetWriterLease` or the active tree operation. Wait with bounded backoff. Recovery can revoke a live grant. |
| Read fails with `UNAVAILABLE` during takeover | Retry at the same offset within a deadline after discovery updates. An error proves neither EOF nor absence. |
| Read-only handle returns `CLOSED` | Open a fresh handle and use `FStat` to compare the inode with the saved identity. Verify the content version before [resuming](#ch12). |
| Mutation returns `OUTCOME_UNKNOWN` | Stop dependent writes. Compare inode, names, length and affected bytes after recovery. An acknowledged prefix can omit a committed final fragment. Avoid replaying an append or replacement on the strength of a timeout. |
| Integrity or protocol error | Preserve the status, path, offset, owner and logs. Investigate through [diagnostics](#ch15) before consuming the result. |

### Read a training dataset

Use [IngestFiles](../../plugin/neofs/README.md#ingesting-files) for bulk loading and [positioned reads](../../plugin/neofs/README.md#asynchronous-data-reads) for random samples. Reuse an open directory or file handle for repeated accesses to deep paths. Budget CPU and memory per SDK with `Options::resources`.

On volumes with inode attributes, concurrent named `Stat` calls requesting POSIX fields can share a [`StatNode` RPC](../../plugin/neofs/src/sdk/rpc/inode_client.cc) within one client, parent directory and name shard. A solitary call goes directly to the owner. Runtime workers only group calls on the same worker. Native callers share a separate queue. A group with one name uses the ordinary single-name RPC. The SDK groups only unsent requests, up to the smaller of `max_lookups_per_rpc` and 64. It adds no timer. The [NM](../../plugin/neofs/src/index/attributes.cc) returns a status for each name and the local inode fields, excluding extended attribute values. A foreign inode can require its own redirect. Striped directories can need extra queries. Use `OpenRead` when the next step is to open the file.

For existing regular files, [`OpenRead` and ordinary read-only `OpenFile`](../../plugin/neofs/src/sdk/file.cc) can prefetch the full inline contents or the first contiguous extent starting at offset zero. The [inode owner](../../plugin/neofs/src/index/filesystem.cc) already has this information. Open does no extra extent-tree traversal or Data Blob read. A [remote hard link](../../plugin/neofs/tests/integration/sdk_cluster.cc) can still require a redirect to the inode owner.

A covered `PRead` or `PReadAsync` can skip the NM lookup. Inline data can satisfy it locally. External data still requires a Blob read. A leading hole, a request beyond the cached extent, an expired grant or insufficient cache space can require an ordinary owner lookup. The SDK does not repeat a successful open when it cannot cache the layout.

See the [read path](#ch04) and [direct reader](../../plugin/neofs/src/sdk/io/data_reader.cc). When a mapped source is gone or a range is short, the SDK discards all slices and resolves the original read once more at the owner. A retired source can report `NOT_FOUND` at open or `CHUNK_DELETED` after open. Both qualify for this single replay. A checksum or protocol error is returned to the caller.

The SDK refreshes active shards about once a second and stops polling after ten idle seconds. After a write through a handle it drops cached inline data and mappings for all its handles to that inode, including hard links. Other SDKs can see the previous version until refresh. A complete list of changed inodes lets them keep unrelated entries. Owner or metadata head changes, incomplete history, failed refresh or three seconds without confirmation invalidate the shard grant. Opening another file cannot extend that deadline. See the [extent cache](../../plugin/neofs/src/sdk/io/extent_cache.cc) and [client isolation tests](../../plugin/neofs/tests/integration/tokens.cc).

Close each file when done. `Dup` shares the open token and its cache entry. Closing the last duplicate releases that entry. Independent native opens can keep separate entries. `GetClientStats().extent_cache_bytes` includes handle and path entries, so it can remain positive after all handles close.

The default cache budget is one eighth of effective SDK memory. To change it, set `extent_cache_capacity_bytes` before opening the client. Allow space for foreground buffers. See [cache options](#ch06), [resource limits](../../plugin/neofs/README.md#resource-limits) and [cache rules](../../plugin/neofs/README.md#reader-tokens-and-cached-extents).

[Contents](#contents) · [本章中文版](plugin-neofs_CN.md#ch08)

<a id="ch09"></a>

## 09. HDFS API and Java SDK

### Use the HDFS adapter

Include `<neofs/hdfs/filesystem.h>` and pass an open native client to `neofs::sdk::hdfs::FileSystem`. The adapter shares the client's connections, working directory and leases. In C, include `<neofs/c/hdfs.h>` and pass the same `neofs_client_t*` to both API families. These adapters use the native SDK directly. They require neither a mount nor an HDFS wire service.

**HDFS `Create` overwrites by default.** The example rejects accidental replacement and requires an existing parent for the job directory. It assumes a fresh job name. A failed write or close can leave an output behind. Inspect it before retrying.

```cpp
#include <neofs/hdfs/filesystem.h>

neofs::sdk::Status WritePart(neofs::sdk::Client& client, std::string_view data) {
  neofs::sdk::hdfs::FileSystem fs(client);
  auto s = fs.Mkdir("/job-42");
  if (!s.ok()) return s;
  neofs::sdk::hdfs::OutputStream stream;
  s = fs.Create("/job-42/part-00000", false, stream);
  if (!s.ok()) return s;
  s = stream.Write(data);
  auto closed = stream.Close();
  return s.ok() ? closed : s;
}
```

On success, `GetFileStatus` returns a path like `neofs://<cluster>-<namespace>-<filesystem>/job-42/part-00000`. `GetHomeDirectory` returns that filesystem's root. `GetVisibleLength` reports the open file's length even after rename. `GetUsed("/job-42", bytes)` sums file lengths by name. Use `GetStatus` for the filesystem soft limit and estimated logical usage. See [Check filesystem space](#ch13) for replicated storage estimates. See the [HDFS path and stream contracts](../../plugin/neofs/README.md#paths-and-logical-usage) for URI escaping, C result buffers and retries.

### Port a Hadoop workload

The [C++ view](../../plugin/neofs/include/neofs/hdfs/filesystem.h) borrows a client. Keep the client alive through all streams and iterators. In [C](../../plugin/neofs/include/neofs/c/hdfs.h) close each stream explicitly to see errors, then free it. The [Java implementation](../../plugin/neofs/bindings/java/src/main/java/io/kytestore/neofs/NeoFileSystem.java) exposes Hadoop `FileSystem` and `LeaseRecoverable` through JNI and the C adapter. Review dependencies on `DistributedFileSystem`, `HdfsDataInputStream`, the `hdfs` scheme and NameNode services before migrating.

| Hadoop operation | NeoFS C++ equivalent | What changes during migration |
| --- | --- | --- |
| `getUri`, `makeQualified`, `resolvePath` | `GetUri`, `MakeQualified`, `ResolvePath` | Start with `neofs:///` in Java. Qualify paths using the discovered identity. Resolution requires an existing entry. The default C++ view returns escaped URIs. C status records use raw absolute paths. |
| `mkdirs`, `listStatusIterator`, `listFiles` | `Mkdirs`, `ListStatusIterator`, `ListFiles` | Page through results. A concurrent rename can change later pages. Exhaust Java iterators or close them via `Closeable` when stopping early. |
| `create`, `createNewFile` | `Create`, `CreateNewFile` | Default overwrite installs a fresh inode. Prior readers and hard links retain the old one. Use `create(path, false)` to reject replacement and `createNewFile` for an atomic empty-file claim. `CreateNonRecursive` needs an existing parent. |
| `open`, `seek`, `readFully`, `readVectored` | `Open`, `Seek`, `ReadFully`, `ReadVectored` | Exact reads past EOF fail. Positioned reads preserve the sequential cursor. C++ vectored reads accept up to 4,096 disjoint ranges and 16 MiB. Await all Java range futures before closing. After losing an input handle, verify the file version and seek a newly opened stream to the last confirmed offset. See [read recovery](#ch12). |
| `append`, `truncate` | `Append`, `Truncate` | Outputs take exclusive writer leases. Append starts at the leased EOF. Truncate can retain or shrink the length. A competing writer can return `BUSY`. |
| `write`, `flush`, `hflush`, `hsync`, `close` | `WriteBuffered`, `Flush`, `HFlush`, `HSync`, `Close` | Small Java writes can remain in native memory. Flush drains buffers and pending descriptors. Both Hadoop sync barriers also verify the lease. A large write spans independent fragments. Check close even after a failure. |
| `rename`, `delete` | `Rename`, `Delete` | Two-argument rename moves into an existing directory. Check the Java boolean for absence or collision. For one atomic exact destination use `NeoFileSystem.rename` with `Options.Rename.NONE` or `OVERWRITE`. See [recursive deletion](#ch07) before reusing a path. |
| `getFileBlockLocations`, `getDefaultReplication` | `GetFileBlockLocations`, `GetDefaultReplication` | Logical 128 MiB splits carry no host or rack affinity. A positive block-size hint leaves placement unchanged. Keep replication at the filesystem default of 3. |
| `setTimes`, `setPermission`, `setOwner` | `SetTimes` for mtime | Use `setTimes(path, mtime, -1)`. Java permissions are placeholders. Custom modes, ownership changes, access-time updates, custom checksums and per-file replication changes are unsupported. |

For a migration rehearsal, run a job in an isolated destination, close and verify each part, publish by rename and reopen from a separate JVM. Compare contents, listing, failure recovery and cleanup with the job's expectations. See the mixed [C](../../plugin/neofs/tests/c_api/hdfs.c) and [C++](../../plugin/neofs/tests/hdfs/filesystem.cc) tests.

### Use the Java SDK

Build the optional Hadoop client on Linux with JDK 17 or newer. This uses the same installed Blob SDK as the native plugin. A normal NeoFS build skips Java. The first Java build downloads checksum-pinned Hadoop 3.4.2 build and test dependencies from Maven Central. For offline builds set `NEOFS_HADOOP_CLASSPATH` to a local Hadoop client classpath including its runtime and logging libraries.

```sh
./build_plugins.sh --plugin neofs --with-java
```

With Hadoop on PATH or `NEOFS_HADOOP_CLASSPATH` set, list the root of the running namespace from the earlier example. The arguments are the CO endpoint, local SDK IPv4 address, namespace ID, CPU budget, native memory budget in MiB and directory.

```sh
./output/neofs/java/examples/list.sh 10.0.0.10:9000 10.0.0.14 10 2 512 /
```

Expect the filesystem URI followed by the length and qualified path of each entry. For remote nodes supply a reachable SDK address. Each JVM needs the application's Hadoop libraries and `output/neofs/java/neofs-hadoop.jar` on its classpath. Include `output/neofs/lib` in `java.library.path` and retain the matching Blob SDK layout. A custom SDK prefix must be on the native loader search path.

To read the previous example's output, pass at least four bytes to `WritePart`. Use `java.net.URI`, Hadoop's `Configuration` and `org.apache.hadoop.fs` types. For remote clients set `fs.neofs.bind.address` on each host and budget native memory separately from heap and direct buffers.

```java
Configuration conf = new Configuration();
conf.set("fs.neofs.coordinator", "10.0.0.10:9000");
conf.set("fs.neofs.bind.address", "10.0.0.14");
conf.setInt("fs.neofs.namespace.id", 10);
conf.setInt("fs.neofs.cpu.cores", 2);
conf.setInt("fs.neofs.memory.mib", 512);
try (FileSystem fs = FileSystem.newInstance(URI.create("neofs:///"), conf);
     FSDataInputStream input = fs.open(new Path("/job-42/part-00000"))) {
    byte[] header = new byte[4];
    input.readFully(0, header);
}
```

The JAR registers `io.kytestore.neofs.NeoFileSystem` as a Hadoop service provider. Applications that discard service descriptors when packaging a JAR can set `fs.neofs.impl` to that class. Use the URI returned by `fs.getUri()` for subsequent lookups. Hadoop caches clients by URI and user, so keep separate namespaces on distinct qualified URIs or use independent `newInstance` clients.

[Java configuration, supported operations, recovery and compatibility limits](../../plugin/neofs/bindings/java/README.md)

### Recover a Hadoop output stream

If [NeoIOException](../../plugin/neofs/bindings/java/src/main/java/io/kytestore/neofs/NeoIOException.java) reports `isOutcomeUnknown()`, stop submitting writes. Keep the qualified path, file identity and last confirmed offset. Compare the destination and any temporary name through `getFileIdentity` and verify the actual bytes. A successful later barrier cannot settle an earlier ambiguous write.

Only recover a writer that should lose access. `isFileClosed` checks for live writers. Ordinary `recoverLease(path)` can revoke a healthy writer. Retry an uncertain call on the same client and absolute path. For conditional recovery across restarts, save the non-null bytes from `getExclusiveWriterLeaseId(path)` with the checkpoint and call `recoverLease(path, expected)` with those same bytes. A changed inode or a new active exclusive grant causes a conflict. With sole ownership of the job, verify the confirmed prefix, shrink an unwanted suffix and check the append position before resuming. See [lease recovery](../../plugin/neofs/README.md#recovering-an-abandoned-writer), the [Java contract tests](../../plugin/neofs/bindings/java/src/test/java/io/kytestore/neofs/Contract.java) and [framework tests](#ch11).

[Contents](#contents) · [本章中文版](plugin-neofs_CN.md#ch09)

<a id="ch10"></a>

## 10. Linux FUSE

### Mount NeoFS on Linux

Use a running, already formatted NeoFS filesystem. The mount never runs `mkfs`. Build against the matching Blob SDK with pkg-config and libfuse3 development headers (3.10 or later). On Debian or Ubuntu install `pkg-config`, `libfuse3-dev` and `fuse3`. Check that the mounting user can access `/dev/fuse` and run `fusermount3`. Containers must also permit FUSE mounts.

From the repository root, start the mount in the foreground on the client host for the [example namespace](#ch07). Choose an empty directory owned by the mounting user. Replace the Coordinator address and set `--ip` to the client's reachable IPv4 address.

```sh
./build_plugins.sh --plugin neofs --with-fuse
mkdir -p "$HOME/neofs"
output/neofs/bin/neofs_mount --coordinator=10.0.0.10:9000 --ip=10.0.0.14 --namespace=10 \
  --cpus=2 --memory-mib=256 --mount-target=~/neofs
```

`--mount-target` is required. The client expands a leading `~/` using `HOME`. For a path with spaces, quote the argument, for example `--mount-target="$HOME/NeoFS data"`. Use `--check-config` to validate options offline. A live mount requires an existing empty directory.

Wait for `NeoFS mounted`. In a second terminal, confirm the mount before creating a private scratch directory. The commands remove only the sample and its empty directory.

```sh
cd "$HOME/neofs" && mountpoint -q . || exit 1
work="sample-$$"
mkdir "$work" || exit 1
printf 'NeoFS\n' > "$work/file"
printf 'append\n' >> "$work/file"
mv "$work/file" "$work/saved"
ln -s saved "$work/latest"
cat "$work/latest"
ls -l "$work"
df -h .
rm "$work/latest" "$work/saved"
rmdir "$work"
cd "$HOME"
fusermount3 -u "$HOME/neofs"
```

Expect two lines, `NeoFS` and `append`. On older volumes without symbolic links, skip `ln`, read `"$work/saved"` directly and remove only `"$work/saved"` before `rmdir`. Unmounting stops the foreground client. To check persistence, keep the sample until after a second mount. If mounting fails with `Operation not permitted`, check the host's mount policy. The presence of `/dev/fuse` alone is insufficient.

| Operation | Behavior |
| --- | --- |
| Directory and file names | `mkdir` inherits the SDK's shard placement. `rmdir` removes only empty directories. Unlink and rename preserve open descriptors. Hard links share the same data, owner, attributes and locks. |
| Symbolic links | `ln -s`, `lstat` and `readlink` preserve the target bytes. The kernel resolves relative and absolute paths, reports dangling links as `ENOENT` on open and detects cycles. Moving or removing the link leaves its target intact. |
| Advisory locks | BSD `flock` and POSIX `F_GETLK`, `F_SETLK`, `F_SETLKW` arbitrate across mounts. The families are independent. Nonblocking conflict returns `EAGAIN`. |
| Rename and move | A single SDK rename publishes the move, including across shards. Linux `RENAME_NOREPLACE` refuses an existing target. A directory can replace an empty directory, including a striped destination. A nonempty destination directory returns `ENOTEMPTY`. Exchange and whiteout return `EOPNOTSUPP`. |
| File IO | Positioned IO, append, truncate, `copy_file_range`, sparse `SEEK_DATA` and `SEEK_HOLE`, file and directory sync. Range copies can return short after 256 KiB. Advance by the returned count until EOF or completion. |
| Attributes | Linux checks mode bits. `chmod`, `chown` and explicit `utimensat` are persistent. Timestamps use milliseconds. The inode owner supplies the time for `UTIME_NOW`. Reads leave atime unchanged. A striped directory aggregates activity across reachable stripes. |
| Extended attributes | `user.*` names and binary values with create, replace, list and remove. The 4 KiB bound includes all names, values and fixed fields for one inode. Oversize values return `E2BIG`. Exhausting the aggregate space returns `ENOSPC`. |
| Allocation | `fallocate` can extend a sparse file, zero a range or punch a hole with `KEEP_SIZE`. Partial edge blocks retain neighboring bytes. There is no physical space reservation. Insert and collapse return `EOPNOTSUPP`. |
| Special files | Linux can use a FIFO or Unix socket on one mount. Other mounts see the inode. The data channel stays on the local machine. Device nodes are metadata only. |
| Space | `df` shows the soft logical capacity and estimated headroom in 4 KiB units. No configured limit yields zero block counts. Incomplete or stale reports return an error. The SDK may reuse complete reports for up to 30 seconds. |

### Mount permissions and compatibility

By default only the mounting user can access the mount. Linux applies `default_permissions`, `nosuid` and `nodev`. To share a mount between trusted local users, use `--allow-other=true` on a host whose FUSE policy permits this. Use consistent numeric UIDs and GIDs on all clients. This option requires a volume with inode attributes. Native SDK access does not enforce Linux ownership. Use a trusted namespace. An absolute link can point outside the mount.

Upgrade the NM, SDK, mount and offline tools together. New volumes record symbolic links and inode attributes as separate superblock features. Older software rejects unknown features. Existing volumes keep their original format. Volumes without inode attributes retain the original owner-only behavior and reject the new attribute edits, special files and advisory locks. No mount or restart rewrites a superblock.

### Concurrent metadata requests

When Linux advertises `FUSE_CAP_PARALLEL_DIROPS`, the mount requests parallel lookups and directory reads within one directory. Older kernels keep their existing behavior. The dispatcher reads at most eight queued requests before checking for completions and lock retries. An empty device queue ends the burst immediately.

The mount runs `LOOKUP`, `GETATTR` and read-only `OPEN` and `RELEASE` work on existing `BlobSdkRuntime` workers. The [SDK](#ch08) can pack pending POSIX attribute queries for different names into one RPC. No worker waits to fill a batch.

The mount thread owns the handle tables and validates cached pages. When the first reply is blocked, it checks up to eight queued requests, including the head. A ready read-only `OPEN` or descriptor-based `GETATTR` may pass requests for other known inodes. A request for the same inode, including a hard link, or a pending `LOOKUP` whose inode is unknown preserves the original order. Namespace changes wait for outstanding metadata requests. Pending local writes are published before returning file attributes. Reopening waits for reads on that inode before invalidating pages.

The mount can combine queued directory `GETATTR` requests for the same inode, parent and name before dispatch. Later requests cannot join an in-flight group. File attributes, descriptor queries, `LOOKUP` and `OPEN` keep their own checks.

The [metadata queue](../../plugin/neofs/bindings/fuse/metadata_window.cc) reserves at most half the SDK call budget for execution, rounded down, with a minimum of one slot and a cap at the asynchronous read depth. When these slots fill, the dispatcher can still accept metadata and serve unrelated reads and closes. A deferred request uses no coroutine or SDK call slot. Once the dispatcher observes SDK completion it can post the oldest deferred request on the same runtime, even if the completed reply must wait for an earlier one.

The mount reserves extra storage for half the execution slot count, rounded up. This allowance is capped at 1/64 of the SDK work memory budget at an estimated 2 KiB per entry. Deferred jobs and completed results awaiting publication share the available space. For example, eight execution slots and four extra entries allow at most 12 outstanding metadata requests. When storage fills, the mount polls for completions and lock deadlines before receiving more work. Inode waits, namespace changes and unmount also cover deferred requests.

Compare these counters on clean unmount.

| Counter | Interpretation |
| --- | --- |
| `metadata_peak`, `metadata_limit` | Peak and limit for execution slots, including staged queries and each directory follower. |
| `metadata_deferred`, `deferred_peak`, `deferred_limit` | Cumulative requests deferred before posting, peak still awaiting dispatch and extra storage allowance. |
| `metadata_retained_peak` | Peak outstanding metadata requests across all stages. Bounded by `metadata_limit + deferred_limit`. |
| `metadata_submitted`, `metadata_rejected`, `sdk_rejected` | Metadata requests accepted by the window, requests affected by a refused runtime post and SDK-wide admission failures. |
| `metadata_merged`, `metadata_wakeups`, `metadata_bypassed` | Extra directory requests sharing an unsent query, completion notifications and independent replies that passed a blocked head. Several completions may share a notification. |

After draining reads and metadata operations, `RELEASE` can hand an ordinary read-only token to the [SDK queue](../../plugin/neofs/src/sdk/lease/reader_releases.h). Linux can receive success before the NM acknowledges the release. One batch of up to 64 tokens can wait behind the sending batch. The SDK groups these tokens by inode shard, drains accepted work before shutdown and logs failures. A lost reply leaves any outstanding pin to expire. Queue refusal, a lock attempt or a writable descriptor keeps the acknowledged close path. Explicit native `CloseFile` still waits for its result.

### Writers on a mutable mount

Use the normal mount command. An ordinary writable open pins the inode. It acquires an exclusive SDK writer on the first positioned write or size change. Opening with `O_TRUNC` can therefore fail during open. No writer-mode option is required.

| Situation | Behavior |
| --- | --- |
| Multiple writable opens on one mount | The mount orders writes by inode, including hard links. Independent opens retain separate offsets and BSD lock owners. Duplicates share the original open description. Applications must order overlapping writes if the winner matters. |
| Two mounts open the same file for writing | Both can open without truncation. For ordinary positioned writes only one mount obtains the data grant. The other receives `EBUSY` on contention and can retry that rejected write on the same fd. Never replay a write with an uncertain outcome. |
| One fd closes while others remain | A successful close publishes prior writes. The mount retains the grant through the last writable open description, including references held by mappings. Linux may deliver the final release shortly after close returns. Use bounded backoff for a competing grant. |
| Append or advisory locking through a writable fd | The owner assigns append offsets. A successful append grant or advisory lock selects shared writes through final release on that mount. A lock uses its own descriptor pin and needs no data grant. A failed lock request leaves the existing writer mode intact. Cooperating writers must honor their locks. |
| Last name removed or replaced | The old descriptors continue to use the pinned inode. A new file at the original path gets a different inode and an independent writer. |

Aligned, full 4 KiB blocks can return after the SDK appends data and before it publishes the extent map. A cache miss on the same mount drains pending writes before refilling the page. Check every write and barrier result. A failed publication can surface through another writable fd on the same mount.

The SDK can combine queued, non-overlapping exclusive writes on one shard, up to 256 KiB of user data per group. It never waits to fill the group. The mount serializes writes to the same inode, so concurrent writers get the most benefit when they write separate files. A shared writer or a partial-block overwrite still waits for publication.

Both paths retire idle Data Blob append handles in the background. This lets the NM reclaim obsolete segments even when the mount stays up. The file descriptor, inode lease and application locks remain valid. Check `sdk_direct_idle_closes` in the SDK metrics or `idle_closes` in the mount shutdown log. Deploy matching NM, SDK, mount and fsck binaries together for the writable open protocol.

### Lock lifetime

A BSD lock belongs to the open file description through the last duplicate close. Closing any descriptor for the inode in a process releases that process's POSIX record locks on that mount. An NM persists grants with the file's open lease. After loss of a mount, a new owner may have to wait for the lease to expire. A lease failure can invalidate a handle. Reopen and reacquire the lock before resuming work.

There is room for 128 lock records per inode and 1,024 pending calls per mount. Excess requests return `ENOLCK`. Blocking requests retry from the dispatcher, which can still serve an unlock or interrupt. Order lock acquisition in the application to avoid deadlock. Use traditional process locks for byte ranges. Open-file-description locks have no separate interoperability guarantee.

For a file shared by cooperating processes, **take the lock before seeking to EOF or reading the record**. Two processes can open the same file before either one locks it. On a mutable mount, a successful [lock acquisition](../../plugin/neofs/bindings/fuse/locks.cc) invalidates the inode's SDK extents, Linux attributes and clean data pages before the system call returns. This also covers equal-length overwrites and applies with a zero metadata TTL. The [notification worker](../../plugin/neofs/bindings/fuse/lookup_cache.cc) leaves the dispatcher available for page faults. Unlocked IO does not use this step.

After granting a lock, the [mount](../../plugin/neofs/bindings/fuse/metadata.cc) stops assigning a positive TTL to new name and attribute replies for that inode until Linux forgets it. Previously cached names still need validation. The lock follows the open file. Replacing the name leaves the new file outside the old lock. Other training files keep their normal cache policy.

All participants must use the same lock family and cover the same bytes. Flush application buffers and synchronize dirty shared mappings before unlocking. An acquisition that returns `EIO` during cache invalidation can still hold the remote grant. Stop IO and close the descriptor and its duplicates before reacquiring. See the [two-mount tests](../../plugin/neofs/tests/fuse/locking.py).

### Page cache and visibility

The default mount supports shared read-only, shared writable and private mappings. Linux manages file pages outside the SDK memory budget. On a page miss both read-only and read/write descriptors use the SDK's bounded asynchronous read queue. The kernel sends ordinary writes to the mount with FUSE writeback caching disabled. The SDK can still [publish aligned writes in the background](#ch12). Independent inodes can publish concurrently on the existing SDK workers.

For close-to-open consistency, a mutable mount waits for pending reads of the inode and invalidates older SDK entries across its open handles, including hard links. This keeps an older descriptor from refilling a Linux page with stale inline bytes or an obsolete extent after a fresh open. A new handle can use its own [prefetched data or mapping](#ch08). For diagnostics, `--cache-extents=false` disables this SDK cache while leaving Linux page caching enabled.

A private writable mount gives Linux up to **10 seconds** to reuse the name (`entry_timeout`) and attributes (`attr_timeout`) of a single-link regular file. The [dispatcher](../../plugin/neofs/bindings/fuse/metadata.cc) grants this time only on a fresh lookup with no open local reader or writer. The budget starts when the query begins. Non-root directories can cache attributes only. The mount grants no positive name timeout for directories, symbolic links, special files or known hard links, and no negative timeout for missing names. A descriptor query arriving at the mount gets no attribute TTL. Linux can still serve a prior observation during its lifetime. For immediate attribute and permission checks, set `--metadata-ttl-ms=0`.

| Operation | What the application can rely on |
| --- | --- |
| Write, then read on the same mount | A successful write is visible through other handles and shared mappings of the same inode. Order overlapping IO. A large write can span several 256 KiB requests. |
| Write through a mapping | Use `MAP_SHARED` on an `O_RDWR` descriptor. Call `msync(MS_SYNC)` and `fsync` and check both results before publication. A dirty page writes back at its mapped offset, even with `O_APPEND`. `MAP_PRIVATE` changes stay private. |
| Publish to a different mount | Check the results of writes and of `close`, `fsync` or `fdatasync`. After a successful barrier, open the file on the other mount to see the published bytes and length. Check every result, including close after a failed write. |
| Existing FD or mapping on a different mount | Reopen and remap before consuming a new version. An old mapping has neither a live-update guarantee nor snapshot isolation. Concurrent truncate can raise `SIGBUS` on a later page fault beyond EOF. |
| Replace by rename | Existing descriptions and mappings keep the old inode. An open by name after replacement resolves the new inode. A racing lookup can fail with `ESTALE`. |
| NM unavailable or changing owners | A new open can fail. An existing read-only descriptor can return `ESTALE`. Close it, [verify the reopened file](#ch12) and remap if needed. Existing pages and `mmap` regions may remain readable. Never treat an IO error as EOF or replay an uncertain write blindly. |

On a mutable mount, a cached name can skip `LOOKUP` and `GETATTR`. A read-only [`OPEN`](../../plugin/neofs/bindings/fuse/metadata.cc) still gets a fresh NM grant for the parent and name. The grant carries the inode, length and revision together. A cached open needs no separate `Stat` RPC to validate the length. If the inode or length differs, Linux must repeat path resolution because an open reply cannot update the kernel file length. Permissions and timestamps can lag within the TTL. Equal-length overwrites still require a revision check.

If a cached inode reappears under another name, the mount [invalidates the old entry](../../plugin/neofs/bindings/fuse/lookup_cache.cc) and requires a fresh lookup. A single helper thread starts on demand for these notifications because Linux can wait for the parent directory lock. It does no SDK work. An ambiguous binding or a failed notification can surface `ESTALE`. Resolve the path again. A writable open can require a separate size check. A truncating open verifies the pinned inode before changing it. Local writes, range changes and truncation invalidate the recorded length and page proof.

Linux page reuse requires the same inode and a matching revision. Equal size and mtime are insufficient. A new metadata head or incomplete change history can force a cold open. An independent [shard grant](../../plugin/neofs/src/sdk/io/extent_cache.cc) controls SDK cache hits. Neither check requires an extra RPC on a Linux page hit. Upgrade [NMs before the mount](#ch17). Older NMs can reject the revision request.

On unmount, `cache_reuse` counts opens allowed to keep pages and `cache_cold` counts opens requiring fresh pages. These are open decisions, independent of page residency. `fuse_reads` and `fuse_read_bytes` count kernel read requests and requested bytes including readahead and page faults. Compare `owner_reads` and `extent_hits` with `fuse_reads` to distinguish owner lookups from SDK hits on inline bytes and mappings. `read_peak` and `write_peak` are high-water marks against `read_limit` and `write_limit`. Check queue rejections, grouped reads, publishes and syncs alongside these counts.

### Training datasets and checkpoints

Read an existing NumPy dataset with `np.load(path, mmap_mode="r")` or use `torch.load(path, mmap=True, weights_only=True)` for a PyTorch checkpoint. On new volumes two Gloo ranks can use a common file rendezvous via their respective mounts. Use a fresh path for each job. To publish a checkpoint, sync and close a temporary file, check both results, rename it and sync the parent directory. Reopen the published name on each consumer.

For a dataset that all publishers leave unchanged, `--immutable-dataset=true` optionally forces a read-only mount, allows unconditional page reuse and lets Linux reuse names and attributes for up to 60 seconds. On kernels supporting `readdirplus`, directory scans supply names, types and attributes together. This optimization opts out of close-to-open revalidation. Keep the default for changing files.

### Verify two mounts

On a Linux development host with the [cluster test prerequisites](../../plugin/neofs/README.md#plugin-and-cluster-tests) and a FUSE-enabled build, run the two-mount suite. Use the second command separately for failure recovery with the fault-enabled core test build.

```sh
./plugin/neofs/test-cluster.sh build-release-libcxx-ut plugin/neofs/build --fuse-only --limited
./plugin/neofs/test-chaos.sh build-release-libcxx-ut --build plugin/neofs/build --fuse-coherence --disk-mib 512
```

The [small-file cases](../../plugin/neofs/tests/fuse/metadata_races.py) overwrite 1,024-byte inline files and 4,096-byte single-extent files through hard links and restore the same mtime. Check the first read after reopening across mounts, including takeover, return and restart. Recreating a name must leave the previous hard link pointing to its original bytes.

Check [writer contention](../../plugin/neofs/tests/fuse/writers.py), [lock ownership](../../plugin/neofs/tests/fuse/locking.py), [mapped writes](../../plugin/neofs/tests/fuse/mapped_write.py) and [page reuse](../../plugin/neofs/tests/fuse/page_cache.py). The [coherence test](../../plugin/neofs/tests/chaos/fuse_coherence.py) keeps mappings open through takeover and recovery. Expect fresh opens to fail during a complete outage, new fences on both shards and a clean offline check. For implementation details see the [mount options](../../plugin/neofs/bindings/fuse/main.cc), [kernel callbacks](../../plugin/neofs/bindings/fuse/operations.cc), [writer table](../../plugin/neofs/src/adapters/posix/writers.h), [POSIX compatibility](../../plugin/neofs/README.md#posix-compatibility) and [plugin test scripts](../../plugin/neofs/README.md).

[Contents](#contents) · [本章中文版](plugin-neofs_CN.md#ch10)

<a id="ch11"></a>

## 11. Application Integration

### Application compatibility

Use the [mount](#ch10) for applications that open Linux paths. A [native client](#ch08) gives the application direct control over asynchronous IO, ingest and writer modes. For Java jobs that use streams and directory operations, see [Use the Java SDK](#ch09).

| Workload | Access pattern | Evidence and limits |
| --- | --- | --- |
| PyTorch DataLoader | Give each worker its own read-only descriptor. Reuse it across samples. On `ESTALE`, verify the dataset version before restarting the affected worker. | The CPU test exercises ImageFolder, symlinks, 0, 2 and 4 workers, two epochs, NumPy mappings and mapped PyTorch checkpoints. |
| Distributed Checkpoint | Assign separate files to each rank. Publish the checkpoint after all ranks have finished. | Two Gloo ranks saved and reloaded two checkpoints across independent mounts. Use a fresh rendezvous path. GPU communication and multi-host training require separate validation. |
| Safetensors and vLLM | Mount a versioned model directory. Start with the mapped loader. Test eager loading if spare memory permits. | A four-shard fixture verifies concurrent slices and full tensors against known values. It covers weight-file access. Model initialization, CUDA transfers, GPUDirect Storage and inference remain unverified. |
| NumPy and mapped datasets | Use read-only mappings for immutable arrays. Close and remap to switch versions. | Linux can serve repeated touches from memory. A first fault can block on remote IO. Truncating a mapped file can cause `SIGBUS`. |
| Hugging Face datasets and models | Stage a complete snapshot, including link targets. Give consumers a stable directory. | Symlinks, replacement, exclusive creation and FileLock have mount tests. Test the actual downloader, cache eviction and locking policy before sharing a mutable repository. |
| Spark, Flink, Iceberg and Paimon | Use the [Java SDK](#ch09) with an application adapter. | The optional tests below cover local jobs on NeoFS. Validate your framework versions, distributed deployment and recovery policy separately. |

The [vLLM weight loader](https://github.com/vllm-project/vllm/blob/main/vllm/model_executor/model_loader/weight_utils.py) can map files or load a shard into memory. Prefetch decisions depend on the version and filesystem detection. Check which loader runs on the mount. Measure model startup separately from steady-state token throughput. Keep compiler caches and frequently rewritten scratch files local when possible.

### Publish a checkpoint

For a single file, write a unique temporary name in the destination directory. Check sync and close before replacing the published name. The following example assumes the parent directory already exists on a writable mount.

```python
import os
from pathlib import Path
from tempfile import NamedTemporaryFile

import torch

def publish(state, target):
    target = Path(target)
    with NamedTemporaryFile(dir=target.parent, delete=False) as tmp:
        torch.save(state, tmp)
        tmp.flush()
        os.fsync(tmp.fileno())
    os.replace(tmp.name, target)
    parent = os.open(target.parent, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(parent)
    finally:
        os.close(parent)
```

After publication, have readers reopen the name. If a call fails, inspect both names and verify the checkpoint identity before retrying. A failure after replacement can leave the new file visible.

For a sharded model, write every shard under a new version directory and wait for all writers to sync and close. Publish a small index naming that version last. Keep earlier versions until consumers have released their mappings. Independent shard writes are separate operations. A reader should select its version once, from the published index.

### Check the training workflow

Use a FUSE-enabled development host and the [cluster test prerequisites](../../plugin/neofs/README.md#plugin-and-cluster-tests). Install matching CPU PyTorch and torchvision packages with Gloo, plus Pillow, NumPy, safetensors and filelock. The [training test](../../plugin/neofs/tests/fuse/training.py) reports the actual Python and PyTorch versions. Run it with two independent mounts.

```sh
./plugin/neofs/test-cluster.sh build-release-libcxx-ut plugin/neofs/build --fuse-pytorch --limited
```

Look for `PASS` on the mapped checkpoint reload, the four concurrent weight reads, all three NumPy generations, each DataLoader worker count and both distributed checkpoint rounds. Confirm that a previously mapped checkpoint retains the old values after replacement. Measure cold startup and hot reads separately using the [IO comparison](#ch16).

Check the `four PyTorch FileStore instances` and `Gloo file rendezvous` results. The first test increments one counter concurrently from 4 instances on two mounts. It requires each value from 1 to 48 exactly once and verifies every record from a peer. The second test runs rendezvous and distributed checkpointing in two processes. Both tests use CPU workers.

### Test data formats, engines and table commits

The [optional ecosystem tests](../../plugin/neofs/tests/ecosystem/README.md) use real libraries with local engines and a disposable NeoFS cluster. The [Maven profiles](../../plugin/neofs/tests/ecosystem/pom.xml) pin Hadoop 3.4.2 and isolate each suite's dependencies. They are separate from the normal Java build. Use a Linux development host with JDK 17 or 21, Python 3, Maven 3.9, PostgreSQL client and server tools, a full core test build and the installed Java SDK. Allow for four 512 MiB disk images, logs, database files and the Maven cache.

```sh
./build_plugins.sh --plugin neofs --with-java
./plugin/neofs/test-ecosystem.sh --suite parquet,orc
./plugin/neofs/test-ecosystem.sh --suite spark-iceberg,flink-paimon
```

Run `./plugin/neofs/test-ecosystem.sh` without a suite selector for all eight. Choose a matching adapter for each Flink profile.

| Test and version | What the test verifies |
| --- | --- |
| [Parquet 1.17.1](../../plugin/neofs/tests/ecosystem/ParquetCase.java) | Nullable columns, reverse row-group reads, disjoint ranges, cursor preservation and seek after EOF. |
| [ORC 2.1.3](../../plugin/neofs/tests/ecosystem/OrcCase.java) | Multiple stripes, a 16 MiB block hint, row contents and seeks across index boundaries. |
| [Spark SQL 4.0.1](../../plugin/neofs/tests/ecosystem/SparkCase.java) | Retry one failed task. Write partitioned Parquet with FileOutputCommitter v1, overwrite with v2, replace one partition dynamically and check values, markers and staging cleanup. |
| [Iceberg 1.12.0](../../plugin/neofs/tests/ecosystem/IcebergCase.java) | HadoopCatalog rejects stale metadata, two JVMs competing from one base yield one winner and historical snapshots remain readable after removing a file from the current snapshot. |
| [Flink 2.3.1](../../plugin/neofs/tests/ecosystem/FlinkCase.java) | FileSource, a completed NeoFS checkpoint, recovery after an injected task failure and 8,193 ordered FileSink rows. |
| [Paimon 2.1.1](../../plugin/neofs/tests/ecosystem/PaimonCase.java) | Visibility before commit, upserts, replay with the same writer, compaction, deletion and the 768 surviving values after reopening. |
| [Spark SQL 4.0.1 + Iceberg 1.12.0](../../plugin/neofs/tests/ecosystem/SparkIcebergCase.java) | Two batches of 1,024 rows, exact keys and values, snapshot ancestry and historical reads through interrupted publication. |
| [Flink 2.2.2 + Paimon 2.1.1](../../plugin/neofs/tests/ecosystem/FlinkPaimonCase.java) | Restore a streaming sink from a completed checkpoint. Check commit identity, snapshot totals and 4,096 distinct rows in an append-only table. |

### Deploy the Flink adapter

Flink 2.3.1's default Hadoop recoverable writer checks the scheme and expects HDFS classes. Use the [NeoFS adapter](../../plugin/neofs/bindings/flink/README.md) for recoverable FileSink output. FileSource and filesystem checkpoints can use the Hadoop bridge with qualified paths. Build the profile matching the deployed runtime.

```sh
./plugin/neofs/test-ecosystem.sh --suite flink --build-only
./plugin/neofs/test-ecosystem.sh --suite flink-paimon --build-only
```

Use `plugin/neofs/build-ecosystem/flink/neofs-flink.jar` for Flink 2.3.1 or `plugin/neofs/build-ecosystem/flink-paimon/neofs-flink.jar` for Flink 2.2.2 with Paimon 2.1.1. Install only the matching adapter with `neofs-hadoop.jar`, Hadoop and the matching `flink-hadoop-fs` on the submitting client, JobManager and every TaskManager. Supply the JNI and Blob SDK libraries on every host. Configure the local bind address, qualified filesystem URI and a private output directory per job. Enable checkpointing for streaming jobs.

The [recoverable writer](../../plugin/neofs/bindings/flink/src/main/java/io/kytestore/neofs/flink/NeoRecoverableWriter.java) uses a hidden sibling per part. It records the inode, lease and synchronized offset at checkpoint time. Recovery fences that grant, removes any uncommitted suffix and verifies the resumed position. Publication uses an exact no-replace rename. After a lost reply, verify inode **and** length. Keep hidden parts while any retained checkpoint can reference them. The adapter [retries directory creation](../../plugin/neofs/bindings/flink/src/main/java/io/kytestore/neofs/flink/MkdirRetry.java) on typed busy and unavailable errors. Table commits remain the connector's responsibility.

### Interpret recovery evidence

The two joint suites inject faults immediately before and after the metadata rename, during NM takeover and after a successful rename whose result the caller loses. After handback they restart both NMs from cold state and verify all warehouses in a fresh JVM. The [fault matrix](../../plugin/neofs/tests/ecosystem/README.md#table-commit-failures) and [controller](../../plugin/neofs/tests/ecosystem/commit_faults.py) specify the required observations at each point.

Check that the process exits with status zero and `results.json` shows `PASS` for every selected suite. For joint suites, check the expected ownership changes in `faults.json` and a clean four-shard offline report in `fsck.json`. Spark and Flink deliberately log task failures. Inspect the recovered rows and checkpoint identity before interpreting those messages. A clean filesystem can still hold orphaned staging files. Apply the table format's retention policy.

The joint Spark test controls one writer per table. In a concurrent deployment, reconcile a unique batch ID before repeating an uncertain append. Snapshot counts alone cannot identify a batch. The joint Flink test restarts explicitly from a completed checkpoint with a bounded source. Rehearse your own restart policy, checkpoint retention, network failures and multi-host load before production.

[Contents](#contents) · [本章中文版](plugin-neofs_CN.md#ch11)

<a id="ch12"></a>

## 12. Consistency and Reliability

### What a successful call means

| Event | What can be relied on | What the application must still do |
| --- | --- | --- |
| An asynchronous submission returns | The caller has a future. | Check completion and the transferred length. Order dependent requests explicitly. |
| An eligible exclusive overwrite completes | The Data Blob append was acknowledged. The new mapping can still be private to the writer. | Check every result, including the next sync or close. |
| A mounted write succeeds | Other handles on that mount can see the written bytes. | Order overlapping writes. Dirty mapped stores require their own synchronization. |
| A writer successfully synchronizes or closes | Earlier confirmed writes covered by that barrier have been published. | For cross-mount handoff, open after the barrier. Reopen and remap any existing view. |
| A path `stat` succeeds on a mutable mount | An eligible file or directory attribute can reflect a prior observation within the [metadata TTL](#ch06). | Use `--metadata-ttl-ms=0` when polling for remote changes. Open after the publication barrier before consuming bytes. |
| A single rename commits | The target name resolves to the moved inode. Open references to a replaced file keep their old identity. | For a multi-file checkpoint, publish a manifest only after every file has succeeded. |

An existing native reader with cached inline bytes or extents can lag until token refresh. A Linux mapping on another mount provides neither live updates nor snapshot isolation. To hand off a mapped file, finish writes, check `msync(MS_SYNC)` and `fsync`, then reopen and remap on the consumer. Follow the [mount rules](#ch10) for append, locking and immutable datasets.

The [checkpoint regression](../../plugin/neofs/tests/fuse/checkpoint.py) publishes 24 versions. On each publication, 16 readers open the new version. Old descriptors and mappings remain open through the final unlink. The [mount crash test](../../plugin/neofs/tests/chaos/fuse_coherence.py) stops the publisher after it syncs the next temporary file and before it renames it. Recover the last successful replacement through its published name and inspect the temporary file separately. The presence of a temporary file alone cannot establish publication.

### Publish writes and recover a tail

![An aligned exclusive overwrite returns after the CS append. MS confirms the Blob length, then NM commits the new extents and acknowledges publication.](images/neofs/write.svg)

1. The NM's [Data Blob manager](../../plugin/neofs/src/storage/data_blob_manager.cc) can prepare empty Blobs before demand. Allocation records the stream and SDK peer in the shard journal. The SDK opens an append session. A new writer token on the stream requires admission by the NM.
2. With automatic renewal and an exclusive handle, aligned whole 4 KiB blocks can use deferred publication. The SDK appends recovery headers and data. Each header identifies the inode, block and writer. The [queue](../../plugin/neofs/src/sdk/io/write_prefix.h) groups compatible disjoint writes without waiting. Inline conversion, partial blocks and shared access can take a synchronous path.
3. The SDK orders `SyncBlobMetaAsync` after the appends on the same Blob handle. Only contiguous, confirmed ranges can be published together. The NM checks the owner, authorization and prefix. It uses the MS-confirmed end supplied by the trusted SDK, avoiding another length query per publication. It checks the actual length at release and recovery.
4. [One commit](../../plugin/neofs/src/storage/commit.cc) publishes the mappings, live-byte accounting and the stream's ACK position. The latter marks the first byte still awaiting publication. On restart, after fencing the old writer, the owner reads the stable Data Blob tail from that position and replays eligible records. It excludes that stream from reclamation while unresolved. An invalid record or an end below the committed prefix requires investigation. Preserve the Blob and logs.

The [publication window](../../plugin/neofs/src/sdk/io/publish_window.h) allows up to 8 outstanding receipts and 8 MiB of unpublished user data per stream. One [publication](../../plugin/neofs/src/format/aligned_batch.h) can describe up to 1,024 blocks (4 MiB). The [writer](../../plugin/neofs/src/sdk/io/data_writer.cc) checks a 5 ms timer and can hold intermediate sequential parts for up to 100 ms before scheduling publication. Size limits, rollover or a barrier can trigger earlier work. These are scheduling thresholds. Under load the foreground can wait for space, a prior acknowledgement or a barrier.

### Cross-shard decisions

![Shard 0 records a decision. Participants prepare, apply after commit, and release before success.](images/neofs/transaction.svg)

The owner of **shard 0** coordinates cross-shard namespace edits. **Slot 0** is one of its [17 decision slots](../../plugin/neofs/src/transaction/types.h). It serializes moves and their cycle checks. Eligible removals can use slots 1–16. An unresolved move can hold up another move without occupying every removal slot. Edits sharing a binding or affected subtree can still conflict. An unavailable shard 0 prevents new coordinated edits even if their participant shards are healthy.

The [manager](../../plugin/neofs/src/transaction/manager.cc) persists a preparing decision before participant preparation. Once validation succeeds it records the commit decision before applying it. Recovery releases undecided prepares and completes committed edits. [Participant receipts](../../plugin/neofs/src/transaction/participant.cc) make replay safe. A lost decision reply requires reloading the decision. The caller can receive `OUTCOME_UNKNOWN`, even if a rename has committed. Check both source and destination identities before any retry. See the [transaction tests](../../plugin/neofs/tests/transaction/manager.cc) and [restart scenarios](../../plugin/neofs/tests/chaos/transaction_recovery.py).

### Retry reads during takeover

![A survivor acquires a new MS lease and recovers the shard before advertising readiness. Clients refresh their routing snapshot.](images/neofs/takeover.svg)

The [shard manager](../../plugin/neofs/src/server/shard_manager.cc) withdraws a failed shard. On loss of a member or a withdrawal, eligible NMs compute temporary assignments. The winner must hold the MS lease, recover metadata and Data Blob tails, recheck its assignment and publish its fence. An old owner cannot use its previous grant. On return the preferred owner waits for the temporary owner to drain and release. See [isolated shard recovery](#ch15) and the [handoff tests](../../plugin/neofs/tests/chaos/shard_handoff.py).

A route change can invalidate cached mappings. The SDK briefly retries a route miss or rejection before execution. Decide what to do next from the result of each request or batch item.

| Read result | Application action |
| --- | --- |
| `UNAVAILABLE` or `IO_TIMEOUT` | Retry a side-effect-free read on the same handle at the original offset, with bounded backoff and jitter. Reduce concurrency on `BUSY`. A failed refill is never EOF. |
| `CLOSED` or FUSE `ESTALE` | Discard the stale handle and buffered input. Open a fresh handle explicitly. The SDK cannot safely rebind the old handle to the same name. |

Save the filesystem ID, inode, expected version and next unread offset when processing a file. Check the reopened identity against the saved one. In C++, use `OpenRead` or `FStat` to obtain `FileInfo`. On the mount use `fstat` on the new descriptor. The same inode can change in place, so check the version against a trusted manifest or checksum as well. Resume at the saved offset only after both checks pass. If the last link disappeared or the name now points elsewhere, stop and resolve the intended input. See the [NM restart](../../plugin/neofs/tests/integration/tokens.cc) and [stream handoff](../../plugin/neofs/tests/chaos/handoff_client.cc) tests.

### Recover a writer

1. On `BUSY` inspect `GetWriterLease`. Confirm the writer is abandoned. An exclusive native or HDFS writer normally renews a 60-second file lease. This lease is separate from the NM's ownership lease.
2. Wait for expiry or use `RecoverLease(path, lease.lease_id)` with the observed grant. This can interrupt a live writer. Retry a busy recovery with that same ID. An old append session or unresolved records can delay completion.
3. On `CONFLICT` inspect the current inode and grant again. Never switch to revoking the new writer automatically. After a failed publication discard the affected handles, reconcile the expected bytes with a fresh read and reopen. Do not replay uncertain writes blindly. See [conditional recovery](../../plugin/neofs/README.md#recovering-an-abandoned-writer) and [writer fault injection](../../plugin/neofs/tests/chaos/writer_chaos.py).

[Contents](#contents) · [本章中文版](plugin-neofs_CN.md#ch12)

<a id="ch13"></a>

## 13. Storage Management and Garbage Collection

### Check filesystem space

For a 1 TiB soft target, add `--capacity-bytes=1099511627776` to the **initial** `mkfs`. Zero means unlimited. When the target is exceeded, remaining logical bytes stay at zero but writes can continue as long as storage permits. Monitor available space on each CS separately.

| Question | Interface | Interpretation |
| --- | --- | --- |
| How much has the application written? | `GetStatus` / Java `getStatus()` | `user_bytes` sums current linked file lengths including holes. Hard links count once. Overwrites do not accumulate. |
| Is the aggregate complete? | `GetSpaceUsage` / `neofs_get_space_usage` / Java `getSpaceUsage()` | Check coverage, staleness and age. Partial values can include old samples. |
| How many bytes remain reachable? | `StatFS` / `FStatFS` | `meta_bytes + data_bytes` counts published metadata and Data Blob bytes after confirmed discards. `FStatFS` also validates the file lease. |
| How much physical space does that represent? | `GetSpaceUsage` | `meta_physical_bytes + data_physical_bytes` estimates reachable allocation with page rounding and copies. Excludes the superblock, unpublished writes, orphaned and retired Blobs. |
| What is waiting for GC? | `GetSpaceUsage` | Add `obsolete_data_bytes` in reachable Blobs to `pending_gc_bytes` in retired Blobs once. Both are single-copy counts. |
| What does the underlying catalog see? | Blob SDK `GetNamespaceUsage` | The independent name scan can include unswept Blobs and discarded holes up to the published end. |

Each NM sends per-shard absolute totals to the owner of shard 0 every 60 seconds by default. The [registry](../../plugin/neofs/src/space/registry.h) checks the grant and sequence number. A duplicate cannot refresh the sample. A new owner rebuilds totals from fresh reports. `GetStatus`, `StatFS` and `FStatFS` return `UNAVAILABLE` for an incomplete aggregate. Use `GetSpaceUsage` to see coverage and check `Complete()` before using the totals.

The SDK may cache a complete report for 30 seconds. `GetSpaceUsage(usage, 0)` and `StatFS` bypass that cache. Neither forces shards to sample again. Published changes can take another report cycle to appear. See the [space tests](../../plugin/neofs/tests/space.cc) and [report definitions](../../plugin/neofs/README.md#filesystem-space-reports).

### Follow a deleted extent

![The cleaner selects whole-Blob retirement, Discard or relocation according to live references and eligible gaps.](images/neofs/reclaim.svg)

Suppose two files share one Data Blob. Overwriting one file appends a new record. Publishing its mapping makes the replaced record obsolete. Removing the last name reduces the user byte count, but a pinned inode can still hold valid ranges. Deleting a name never authorizes deleting the other file's bytes.

When an [unlink or replacement](../../plugin/neofs/src/index/unlink.cc) removes the last name of a file with ordinary readers, the owner commits one orphan marker for the inode in the same edit. Coordinated last-link removals of regular files also include this marker, even if no reader remains. After replay, the owner can protect old mappings for [3 seconds](../../plugin/neofs/src/lease/readers.h). This delays reclamation without restoring old handles.

[Background maintenance](../../plugin/neofs/src/index/handles.cc) removes the marker once reader protection ends. If no other pin remains, that edit releases mappings for files up to 4 KiB and queues larger files for incremental cleanup. When the last link or durable pin disappears without a marker, the immediate limit is 1 MiB. Closing the last reader need not free space immediately.

A [queued FUSE release](#ch10) can delay removal until the NM receives it or the reader lease expires. A cached name alone cannot delay reclamation.

1. **Retire.** The [GC policy](../../plugin/neofs/src/gc/policy.h) prefers Blobs without live references. The owner retires a candidate and publishes a fenced checkpoint before sweeping obsolete storage. It protects streams with unresolved recovery work.
2. **Discard.** For a sealed Blob without a writer grant, the [cleaner](../../plugin/neofs/src/gc/cleaner.cc) can submit exact retired intervals at least 4 MiB long if the backend supports it. It rechecks the planned intervals against the current gaps and confirms ownership. Only confirmed discards reduce the estimate. Blob length stays unchanged. MS schedules physical work and CS releases eligible whole clusters later.
3. **Relocate.** For other partially live candidates, normal background selection generally requires at least one quarter obsolete bytes. It favors a low live fraction in the scanned window. The owner checks extent references, copies live bytes and commits replacement mappings. Expect temporary extra space for both copies. See [discard regression](../../plugin/neofs/tests/discard.cc) and [crash tests](../../plugin/neofs/tests/chaos/discard_chaos.py).

Metadata GC follows the published KyteTree root and WAL. A new checkpoint can still reference pages from older Meta Blobs. Only the owner can determine when the old segments are unreachable. Keep the retained set intact during recovery.

### Capacity planning

For 1 TiB of dense external file payload, three replicas alone require about 3 TiB. Add metadata, record headers, page rounding, checkpoint overlap, repair and GC headroom. Measure per-disk free space during sustained overwrites. Compute amplification as the physical estimate divided by `user_bytes` only for a complete, nonzero sample. Sparse holes can lower this ratio. A falling estimate need not coincide with more free disk space. Compare with [CS disk metrics](cluster-admin.md#read-the-capacity-dashboard).

[Contents](#contents) · [本章中文版](plugin-neofs_CN.md#ch13)

<a id="ch14"></a>

## 14. Monitoring and Observability

### FUSE dispatch timing

With `--profile-dispatch=true`, a clean unmount prints [`NeoFS dispatch`](../../plugin/neofs/bindings/fuse/dispatch_profile.cc) to stderr. The `phase` rows split dispatcher wall time across receive, processing, waits and replies, charging nested intervals once. `poll` includes idle time. `capacity` measures dispatcher waits when all [metadata storage](#ch10) is in use. Compare it with `submit_ns`, which includes time spent waiting for an execution slot while the dispatcher can handle other requests.

The `op` rows accumulate nanoseconds per asynchronous operation. Divide a stage total by nonzero `jobs` for the mean. `execute_ns` includes SDK and RPC work. `ordered_min_ns` is the portion of `ready_ns` known to depend on reply order. Reads separate time to callback entry (`callback_ns`) from the kernel reply (`reply_ns`). Jobs can overlap. Keep their times separate from dispatcher intervals. See the [counter definitions](../../plugin/neofs/bench/README.md#profile-fuse-dispatch).

For a cold read, [trace the kernel and mount](../../plugin/neofs/bench/README.md#trace-one-cold-fuse-read-pass) on the same Linux client. `open_first_receive` measures syscall entry to the first FUSE receive. `open_handoff` adds the delivery times for all requests in the open, including any GETATTR. `read_execute` spans asynchronous submission to callback entry. A full metadata window can delay delivery of both OPEN and READ. `*_capacity` measures the overlap with paused reception and is already part of `*_handoff`. Keep trace runs separate from performance baselines.

### Connect Prometheus and Grafana

1. On every NM, enable a reachable loopback or private IPv4 listener. Add `--metrics-ip=10.0.0.11 --metrics-port=9109` on the first of the [three NMs](#ch07). The default port 0 disables it. Add `--inspect=on` only for read-only browsing and the heatmap. Restrict access to the management network. The listener has **no authentication**. Inspection exposes names, paths and storage locations but omits file contents, including inline bytes. Protect HTTP logs as well.
2. From the repository root run `./build_admin_server.sh --with-monitoring` on Linux x86-64. Extract the package and [deploy AdminServer](cluster-admin.md) with a separate PostgreSQL database, CO RPC seeds, monitoring enabled and the browser-facing origin. The [monitoring bundle](../../adminserver/README.md#deploy) includes Prometheus and Grafana OSS. For Blob and disk details set reachable MS and CS dashboards, for example `--dashboard-address=10.0.0.21 --dashboard-port=9810` on the first CS. Choose a separate management port per process on a shared host.
3. From the extracted installation check that each `/metrics` response ends in `# EOF`. Register **all** potential owners with the same state directory as `serve`. The command replaces the entire NeoFS target list. Use just `10.0.0.10:9109` for the one-NM deployment.

```sh
curl -fsS http://10.0.0.11:9109/metrics | tail -n 1
./bin/kytestore-admin plugin-targets --plugin neofs --state admin-data \
  10.0.0.11:9109 10.0.0.12:9109 10.0.0.13:9109
```

Allow two 15-second intervals for discovery and scraping. Prometheus job `kytestore-neofs` watches `admin-data/plugin-targets/neofs.json`. For an external Prometheus instance, scrape those same HTTP endpoints at `/metrics`. SDKs start no listener. An application can expose `Client::GetMetricsText`, `neofs_get_metrics_text` or `NeoFileSystem.getMetricsText()` at that path as OpenMetrics 1.0 and include its endpoint in the target list.

Compare changes in [`GetClientStats()`](../../plugin/neofs/include/neofs/sdk/statistics.h) over the same interval. `extent_cache_hits` counts ranges, including inline hits. `data_blob_reads` counts SDK calls to read external data. `peer_rpcs` includes redirects and retries. A cache hit can save a mapping request while a Blob read still takes time.

The [NM counters](../../plugin/neofs/src/server/rpc_telemetry.cc) distinguish RPCs from items. `kytestore_neofs_rpc_requests_total` counts completed handlers, including errors. `kytestore_neofs_nm_stat_nodes_total` counts result rows in successful `StatNode` replies, including per-name failures. `kytestore_neofs_nm_closed_tokens_total` counts successfully closed tokens individually. On an error-free interval, divide each item delta by its corresponding `stat_node` or `close` RPC delta to find the mean items per RPC. Skip empty intervals.

In the [unmount log](../../plugin/neofs/bindings/fuse/mount.cc), `cached_entries` counts replies that granted a positive name TTL, `retirements` counts old names submitted for invalidation and `open_revalidations` counts opens that requested another path walk. A grant does not imply a hit. Compare `lookup` and `getattr` per file across repeated passes. Requests satisfied entirely by Linux do not reach FUSE. Check [page reuse and completion counters](#ch10) separately.

### Inspect a file or directory

Open **Plugins → NeoFS** at `/plugins/neofs`. Under **Filesystem** match cluster ID, namespace and filesystem ID against the recorded superblock. The console displays live observations. The addresses and paths below are examples. Enter a path present in your deployment.

| View | Action | Interpretation |
| --- | --- | --- |
| **Storage capacity** | Check **Current**, **Space breakdown**, **History** and **Shard heatmap**. Select a shard tile. | Missing or overlapping shard ranges and stale samples invalidate totals. Check [capacity and GC](#ch13). A heatmap page compares up to 64 shards. |
| **NM & Shards** | Filter by shard ID. Select its NM endpoint for history, or use **Files**, **Directories** and **Meta Blob** in the shard index. | Check the current owner, local inode inventory and journal head. A zero-link inode can still have an open handle or pending cleanup. |
| **File browser** | Select **Browse /**, open a directory and use **Parent** or **Next**. **Filter this page** searches only the current page. | **Name shard** stores the name. **Home shard** owns the inode. These can differ after a move or hard link. **On open** defers remote size lookup. |
| **Inspect path** | Enter an absolute file path, such as `/train/part-0001`, and select **Inspect path**. Compare the NM, inode, links and file length. | Empty files, inline content and sparse holes have no corresponding Data Blob bytes. Resolve again after a rename or ownership change. |
| **Extent map** | Choose the range covering the file offset. Follow its Data Blob and compare **Payload offset**, **Record start** and **Stored**. | The payload starts after the record header. **Open Blob inspector** seeks to the Chunk Group at the first payload byte. Compare bindings and UIDs, use **Check** for a replica and open the disk in **Topology**. |

[Directory pages](cluster-admin.md#browse-neofs-files-and-extents) hold up to 24 entries. A page can be empty with **Next** available. Direct lookup accepts up to 4,096 bytes and 256 components. Browse deeper paths one level at a time. After a stale grant wait for the next scrape, select **Refresh view** and repeat the lookup. [Blob inspection](cluster-admin.md#inspect-a-blob) shows placement and point-in-time CS observations. Verify payloads separately.

#### Walk through a sample filesystem

The following AdminServer screenshots use a separate test installation. Match the IDs to your own namespace before drawing conclusions.

![The capacity view shows 12 reported shards, logical size, estimated physical space, GC backlog and a per-shard heatmap.](images/neofs/admin-capacity.png)

In this sample, all 12 shards have fresh reports. The 8.72 MiB of logical files account for an estimated 30.54 MiB of physical allocation. Select the highlighted shard 10 to inspect the files behind the concentration.

![Inspecting a path on shard 10 reveals inode 65546 and the Data Blob holding the extent at file offset 512 KiB.](images/neofs/admin-file.png)

At file offset 524,288 the selected extent starts at payload offset 12,566,664. The record header starts earlier. Use the payload offset in **Open Blob inspector**, then compare the three replica placements. An eligible placement does not establish payload integrity.

### Read dashboards and set alerts

Select **NeoFS metrics** or **Metrics → NeoFS** to open [Grafana panels](../../adminserver/monitoring/neofs.json). Filter by filesystem and NM. Compare **NM handler P99** with **NM WAL admission**, **NM Peer concurrency**, **NM Blob RPC pressure** and **NM queue and publication latency** over the same interval. Handler time excludes client networking and direct CS transfers. Inspect SDK metrics for those transfers.

These example PromQL expressions use a five-minute window. The first returns handler P99 in seconds per operation. The second counts service faults. Ordinary misses and conflicts contribute to `kytestore_neofs_rpc_errors_total`. Check batch item statuses separately.

```promql
histogram_quantile(0.99, sum by (cluster_id, namespace_id, filesystem_id, nm_id, op, le) (
  rate(kytestore_neofs_rpc_latency_seconds_bucket{job="kytestore-neofs"}[5m])
))

increase(kytestore_neofs_rpc_faults_total{job="kytestore-neofs"}[5m]) > 0
```

Adapt these suggested alerts to the workload and monitoring system. Always check for missing targets separately. A missing series can hide a failed owner.

| Signal | First response |
| --- | --- |
| `up{job="kytestore-neofs"} == 0` for two scrapes, or expected instance absent | Check target registration, listener, network and process. Distinguish a failed scrape from failed ownership. |
| `kytestore_neofs_nm_isolated_shards > 0` or `kytestore_neofs_nm_topology_current == 0` | Run [online diagnostics](#ch15), check CO and identify the affected shard and fence. |
| `kytestore_neofs_space_complete == 0` or local sample age reaches three report periods | Check shard 0, reporting failures and live shard coverage before using totals. |
| Sustained `kytestore_neofs_nm_wal_queue_waiters > 0` with rising P99 or new publication failures | Compare admission delay, group size, sync latency and CS errors. Check leases before increasing concurrency. |
| Rising `kytestore_neofs_local_gc_backlog_bytes` and backlog age, or declining CS free bytes | Check active handles, Discard progress, physical reclamation and disk watermarks. |

### Correlate logs and traces

Capture stdout and stderr from the service manager. Match namespace, NM, peer, shard, fence, operation and time. With metrics or tracing enabled, `nm_rpc stage=handle` logs RPCs taking at least 100 ms and top-level service faults with separate rate limits per operation. Explicit samples bypass those limits. Use a short diagnostic window and restore normal settings afterwards.

- NM `--trace-every=100` samples metadata requests and `nm_write stage=group`. Compare summed queue time with group apply and commit times. Zero disables sampling.
- Set `NEOFS_DIRECT_TRACE_EVERY=100` in SDK and NM environments for direct writes. For space RPCs set `NEOFS_SPACE_TRACE_EVERY=100` on the SDK and enable NM sampling. Match `sdk_space` with `nm_space` by sequence. A client cache hit generates no RPC.

[Contents](#contents) · [本章中文版](plugin-neofs_CN.md#ch14)

<a id="ch15"></a>

## 15. Administration and Troubleshooting

### Check NM ownership and reporting

Start with [`neofs_doctor`](../../plugin/neofs/tools/neofs_doctor.py) from a management host with Python 3.9+. Supply the private or loopback IPv4 [metrics endpoints](#ch14) of every NM serving **one filesystem**. The tool only reads OpenMetrics. It needs no CO or Blob credentials. Choose one invocation. Use the target file only if it lists exactly those NMs and no application SDKs.

```sh
neofs_doctor 10.0.0.10:9109
neofs_doctor --json 10.0.0.11:9109 10.0.0.12:9109 10.0.0.13:9109
neofs_doctor --json --targets-file admin-data/plugin-targets/neofs.json
```

| Exit | JSON status | Next action |
| --- | --- | --- |
| 0 | `current` | Each shard has one observed owner. Local samples and the single global report from shard 0 are fresh and complete. Compare takeovers, WAL waiters and GC backlog with baseline. |
| 1 | `degraded` | Check `issues`, `missing`, `overlapping` and `nodes[endpoint].isolated`. Recheck after a reporting interval. Exceeding the soft capacity alone allows writes. |
| 2 | `incomplete` or CLI error | Review `failures` and stderr. Check addresses, duplicate NMs, filesystem identity, HTTP response and plugin versions. Invalid arguments can fail before JSON output. |

Scrapes may span a handoff. Check the actual target set before treating a gap as an outage. Backlog age is the longest continuous nonempty interval observed on a currently mounted shard. Older NMs may omit GC gauges. A healthy report cannot prove data readability, replica integrity or expiry of a particular writer lease.

### Recover an isolated shard

1. Save the `NeoFS shard isolated` line with namespace, shard, peer, fence, reason and status. Correlate it with MS lease renewal, journal, storage and checkpoint errors. Check `kytestore_neofs_shard_isolation` and the doctor's assignment results. The original NM can still report the shard as isolated after a successful takeover.
2. Look for `NeoFS ready` with `role=takeover` on a survivor. A candidate waits three seconds after observing a vacancy before attempting recovery. `NeoFS position pending` signals a CO update awaiting retry. `mount deferred` can mean the old MS grant is still valid. Unrelated shards can continue. Loss of shard 0 can interrupt cross-shard decisions and global reporting.
3. Correct the underlying failure. For suspected corruption quiesce writes, retain evidence and schedule the offline check below. Never delete leases or Blobs, force a release or rerun `mkfs`. An isolated shard stays blocked for the current registration. If the whole NM exited, also check shared renewal failures, CO registration loss and remaining healthy shards.
4. Restart the affected NM with its original placement. Plan for interruption to its other shards. Verify a new peer, `role=preferred`, a higher fence, full coverage and fresh reports. Read known data and reconcile every `OUTCOME_UNKNOWN` against committed state before resuming mutations. See [takeover and writer recovery](#ch12).

### Check published metadata and file data offline

[`neofs_fsck`](../../plugin/neofs/src/fsck/check.cc) reads published metadata and all live data extents. Schedule a maintenance window and allow for substantial storage traffic and local scratch space. It never acquires a shard lease, updates a head, repairs a suffix or removes a Blob.

1. Stop producers, check sync and close results, unmount and stop all clients. Disable automatic NM restarts and stop **all NMs** for the namespace. Leave CO, MS and CS running. After a crash wait for MS grants to expire.
2. Use the matching checker. It defaults to 2 CPUs and 1,024 MiB. `--dump-config=json` reports the derived `max-inodes`, one quarter of the effective memory budget divided by 128 bytes per unique inode. Increase `--memory-mib` if the cross-shard count exceeds the limit.
3. In a new report directory save the JSON, stderr and exit code. The first invocation only inspects configuration.

```sh
neofs_fsck --coordinator=10.0.0.10:9000 --namespace=10 --dump-config=json
rc=0
neofs_fsck --coordinator=10.0.0.10:9000 --namespace=10 >fsck.json 2>fsck.log || rc=$?
printf '%s\n' "$rc" >fsck.exit
cat fsck.exit fsck.json
```

| Exit | JSON result | Interpretation and next action |
| --- | --- | --- |
| 0 | `clean` | All published shards passed. Review `candidates` and `counter_drift`, then restart owners and verify reads. |
| 1 | `corrupt` | An invariant or checksum failed on a stable view. Preserve the data and logs. Investigate `stage`, `shard`, `inode`, `blob` and `offset` before restoring writes. |
| 2 | `incomplete` | Live owner, changed head, never-published shard, failed read or resource limit. Resolve the cause and repeat the whole check. Invalid arguments also return 2. |
| 3 | `recovery_required` | Pending transaction records or durable writing grants remain. Let normal fenced NM recovery finish, stop the owners again and repeat. |

The checker replays KyteTree checkpoints and WAL, validates ancestry, links, pins, uploads, retirements, GC accounting and record addresses, then rechecks fences, head IDs and lengths. A published head still missing on the second observation indicates corruption. Pending namespace edits defer the global link verdict. A clean report covers published state. It cannot establish that every replica or application payload is correct.

`unpublished_records` counts records visible inside a Data Blob but absent from the NM acknowledgement. Only normal recovery can discover bytes beyond the published Blob EOF. `candidates` can include preallocated segments and pending garbage. **Never unlink these manually.** `counter_drift` counts shards whose advisory counters disagree with the inode scan. Failed checks can report partial counts.

### Diagnose throughput and recovery

If file rendezvous stalls, confirm that all participants use the same volume, a path unique to this job and the same lock family. Check the mount log for `NeoFS FUSE lock cache refresh failed`. Record the inode and errno. On this error, [close the descriptor and its duplicates](#ch10) and check published records before retrying. Keep the rendezvous file intact while participants still use it.

Compare counter deltas over the same workload interval using [`GetClientStats()` and `GetStats(shard, out)`](../../plugin/neofs/include/neofs/sdk/statistics.h). Separate intervals at process restarts and handoffs. Keep the timestamp, release revision, IDs, effective settings, final status and cause with the [logs and metrics](#ch14).

| Symptom | Diagnose and recover | Verify |
| --- | --- | --- |
| No `NeoFS ready` | Check `stage=initialize`, `read_superblock` and `peer_open`. Verify CO seeds, MS readiness, namespace, geometry and duplicate owners. A plain registration `CONFLICT` can mean a live owner. | Match the original superblock and one ready owner per shard. |
| `BUSY` or high RPC P99 | Check SDK `rejected`, `queue_rejected`, `write_rejected`, NM Peer throttling, FIFO delay and WAL waiters. Reduce outstanding calls or batch size. | Compare completed calls, rejections and P99 at the same offered load. |
| FUSE throughput levels off | Compare dispatcher CPU, `capacity`, `queue_ns`, `ready_ns` and NM duration. Reduce read concurrency if queues grow. | Disable profiling and recheck files/s, P99 and rejected requests. |
| A path still reports an old size or mode | Check the mount TTL and `open_revalidations`. Compare `fstat` on a freshly opened descriptor after the writer has closed. If polling matters, remount with `--metadata-ttl-ms=0`. | Compare the published inode, size and content through the new descriptor. |
| Reads slow despite `extent_cache_hits` | Check `data_blob_reads`, `data_blob_bytes`, CS latency, client CPU and network. For `extent_invalidations` inspect `token_failures`, concurrent writes and ownership. Correlate `data_blob_retries` with GC. | Verify payload, final status and throughput. Check NM `page_reads`, `page_hits` and `content_ranges` separately. |
| Slow metadata commit or checkpoint | Compare `appended_bytes`, `syncs` and `sync_us`. Use added WAL bytes per successful sync when syncs succeed. Separate `collections`, `copied_bytes` and `cleaning_us`. | Compare sync time and checkpoint cost after relieving storage pressure. |
| Slow direct write or allocation | Compare `direct_appends`, `direct_syncs`, `direct_publishes`, `direct_prefetches` and `direct_prefetch_hits`. Check eligible CS disks and NM `data_ready`, `data_writing`, `data_unpublished`. An idle shard can have zero reserve. | Check final `FSync` and close, then reopen and read back. |
| Slow restart or writer recovery `BUSY` | Compare `replay_bytes` and `recovery_page_bytes`. Match `recovery_wait` and `recovery_stage` by shard and Blob. Check the old session and follow [writer recovery](#ch12). | Confirm the staged offset reaches EOF and the journal commits before trusting recovered length. |

[Startup discovery](../../plugin/neofs/src/format/bootstrap.h) allows up to 13 attempts across SDK initialization and superblock reads for transient errors, with up to 15.15 seconds of backoff plus RPC time. [Peer registration](../../plugin/neofs/src/peer_bootstrap.h) retries only a confirmed transaction abort (`BUSY` caused by `CONFLICT`). These retries do not replay filesystem mutations.

Use the [API workload driver](../../plugin/neofs/bench/README.md) only on a disposable filesystem. It creates and deletes files. See [benchmark procedures](#ch16) for commit and data-path measurements.

[Contents](#contents) · [本章中文版](plugin-neofs_CN.md#ch15)

<a id="ch16"></a>

## 16. Performance Benchmarks

Use `neofs_fio` to compare application IO paths on an existing test filesystem, `bench.sh` to measure small-file ingest and `nm_bench` to isolate metadata publication. The historical results below identify the build, hardware and workload for each comparison. Record those details and the verification result for your own runs.

### Compare native and mounted IO

[`neofs_fio`](../../plugin/neofs/bench/fio/main.cc) is a standalone Linux program included in the NeoFS package. It runs the same file layout and access sequence through the C++ SDK, system calls on the mount or shared mappings. It has no external fio dependency. The SDK prepares and checks files for every engine. Use a test namespace with enough space for replicas and delayed reclamation. The program prints the names of its private `/neofs-fio-*` directories on standard error. Successful runs remove them. Inspect a failed run before cleaning up.

#### Run the comparison

Start a [writable mount](#ch10) and leave it running. In a second Bash terminal from the repository root, use the same Coordinator and namespace. For a remote Coordinator, set `--ip` on both the mount and benchmark to a reachable client IPv4 address. Adapt both process budgets to the host. Run one test process at a time.

```bash
set -e
mount_path="$HOME/neofs"
mountpoint -q "$mount_path"
bench=(output/neofs/bin/neofs_fio --coordinator=127.0.0.1:9000 --namespace=10
       --cpus=6 --memory-mib=12288 --engine=all --mount-target="$mount_path"
       --jobs=8 --files=8 --file-mib=4)
"${bench[@]}" --check-config
for seed in 42 43 44; do
  "${bench[@]}" --seed="$seed" --bs=4096 --rw=randread --advice=random --operations=512 --passes=2
  "${bench[@]}" --seed="$seed" --bs=4096 --rw=randwrite --operations=192
  "${bench[@]}" --seed="$seed" --bs=65536 --rw=randread --operations=48 --passes=2
  "${bench[@]}" --seed="$seed" --bs=65536 --rw=randwrite --operations=32
done
```

| Setting | Effect |
| --- | --- |
| `--engine=sdk`, `fuse`, `mmap`, `all` | Native `PRead/PWrite`, mounted `pread/pwrite`, `MAP_SHARED`, or each in that order. Mounted runs check the filesystem type, inode number and file size. SDK-only runs need no mount. |
| `--writer-mode=shared`, `exclusive`, `both` | The default is `shared`. Use `exclusive` or `both` only with `--engine=sdk` and a write workload. These options cannot change a mount's writer lease. |
| `--rw=read`, `write`, `randread`, `randwrite` | Sequential or shuffled access to **prefilled** files. Writes overwrite existing ranges. Creation and append are outside this workload. |
| `--bs=4096` or `65536` | Aligned operation size in bytes. Every read checks the complete payload. One large mapped read can cause multiple page faults. |
| `--jobs` and `--files` | Each job has one operation in flight. Use 1–128 jobs. The job count must be a multiple of the file count. Set `--files=1` to measure contention on a shared file. Jobs use disjoint offsets per pass. |
| `--file-mib` | Logical MiB per file. Limit the aggregate to 16 GiB per engine. Choose the size before selecting the operation count. |
| `--operations` and `--passes` | Operations per file per pass. Zero traverses the whole file. Run 1–32 passes. Passes reuse the same open descriptors and offsets. |
| `--advice=normal`, `random`, `sequential` | Linux `posix_fadvise` or `madvise` hint. Use normal readahead for the sequential comparison. The native SDK ignores this hint. |
| `--cache-extents` | Configures the benchmark's SDK. Set the mount's flag independently when testing extent caching. |

#### Compare writer leases

Use the same native positioned write calls to compare lease modes. This command needs a running filesystem and no mount.

```bash
output/neofs/bin/neofs_fio --coordinator=127.0.0.1:9000 --namespace=10 \
  --cpus=2 --memory-mib=4096 --engine=sdk --rw=randwrite --writer-mode=both \
  --bs=4096 --jobs=8 --files=1 --file-mib=32 --operations=1536 --seed=42
```

With `both`, the tool restores the original data on the same inodes before each mode and replays the same offsets. Even seeds start with Shared and odd seeds start with Exclusive. All jobs assigned to a file use one open handle. Each mode must pass full-file verification before the pair is printed. See the [writer comparison script](../../plugin/neofs/bench/README.md#compare-shared-and-exclusive-sdk-writers) for the 4 and 64 KiB matrix.

Shared writers wait for publication of each accepted group. An exclusive writer can return from an aligned full-block `PWrite` after the data append and publish the mapping in the background. Compare IOPS including the final sync. Per-call latency measures a different acknowledgement point in each mode. See [publication and recovery](#ch12) for the visibility rules.

#### Reproduce the mounted writer comparison

Run [`compare_mount.py`](../../plugin/neofs/bench/fio/compare_mount.py) from the repository root with a writable mount on the same test filesystem. The example uses the client budgets from the five-host run. Set the mount's budget separately. For remote hosts, supply the correct Coordinator and add `--ip` for the reachable client address.

```bash
set -e
mount_path="$HOME/neofs"
mountpoint -q "$mount_path"
results=$(mktemp -d)
for run in 1 2 3; do
  python3 plugin/neofs/bench/fio/compare_mount.py output/neofs/bin/neofs_fio \
    --mount-target="$mount_path" --full --coordinator=127.0.0.1:9000 \
    --namespace=10 --cpus=16 --memory-mib=8192 >"$results/run-$run.jsonl"
done
printf '%s\n' "$results"
```

Each invocation rotates the starting engine across eight cases, using seed 42, eight jobs, one or eight files, 4 or 64 KiB blocks and random or sequential overwrites. With `--full`, each pass covers the entire dataset of 16 MiB at 4 KiB or 64 MiB at 64 KiB. Each engine uses fresh files and verifies the same inode through the SDK after close. A successful invocation produces 48 JSON records for two engines and reports three-pass median IOPS on standard error.

To match the sample counts below, pool the nine passes per engine and case across the three runs. Take the median of the nine IOPS values and the median of the nine per-pass P99 values separately. For the optional previous-client column, include `--baseline-mount=/path/to/old-mount` in one invocation only. Use a separate writable mount of the same filesystem with a compatible client. This adds three baseline passes per case.

#### Read the results

Each JSON record on standard output describes one pass. Each engine starts with fresh files seeded and synced through the SDK. Preparation, opening, closing and final write verification are outside the timed interval. The `writer_mode` field reports the verified SDK writer lease, or `null` for reads and mounted engines. After the last write pass, the tool reopens each file through the SDK and checks the whole file, including untouched blocks. Keep the process exit status with the output.

* `iops` and `mib_s` use total elapsed time. Writes include a final `fsync` per file and, for mappings, `msync(MS_SYNC)` first. `submit_ms` and `sync_ms` separate the two intervals.
* `p50_us`, `p95_us` and `p99_us` measure individual calls, including read verification. For mapped writes they measure memory copies and any faults. They exclude the final sync. Use total time to compare completed write workloads.
* `sdk_appends`, `sdk_syncs` and `sdk_publishes` count Data Blob appends, confirmed MS length updates and acknowledged NM publication groups in the timed interval. Their stage times (`sdk_append_us`, `sdk_sync_us`, `sdk_publish_us`) can overlap. Do not sum them as wall time.
* These counters, `sdk_read_rpcs` and `sdk_extent_hits` describe the in-process SDK. For mounted IO, inspect the mount process's [counters](#ch10).
* A fresh inode starts with cold **client file pages**. The metadata service and backing storage may already have data in memory. A repeat pass on the same offsets measures page reuse when the data fits.

In the separate [direct SDK trial](../../plugin/neofs/bench/README.md#direct-io-trial), [`neofs_trial`](../../plugin/neofs/bench/trial.cc) includes the final `FSync` in random and sequential write throughput. It reports the total final barrier time in `final_fsync_us`. Call and future completion histograms stop before that barrier. Compare the full elapsed time when evaluating a checkpoint deadline.

### Performance measurements

The tables below describe the named builds on the specified machines. Use them as historical baselines. A new release needs a new run on the target hardware. Compare first reads separately from repeats that can hit the client page cache.

#### Training and parallel IO on five hosts with local NVMe storage

On 2026-12-26 we tested the build based on `b5d7c7a` with the FUSE lock handoff fix. SHA-256 prefixes identify the mount (`d6c5dbd64d26`), `neofs_training` (`766ecee0186e`), `neofs_fio` (`4db43bf118ec`) and NM (`7765c33e81c7`). All hosts ran Linux 6.8 in the same Alibaba Cloud zone. File data used TCP and 3 replicas.

| Role | Hosts | Settings |
| --- | --- | --- |
| Client | 1 × `ecs.g9i.16xlarge`, 64 vCPUs | The SDK and the writable FUSE mount each had 16 vCPUs and 8 GiB. Extent caching was enabled. Eligible mount entries had a 10 s TTL. |
| Metadata | 1 × `ecs.c9i.2xlarge`, 8 vCPUs | PostgreSQL, CO, MS and one NM. NM had 4 vCPUs and 8 GiB for 4 shards with 32,768 cached pages per shard, 256 MiB segments and a 1 KiB inline limit. |
| Storage | 3 × `ecs.i4.2xlarge`, 8 vCPUs each | Each CS used 8 GiB, 6 RTC workers, 24 partitions and a 512 GiB image on a local 1,788 GiB NVMe drive. |

Concurrent `iperf3` runs to all storage hosts measured 36.09 Gbit/s inbound and 37.69 Gbit/s outbound at the client. Each result below is the median of 3 verified runs with seeds 42, 43 and 44. Only one client path ran at a time. We did not flush the server caches between tests.

##### Read individual training samples

We used `neofs_training` to shuffle 65,536 independent 4 KiB files across 4 shards in batches of 8. Workers opened, read, verified and closed every sample without a separate application `stat`. File P99 uses the lower edge of its latency histogram bucket. NM RPCs per file include batched closes and background traffic during the pass. Image decoding and GPU work are excluded.

![At 32 workers, SDK and FUSE read 53,565 and 35,106 files/s on the first pass and 54,908 and 96,729 on the repeat.](images/neofs/training-nvme.svg)

At 32 workers, first-pass mean open time was 167 µs for the SDK and 532 µs for FUSE. Mean read time was 269 and 322 µs. The extra time was concentrated in opening files. On the repeat, FUSE could reuse Linux file pages and issued far fewer attribute queries. Use the first pass for datasets too large for client memory.

##### Read and overwrite existing files

Each cell lists **SDK / FUSE**. In `neofs_fio`, 16 synchronous jobs shared 8 prefilled 256 MiB files. Each pair of jobs took alternate blocks in an ordered or shuffled list without overlap. Each run used fresh inodes. The table shows the first read pass. FUSE used the matching random or sequential access hint. Linux readahead can serve many small sequential calls with a larger read.

Writes used the exclusive writer and overwrote existing offsets. Throughput includes the final sync of all files. Call percentiles exclude it. Each read checked the bytes for its file and offset. After writing, the benchmark closed the files and reopened them through the SDK for full verification outside the timed interval.

| Access | IOPS | MiB/s | P50 (ms) | P99 (ms) | Final sync (ms) |
| --- | ---: | ---: | ---: | ---: | ---: |
| 4 KiB · Random read | 60,442 / 50,272 | 236.1 / 196.4 | 0.255 / 0.315 | 0.446 / 0.441 | — |
| 4 KiB · Random overwrite | 28,951 / 17,114 | 113.1 / 66.8 | 0.473 / 0.374 | 1.823 / 6.735 | 3.442 / 3.438 |
| 4 KiB · Sequential read | 60,715 / 464,627 | 237.2 / 1,815.0 | 0.254 / 0.001 | 0.431 / 0.462 | — |
| 4 KiB · Sequential overwrite | 28,903 / 17,307 | 112.9 / 67.6 | 0.471 / 0.374 | 1.815 / 6.712 | 3.468 / 3.618 |
| 64 KiB · Random read | 41,666 / 31,678 | 2,604.1 / 1,979.9 | 0.355 / 0.492 | 0.543 / 0.739 | — |
| 64 KiB · Random overwrite | 6,138 / 6,606 | 383.6 / 412.9 | 2.134 / 1.037 | 4.529 / 8.517 | 4.957 / 4.340 |
| 64 KiB · Sequential read | 41,510 / 33,549 | 2,594.4 / 2,096.8 | 0.354 / 0.419 | 0.557 / 2.884 | — |
| 64 KiB · Sequential overwrite | 5,737 / 6,528 | 358.6 / 408.0 | 2.167 / 1.027 | 9.988 / 8.930 | 4.071 / 5.435 |

To measure the effect of file sharing, we repeated the random overwrites with 16 jobs on 16 independent 128 MiB files. Both layouts wrote 2 GiB per pass.

| Client | 8 files IOPS | 16 files IOPS | 8 files P99 (ms) | 16 files P99 (ms) |
| --- | ---: | ---: | ---: | ---: |
| 4 KiB · SDK | 28,951 | 28,606 | 1.823 | 1.826 |
| 4 KiB · FUSE | 17,114 | 26,418 | 6.735 | 1.902 |
| 64 KiB · SDK | 6,138 | 6,135 | 4.529 | 4.772 |
| 64 KiB · FUSE | 6,606 | 6,157 | 8.517 | 4.669 |

On this workload, moving to a file per writer brought FUSE to 92.4% of SDK throughput at 4 KiB. FUSE call P99 fell from 6.735 to 1.902 ms. For checkpoint writers, separate the output files first and keep the final sync.

##### Choosing read concurrency

We also doubled the synchronous readers on the same 8-file layout. This table compares the first random read pass on fresh files.

| Client | 16 jobs IOPS | 32 jobs IOPS | 16 jobs P99 (ms) | 32 jobs P99 (ms) |
| --- | ---: | ---: | ---: | ---: |
| 4 KiB · SDK | 60,442 | 90,577 | 0.446 | 0.917 |
| 4 KiB · FUSE | 50,272 | 49,982 | 0.441 | 1.342 |
| 64 KiB · SDK | 41,666 | 72,003 | 0.543 | 0.837 |
| 64 KiB · FUSE | 31,678 | 31,635 | 0.739 | 1.695 |

The SDK gained throughput at 32 jobs. On this mount, FUSE delivered about the same IOPS with higher tail latency. Start with 16 jobs for this layout and measure first reads before increasing concurrency. The SDK took only 0.46 s to read 2 GiB at 64 KiB with 32 jobs. Use a longer interval to estimate sustained bandwidth.

At 16 jobs we also compared the bytes requested from each CS across both FUSE read passes. The busiest CS served 98.0% of the total at 4 KiB and 33.6% at 64 KiB. Small single-group reads favor an existing connection. Healthy reads can spread across replicas at 64 KiB. Inspect per-CS counters alongside client throughput when sizing a single mount.

##### Metadata updates during training

In a separate 32-worker test on 32,768 samples, a writer changed timestamps on 16 unrelated files in another directory through the same mount, pausing 25 ms after each call. Median SDK first-pass throughput fell from 51,653 to 43,378 files/s. NM `PRead` requests rose from 0 to 5,130. FUSE repeat reads fell from 96,085 to 59,908 files/s. The sample contents did not change. Benchmark concurrent checkpoint activity if it overlaps training in production.

##### Verification and exclusions

During the initial run, an OS update restarted metadata services and a random overwrite returned `PWrite unavailable`. We excluded the interrupted series and reran it after recovery. Across 524,288 blocks, 191,970 matched the original value and 332,318 matched the new value at that exact file and offset. The interrupted pass had no final sync. This check cannot establish which unsynced writes will survive a failure.

Two mounts on the same host verified 24 checkpoint replacements with 16 concurrent readers while retaining old file descriptors and read-only mappings. With 8 writers alternating through file locks, both mounts saw all 864 records across 3 runs.

A separate check across two hosts verified 24 further publications, the original descriptor and mapping, and an identical set of 288 lock-protected records.

After the measurements, we stopped the clients and NM. Offline `neofs_fsck` reported `clean` across all 4 shards. After restarting the NM and remounting, we verified inode identity, size, link count and SHA-256 for 64 synchronized files and 16 additional hard links. The 8 inventory candidates may include preallocated segments or pending reclamation. Leave those objects to NeoFS.

#### Exclusive writers on five nodes

**For parallel checkpoints, give each worker a separate file.** With eight jobs writing eight files, FUSE throughput for 4 KiB random overwrites reached 99.4% of native SDK throughput. At 64 KiB it reached 95.4%. With all eight jobs writing one file, the ratios fell to 26.5% and 43.0%. The mount orders writes to the same inode, including through hard links. The native SDK can queue disjoint writes to one inode concurrently and combine them.

![Eight-job random overwrite IOPS. Across eight files FUSE achieved 19,956 at 4 KiB and 6,618 at 64 KiB. Each column has its own scale.](images/neofs/writers.svg)

##### Cluster and test method

On 2026-12-25 we compared the NeoFS code in `f83befd` with the earlier shared-writer mount from `c79745a` on the same five Alibaba Cloud hosts. Both mounts used the same NM and storage services. The filesystem used three replicas over TCP.

| Role | Hosts | Configuration |
| --- | --- | --- |
| Client | 1 × `ecs.g9i.16xlarge`, 64 vCPUs | Linux 6.8. The benchmark SDK and the mount each had a budget of 16 vCPUs and 8 GiB. One engine issued timed IO at a time. |
| Metadata | 1 × `ecs.c9i.2xlarge`, 8 vCPUs | PostgreSQL, CO, MS and one NM. The NM managed four shards with 4 vCPUs and 8 GiB. |
| Storage | 3 × `ecs.i4.2xlarge`, 8 vCPUs each | One CS with six RTC workers per host. Each local NVMe SSD had 1,788 GiB, with 512 GiB allocated for CS data. |

Concurrent `iperf3` tests between the client and the three storage hosts measured 37.69 Gbit/s outbound and 36.10 Gbit/s inbound at the client. File data traveled directly between the client and the CS hosts.

Eight jobs shared one descriptor or wrote one file each. Every pass overwrote disjoint offsets across the entire prefilled dataset, in random order with seed 42 or in sequential order. The sequential workload used positioned writes. Append semantics were tested separately.

* At 4 KiB each pass wrote 4,096 blocks (16 MiB). At 64 KiB each pass wrote 1,024 blocks (64 MiB).
* IOPS includes the final `fsync` on each file. FUSE acquires its lease on the first write. The native SDK acquires it during open, outside the timer. P99 measures individual mounted `pwrite` calls and excludes the final sync.
* After each three-pass run, the benchmark closed every file, reopened it through the SDK and verified every byte. Preparation, open, close and verification were outside the timed interval.

##### Eight concurrent writers

The SDK and FUSE columns use medians over nine passes each. FUSE refers to the mount tested at `f83befd`. The previous FUSE column uses three passes. The SDK used an exclusive writer. Speedup compares the current and previous mounts using unrounded medians. The P99 column gives the median of the per-pass P99 values.

For random overwrites across 8 files, FUSE sustained 77.95 MiB/s at 4 KiB and 413.60 MiB/s at 64 KiB during the timed passes. Median per-pass P50 and P95 for mounted calls were 0.33 and 1.32 ms at 4 KiB, and 0.89 and 2.00 ms at 64 KiB.

| Overwrite | Files | SDK IOPS | Previous FUSE IOPS | FUSE IOPS | FUSE / SDK | Speedup | FUSE P99, ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 4 KiB random | 1 | 19,724 | 367 | 5,227 | 26.5% | 14.3× | 6.41 |
| 4 KiB random | 8 | 20,083 | 1,444 | 19,956 | 99.4% | 13.8× | 1.46 |
| 64 KiB random | 1 | 6,819 | 339 | 2,935 | 43.0% | 8.7× | 7.04 |
| 64 KiB random | 8 | 6,936 | 341 | 6,618 | 95.4% | 19.4× | 2.78 |
| 4 KiB sequential | 1 | 19,671 | 366 | 5,260 | 26.7% | 14.4× | 6.33 |
| 4 KiB sequential | 8 | 20,265 | 1,439 | 19,491 | 96.2% | 13.5× | 1.48 |
| 64 KiB sequential | 1 | 7,425 | 353 | 2,975 | 40.1% | 8.4× | 6.85 |
| 64 KiB sequential | 8 | 7,005 | 359 | 7,167 | 102.3% | 20.0× | 2.28 |

##### Random write latency and final sync

On the same five hosts, the single-file penalty was visible before the final sync. This table uses the same nine random overwrite passes for each engine. The first two timing columns give per-call P99. The last two give the total time to synchronize all files at the end of each pass. Each cell is a median in milliseconds.

| IO | Files | SDK P99 | FUSE P99 | SDK final sync | FUSE final sync |
| --- | ---: | ---: | ---: | ---: | ---: |
| 4 KiB | 1 | 1.47 | 6.41 | 2.52 | 2.23 |
| 4 KiB | 8 | 1.51 | 1.46 | 3.20 | 3.19 |
| 64 KiB | 1 | 3.03 | 7.04 | 3.02 | 2.87 |
| 64 KiB | 8 | 2.54 | 2.78 | 3.50 | 3.71 |

For 4 KiB writes, switching from one shared file to eight files reduced FUSE P99 from 6.41 ms to 1.46 ms, even as the final sync grew from 2.23 ms to 3.19 ms. Keep the final sync when evaluating checkpoint completion.

##### Random overwrites across independent files

Each job wrote one file. The eight-job row repeats the main test. The other rows use three passes each. Compare engines within a row because the working set changed with concurrency. These short runs measure client overhead. Size production systems with a sustained workload and the application's sync interval.

| Jobs / files | Total MiB at 4 / 64 KiB | 4 KiB SDK IOPS | 4 KiB FUSE IOPS | 64 KiB SDK IOPS | 64 KiB FUSE IOPS |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1 / 1 | 8 / 32 | 5,755 | 5,457 | 3,265 | 2,954 |
| 8 / 8 | 16 / 64 | 20,083 | 19,956 | 6,936 | 6,618 |
| 16 / 16 | 32 / 128 | 32,439 | 30,339 | 6,479 | 6,488 |
| 32 / 32 | 64 / 128 | 41,663 | 41,929 | 6,188 | 6,056 |

For 64 KiB random writes, increasing concurrency beyond eight jobs yielded little additional throughput. Mounted P99 was 2.78 ms at eight jobs. At 16 jobs it reached 9.23 ms and at 32 jobs it reached 10.08 ms. The 64-job trial hit the native SDK's configured limit of 32 concurrent calls and returned `BUSY`. It yielded no comparable throughput measurement.

##### Effect of grouping queued writes

The previous mount waited for metadata publication on each write. The [exclusive writer path](#ch10) lets the SDK publish aligned full-block overwrites in the background. The SDK also combines queued disjoint writes on one shard, up to 256 KiB per group, without waiting for more requests.

A separate three-pass test kept exclusive writes enabled and varied multi-block grouping for 64 KiB random overwrites. The append counts come from the paired native SDK runs. The mount could only benefit from grouping when multiple files had writes in flight.

| Jobs / files | Writes per pass | FUSE IOPS before | FUSE IOPS after | Native SDK appends before → after |
| --- | ---: | ---: | ---: | ---: |
| 8 / 1 | 512 | 2,963 | 2,768 | 512 → 129 |
| 8 / 8 | 512 | 3,301 | 7,050 | 512 → 129 |
| 32 / 32 | 1,024 | 2,540 | 6,347 | 1,024 → 257 |

##### Run exclusions and verification

Two early runs stopped during directory checks while the NM logged timeouts reclaiming old Blobs. Both incomplete runs were excluded. After the SDK began closing idle shared append streams, 457 paired attribute and directory checks succeeded over 92 seconds (P99 3.00 ms). The original descriptor then appended successfully. After unmount, [offline verification](#ch15) reported `clean` across four shards and 8,224 extents, with zero unpublished records, pending transactions or counter drift.

#### Earlier shared writers on two nodes

This short experiment measured client overhead on two Alibaba Cloud `ecs.t6-c1m4.2xlarge` burstable hosts on 2026-12-25. The tested build used the FUSE changes based on KyteStore revision `70def42`. Each host had 8 vCPUs, 32 GiB of RAM, Intel Xeon Platinum 8269CY processors and Ubuntu 24.04 with Linux 6.8. The mount and the benchmark each had a 6 vCPU, 12 GiB SDK budget. Only one engine issued timed operations at once.

The storage host ran the four-shard NM with 3 vCPUs and 6 GiB, CO, MS, PostgreSQL 16 and three CS processes. Each CS used one RTC worker and a separate 3,900 MiB memory-backed AIO image. All three replicas shared one physical failure domain. These client measurements cannot establish production storage bandwidth, media durability or redundancy across machines.

##### Eight jobs on eight files

Both the mount and SDK used shared writers. The following values are medians of the three seeds in the comparison script above. Random reads show first access to fresh files. Each file is 4 MiB. Percentages compare FUSE to the native SDK. The latency column shows the median of the three FUSE P99 measurements.

| Workload | SDK IOPS | FUSE IOPS | FUSE / SDK | FUSE P99, ms | Shared mapping IOPS |
| --- | ---: | ---: | ---: | ---: | ---: |
| 4 KiB random read | 12,702 | 12,126 | 95% | 1.39 | 11,682 |
| 4 KiB random overwrite | 397 | 398 | 100% | 49.81 | 122 |
| 64 KiB random read | 3,673 | 3,597 | 98% | 7.48 | 3,563 |
| 64 KiB random overwrite | 88 | 96 | 110% | 118.48 | 140 |

On a second 4 KiB read pass, the mount reached 857,038 IOPS and shared mappings reached 1,318,243 IOPS. Linux could serve the 32 MiB working set from memory. The SDK read through the storage client again and reached 13,216 IOPS. These repeat-pass rates should not be used to size storage or network throughput.

##### Sequential IO and contention

The following are individual diagnostic runs. Sequential tests used the same file sizes and operation counts with `--advice=normal`. The shared-file tests used one 32 MiB file, eight jobs, and 768 or 128 operations in total at 4 or 64 KiB respectively.

| Workload | SDK IOPS | FUSE IOPS | Shared mapping IOPS |
| --- | ---: | ---: | ---: |
| 4 KiB sequential read | 10,516 | 39,510 | 49,802 |
| 4 KiB sequential overwrite | 381 | 268 | 2,730 |
| 64 KiB sequential read | 2,277 | 1,588 | 3,856 |
| 64 KiB sequential overwrite | 68 | 77 | 183 |
| 4 KiB random overwrite, one file | 383 | 102 | 104 |
| 64 KiB random overwrite, one file | 93 | 92 | 105 |

Repeated reads can hit the Linux page cache. Mapping can save a copy, but a random-access hint on a 64 KiB mapping can trigger sixteen 4 KiB faults. Include initial faults when measuring model startup. Mapped writes may complete quickly while sync remains expensive. Check sync results before publishing a checkpoint.

The tests verified returned bytes and completed an offline check of all four shards after cleanup. The small dataset, CPU credits and short samples can change the ranking. Repeat with the target checkpoint sizes, rank count and working set.

#### Benchmark concurrency

Check the resolved SDK budget with `--check-config`. Both `neofs_fio` and `neofs_training` warn when the number of synchronous native callers exceeds `max_calls`. A warning does not clamp concurrency or retry `BUSY`. A mount-only run has a separate admission budget. Size the mount as well when comparing the two APIs.

### Measure small-file training IO

Use [neofs_training](../../plugin/neofs/bench/README.md#measure-small-file-training-io) to measure opening and closing each sample. A shuffled set of independent files models the storage work of a PyTorch DataLoader. Worker threads share a client or mount. The benchmark verifies every byte and excludes decoding and GPU work. Run from the repository root with the core test binaries, the NeoFS build, PostgreSQL and permission to mount FUSE.

```bash
python3 plugin/neofs/bench/training/local.py --with-fuse --files=4096 --file-bytes=4096 \
  --workers=4 --batch-size=8 --epochs=2 --lookup=true >training.jsonl
```

Add `--profile-dispatch` to the example and change to `--epochs=1` for `mount_cpu` per FUSE pass and [timing logs](#ch14) covering the entire mount. Average dispatcher cores equal `dispatcher_ticks / ticks_per_second / (window_ns / 1e9)`. The process total `process_ticks` includes the dispatcher. For an existing mount, pass its foreground `--mount-pid=PID` to [run.py](../../plugin/neofs/bench/training/run.py).

For per-file measurements, use a fresh mount with `--trace-requests=16384` and run one FUSE epoch over 2,048 different 4 KiB files. Follow the [trace procedure](../../plugin/neofs/bench/README.md#trace-one-cold-fuse-read-pass) for `--kernel-trace`, tracefs permissions and offline analysis. Check that `matched` equals the file count, `excluded` is empty and the mount reports `lost=0`. Use a new mount and new output files for each pass.

Omit `--with-fuse` for a native comparison with and without file handles. With a mount, add `--immutable-dataset` to evaluate a stable read-only dataset. Compare the first pass with repeated passes separately. Use `--lookup=false` to remove the explicit attribute query before each open. The output includes stage latency in `latency_us`, completed NM handlers in `nm.rpc_requests_by_op` and grouped journal writes in `wal.appends` and `wal.syncs`. A hot Linux page cache can eliminate data reads while handle operations still reach the NM. Ordinary reader operations do not each append to the WAL. Include [sequence reservations](#ch04) and background maintenance when interpreting the counts.

The [runner](../../plugin/neofs/bench/training/run.py) measures the change in NM counters over a complete pass. It waits for individual close acknowledgements, including background releases, before accepting the sample. Read `nm.nm_stat_nodes` alongside `nm.rpc_requests_by_op.stat_node` and `nm.nm_closed_tokens` alongside `nm.rpc_requests_by_op.close`. Missing operation keys indicate zero. `nm.rpc_requests` can include background work, redirects and renewals. Report the mount mode and TTL and keep these counts separate from foreground `latency_us.close`. A cached reopen may need just one foreground NM call for the final component when the layout is covered. A redirected inode, a cache miss or stale attributes can cost more.

To compare C++ `Stat` followed by `OpenFile` with `OpenRead`, run the [local SDK benchmark](../../plugin/neofs/bench/training/local.py) twice per size. `--stat-on-open=true` requires `--engine=sdk` and `--lookup=false`. Each command creates a fresh cluster. Keep the seed, cache setting and concurrency fixed. The default NM inlines the smaller files.

```bash
set -e
for size in 1024 4096; do
  common=(--engine=sdk --files=4096 --file-bytes="$size" --workers=4 --batch-size=8
          --epochs=2 --seed=42 --cache-extents=true)
  python3 plugin/neofs/bench/training/local.py "${common[@]}" \
    --lookup=true --stat-on-open=false >"separate-$size.jsonl"
  python3 plugin/neofs/bench/training/local.py "${common[@]}" \
    --lookup=false --stat-on-open=true >"combined-$size.jsonl"
done
```

Compare matching epochs using `files_s` and `latency_us.file`. With `stat_on_open` enabled, `latency_us.open` includes checking inode, type and size, and `latency_us.lookup` is `null`. Both paths can prefetch. Compare `sdk_peer_rpcs`, `extent_hits` and `data_blob_reads`. To measure the effect of the SDK cache, repeat both cases with `--cache-extents=false` and save to different files.

### Measure small-file ingest

From the repository root, use [`bench.sh`](../../plugin/neofs/bench/README.md#small-file-ingest) with matching installed SDK and NM builds, local PostgreSQL and core test binaries in `build-release-libcxx-ut` (or pass `--core PATH`). Each run creates a disposable loopback cluster with four AIO ChunkServers. The local-file case needs an additional 64 MiB and 16,384 local inodes.

```bash
set -e
for source in ingest ingest-local; do
  ./plugin/neofs/bench.sh --streams "$source" --shards 2 --threads 4 \
    --files 16384 --bytes 4096 --batch 1024 --range-batch 32 --passes 1 \
    --reopen-cache-pages 4096 --metrics
done
```

Compare [`ingest-files` and `ingest-files-local`](../../plugin/neofs/bench/streams.cc). The first includes callback data generation. The second prepares files before timing and includes opening and reading them during timing. Local pages may be warm. Compare `files_s`, `mib_s`, `create_rpcs` and `syncs`. The `--batch` setting counts files per SDK call. Vary `--ingest-rpc-files` separately to change packing per RPC. Require a successful exit after [owner restart](../../plugin/neofs/bench/run.py) and both `many-sequential` and `many-random-4k` checks.

### Check metadata commits with nm_bench

Build the matching KyteStore SDK with `KyteStore::tree`. From the repository root, run the [NM benchmark](../../plugin/neofs/bench/nm/README.md). The first command exercises the production NM request path with an in-memory storage model. The second starts a disposable loopback cluster with PostgreSQL, CO, MS and three AIO ChunkServers. It requires core test binaries and about 7 GiB free in `TMPDIR` for the smaller example.

```sh
./plugin/neofs/nm_bench.sh --file-mib=2048 --operations=262144 --batch-blocks=256 --verify=524288 --probe-failures=true
./plugin/neofs/nm_bench.sh --local-blob --file-mib=256 --operations=32768 --batch-blocks=256 --verify=65536
```

Check for a successful exit, `"nm_index":"kyte_tree"` and a final `"phase":"verified"`. The first run checks every 4 KiB mapping before and after remount and after the failure probes. Compare `publishes` with `publish_groups` and `syncs` in the timed samples. `ops_per_s` counts block mapping updates. File data preparation and client transport are outside timing. Use the [SDK trial](../../plugin/neofs/bench/README.md#direct-io-trial) to measure application writes.

[Contents](#contents) · [本章中文版](plugin-neofs_CN.md#ch16)

<a id="ch17"></a>

## 17. Upgrade and Compatibility

### Check three kinds of compatibility

| Boundary | Check before changing a running system |
| --- | --- |
| Stored filesystem | The [decoder](../../plugin/neofs/src/format/superblock.cc) expects [superblock 9 and segment 22](../../plugin/neofs/src/format/superblock.h), the supported directory hash and known feature bits. Treat 9/21 and 8/20 volumes as requiring their original compatible builds. No in-place conversion is provided. |
| Volume features | Symbolic links and inode attributes have separate feature bits. Upgrading binaries preserves the recorded bits. An older volume can keep working without the corresponding operations. Unknown bits cause an open failure. |
| Processes and libraries | Use matching CO, MS, CS, Blob SDK and NeoFS packages. Keep NM, native client, FUSE, Java JAR and JNI, and offline tools on the tested revision. [Peer RPC encoding](../../plugin/neofs/src/protocol.cc) and [writable descriptor pins](../../plugin/neofs/src/format/open.h) can change independently of the superblock. |

The storage version, product version and C++ ABI answer different questions. Save the Git revision and package manifests, compiler and C++ runtime, effective configuration, filesystem identity and shard assignments before changing anything. Inspect [format tests](../../plugin/neofs/tests/format_contract.cc) for publication failure and concurrent creation coverage. They do not establish mixed-version rolling upgrade support.

**Read-only open negotiation.** The [SDK](../../plugin/neofs/src/sdk/rpc/inode_client.cc) checks [owner capabilities](../../plugin/neofs/src/protocol.h) before sending a request, including after a redirect. Without `kOpenInfoV1`, `OpenRead` returns `UNSUPPORTED`. Ordinary read-only `OpenFile` can use the previous request format. A mutable mount still requires the file revision. Without either `kReadExtentsV1` or `kReaderTokensV1` the SDK omits layout prefetch. Failure to retain a valid layout only affects caching. A malformed grant can return `OUTCOME_UNKNOWN`. These are wire changes and require no volume conversion.

**Batched requests.** Upgrade the NMs first. If an owner rejects a `StatNode` or reader `CloseFile` batch with `INVALID_ARGUMENT` or `UNSUPPORTED`, the SDK can send individual requests. A lost batch reply does not trigger this fallback. These extensions leave the storage format unchanged. On older NMs the [benchmark collector](../../plugin/neofs/bench/training/nm_metrics.py) uses successful attribute RPCs and close RPCs as single-item counts.

**Reader compatibility.** A prior build can leave durable read pins that remain valid until closed or expired. New ordinary readers lose their pins when the owner restarts. Drain readers as well as writers before switching versions. The [orphan marker](../../plugin/neofs/src/index/lease_record.h) can persist on a zero-link inode. An earlier NM or [offline checker](../../plugin/neofs/src/fsck/namespace.cc) can reject this record even with the same superblock version. Verify downgrade compatibility on a copy before starting older software.

### Maintenance window

1. Test a representative copy first. Keep a verified recovery copy of critical application data and the old packages. Three replicas do not protect against a client deleting a file.
2. Stop new jobs, drain futures and check all flush, sync and close results. Resolve uncertain writes. Unmount clients, stop every NM for the namespace and suspend automatic restarts. Keep the underlying KyteStore services available during [offline checks](#ch15). Record the outcome.
3. For a compatible volume, install the matching set. Confirm the underlying cluster is healthy before starting the NMs against the original namespace. **Do not run `mkfs` during an upgrade.** Verify the original filesystem ID, one ready owner per shard and fresh complete reports before reconnecting clients.
4. Reopen known files and check their lengths and contents. In a disposable directory, create, sync, close, rename, then read from another client. Check pending transactions and error counters. Release jobs gradually and compare latency and capacity with the pre-change sample.

### Migration and rollback

For incompatible formats, keep the original volume on its matching stack. Prepare a separate unused namespace with the target stack. Copy through supported file APIs, verify data and required metadata, then switch consumers after a final quiescent comparison. Explicitly check hard-link identity, symlink targets, sparse ranges, timestamps, modes and extended attributes. A byte copy alone can lose them.

If verification fails, stop the rollout and keep both copies. Restart the previous software only when it can read **all** persisted changes. Once the target has accepted writes, switching traffic back without reconciliation can lose new data. Preserve logs and the latest authoritative copy. Never edit a feature mask, break a lease or remove a Blob to force startup.

[Contents](#contents) · [本章中文版](plugin-neofs_CN.md#ch17)

<a id="ch18"></a>

## 18. Technical Reference

### Terminology

| Term | Meaning in this guide |
| --- | --- |
| CO / MS / CS | KyteStore Coordinator, MetaServer and ChunkServer. They provide membership, Blob metadata and storage. |
| NM / shard | A NeoFS MetaServer process can own several logical metadata partitions. A shard can change owners without changing its ID. |
| RTC | A CS run-to-completion worker executes IO for the partitions assigned to it. This partitioning is independent of NeoFS shards. |
| Inode / extent | Stable file identity inside one filesystem and a mapping for a logical byte range. An inode can have several names. |
| Meta Blob / Data Blob | The former stores metadata including small inline content. The latter stores external records and recovery headers. |
| KyteTree / WAL | Per-shard metadata index and its write-ahead log. A checkpoint records a recoverable state from which later commits can be replayed. |
| Grant / fence | A lease authorizes one owner. The fence distinguishes successive grants so old messages cannot reuse a newer owner's authority. |
| File revision / shard read grant / open pin | A revision validates Linux pages for one inode. A short-lived grant validates SDK mappings and inline bytes for a shard. An open pin keeps the inode alive. Ordinary reader pins live in the owner’s memory. A writer lease authorizes mutation. |
| [`--metadata-ttl-ms`](../../plugin/neofs/bindings/fuse/main.cc) | Private writable mount only. 0–10,000 ms, default 10,000. Zero disables [temporary name and attribute reuse](#ch10). It does not disable the Linux page cache. |
| [`--profile-dispatch`](../../plugin/neofs/bindings/fuse/main.cc) | Default `false`. Set `true` to report [FUSE stage timings](#ch14) at clean unmount. |
| [`--trace-requests`](../../plugin/neofs/bindings/fuse/main.cc) | Default 0. Capture up to 65,536 requests per mount for [kernel and mount timing](#ch14). |
| ACK position | End of the contiguous Data Blob prefix whose mappings are committed. A physical append may already extend beyond it. |

### Status codes and retry decisions

Use the [status definitions](../../include/kytestore/c/status.h) and the [POSIX adapter](../../plugin/neofs/src/adapters/posix/file.cc). The table lists common translations. Individual operations and the Linux kernel can refine the errno. A generic `EIO` alone cannot identify whether a write committed.

| SDK result | Typical errno | First action |
| --- | --- | --- |
| `NOT_FOUND` / `ALREADY_EXISTS` | `ENOENT` / `EEXIST` | Check both names after a lost rename response. |
| `BUSY` / `CONFLICT` | `EBUSY` / `EAGAIN` | Check queue depth, competing writers and the observed grant. Retry only a known rejection. |
| `CLOSED` | `ESTALE` | Discard the stale handle. For reads, [reopen and verify the inode and content version](#ch12) before resuming. |
| `UNAVAILABLE` / `IO_TIMEOUT` | `EHOSTUNREACH` / `ETIMEDOUT` | Check ownership. Retry safe reads within a deadline. Reconcile mutations. |
| `OUTCOME_UNKNOWN` | `EIO` | Stop dependent mutations and [recover the writer](#ch12) if necessary. |
| `REQUEST_TOO_LARGE` / `UNSUPPORTED` | `EFBIG` / `EOPNOTSUPP` | Check [limits and alternatives](#ch03) before changing the operation. |
| `NO_SPACE` / `METADATA_LIMIT_EXCEEDED` | `ENOSPC` | Check metadata limits and actual CS free space separately. |
| `CORRUPTION` / `CRC_FAILED` | `EIO` | Save the operation, path, IDs and logs. Follow [offline checks](#ch15). |

### CLI, public contracts and tests

| Task | Reference | Evidence |
| --- | --- | --- |
| Format or start NM | [Commands](#ch07) · [registered options](../../plugin/neofs/src/server/registration.h) | [Configuration](../../plugin/neofs/tests/config_contract.py) · [format](../../plugin/neofs/tests/format_contract.cc) |
| Native file and batch APIs | [C++](../../plugin/neofs/include/neofs/sdk/client.h) · [C](../../plugin/neofs/include/neofs/c/sdk.h) · [options](../../plugin/neofs/include/neofs/sdk/options.h) | [Contracts](../../plugin/neofs/tests/sdk/filesystem_contract.cc) · [async writes](../../plugin/neofs/tests/sdk/async_write.cc) |
| Read-only open and first read | [`OpenRead`](../../plugin/neofs/include/neofs/sdk/client.h) · [attributes](../../plugin/neofs/include/neofs/sdk/attributes.h) · [layout](../../plugin/neofs/src/format/open_layout.h) | [Owner protocol](../../plugin/neofs/tests/service.cc) · [cache validity](../../plugin/neofs/tests/sdk/tokens.cc) · [first-read checks](../../plugin/neofs/tests/integration/tokens.cc) |
| HDFS streams and applications | [C++](../../plugin/neofs/include/neofs/hdfs/filesystem.h) · [C](../../plugin/neofs/include/neofs/c/hdfs.h) · [Java](../../plugin/neofs/bindings/java/README.md) | [HDFS](../../plugin/neofs/tests/hdfs) · [ecosystem tests](../../plugin/neofs/tests/ecosystem) |
| Mount and recover | [Linux mount](#ch10) · [writer policy](../../plugin/neofs/src/adapters/posix/writers.h) | [Writer tests](../../plugin/neofs/tests/fuse/writers.py) · [handoff](../../plugin/neofs/tests/chaos/fuse_coherence.py) |
| FUSE metadata and release | [Mount options](../../plugin/neofs/bindings/fuse/main.cc) · [name cache](../../plugin/neofs/bindings/fuse/lookup_cache.h) · [release queue](../../plugin/neofs/src/sdk/lease/reader_releases.h) | [Metadata races](../../plugin/neofs/tests/fuse/metadata_races.py) · [RPC accounting](../../plugin/neofs/tests/training_metrics.py) |
| Metrics and checks | [NM](../../plugin/neofs/src/server/telemetry.cc) · [SDK](../../plugin/neofs/src/sdk/metrics.cc) · [doctor and fsck](#ch15) | [Metrics](../../plugin/neofs/tests/telemetry.cc) · [consistency](../../plugin/neofs/tests/fsck.cc) |
| Benchmarks | [neofs_fio](../../plugin/neofs/bench/README.md) · [neofs_training](../../plugin/neofs/bench/training/main.cc) · [nm_bench](../../plugin/neofs/bench/nm/README.md) | [File IO](../../plugin/neofs/tests/bench_contract.py) · [Training](../../plugin/neofs/tests/bench/training.cc) · [NM](../../plugin/neofs/tests/nm_bench_contract.py) |

For component builds, cluster tests and fault-injection commands, see the [developer reference](../../plugin/neofs/README.md#validation). Run disruptive tests only in a disposable environment. Return to the [guide index](README.md).

[Contents](#contents) · [本章中文版](plugin-neofs_CN.md#ch18)
