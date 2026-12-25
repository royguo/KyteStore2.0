# NeoFS architecture and operations guide

NeoFS stores a filesystem in one existing [Blob namespace](blob-namespaces.md). It provides a native C++ client, a C ABI, an optional [Java SDK](#use-the-java-sdk) and [HDFS-style adapters](../../plugin/neofs/README.md#hdfs-adapter). Linux applications can also use the optional [FUSE mount](#mount-neofs-on-linux). One NeoFS MetaServer (NM) can manage several logical shards. The KyteStore MetaServer (MS) still manages Blobs and the leases used to publish shard heads.

Platform engineers can use the deployment and recovery procedures to operate a cluster. Application teams can start with a working namespace, choose a client and check their workload against the consistency guarantees.

| Task | Where to start |
| --- | --- |
| Plan placement and fault tolerance | [Architecture](#architecture) · [KyteTree and WAL](#how-each-shard-stores-metadata) · [Cluster configuration](#configure-the-cluster) |
| Bring a filesystem online | [Format and start](#start-a-filesystem) · [Multiple owners](#deploy-multiple-nms) · [Directory width](#choose-a-directory-width) |
| Run an existing application | [Linux mount](#mount-neofs-on-linux) · [Application compatibility](#application-compatibility) · [Java](#use-the-java-sdk) · [HDFS](#use-the-hdfs-adapter) |
| Publish and consume data | [Visibility](#page-cache-and-visibility) · [Training datasets](#training-datasets-and-checkpoints) · [Writer recovery](#recover-a-writer) |
| Measure performance | [Run neofs_fio](#compare-native-and-mounted-io) · [Five-node FUSE results](#exclusive-writers-on-five-nodes) · [Two-node baseline](#earlier-shared-writers-on-two-nodes) · [Metadata benchmarks](#check-metadata-commits-with-nm_bench) |
| Operate and troubleshoot | [Space](#check-filesystem-space) · [Health and ownership](#check-nm-ownership-and-reporting) · [Offline verification](#check-published-metadata-and-file-data-offline) · [Diagnostics](#diagnose-throughput-and-recovery) |

## Architecture

![NeoFS SDKs read and write Data Blobs directly on ChunkServers. Each NM coordinates its shards and persists inodes, extent mappings, the journal and writer tokens in Meta Blobs. Reader tokens stay in memory.](images/neofs-plugin-architecture.png)

The diagram illustrates [erasure coding (EC) in KyteStore](../design/sdk.md#redundancy-at-blob-creation). Each stripe has K data fragments and P parity fragments on separate ChunkServers. The current NeoFS plugin requires three replicas for both Meta Blobs and Data Blobs.

* **Client processes.** Each process can run its own NeoFS SDK with independent file handles and an extent cache. The HDFS adapter (`neofs::sdk::hdfs::FileSystem` or `neofs_hdfs_*`) and POSIX operations such as `OpenFile`, `PRead` and `PWrite` share the native client within that process.
* **Shard owners.** Each shard has one active NM. Every SDK discovers shard owners through CO and can send peer RPCs to any of them. Each NM serializes metadata changes independently for each shard, manages open handles and publishes shard heads under MS leases. Each client process and NM uses its own KyteStore Blob SDK.
* **Storage.** Meta Blobs hold directory entries, inodes and extent indexes. A small file can reside inline in metadata (up to 1 KiB by default). Each external extent maps a logical file range to a Data Blob ID, offset and length. The NeoFS SDK uses its Blob SDK to read and append external data directly on CS. It sends the resulting extent descriptors to the shard owner. The NM serializes metadata changes, commits the journal to Meta Blobs and enforces writer exclusion. Durable writer tokens survive an NM restart. Reader tokens used for extent caching live in memory and depend on the current owner and metadata revision.
* **Reads and maintenance.** With a valid cached extent and reader token, the SDK can read the Data Blob directly. Otherwise it asks NM for the mapping or inline bytes. Rename changes metadata without copying external file contents. NM reclaims obsolete space in both kinds of Blob.

### From a system call to storage

The Linux mount embeds a NeoFS SDK. A page miss crosses the local FUSE boundary. The mount process then talks to the same owners and ChunkServers as a native program. It does not require a separate network gateway. The diagram below follows an external file on a regular read/write mount.

```mermaid
sequenceDiagram
    participant A as Application
    participant K as Linux page cache
    participant F as neofs_mount + NeoFS SDK
    participant N as Shard owner (NM)
    participant C as ChunkServers
    A->>K: pread or mapped access
    alt Page already present
        K-->>A: Copy into a read buffer or map the page
    else Page absent
        K->>F: FUSE READ
        F->>N: Resolve the file range
        N-->>F: Extent locations
        F->>C: Read Data Blob ranges
        C-->>F: External data
        F-->>K: Fill pages
        K-->>A: Complete read or resume instruction
    end
    A->>K: Positioned write
    K->>F: FUSE WRITE
    F->>C: Append new bytes to a Data Blob
    C-->>F: Append result
    F->>F: Publish Blob length through KyteStore MS
    F->>N: Publish the extent changes
    N->>C: Commit the shard journal in a Meta Blob
    N-->>F: Shared write confirmed
    F-->>K: Complete write
    K-->>A: Return byte count
```

A mapping can avoid a system call and a copy on a resident page. A first touch can fault, trigger readahead and fetch more bytes than the application uses. A native SDK extent hit skips the mapping request but still fetches external file data. These are two distinct caches.

## How each shard stores metadata

Each active shard has one [KyteTree](../../src/core/kytetree/README.md). The NM runs it on the shard's FIFO queue in the Blob SDK runtime. A single tree holds names, inodes, extents, Data Blob references, durable writer state and usage counters. The SDK's extent cache is private to the client. Increasing the NM page budget helps repeated metadata lookups. It does not increase the client's cache.

The [NM storage adapter](../../plugin/neofs/src/storage/tree/index.cc) maps logical pages to base pages and newer deltas in Meta Blobs. Reads combine the base with applicable changes. The owner keeps hot pages in memory and can reload persisted pages on demand. External file contents stay in Data Blobs.

### Commit and restart

The [shard queue](../../plugin/neofs/src/server/group.h) takes compatible requests already waiting when the owner starts a group. Deferred publications from distinct Data Blob streams can share a commit. Only one publication per stream enters a group so the sender can retry its last receipt. Each operation sees preceding successful edits in FIFO order. Rejected edits contribute no changes.

```mermaid
sequenceDiagram
    participant Q as NM shard queue
    participant T as KyteTree
    participant W as WAL writer
    participant B as Meta Blob
    participant M as KyteStore MS
    Q->>T: Prepare group A after Data Blob receipts
    T-->>Q: Private root and one encoded frame
    Q->>W: Post frame A on the shared runtime
    par One WAL in flight
        W->>B: Append A and sync the head
    and Optional work on the FIFO
        Q->>Q: Stage compatible requests for B against the private root
    end
    alt Sync confirmed and ownership valid
        B-->>W: Durable prefix
        W->>T: Publish root A
        W-->>Q: Complete A and continue with B
    else Storage outcome unknown
        W-->>Q: Discard B and withhold success for A and B
        Q->>M: Resolve the authoritative shard head during recovery
        Q->>T: Reopen the checkpoint and replay the durable suffix
    end
```

[One commit](../../plugin/neofs/src/storage/commit.cc) keeps extent changes, live-byte accounting and the stream's acknowledged end offset together. The publication acknowledgement can arrive after the foreground [data append](#publish-writes-and-recover-a-tail). Use a successful `FSync`, `FDataSync` or `CloseFile` as the writer's publication barrier. If a reply is lost, check the recovered state before repeating a mutation.

The [WAL writer](../../plugin/neofs/src/server/wal.cc) runs on the existing runtime. It starts as soon as a group is ready. During the write the owner may prepare one following group of confirmed publications. A read, lease change, maintenance job or transaction ends this overlap. A failed WAL discards dependent work. The published WAL prefix and independently recoverable Data Blob tails determine which writes survive a restart. If the MS lease for a shard expires, the former owner stops serving that shard.

All shards on an NM share an [admission budget](../../plugin/neofs/src/server/wal_budget.h) of 1/64 of the effective NM memory. At 2 cores and 4 GiB this reserves up to 64 MiB of estimated publication work. An overloaded caller parks before acquiring the shard lock. Check the derived settings `wal-queue-bytes` and `wal-group-blocks`, then compare `nm_wal_queue_peak_bytes` and `nm_wal_queue_waits` with the request rate.

Under WAL or memory pressure the shard writes a checkpoint. It synchronizes the page segments and replacement head before [publishing the head](../../plugin/neofs/src/storage/tree/store.cc) under its MS lease. Only a published head authorizes reclamation. On takeover, the new owner validates the previous committed prefix and rebuilds its indexes before serving the shard. Never delete segments by age. A current checkpoint may still reference older pages.

## Configure the cluster

### Size the deployment

| Role | Placement | What to budget and verify |
| --- | --- | --- |
| Coordinator (CO) and MetaServer (MS) | Use the same persistent MetaStore and cluster ID. Advertise private addresses reachable from all participants. | Health of the database, leases, discovery and registration. Failure here affects more than one filesystem. |
| ChunkServer (CS) | One process per disk. Provide at least three eligible placements on independent hosts for production. | Allow for three copies, storage metadata, new versions awaiting publication and space awaiting GC. Measure per-disk utilization. |
| NeoFS MetaServer (NM) | One preferred owner per logical shard. An NM can own multiple shards. Place spare capacity on other NMs for takeover. | Start with 2 GiB per budgeted CPU as a sizing example. Monitor WAL queueing, page reads, ownership and recovery time. |
| Application hosts | Install the matching SDK or run a mount per host. Use a private network with bidirectional peer connectivity. | Reserve separate memory for the application, its loader workers and the Linux page cache. SDK budgets cover managed allocations. |

```mermaid
flowchart TB
  subgraph Clients["Application hosts"]
    N1["Native and Java clients"]
    N2["Linux processes · FUSE mount"]
  end
  subgraph Control["Shared KyteStore services"]
    CO["CO · discovery and ownership"]
    MS["MS · Blob catalog and leases"]
    DB[("Persistent MetaStore")]
    CO --> DB
    MS --> DB
  end
  subgraph Owners["NeoFS namespace 10 · six logical shards"]
    A["NM 0 · shards 0 and 3"]
    B["NM 1 · shards 1 and 4"]
    D["NM 2 · shards 2 and 5"]
  end
  subgraph Disks["Three independent storage hosts"]
    R1[("CS 1 · RTC workers")]
    R2[("CS 2 · RTC workers")]
    R3[("CS 3 · RTC workers")]
  end
  Clients -. discovery .-> CO
  Clients -->|Names, tokens, extents| Owners
  Owners -. ownership grants .-> MS
  Clients ==>|Data Blobs| Disks
  Owners -->|Meta Blobs and recovery| Disks
```

For a first deployment, run the following sequence. On an existing KyteStore cluster, skip schema and disk initialization. Check health and proceed directly to **Register the namespace**. The example uses TCP, Coordinator port 9000 and namespace 10 throughout. Run services in separate terminals or supervise each with a service manager.

### Build and install

Use the [Linux build prerequisites](../design/build.md#prepare-a-linux-build), Boost headers and a matching C++ runtime. Linux mounts also require `pkg-config`, `libfuse3-dev` and `fuse3` on Debian or Ubuntu. Build on a development host as a regular user.

```sh
./build.sh
./build_plugins.sh --plugin neofs --with-fuse
export PATH="$PWD/output/release/server/bin:$PWD/output/release/server/tools:$PWD/output/neofs/bin:$PATH"
```

Deploy matching binaries and SDK libraries together. Preserve the relative paths below when moving an output tree. Use the [Java build](#use-the-java-sdk) for Hadoop applications. Native SDK clients and the benchmark do not link libfuse3.

```text
output/
├── release/
│   ├── server/       bin/ and tools/ for KyteStore
│   └── sdk/          matching Blob shared libraries and headers
└── neofs/
    ├── bin/          neofs_metaserver, neofs_fsck, neofs_doctor, neofs_fio
    │                 neofs_mount when built with --with-fuse
    ├── include/      public SDK headers
    └── lib/          NeoFS libraries and CMake package
```

### Bring up the storage services

Use the same [MetaStore settings](../design/metastore.md) on CO and MS. For PostgreSQL, supply the password through the service's secret configuration. Use a database prepared for KyteStore with schema creation privileges for initialization. Replace the example addresses with reachable addresses. Keep the physical cluster ID stable across restarts.

```sh
export KYTE_METASTORE_BACKEND=postgres
export KYTE_PG_HOST=10.0.0.9 KYTE_PG_DATABASE=kytestore KYTE_PG_USER=kytestore
export KYTE_COORDINATOR_CLUSTER_ID=7401 KYTE_COORDINATOR_ENDPOINTS=10.0.0.10:9000
kytestore_coordinator schema apply
kytestore_coordinator serve --listen=10.0.0.10 --port=9000
```

After `Coordinator membership ready`, run the following on the MS host with those environment settings. Check for `MetaServer bound cluster_id=`.

```sh
kytestore_metaserver schema apply --coordinator-endpoints="$KYTE_COORDINATOR_ENDPOINTS"
kytestore_metaserver serve --listen=10.0.0.10 --port=9800 --coordinator-endpoints="$KYTE_COORDINATOR_ENDPOINTS"
```

For a **fresh** SPDK AIO installation, repeat the next step on three storage hosts with distinct `CS_IP` values and separate data disks. Use a persistent filesystem supporting direct IO. Confirm the disk is mounted at the chosen path. Set the size to fit the disk. The example creates a 32 GiB image. `--format-spdk` initializes that image exactly once.

```sh
export KYTE_COORDINATOR_ENDPOINTS=10.0.0.10:9000
export CS_IP=10.0.0.21
export KYTE_DISK_DATA_DIR=/srv/kyte/data KYTE_DISK_META_DIR=/srv/kyte/meta KYTE_NODE_CONFIG_DIR=/srv/kyte/node
mkdir -p "$KYTE_DISK_DATA_DIR" "$KYTE_DISK_META_DIR" "$KYTE_NODE_CONFIG_DIR"
test ! -e "$KYTE_DISK_DATA_DIR/device.img" || exit 1
fallocate -l 32G "$KYTE_DISK_DATA_DIR/device.img" || exit 1
kytestore_chunkserver 19000 --coordinator-endpoints="$KYTE_COORDINATOR_ENDPOINTS" \
  --listen-address="$CS_IP" --advertise-address="$CS_IP" --admin-port=19001 --format-spdk
```

Wait for `registered node=` on each CS. Check locally with `chunk_tools status --admin 127.0.0.1:19001` and verify placement in the [cluster console](cluster-admin.md). Keep the same directories and omit `--format-spdk` on every restart. The [single-node storage tutorial](../design/quickstart.md) explains the underlying disk layout. A single disk alone cannot provide three independent placements.

### Register the namespace

Choose an unused ID and name, then run this once from an operator host. Record the association between the cluster, namespace ID and superblock ID. Namespace boundaries separate catalogs. Restrict network and host access to trusted participants.

```sh
export KYTE_COORDINATOR_ENDPOINTS=10.0.0.10:9000
blob_tool namespace-create --namespace-id 10 --name neofs --description "Training and analytics"
blob_tool list --namespace-id 10
```

On an existing namespace, verify its purpose before proceeding. Never run a destructive Blob command on NeoFS-managed names. Use a separate namespace for performance testing.

## Start a filesystem

Start Coordinator (CO), MS and enough eligible ChunkServers (CS) for three replicas. Use a new, dedicated namespace. The example below uses namespace 10 and a CO on the same host, port 9000. For the multi-host example above use `--coordinator=10.0.0.10:9000` and the node’s own reachable `--ip`. Reserve the `neofs.superblock.` and `neofs.shard.` Blob prefixes for this filesystem. Cleanup may unlink unreachable segments under these prefixes.

Use the [installed NeoFS package](#build-and-install). A native-only installation can omit `--with-fuse`.

The plugin driver needs Boost headers (`libboost-dev` on Ubuntu). It initializes the pinned Folly submodule and tests the server and SDK. Folly is linked into the server. Installed SDK consumers need no Folly headers. The optional `--with-sdsl-test` checks an experimental read-only page index without changing the deployed format.

Format the unused namespace once. Check the printed `NeoFS superblock` ID, namespace and shard count before starting any owners.

```sh
output/neofs/bin/neofs_metaserver mkfs --coordinator=127.0.0.1:9000 --namespace=10 --shards=1 --cpus=4 --memory-mib=1024
```

Start the owner and wait for `NeoFS ready namespace=10 shard=0/1`. For restarts, run this command again without formatting. On a multi-shard owner, wait for each expected shard to report ready before sending a workload. The metrics endpoint can respond while the NM is still recovering its shards.

```sh
output/neofs/bin/neofs_metaserver --coordinator=127.0.0.1:9000 --namespace=10 --shard=0 --cpus=4 --memory-mib=1024
```

Start with `--cpus` and `--memory-mib`. Use `--max-inflight-rpcs` only to override the shared limit on physical ChunkServer RPCs. Run with `--dump-config=json` to inspect the derived plan offline. An NM with two effective cores and 1 GiB uses two Blob workers, up to 64 physical RPCs and up to 16 simultaneous Peer exchanges. It allows 17 outbound sockets per participant. See [connection limits](../../plugin/neofs/README.md#connection-limits) for the separate socket settings. Inspect client settings with `GetClientStats().settings.connections` in C++ or `getConnectionSettings()` in Java.

In another terminal, build the [external C++ example](../../plugin/neofs/examples/list.cc) against the installed package and list the root.

```sh
plugin/neofs/examples/list.sh 127.0.0.1:9000 127.0.0.1 10 2 128 1
```

Arguments are CO endpoint, local peer IPv4, namespace ID, SDK CPU cores, memory in MiB and an optional expected shard count. An empty root prints no entries. Each returned row contains inode, type, size and name. Iterate until the cursor is empty, including when a single page has no entries. Listing follows shard and name hash order.

### Deploy multiple NMs

Choose the [logical shard count at format time](../../plugin/neofs/README.md#filesystem-initialization). For a fresh six-shard filesystem on three NMs, use `--shards=6` at format time. Start one process on each host with a distinct `--nm-id`, from 0 through 2, and the same `--nm-count=3`. For example, run the following on the first host with reachable CO and local peer addresses.

```sh
output/neofs/bin/neofs_metaserver --coordinator=10.0.0.10:9000 --namespace=10 --ip=10.0.0.11 --nm-id=0 --nm-count=3 --cpus=4 --memory-mib=1024
```

| NM ID | Preferred shards | If NM 0 is offline |
| --- | --- | --- |
| 0 | 0, 3 | Unavailable until takeover |
| 1 | 1, 4 | Also serves 0 |
| 2 | 2, 5 | Also serves 3 |

For a custom mapping, use `--shard=0,3` in place of both NM flags. Set `--takeover=off` on any NM that must only serve its preferred shards. A full deployment covers every shard exactly once. CO rejects overlapping preferred claims. Allow TCP between peers on a trusted private network. Upgrade CO, the Blob SDK, NMs and NeoFS clients together. All must understand position updates and the new peer request format. Drain the old group before switching. Existing superblocks, directories and file contents keep their layout.

Wait for a `NeoFS ready` line per preferred shard. Check `peer`, `role` and `fence`. The SDK and NMs compute temporary owners from the same CO snapshot. After CO drops a missing peer or records its withdrawal from a shard, an eligible survivor waits three seconds before attempting recovery. It can serve only after obtaining an exclusive MS grant, recovering the journal and Data Blob tails, checking its assignment and publishing the new fence in CO. A `mount deferred` message with a busy lease is expected while the old grant remains valid. Requests can fail during this interval. Retry reads after recovery and reconcile any mutation with an unknown outcome. Restart the failed NM with its original settings for automatic handback. Never force-delete a lease or reformat during recovery.

### Retry reads during takeover

The SDK uses the routing snapshot refreshed by its background heartbeat. It briefly retries a route miss or a pre-execution Peer rejection. A known vacancy or a reply from a retired grant returns `UNAVAILABLE`. The SDK discards stale prefetch data and preserves the application cursor on a failed refill.

Use one retry policy at the application boundary. For side-effect-free reads, retry the same range with jittered backoff until your deadline. Preserve the read-only handle if the file could be replaced. On `BUSY`, reduce concurrency. Check individual batch results before resubmitting. Java exposes these statuses through `NeoIOException.getStatus()`. Never replay a write or a failed writer flush as a read. See the [takeover test](../../plugin/neofs/README.md#read-availability-during-takeover) for a reproducible comparison.

### Recover an isolated shard

A `NeoFS shard isolated` message identifies the namespace, shard, peer, fence, reason and status. A single lost grant, failed journal recovery or corrupt checkpoint can leave the NM running. Operations on other shards can continue. Requests that depend on the failed shard can return `UNAVAILABLE`. If shard zero is isolated, cross-shard decisions and global capacity reporting can also be unavailable.

1. Run [the online check](#check-nm-ownership-and-reporting) and compare the isolated IDs with the NM log. Check MS renewal, storage and checkpoint errors for the reported fence.
2. Preserve the logs and resolve the fault. For suspected corruption, [check the filesystem offline](#check-published-metadata-and-file-data-offline) before resuming writes. Never delete a Blob or force a lease release to clear isolation.
3. Restart the affected NM with its original placement. Expect a brief interruption to its other shards. Verify a new peer, a higher fence for the recovered shard and complete reporting before resuming dependent operations. Check the recovered state of any mutation that returned `OUTCOME_UNKNOWN` before deciding whether to retry.

Check the substitute NM for a `NeoFS ready` line with `role=takeover`. The original process can still report the shard as isolated. Check `missing` and `overlapping` across all NMs to distinguish an uncovered shard from one being served by a backup. A `NeoFS position pending` message means the NM will retry the update to CO. Without a fresh assignment and an eligible NM the shard remains unavailable.

The same NM registration cannot remount an isolated shard. Restarting the preferred NM triggers automatic handback. The temporary owner drains its in-flight operations before releasing its MS grant. Confirm `role=preferred` with a higher fence. Clients refresh through their existing Peer heartbeat. Until they observe the change, cached reads remain subject to the Reader Token freshness window. After refresh, old Extent mappings and old Data Blob publications cannot be reused under the new fence.

A failed shared renewal RPC, a lost CO registration, an unclassified terminal failure or loss of all healthy shards stops the process.

### Choose a directory width

A new directory defaults to the number of distinct NMs in the SDK's cached CO membership at creation. This includes missing parents created by `MkdirAll`. A directory created during an outage may therefore stay narrower after recovery. The root always spans all logical shards. Use `GetDirectoryShards` to inspect the fixed placement.

For many temporary files, interleave the preferred shard IDs as above and choose a formatted shard count divisible by the planned NM count. Then a default-width directory reaches every NM while all preferred owners are present. To override the width, use `client.MkdirAll("/job/staging", {.stripe_count = 6})` in C++, `neofs_mkdir_all(c, "/job/staging", 6)` in C or `fs.mkdirs(new Path("/job/staging"), 6)` on Java `NeoFileSystem`. A width of 1 keeps entries on one shard. Repeating an idempotent mkdir leaves the existing placement intact.

## Mount NeoFS on Linux

Use a running, already formatted NeoFS filesystem. The mount never runs `mkfs`. Build against the matching Blob SDK with pkg-config and libfuse3 development headers (3.10 or later). On Debian or Ubuntu install `pkg-config`, `libfuse3-dev` and `fuse3`. Check that the mounting user can access `/dev/fuse` and run `fusermount3`. Containers must also permit FUSE mounts.

From the repository root, start the mount in the foreground using the [example namespace](#start-a-filesystem). Choose an empty directory owned by the mounting user. For a remote cluster, replace the Coordinator address and add `--ip` with the client's reachable IPv4 address.

```sh
./build_plugins.sh --plugin neofs --with-fuse
mkdir -p "$HOME/neofs"
output/neofs/bin/neofs_mount --coordinator=127.0.0.1:9000 --namespace=10 \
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

Expect two lines, `NeoFS` and `append`. On volumes formatted before symbolic links were added, read `"$work/saved"` directly and omit the link commands. Unmounting stops the foreground client. To check persistence, keep the sample until after a second mount. If mounting fails with `Operation not permitted`, check the host's mount policy. The presence of `/dev/fuse` alone is insufficient.

| Operation | Behavior |
| --- | --- |
| Directory and file names | `mkdir` inherits the SDK's shard placement. `rmdir` removes only empty directories. Unlink and rename preserve open descriptors. Hard links share the same data, owner, attributes and locks. |
| Symbolic links | `ln -s`, `lstat` and `readlink` preserve the target bytes. The kernel resolves relative and absolute paths, reports dangling links as `ENOENT` on open and detects cycles. Moving or removing the link leaves its target intact. |
| Advisory locks | BSD `flock` and POSIX `F_GETLK`, `F_SETLK`, `F_SETLKW` arbitrate across mounts. The families are independent. Nonblocking conflict returns `EAGAIN`. |
| Rename and move | A single SDK rename publishes the move, including across shards. Linux `RENAME_NOREPLACE` refuses an existing target. A directory can replace an empty directory, including a striped destination. An occupied destination returns `ENOTEMPTY`. Exchange and whiteout return `EOPNOTSUPP`. |
| File IO | Positioned IO, append, truncate, `copy_file_range`, sparse `SEEK_DATA` and `SEEK_HOLE`, file and directory sync. Range copies can return short after 256 KiB. Advance by the returned count until EOF or completion. |
| Attributes | Linux checks mode bits. `chmod`, `chown` and explicit `utimensat` are persistent. Timestamps use milliseconds. The inode owner supplies the time for `UTIME_NOW`. Reads leave atime unchanged. A striped directory aggregates activity across reachable stripes. |
| Extended attributes | Binary `user.*` names and values with create, replace, list and remove. The 4 KiB bound includes all names, values and fixed fields for one inode. Oversize values return `E2BIG`. Exhausting the aggregate space returns `ENOSPC`. |
| Allocation | `fallocate` can extend a sparse file, zero a range or punch a hole with `KEEP_SIZE`. Partial edge blocks retain neighboring bytes. There is no physical space reservation. Insert and collapse return `EOPNOTSUPP`. |
| Special files | Linux can use a FIFO or Unix socket on one mount. Other mounts see the inode. The data channel stays on the local machine. Device nodes are metadata only. |
| Space | `df` shows the soft logical capacity and estimated headroom in 4 KiB units. No configured limit yields zero block counts. Incomplete or stale reports return an error. The SDK may reuse complete reports for up to 30 seconds. |

### Mount permissions and compatibility

By default only the mounting user can access the mount. Linux applies `default_permissions`, `nosuid` and `nodev`. To share a mount between trusted local users, use `--allow-other=true` on a host whose FUSE policy permits this. Use consistent numeric UIDs and GIDs on all clients. This option requires a volume with inode attributes. Native SDK access does not enforce Linux ownership. Use a trusted namespace. An absolute link can point outside the mount.

Upgrade the NM, SDK, mount and offline tools together. New volumes record symbolic links and inode attributes as separate superblock features. Older software rejects unknown features. Existing volumes keep their original format. Volumes without inode attributes retain the original owner-only behavior and reject the new attribute edits, special files and advisory locks. No mount or restart rewrites a superblock.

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

### Page cache and visibility

The default mount supports shared read-only, shared writable and private mappings. Linux manages file pages outside the SDK memory budget. On a page miss both read-only and read/write descriptors use the SDK's bounded asynchronous read queue. The kernel sends ordinary writes to the mount with FUSE writeback caching disabled. The SDK can still [publish aligned writes in the background](#writers-on-a-mutable-mount). Independent inodes can publish concurrently on the existing SDK workers.

The SDK caches extent maps by default. On a mutable reopen the mount drains pending reads of that inode and invalidates the SDK mappings for its open handles, including hard links. This prevents another handle from refilling invalidated Linux pages from an old mapping. For diagnostics, `--cache-extents=false` makes each SDK read consult the owner. This flag leaves the Linux page cache enabled.

| Operation | What the application can rely on |
| --- | --- |
| Write, then read on the same mount | A successful write is visible through other handles and shared mappings of the same inode. Order overlapping IO. A large write can span several 256 KiB requests. |
| Write through a mapping | Use `MAP_SHARED` on an `O_RDWR` descriptor. Call `msync(MS_SYNC)` and `fsync` and check both results before publication. A dirty page writes back at its mapped offset, even with `O_APPEND`. `MAP_PRIVATE` changes stay private. |
| Publish to a different mount | Check the results of writes and of `close`, `fsync` or `fdatasync`. After a successful barrier, open the file on the other mount to see the published bytes and length. Check every result, including close after a failed write. |
| Existing FD or mapping on a different mount | Reopen and remap before consuming a new version. An old mapping has neither a live-update guarantee nor snapshot isolation. Concurrent truncate can raise `SIGBUS` on a later page fault beyond EOF. |
| Replace by rename | Existing descriptions and mappings keep the old inode. An open by name after replacement resolves the new inode. A racing lookup can fail with `ESTALE`. |
| NM unavailable or changing owners | A new open must reach the owner and can fail. Retry the open after recovery. Never treat an IO error as EOF or replay an uncertain write blindly. |

The default mount revalidates names and attributes without a TTL. On a read-only open, the NM returns a revision with the handle. The mount permits page reuse only for the same inode with a matching revision. A change of metadata head, an uncovered change history or a different file revision forces a cold open. A hot in-range read needs no extra version RPC. Upgrade NM processes before deploying the new mount. Older NMs can reject the revision request. The open revision is transient and adds no persistent revision field.

On unmount, `cache_reuse` counts opens allowed to keep pages and `cache_cold` counts opens requiring fresh pages. These are open decisions, independent of page residency. `fuse_reads` and `fuse_read_bytes` count kernel read requests and requested bytes including readahead and page faults. Compare `owner_reads` and `extent_hits` with `fuse_reads` to distinguish owner lookups from SDK mapping hits. `read_peak` and `write_peak` are high-water marks against `read_limit` and `write_limit`. Check queue rejections, grouped reads, publishes and syncs alongside these counts.

### Training datasets and checkpoints

Read an existing NumPy dataset with `np.load(path, mmap_mode="r")` or use `torch.load(path, mmap=True, weights_only=True)` for a PyTorch checkpoint. On new volumes two Gloo ranks can use a common file rendezvous via their respective mounts. Use a fresh path for each job. To publish a checkpoint, sync and close a temporary file, check both results, rename it and sync the parent directory. Reopen the published name on each consumer.

For a dataset that all publishers leave unchanged, `--immutable-dataset=true` optionally forces a read-only mount, allows unconditional page reuse and lets Linux reuse names and attributes for up to 60 seconds. On kernels supporting `readdirplus`, directory scans supply names, types and attributes together. This optimization opts out of close-to-open revalidation. Keep the default for changing files.

For implementation limits and commands to run the two-mount tests, see [POSIX compatibility](../../plugin/neofs/README.md#posix-compatibility) and the [plugin test scripts](../../plugin/neofs/README.md).

## Application compatibility

Use the mount for applications that open Linux paths. A native client gives the application direct control over asynchronous IO, ingest and writer modes. For Java jobs that use streams and directory operations, see [Use the Java SDK](#use-the-java-sdk).

| Workload | Access pattern | Evidence and limits |
| --- | --- | --- |
| PyTorch DataLoader | Give each worker its own read-only descriptor. Keep a file open across samples. | PyTorch 2.9.1 CPU tests used ImageFolder, symlinks, 0, 2 and 4 workers, two epochs, NumPy mappings and mapped PyTorch checkpoints. |
| Distributed Checkpoint | Assign separate files to each rank. Publish the checkpoint after all ranks have finished. | Two Gloo ranks saved and reloaded two checkpoints across independent mounts. Use a fresh rendezvous path. GPU communication and multi-host training require separate validation. |
| Safetensors and vLLM | Mount a versioned model directory. Start with the mapped loader. Test eager loading if spare memory permits. | A four-shard fixture verifies concurrent slices and full tensors against known values. It covers weight-file access. Model initialization, CUDA transfers, GPU Direct Storage and inference remain unverified. |
| NumPy and mapped datasets | Use read-only mappings for immutable arrays. Close and remap to switch versions. | Linux can serve repeated touches from memory. A first fault can block on remote IO. Truncating a mapped file can cause `SIGBUS`. |
| Hugging Face datasets and models | Stage a complete snapshot, including link targets. Give consumers a stable directory. | Symlinks, replacement, exclusive creation and FileLock have mount tests. Test the actual downloader, cache eviction and locking policy before sharing a mutable repository. |
| Spark, Flink, Iceberg and Paimon | Use the [Java SDK](#use-the-java-sdk) with an application adapter. | The mount exposes Linux paths. Validate the stream, commit, retry and recovery behavior of the framework versions in use. |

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

## Use the HDFS adapter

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

On success, `GetFileStatus` returns a path like `neofs://<cluster>-<namespace>-<filesystem>/job-42/part-00000`. `GetHomeDirectory` returns that filesystem's root. `GetVisibleLength` reports the open file's length even after rename. `GetUsed("/job-42", bytes)` sums file lengths by name. Use `GetStatus` for the filesystem soft limit and estimated logical usage. See [Check filesystem space](#check-filesystem-space) for replicated storage estimates. See the [HDFS path and stream contracts](../../plugin/neofs/README.md#paths-and-logical-usage) for URI escaping, C result buffers and retries.

## Check filesystem space

For a 1 TiB soft capacity, add `--capacity-bytes=1099511627776` to the initial `mkfs` command. Omit it for unlimited space. The target is fixed at creation. Above the target `GetStatus` reports zero remaining bytes and writes continue while storage is available.

| Question | Interface | Interpretation |
| --- | --- | --- |
| How much of the target has been used? | C++ `GetStatus`, Java `getStatus()` | Estimated file lengths including holes. Hard links count once. |
| Is the report complete? | C++ `GetSpaceUsage`, C `neofs_get_space_usage`, Java `getSpaceUsage()` | Check shard coverage, stale reports and age. A partial response retains last known values. |
| What accounts for physical storage? | The same space report | Meta and Data Blob estimates include page rounding and copies. Retired Data Blobs waiting for GC appear separately. |
| How much storage is reachable? | `StatFS`, `FStatFS` | Logical bytes equal Meta plus Data after confirmed discards. Physical bytes estimate replicated allocation. `FStatFS` also checks the open file lease. |
| How much data is waiting for GC? | `GetSpaceUsage` | Add `obsolete_data_bytes` and `pending_gc_bytes` once, before replication. The former is still in reachable Blobs. The latter awaits checkpoint publication. |
| What does the Blob catalog show? | Blob SDK `GetNamespaceUsage` | A separate scan includes unswept names and can count discarded holes up to the published end of each Blob. |

Each NM sends its shard totals to the current owner of shard zero every 60 seconds by default. After takeover the new owner collects fresh reports. `GetStatus`, `StatFS` and `FStatFS` return `UNAVAILABLE` if any shard is missing or stale. Use `GetSpaceUsage` for diagnosis. The SDK can reuse a complete report for 30 seconds. `GetSpaceUsage(usage, 0)` and `StatFS` query the owner directly. Recent writes can still be waiting for publication or the next report.

For example, after truncating a file, its length drops first. Obsolete records can remain while a write grant is valid. The next published report after Discard confirms the smaller estimate. CS releases whole physical clusters independently. See [Monitor NeoFS](cluster-admin.md#monitor-neofs) to distinguish these stages.

```mermaid
sequenceDiagram
    participant NM as Shard owners
    participant Z as Owner of shard 0
    participant SDK as NeoFS SDK
    participant P as Prometheus
    NM->>Z: Report absolute totals, lease fence and sequence
    Z-->>NM: Acknowledge batch
    SDK->>Z: GetSpaceUsage on cache miss
    alt Every shard has a fresh report
        Z-->>SDK: Complete totals
    else Collecting reports after takeover or a missed update
        Z-->>SDK: Known totals, coverage and age
    end
    P->>Z: GET /metrics
    Z-->>P: Global totals and local NM counters
    P->>NM: GET /metrics
    NM-->>P: Local NM counters and shard IDs
```

Open [Plugins → NeoFS → Storage capacity](cluster-admin.md#read-the-capacity-dashboard) to check shard coverage, amplification and GC. Select **NM & Shards** to locate an owner. See the [report definitions](../../plugin/neofs/README.md#filesystem-space-reports) for timing, sampling and trace fields.

## Remove a job directory

Use `fs.Delete("/job-42", false)` to remove an empty directory. A nonempty directory returns `BUSY`. Use `fs.Delete("/job-42", true)` for recursive cleanup. Both forms work with local and striped directories. The filesystem root is protected.

* Stop publishing files into the job directory before cleanup. NeoFS freezes each directory as it reaches it. Attempts to create a child, move a name in or out, or publish an upload there return `BUSY`. Reads in other directories on the same shards continue.
* Deleting the last name revokes an exclusive HDFS writer. Its next write or renewal fails. An existing reader can finish on the original inode while its pin is valid. A remaining hard link keeps the file and writer alive.
* A failed recursive delete can leave frozen directories and completed deletions. Check that the path still refers to the original job. Retry the same recursive operation from any healthy SDK after the NMs recover. Leave the path unused until absence is confirmed. An NM restart alone does not resume the tree walk.

See [directory deletion and recovery](../../plugin/neofs/README.md#deleting-a-directory) for the participant protocol and the limits of a retry by path.

## Use the Java SDK

Build the optional Hadoop client on Linux with JDK 17 or newer. This uses the same installed Blob SDK as the native plugin. A normal NeoFS build skips Java. The first Java build downloads checksum-pinned Hadoop 3.4.2 build and test dependencies from Maven Central. For offline builds set `NEOFS_HADOOP_CLASSPATH` to a local Hadoop client classpath including its runtime and logging libraries.

```sh
./build_plugins.sh --plugin neofs --with-java
```

With Hadoop on PATH or `NEOFS_HADOOP_CLASSPATH` set, list the root of the running namespace from the earlier example. The arguments are the CO endpoint, local SDK IPv4 address, namespace ID, CPU budget, native memory budget in MiB and directory.

```sh
./output/neofs/java/examples/list.sh 127.0.0.1:9000 127.0.0.1 10 2 512 /
```

Expect the filesystem URI followed by the length and qualified path of each entry. For remote nodes supply a reachable SDK address. Each JVM needs the application's Hadoop libraries and `output/neofs/java/neofs-hadoop.jar` on its classpath. Include `output/neofs/lib` in `java.library.path` and retain the matching Blob SDK layout. A custom SDK prefix must be on the native loader search path.

```java
Configuration conf = new Configuration();
conf.set("fs.neofs.coordinator", "127.0.0.1:9000");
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

Run [optional ecosystem tests](../../plugin/neofs/tests/ecosystem/README.md) with `./plugin/neofs/test-ecosystem.sh` on a development host. For example, `--suite parquet,orc` verifies just the two file formats. Check `results.json` for per-suite results. The Flink test exercises FileSource, checkpoint recovery and FileSink output after a task failure.

For Flink 2.3.1 FileSink, build the [optional NeoFS Flink adapter](../../plugin/neofs/bindings/flink/README.md) with `./plugin/neofs/test-ecosystem.sh --suite flink --build-only`. Load the resulting `neofs-flink.jar` alongside the matching `neofs-hadoop.jar` and JNI libraries on all Flink processes. Use a separate output directory per job. Other Hadoop clients only need the regular Java SDK.

For combined Spark SQL and Iceberg or Flink and Paimon tests, run `./plugin/neofs/test-ecosystem.sh --suite spark-iceberg,flink-paimon`. This exercises interrupted table commits, NM takeover, handback and cold recovery on a disposable cluster. The [fault matrix](../../plugin/neofs/tests/ecosystem/README.md#table-commit-failures) explains the assertions and log files. Use the Flink 2.2.2 adapter built by the `flink-paimon` profile with the Paimon 2.1.1 connector.

## Read a training dataset

Use [IngestFiles](../../plugin/neofs/README.md#ingesting-files) for bulk loading and [positioned reads](../../plugin/neofs/README.md#asynchronous-data-reads) for random samples. Reuse an open directory or file handle for repeated accesses to deep paths. Budget CPU and memory per SDK with `Options::resources`.

```mermaid
sequenceDiagram
    participant A as Application
    participant S as NeoFS SDK
    participant C as Coordinator
    participant N as NM owner
    participant B as Blob SDK and CS
    S->>C: Renew membership with cached route revision
    C-->>S: Confirm revision or return changed owners
    A->>S: PRead
    alt Mapping missing or expired
        S->>N: Resolve range under the owner FIFO
        N-->>S: Extents and reader token, or inline bytes
    end
    opt External data ranges
        S->>B: Read immutable Blob ranges
        B-->>S: Bytes or status
        opt Retired location or short range
            S->>S: Discard all slices and invalidate mappings
            S->>N: Replay original read once
            N-->>S: Bytes or final error
        end
    end
    S-->>A: Return data or error
    S->>N: Refresh active reader tokens and renew due opens
    N-->>S: Revision, changed inodes when available, and renewal results
```

The SDK caches Extent mappings, not file data. A hit skips the NM lookup for that range. It can still require a Blob read. A checksum or protocol error is returned to the caller. A retired source can report `NOT_FOUND` at open or `CHUNK_DELETED` after open. Both allow one replay at the owner.

The SDK refreshes active shards about once a second and stops polling after ten idle seconds. After a write through an open handle, the SDK drops cached mappings for all handles of that file, including hard links. Other SDKs can receive the changed inode list on their next refresh or mapping lookup and keep mappings for unrelated files. A change of owner or metadata head, an incomplete change history, a failed refresh or three seconds without confirmation invalidates the shard's mappings. A concurrent reader may see the previous version until refresh. Coordinate readers and writers at the application layer before publishing a training dataset. Set `cache_extents = false` for an owner lookup on each positioned read. This does not provide a snapshot across calls.

Close each file when the application finishes reading it. `Dup` shares the original token and cached mappings. Closing the last duplicate releases that token's cached mappings immediately. Independent opens of the same inode keep their own mappings. `GetClientStats().extent_cache_bytes` includes both handle and path entries, so it can remain positive after all handles close.

The default mapping budget is one eighth of the effective SDK memory limit. To change it, set `extent_cache_capacity_bytes` before opening the client. Allow space for foreground buffers. The [resource limits](../../plugin/neofs/README.md#resource-limits) and [cache rules](../../plugin/neofs/README.md#reader-tokens-and-cached-extents) describe sizing and invalidation.

## Publish writes and recover a tail

Use a matching SDK and NM. New filesystems use superblock format 9 and segment format 22 with [KyteTree metadata](../../plugin/neofs/README.md#storage-and-publication). Keep existing format 9/21 and 8/20 filesystems on their matching binaries. There is no in-place upgrade. Use a fresh namespace for a new filesystem. Never reformat to change the capacity.

An automatically renewed exclusive handle can defer publication for `PWrite` and [`PWriteAsync`](../../plugin/neofs/README.md#queued-positioned-writes) covering whole 4 KiB blocks at an aligned offset. The asynchronous call copies its input on submission. Check each future for the append result before issuing dependent reads. After setup, the foreground call returns once the Blob SDK acknowledges the append. The caller can reuse its buffer. Another SDK may still see the previous mapping. Wait for a successful `FSync`, `FDataSync` or `CloseFile` before handing the file to another job. A reader with cached extents may also need its next token refresh.

```mermaid
sequenceDiagram
    participant SDK as NeoFS SDK
    participant NM as Shard owner
    participant Meta as Meta Blob
    participant MS as KyteStore MS
    participant CS as CS / Data Blob
    SDK->>NM: AllocateData
    NM->>Meta: Journal Blob ID and SDK identity
    NM-->>SDK: Data Blob ID
    SDK->>MS: Open append session
    SDK->>NM: Check each new writer token on this stream
    loop Aligned writes
        SDK->>CS: Append reverse headers and payload
        CS-->>SDK: Append acknowledged
    end
    alt Batch deadline, size limit, rollover or barrier
        SDK->>MS: SyncBlobMetaAsync in append order
        MS-->>SDK: Confirm the published end offset
        par Publish metadata in the background
            SDK->>NM: Publish descriptors and confirmed end offset
            NM->>NM: Validate writer, stream and contiguous prefix
            NM->>Meta: Commit extents, live bytes and ACK position together
            NM-->>SDK: Publication confirmed
        and Continue appending
            SDK->>CS: Append the next group
            CS-->>SDK: Append acknowledged
        end
    else Writer crashes before publication
        NM->>MS: Acquire append session after the old session ends
        NM->>CS: Read from committed ACK position to stable EOF
        NM->>Meta: Replay mappings and advance ACK together
    end
```

An append carries up to 64 full blocks. The SDK issues ready bursts immediately and requests a Data Blob sync at up to 1,024 blocks (4 MiB of user data), on a 5 ms timer, on rollover or at an explicit barrier. One NM publication may combine up to 1,024 consecutive block descriptors on the same Blob if all included syncs have already succeeded. The publisher sends the available prefix immediately. The SDK can keep intermediate parts of a single sequential write together for up to 100 ms before scheduling publication. The timer gives no upper bound under load. The next append waits if it would exceed 8 MiB of unpublished data per stream, if eight acknowledgements are outstanding or if the SDK queue is under pressure. The same Blob handle orders MS syncs with appends, while a previous NM acknowledgement can overlap the next append.

The NM trusts the owning SDK's MS-confirmed end offset for this operation. Opening the Data Blob for every publication could observe an already longer prefix. The NM still checks the actual length at stream release and during recovery.

The ACK position is the first byte whose mapping is still outstanding. A restart uses the last journaled position, including zero for a newly issued Blob. NM processes at most 64 records per recovery turn. It keeps the Blob out of GC until the tail is accounted for. An incomplete record, an invalid writer or an EOF below the committed position stops recovery. Preserve the Blob and the logs for diagnosis.

If a deferred append or publication fails, the SDK stops renewing the affected Writer Tokens and reports the error at a barrier. The outcome can be uncertain. Preserve the SDK logs, discard the affected handles and [recover the writer](#recover-a-writer). Check the affected file range before writing through a new handle. Recovery can drain other streams of the same SDK on the shard. A new grant can use the existing SDK.

## Recover a writer

Native writers default to shared access. Request `WriterMode::kExclusive` for a single writer per inode, including across hard links. HDFS output streams already request it. Readers can remain open. The owner persists open leases and recovers them before serving new requests. The default SDK renews open handles automatically. A reader cache token alone grants no write access.

1. On `BUSY`, inspect the open writer with `GetWriterLease`. Check whether its process is still healthy.
2. If the writer is abandoned, wait for its 60-second lease to expire or call `RecoverLease(path, lease.lease_id)` with the observed exclusive grant. Recovery can interrupt a live writer. If the old SDK still owns a Blob append session or the NM is processing outstanding records, recovery can return `BUSY`. Wait and retry with the same grant. A restarting SDK can request this recovery without the old process's memory.
3. On an uncertain result, reuse the observed ID. On `CONFLICT`, inspect the new inode or grant before acting. Open a new handle after recovery. Never reuse the fenced handle.

See [HDFS writer recovery](../../plugin/neofs/README.md#recovering-an-abandoned-writer) for stream-specific results.

## Inspect a file or directory

Open **Plugins → NeoFS** in AdminServer. Select the filesystem by cluster, Namespace and filesystem ID. Select **File browser** and choose **Browse /** to walk directories, or enter a file or directory path and select **Inspect path**. The [AdminServer guide](cluster-admin.md#browse-neofs-files-and-extents) covers the optional NM listener, directory pagination, inode ownership and the mapping from a file offset to a Data Blob and its replicas.

## Check NM ownership and reporting

Enable a private metrics listener on each NM with `--metrics-ip` and `--metrics-port`. For example, set `--metrics-ip=10.0.0.8 --metrics-port=9109` on the first NM. From a management host with Python 3.9 or later, supply the addresses of all NMs serving **one** filesystem. The command needs no Coordinator or Blob credentials.

```sh
output/neofs/bin/neofs_doctor 10.0.0.8:9109 10.0.0.9:9109
```

The tool prints each NM's current backlog and the longest continuously nonempty interval observed on its mounted shards. When the filesystem has complete reports, it also shows user bytes, the physical estimate and the split between obsolete and retired Data Blob bytes. A missing GC gauge on an older NM stays unknown.

Add `--json` for the complete missing and overlapping shard ID lists. If the [AdminServer target file](cluster-admin.md#monitor-neofs) contains only those NMs, reuse it directly. With a mixed list of SDK endpoints and NMs, pass the NM addresses explicitly.

```sh
output/neofs/bin/neofs_doctor --json --targets-file admin-data/plugin-targets/neofs.json
```

| Exit | Meaning | Action |
| --- | --- | --- |
| 0 | All supplied NMs report one filesystem, complete assignments and fresh local and global samples within the soft limit. | Compare observed takeovers and WAL waiters with recent trends. |
| 1 | A shard is isolated, coverage is incomplete or overlaps, the topology or samples are stale, or the soft limit is exceeded. | Recheck after a report interval. A capacity warning alone allows writes. Inspect the reported IDs and owner logs before intervening. |
| 2 | Invalid arguments, an unreachable endpoint, inconsistent identities or a malformed response prevent a complete check. | Check endpoint addresses, `GET /metrics`, the management network and deployed plugin versions. |

Check `nodes[endpoint].isolated` in the JSON output. The NM exports `kytestore_neofs_nm_isolated_shards` and labels the affected IDs in `kytestore_neofs_shard_isolation{shard_ids="..."}`. A missing shard without an isolation record may be moving or absent from the supplied targets. Treat partial capacity reports as incomplete.

The tool only reads monitoring data. Scrapes can straddle an ownership change. A gap can also mean a missing monitoring target. This check cannot prove that every CS can serve reads or that a writer has lost its lease. During a shard-zero outage, other NMs continue sampling their local shards. Global space is available again once one owner receives all current reports.

## Check published metadata and file data offline

Use `neofs_doctor` first for online ownership and capacity checks. Schedule a maintenance window for `neofs_fsck`. The offline checker reads all published metadata and all live data extents. It can generate substantial storage traffic.

1. Stop application writes, flush and close clients, then stop **all** NMs for the namespace. Disable automatic NM restarts during the check. Leave CO, MS and CS running. After a crash wait for the MS grants to expire.
2. Run the checker from the same release as the filesystem. Replace the seed and namespace with the deployment values.
3. Save the JSON report and the exit status. Keep stderr for configuration and error details.

```sh
output/neofs/bin/neofs_fsck --coordinator=127.0.0.1:9000 --namespace=1
```

| Exit | JSON result | Interpretation and next action |
| --- | --- | --- |
| 0 | `clean` | Every published shard passed. Inspect `candidates` and `counter_drift` separately. |
| 1 | `corrupt` | An invariant or Blob checksum failed on a stable snapshot. Preserve the data and logs. Investigate the reported stage, shard, inode, Blob and offset before restarting writers. |
| 2 | `incomplete` | An owner is live, a head changed, a shard has never published a head, a read failed or a resource limit was reached. Resolve the cause and repeat the complete check. Invalid CLI arguments also return 2. |
| 3 | `recovery_required` | The checker found pending transaction records or durable writing grants, even if the published EOF already matches the acknowledgement. Let the normal NM recovery finish, stop the owners again and repeat. |

The checker reads the superblock and every shard's MS lease state. It replays the published KyteTree checkpoint and WAL without activation or suffix repair. A second pass compares fences, head IDs and published sizes. A published head that stays missing across both observations is corruption. A change during inspection requires another check. It never claims a lease, opens an append session, updates a head, reclaims a Blob or repairs data. Low-memory replay may use temporary files on the checker host. Keep local scratch space available.

The scan counts hard links across shards, validates directory ownership and ancestry, and checks open pins, uploads, pending retirements, GC accounting and every live record's reverse address. Unfinished namespace operations defer the global link verdict until recovery. `unpublished_records` counts records visible in a Data Blob but missing from the NM acknowledgement. Bytes beyond the Blob's published EOF can only be discovered by normal fenced recovery. A clean report covers the published state and cannot attest to every physical replica, application payload or unsynced write.

`candidates` counts segment IDs outside the published references, including possible preallocations and objects awaiting collection. **Never unlink candidates manually.** `counter_drift` counts shards with advisory usage counters that differ from the inode scan. Investigation starts with the first reported location. Counts on a failed or interrupted pass can be partial.

The defaults are two logical CPUs and 1,024 MiB. Set `--cpus` and `--memory-mib` to change the resource plan. One quarter of the effective memory budget sizes the cross-shard census at an estimated 128 bytes per unique inode. Check `--dump-config=json` for `max-inodes`. This limit protects the census, and the remaining process memory depends on the WAL, segment count and page cache.

## Compare native and mounted IO

`neofs_fio` is a standalone Linux program included in the NeoFS package. It runs the same file layout and access sequence through the C++ SDK, system calls on the mount or shared mappings. It has no external fio dependency. The SDK prepares and checks files for every engine. Use a test namespace with enough space for replicas and delayed reclamation. The program prints the names of its private `/neofs-fio-*` directories on standard error. Successful runs remove them. Inspect a failed run before cleaning up.

### Run the comparison

Start a writable mount and leave it running. In a second Bash terminal from the repository root, use the same Coordinator and namespace. For a remote Coordinator, set `--ip` on both the mount and benchmark to a reachable client IPv4 address. Adapt both process budgets to the host. Run one test process at a time.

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
| `--jobs` and `--files` | Each job has one operation in flight. Use a multiple of the file count. Set `--files=1` to measure contention on a shared file. Jobs use disjoint offsets per pass. |
| `--file-mib` | Logical MiB per file. Limit the aggregate to 16 GiB per engine. Choose the size before selecting the operation count. |
| `--operations` and `--passes` | Operations per file per pass. Zero traverses the whole file. Passes reuse the same open descriptors and offsets. |
| `--advice=normal`, `random`, `sequential` | Linux `posix_fadvise` or `madvise` hint. Use normal readahead for the sequential comparison. The native SDK ignores this hint. |
| `--cache-extents` | Configures the benchmark's SDK. Set the mount's flag independently when testing extent caching. |

### Compare writer leases

Use the same native positioned write calls to compare lease modes. This command needs a running filesystem and no mount.

```bash
output/neofs/bin/neofs_fio --coordinator=127.0.0.1:9000 --namespace=10 \
  --cpus=2 --memory-mib=4096 --engine=sdk --rw=randwrite --writer-mode=both \
  --bs=4096 --jobs=8 --files=1 --file-mib=32 --operations=1536 --seed=42
```

With `both`, the tool restores the original data on the same inodes before each mode and replays the same offsets. Even seeds start with Shared and odd seeds start with Exclusive. All jobs assigned to a file use one open handle. Each mode must pass full-file verification before the pair is printed. See the [writer comparison script](../../plugin/neofs/bench/README.md#compare-shared-and-exclusive-sdk-writers) for the 4 and 64 KiB matrix.

Shared writers wait for publication of each accepted group. An exclusive writer can return from an aligned full-block `PWrite` after the data append and publish the mapping in the background. Compare IOPS including the final sync. Per-call latency measures a different acknowledgement point in each mode. See [publication and recovery](#publish-writes-and-recover-a-tail) for the visibility rules.

To compare the current mount against native exclusive writes, run the [mounted writer comparison](../../plugin/neofs/bench/README.md#compare-a-mounted-writer-with-the-exclusive-sdk). It checks the common inode, includes the final sync in IOPS and verifies the entire file after close.

### Read the results

Each JSON record on standard output describes one pass. Each engine starts with fresh files seeded and synced through the SDK. Preparation, opening, closing and final write verification are outside the timed interval. The `writer_mode` field reports the verified SDK writer lease, or `null` for reads and mounted engines. After the last write pass, the tool reopens each file through the SDK and checks the whole file, including untouched blocks. Keep the process exit status with the output.

* `iops` and `mib_s` use total elapsed time. Writes include a final `fsync` per file and, for mappings, `msync(MS_SYNC)` first. `submit_ms` and `sync_ms` separate the two intervals.
* `p50_us`, `p95_us` and `p99_us` measure individual calls, including read verification. For mapped writes they measure memory copies and any faults. They exclude the final sync. Use total time to compare completed write workloads.
* `sdk_appends`, `sdk_syncs` and `sdk_publishes` count Data Blob appends, confirmed MS length updates and acknowledged NM publication groups in the timed interval. Their stage times (`sdk_append_us`, `sdk_sync_us`, `sdk_publish_us`) can overlap. Do not sum them as wall time.
* These counters, `sdk_read_rpcs` and `sdk_extent_hits` describe the in-process SDK. For mounted IO, inspect the mount process's [counters](#page-cache-and-visibility).
* A fresh inode starts with cold **client file pages**. The metadata service and backing storage may already have data in memory. A repeat pass on the same offsets measures page reuse when the data fits.

## Performance measurements

### Exclusive writers on five nodes

**For parallel checkpoints, give each worker a separate file.** With eight jobs writing eight files, FUSE reached 99.4% of native SDK throughput for 4 KiB random overwrites and 95.4% for 64 KiB. With all eight jobs writing one file, the ratios fell to 26.5% and 43.0%. The mount orders writes to the same inode, including through hard links. The native SDK can queue disjoint writes to one inode concurrently and combine them.

#### Cluster and test method

On 2026-12-25 we compared the NeoFS code in `f83befd` with the earlier shared-writer mount from `c79745a` on the same five Alibaba Cloud hosts. Both mounts used the same NM and storage services. The filesystem used three replicas over TCP.

| Role | Hosts | Configuration |
| --- | --- | --- |
| Client | 1 × `ecs.g9i.16xlarge`, 64 vCPUs | Linux 6.8. The benchmark SDK and the mount each had a budget of 16 vCPUs and 8 GiB. One engine issued timed IO at a time. |
| Metadata | 1 × `ecs.c9i.2xlarge`, 8 vCPUs | PostgreSQL, CO, MS and one NM. The NM managed four shards with 4 vCPUs and 8 GiB. |
| Storage | 3 × `ecs.i4.2xlarge`, 8 vCPUs each | One CS with six RTC workers per host. Each used a 512 GiB data region on a 1,788 GiB local NVMe SSD. |

Concurrent `iperf3` tests between the client and the three storage hosts measured 37.69 Gbit/s outbound and 36.10 Gbit/s inbound at the client. File data traveled directly between the client and the CS hosts.

To repeat the workload, run the [mounted writer comparison](../../plugin/neofs/bench/README.md#compare-a-mounted-writer-with-the-exclusive-sdk) with `--full`. Add `--baseline-mount` to include an earlier mount. Eight jobs shared one descriptor or wrote one file each. Every pass overwrote disjoint offsets across the entire prefilled dataset, in random order with seed 42 or in sequential order. The sequential workload used positioned writes. Append semantics were tested separately.

* At 4 KiB each pass wrote 4,096 blocks (16 MiB). At 64 KiB each pass wrote 1,024 blocks (64 MiB).
* IOPS includes the final `fsync` on each file. FUSE acquires its lease on the first write. The native SDK acquires it during open, outside the timer. P99 measures individual mounted `pwrite` calls and excludes the final sync.
* After each three-pass run, the benchmark closed every file, reopened it through the SDK and verified every byte. Preparation, open, close and verification were outside the timed interval.

#### Eight concurrent writers

The SDK and current FUSE columns use medians over nine passes each. The previous FUSE column uses three passes. The SDK used an exclusive writer. Speedup compares the current and previous mounts using unrounded medians. The P99 column gives the median of the per-pass P99 values.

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

#### Random overwrites across independent files

Each job wrote one file. The eight-job row repeats the main test. The other rows use three passes each. Compare engines within a row because the working set changed with concurrency. These short runs measure client overhead. Size production systems with a sustained workload and the application's sync interval.

| Jobs / files | Total MiB at 4 / 64 KiB | 4 KiB SDK IOPS | 4 KiB FUSE IOPS | 64 KiB SDK IOPS | 64 KiB FUSE IOPS |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1 / 1 | 8 / 32 | 5,755 | 5,457 | 3,265 | 2,954 |
| 8 / 8 | 16 / 64 | 20,083 | 19,956 | 6,936 | 6,618 |
| 16 / 16 | 32 / 128 | 32,439 | 30,339 | 6,479 | 6,488 |
| 32 / 32 | 64 / 128 | 41,663 | 41,929 | 6,188 | 6,056 |

For 64 KiB random writes, increasing concurrency beyond eight jobs yielded little additional throughput. Mounted P99 rose from 2.78 ms at eight jobs to 9.23 ms at 16 and 10.08 ms at 32. The 64-job trial hit the native SDK's configured limit of 32 concurrent calls and returned `BUSY`. It yielded no comparable throughput measurement.

#### Effect of grouping queued writes

The previous mount waited for metadata publication on each write. The [current mount](#writers-on-a-mutable-mount) lets the SDK publish aligned full-block overwrites in the background. The SDK also combines queued disjoint writes on one shard, up to 256 KiB per group, without waiting for more requests.

A separate three-pass test kept exclusive writes enabled and varied multi-block grouping for 64 KiB random overwrites. The append counts come from the paired native SDK runs. The mount could only benefit from grouping when multiple files had writes in flight.

| Jobs / files | Writes per pass | FUSE IOPS before | FUSE IOPS after | Native SDK appends before → after |
| --- | ---: | ---: | ---: | ---: |
| 8 / 1 | 512 | 2,963 | 2,768 | 512 → 129 |
| 8 / 8 | 512 | 3,301 | 7,050 | 512 → 129 |
| 32 / 32 | 1,024 | 2,540 | 6,347 | 1,024 → 257 |

#### Run exclusions and verification

Two early runs stopped during directory checks while the NM logged timeouts reclaiming old Blobs. Both incomplete runs were excluded. After the SDK began closing idle shared append streams, 457 paired attribute and directory checks succeeded over 92 seconds (P99 3.00 ms). The original descriptor then appended successfully. After unmount, [offline verification](#check-published-metadata-and-file-data-offline) reported `clean` across four shards and 8,224 extents, with zero unpublished records, pending transactions or counter drift.

### Earlier shared writers on two nodes

This short experiment measured client overhead on two Alibaba Cloud `ecs.t6-c1m4.2xlarge` burstable hosts on 2026-12-25. The tested build used the FUSE changes based on KyteStore revision `70def42`. Each host had 8 vCPUs, 32 GiB of RAM, Intel Xeon Platinum 8269CY processors and Ubuntu 24.04 with Linux 6.8. The mount and the benchmark each had a 6 vCPU, 12 GiB SDK budget. Only one engine issued timed operations at once.

```mermaid
flowchart LR
    subgraph Client["Client host"]
        B["neofs_fio · 8 jobs"]
        S["Native SDK"]
        K["Linux page cache"]
        F["neofs_mount + SDK"]
        B -->|PRead / PWrite| S
        B -->|pread / pwrite / mmap| K
        K -->|FUSE| F
    end
    subgraph Storage["Storage host"]
        N["1 NM · 4 shards"]
        M["CO · MS · PostgreSQL"]
        C["3 CS processes · 1 RTC each"]
        N --> M
        N -->|Meta Blobs| C
    end
    S -->|Mappings and commits| N
    F -->|Mappings and commits| N
    S -->|File data| C
    F -->|File data| C
```

The NM used 3 vCPUs and 6 GiB. The storage host also ran PostgreSQL 16 and three CS processes with separate 3,900 MiB memory-backed AIO images. All three replicas shared one physical failure domain. The results describe this client comparison. They cannot establish production storage bandwidth, media durability or redundancy across machines.

#### Eight jobs on eight files

These tables record the earlier shared-writer mount and the SDK's default shared writer. Use the mounted writer comparison above to measure the current exclusive path on your own hardware.

The following values are medians of the three seeds in the [comparison script](#run-the-comparison). Random reads show first access to fresh files. Each file is 4 MiB. Percentages compare FUSE to the native SDK. The latency column shows the median of the three FUSE P99 measurements.

| Workload | SDK IOPS | FUSE IOPS | FUSE / SDK | FUSE P99, ms | Shared mapping IOPS |
| --- | ---: | ---: | ---: | ---: | ---: |
| 4 KiB random read | 12,702 | 12,126 | 95% | 1.39 | 11,682 |
| 4 KiB random overwrite | 397 | 398 | 100% | 49.81 | 122 |
| 64 KiB random read | 3,673 | 3,597 | 98% | 7.48 | 3,563 |
| 64 KiB random overwrite | 88 | 96 | 110% | 118.48 | 140 |

On a second 4 KiB read pass, the mount reached 857,038 IOPS and shared mappings reached 1,318,243 IOPS. Linux could serve the 32 MiB working set from memory. The SDK read through the storage client again and reached 13,216 IOPS. These repeat-pass rates should not be used to size storage or network throughput.

#### Sequential IO and contention

The following are individual diagnostic runs. Sequential tests used the same file sizes and operation counts with `--advice=normal`. The shared-file tests used one 32 MiB file, eight jobs, and 768 or 128 operations in total at 4 or 64 KiB respectively.

| Workload | SDK IOPS | FUSE IOPS | Shared mapping IOPS |
| --- | ---: | ---: | ---: |
| 4 KiB sequential read | 10,516 | 39,510 | 49,802 |
| 4 KiB sequential overwrite | 381 | 268 | 2,730 |
| 64 KiB sequential read | 2,277 | 1,588 | 3,856 |
| 64 KiB sequential overwrite | 68 | 77 | 183 |
| 4 KiB random overwrite, one file | 383 | 102 | 104 |
| 64 KiB random overwrite, one file | 93 | 92 | 105 |

* **Parallel writers.** Shard a checkpoint across files. The mount queues independent inodes on SDK workers, taking one local copy of the borrowed kernel request. Writes to a single inode remain ordered across all handles, including hard links. The shared-file run reached only one outstanding mount write.
* **Repeated reads.** A Linux page hit avoids a call into the mount. Mapped access can also avoid copying the data to a separate user buffer. Budget for initial faults during model startup. A random-access hint on a 64 KiB mapping can produce sixteen 4 KiB faults per operation.
* **Publication latency.** Mapped stores can complete quickly while sync is still expensive. Include sync and check its return code before announcing a checkpoint. Monitor the entire publication interval in production.

These tests verified returned bytes and completed an offline check of all four shards after cleanup. The small data set, CPU credits and short samples can change the relative ranking. Repeat with the target checkpoint sizes, number of ranks and working set before sizing a deployment.

## Diagnose throughput and recovery

Compare counter deltas over the same workload interval. Use `GetClientStats()` in the SDK and `GetStats` for owner statistics.

| Observation | Check |
| --- | --- |
| High NM RPC P99 | Compare the per-operation histogram with FIFO delay, WAL admission and commit time in [Metrics → NeoFS](cluster-admin.md#monitor-neofs). Check the NM log for `nm_rpc stage=handle`. |
| NM ownership stops changing during an outage | Check `nm_topology` transitions and the ages of local reports. Confirm the Coordinator is reachable before taking recovery action. |
| Many `extent_cache_hits` and slow reads | Compare `data_blob_reads` and `data_blob_bytes` with client CPU, CS disk latency and network utilization. |
| Rapid `extent_invalidations` | Check `token_failures`, ownership changes, concurrent writes and long pauses. Check `extent_cache_bytes` against the effective budget before increasing it. |
| Rising `data_blob_retries` | Correlate obsolete mappings with NM GC logs. Check the final read status and CS health if replay also fails. |
| High `page_reads` on the NM | Compare `page_hits` and `content_ranges`. The NM page cache and the SDK mapping cache have separate budgets. |
| Slow metadata commits | Compare the increases in `appended_bytes`, `syncs` and `sync_us`. Divide added WAL bytes by successful syncs to see the average frame size when syncs succeed. |
| Latency spikes during checkpoints | Compare `collections`, `copied_bytes` and `cleaning_us`. Checkpoint output is counted separately from ordinary WAL appends. |
| Slow owner restart | Compare `replay_bytes` (previous head including its manifest) with `recovery_page_bytes` (additional pages read during recovery). |
| Slow direct writes | Compare `direct_appends`, `direct_syncs`, `direct_publishes`, `direct_prefetches` and `direct_prefetch_hits`. Set `NEOFS_DIRECT_TRACE_EVERY` on NM to a positive sampling interval to trace publications. |
| Delayed Blob allocation | Inspect NM `data_ready` for empty reserve Blobs and `data_writing` for allocated streams. `data_unpublished` counts streams that have not published a first prefix. A zero reserve on an idle shard is normal. |
| Writer recovery returns `BUSY` | Match `recovery_wait` and `recovery_stage` by shard and Blob. Check the previous session and watch the staged position approach EOF. A staged position is only durable after the journal commit. |
| One shard is unavailable | Check [isolated shards](#recover-an-isolated-shard), CO membership, NM recovery logs, the shard's MS lease and peer reachability. Do not run `mkfs` to repair an outage. |

Use the [API workload driver](../../plugin/neofs/bench/README.md) to measure a disposable filesystem. It creates and deletes test files. Keep its namespace separate from production.

### Check metadata commits with nm_bench

Build the matching KyteStore SDK with `KyteStore::tree`. From the repository root, run the [NM benchmark](../../plugin/neofs/bench/nm/README.md). The first command exercises the production NM request path with an in-memory storage model. The second starts a disposable loopback cluster with PostgreSQL, CO, MS and three AIO ChunkServers. It requires core test binaries and about 7 GiB free in `TMPDIR` for the smaller example.

```sh
./plugin/neofs/nm_bench.sh --file-mib=2048 --operations=262144 --batch-blocks=256 --verify=524288 --probe-failures=true
./plugin/neofs/nm_bench.sh --local-blob --file-mib=256 --operations=32768 --batch-blocks=256 --verify=65536
```

Check for a successful exit, `"nm_index":"kyte_tree"` and a final `"phase":"verified"`. The first run checks every 4 KiB mapping before and after remount and after the failure probes. Compare `publishes` with `publish_groups` and `syncs` in the timed samples. `ops_per_s` counts block mapping updates. File data preparation and client transport are outside timing. Use the [SDK trial](../../plugin/neofs/bench/README.md#direct-io-trial) to measure application writes.
