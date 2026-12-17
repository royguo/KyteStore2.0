# Use the NeoFS plugin

NeoFS stores a filesystem in one existing [Blob namespace](blob-namespaces.md). It provides a native C++ client, a C ABI and [HDFS-style adapters](../../plugin/neofs/README.md#hdfs-adapter). Applications link the SDK and do not need a mount. A NeoFS MetaServer (NM) owns one filesystem shard. The KyteStore MetaServer (MS) still manages Blobs and the leases used to publish shard heads.

## Start a filesystem

Start Coordinator (CO), MS and enough eligible ChunkServers (CS) for three replicas. Use a new, dedicated namespace. The example uses namespace 10 and a local CO on port 9000. Reserve the `neofs.superblock.` and `neofs.shard.` Blob prefixes for this filesystem. Cleanup may unlink unreachable segments under these prefixes.

Build KyteStore and then the plugin from the repository root. With a matching SDK already in `output/release/sdk`, only the second command is needed.

```sh
./build.sh
./build.sh --plugin neofs
```

The plugin driver needs Boost headers (`libboost-dev` on Ubuntu). It initializes the pinned Folly submodule and tests the server and SDK. Folly is linked into the server. Installed SDK consumers need no Folly headers. The optional `--with-sdsl-test` checks an experimental read-only page index without changing the deployed format.

Format the unused namespace once. Check the printed `NeoFS superblock` ID, namespace and shard count before starting any owners.

```sh
output/neofs/bin/neofs_metaserver mkfs --coordinator=127.0.0.1:9000 --namespace=10 --shards=1 --cpus=4 --memory-mib=1024
```

Start the owner and wait for `NeoFS ready namespace=10 shard=0/1`. For restarts, run this command again without formatting.

```sh
output/neofs/bin/neofs_metaserver --coordinator=127.0.0.1:9000 --namespace=10 --shard=0 --cpus=4 --memory-mib=1024
```

In another terminal, build the [external C++ example](../../plugin/neofs/examples/list.cc) against the installed package and list the root.

```sh
plugin/neofs/examples/list.sh 127.0.0.1:9000 127.0.0.1 10 2 128 1
```

Arguments are CO endpoint, local peer IPv4, namespace ID, SDK CPU cores, memory in MiB and an optional expected shard count. An empty root prints no entries. Each returned row contains inode, type, size and name. Iterate until the cursor is empty, including when a single page has no entries. Listing follows shard and name hash order.

For a distributed deployment, pick the [shard count at format time](../../plugin/neofs/README.md#filesystem-initialization). Run one owner per shard from zero to count minus one. Set `--ip` on each owner and the local peer IPv4 in every client to reachable addresses. Allow TCP between peers. Use a trusted private network. An unserved shard can block operations on names that map to it. Restart its owner with the same namespace and shard ID. Upgrade CO, the matching Blob SDK, NM and NeoFS clients together when changing protocol versions.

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
    N-->>S: Current revision and renewal results
```

The SDK caches Extent mappings, not file data. A hit skips the NM lookup for that range. It can still require a Blob read. A checksum or protocol error is returned to the caller. A retired source can report `NOT_FOUND` at open or `CHUNK_DELETED` after open. Both allow one replay at the owner.

The SDK refreshes active shards about once a second and stops polling after ten idle seconds. A changed owner or revision, failed refresh or three seconds without confirmation invalidates the shard's mappings. A concurrent reader may see the previous version until refresh. Coordinate readers and writers at the application layer before publishing a training dataset. Set `cache_extents = false` for an owner lookup on each positioned read. This does not provide a snapshot across calls.

The default mapping budget is one eighth of the effective SDK memory limit. To change it, set `extent_cache_capacity_bytes` before opening the client. Allow space for foreground buffers. The [resource limits](../../plugin/neofs/README.md#resource-limits) and [cache rules](../../plugin/neofs/README.md#reader-tokens-and-cached-extents) describe sizing and invalidation.

## Recover a writer

Native writers default to shared access. Request `WriterMode::kExclusive` for a single writer per inode, including across hard links. HDFS output streams already request it. Readers can remain open. The owner persists open leases and recovers them before serving new requests. The default SDK renews open handles automatically. A reader cache token alone grants no write access.

1. On `BUSY`, inspect the open writer with `GetWriterLease`. Check whether its process is still healthy.
2. If the writer is abandoned, wait for its 60-second lease to expire or call `RecoverLease(path, lease.lease_id)` with the observed exclusive grant. Recovery can fence a live writer immediately.
3. On an uncertain result, reuse the observed ID. On `CONFLICT`, inspect the new inode or grant before acting. Open a new handle after recovery. Never reuse the fenced handle.

See [HDFS writer recovery](../../plugin/neofs/README.md#recovering-an-abandoned-writer) for stream-specific results.

## Diagnose throughput and recovery

Compare counter deltas over the same workload interval. Use `GetClientStats()` in the SDK and `GetStats` for owner statistics.

| Observation | Check |
| --- | --- |
| Many `extent_cache_hits` and slow reads | Compare `data_blob_reads` and `data_blob_bytes` with client CPU, CS disk latency and network utilization. |
| Rapid `extent_invalidations` | Check `token_failures`, ownership changes, concurrent writes and long pauses. Check `extent_cache_bytes` against the effective budget before increasing it. |
| Rising `data_blob_retries` | Correlate obsolete mappings with NM GC logs. Check the final read status and CS health if replay also fails. |
| High `page_reads` on the NM | Compare `page_hits` and `content_ranges`. The NM page cache and the SDK mapping cache have separate budgets. |
| One shard is unavailable | Check CO membership, NM recovery logs, the shard's MS lease and peer reachability. Do not run `mkfs` to repair an outage. |

Use the [API workload driver](../../plugin/neofs/bench/README.md) to measure a disposable filesystem. It creates and deletes test files. Keep its namespace separate from production.
