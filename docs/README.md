# KyteStore documentation

Coordinator keeps the service and disk directory. MetaServer manages Blob names, writer leases and Chunk Group mappings. An SDK with a cached mapping reads or appends directly to ChunkServers. [Architecture diagram](../README.md#architecture)

The Server package keeps this directory tree intact. From the installation root, give an operator agent `aiops/skills.md` for terminal workflows. The source checkout keeps the same guide at `tools/aiops/skills.md`.

| Area | What to look for |
|---|---|
| [User guides](guides/README.md) | [Open a server dashboard](guides/process-dashboard.md) to inspect an individual disk or service |
| [System design](design/README.md) | The Blob SDK, control-plane services, Chunk storage and repair, and build instructions |
| [Release notes](../releases/README.md) | Significant changes in each tagged version |
| [Work checklist](../TODO.md) | Future work explicitly requested by the repository owner |
| [Benchmark reports](benchmarks/) | Reports selected for inclusion at the repository owner's explicit request |

## Follow a request

| Question | Sequence |
|---|---|
| Who protects an Append that leaves a partial stripe? | [Writer, data, parity and redo units](design/sdk.md#redundancy-at-blob-creation) |
| When does a read reach MetaServer? | [Opening and refreshing a read handle](design/sdk.md#opening-and-refreshing-a-read-handle) |
| When can other readers see a new group? | [Publishing a UAW group](design/metaserver.md#publishing-a-group) |
| Which SDK processes a KiteCache key? | [Bucket ownership and forwarding](guides/plugin-kitecache.md#routing-and-ownership) |
| When can another RocksDB process read a Primary's write? | [WAL publication and Secondary catch-up](guides/plugin-rocksdb.md#how-a-secondary-sees-a-write) |
| How does a disk join the cluster and recover its local data? | [Disk registration](design/coordinator.md#how-a-disk-joins-the-cluster) · [Restart inspection](design/chunk-layout.md#seal-and-restart) |
| When does a repaired replica become visible? | [Repair and verified publication](design/replica-repair.md#repairing-a-sealed-local-replica) |

The public Blob SDK reference covers creation, handles, append receipts and reads. [Blob API](design/sdk.md#blob-interface)

Operators working on an individual disk can build the single-node Chunk SDK example. Contributors can find the language and diagram conventions in the documentation rules. [Chunk SDK example](design/sdk.md#build-a-single-node-chunk-sdk-example) · [Documentation rules](AGENTS.md)
