# System design and guides

| Module or feature | Contents |
|---|---|
| [Single-node quickstart](quickstart.md) | Start the services with PostgreSQL and read back a Blob |
| [Build and installation](build.md) | Linux prerequisites, Photon build options and the exported CMake targets |
| [Plugin runtime](plugin-runtime.md) | Public coordination contracts, implementation and acceptance tests |
| [KiteCache routing and writer authority](kitecache.md) | Multi-shard registration, local admission, forwarding, takeover and failure boundaries |
| [SDK](sdk.md) | Chunk and Blob interfaces, append receipts, read buffers, seal decisions and slow RPC traces |
| [Blob SDK examples](sdk-examples.md) | Build and run C11 and C++17 readers and writers against a local cluster |
| [Chunk layout](chunk-layout.md) | Permanent header, data pages, checksums, write sequence and restart scanning |
| [Replica repair](replica-repair.md) | Selecting a repair operation, validating its source and publishing the result |
| [Chunk operations toolkit](chunk-tools.md) | Online status, replica checks, manual repair and read-only offline metadata inspection |
| [Per-process dashboards](../guides/process-dashboard.md) | Open one disk or service, inspect queues, browse process logs and check applied settings |
| [Observability](observability.md) | Metrics collection and delivery, periodic log summaries and per-request timing |
| [Alibaba Cloud benchmark](aliyun-lab.md) | Quote, run, measure and release the single-host, EC mini-cluster and multi-disk FDB benchmarks |
| [Common utilities](common.md) | Shared logging, bounded text formatting and clock conventions for service and SDK code |
| [Control-plane metastore](metastore.md) | Connection pool, transaction outcomes and schema deployment |
| [Coordinator](coordinator.md) | Cluster provisioning, SDK bootstrap, service discovery, disk leases and address resolution |
| [MetaServer](metaserver.md) | Network catalog, cluster binding, embedded metadata API, writer recovery and replicated or erasure-coded group publication |
| [Service discovery and startup configuration](service-discovery.md) | SDK and server YAML, Coordinator seeds and Consul registration |

[Disk placement and administrative isolation](disk-placement.md) covers operator admission, placement preferences and repair after disk isolation.
