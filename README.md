# KyteStore

[![Basic and mock unit tests on main](https://github.com/royguo/kytestore2.0/actions/workflows/ci.yml/badge.svg?branch=main&event=push)](https://github.com/royguo/kytestore2.0/actions/workflows/ci.yml?query=branch%3Amain+event%3Apush)
[![Changed-line coverage gate on main](https://github.com/royguo/kytestore2.0/actions/workflows/coverage.yml/badge.svg?branch=main&event=push)](https://github.com/royguo/kytestore2.0/actions/workflows/coverage.yml?query=branch%3Amain+event%3Apush)
[![Last measured overall core C/C++ line coverage on main](https://raw.githubusercontent.com/royguo/kytestore2.0/coverage-badges/core-line-coverage.svg)](https://github.com/royguo/kytestore2.0/actions/workflows/coverage.yml?query=branch%3Amain+event%3Apush)

**High-performance distributed blob storage for databases, caches, and file systems.**

Append data and read byte ranges with the C, C++ or Java Blob SDK. Run RocksDB, KiteCache and NeoFS on the same storage cluster.

[Quick Start](#quick-start) · [Architecture](#architecture) · [Plugins](#plugins) · [Performance](#performance) · [Documentation](#documentation)

> KyteStore is under active development and is not ready for production use.

[![Five-node Blob SDK benchmark. 4 KiB random reads reached 731,106 IOPS. 64 KiB random reads reached 36.13 Gbit/s.](assets/blob-sdk-benchmark.svg)](#performance)

*One client · One metadata node · Three storage nodes · TCP · One replica · [Test setup and latency](#performance)*

## Quick Start

[Prepare the Linux build dependencies](docs/design/build.md#prepare-a-linux-build), then run these commands from the repository root as a regular user.

```sh
./build.sh --jobs 8
export KYTESTORE_PREFIX="$PWD/output/release/sdk"
export PATH="$PWD/output/release/server/bin:$PWD/output/release/server/tools:$PATH"
chunk_tools --version
```

The build runs the local tests and creates separate [server and SDK packages](docs/design/build.md#relocatable-linux-bundle). Add `--bindings=java` to the build command to include the [Java SDK](docs/guides/java-sdk.md) with JDK 17 or later.

1. [Start a single-node cluster](docs/design/quickstart.md) in the same shell. Use an existing FoundationDB cluster or configure PostgreSQL, and choose a filesystem that supports direct I/O.
2. [Write and read your first Blob](docs/design/sdk-examples.md#build-and-run). The C and C++ examples print `hello from C` and `hello from C++` after reading back the published bytes.

## Architecture

![Applications and plugins use the Blob SDK. Coordinator and MetaServer share a MetaStore. The SDK reads and writes directly to ChunkServers.](assets/kytestore-architecture.png)

- **Control plane.** [Coordinator](docs/design/coordinator.md) tracks services and disks. [MetaServer](docs/design/metaserver.md) manages Blob names, writer leases and Chunk Group mappings. Both persist their state in [MetaStore](docs/design/metastore.md).
- **Data path.** With a cached route, the SDK sends reads and appends directly to the target ChunkServers over [TCP or RDMA](docs/design/service-discovery.md#chunkserver-data-transports).
- **Disk I/O.** One ChunkServer runs per disk. Its run-to-completion workers use Photon coroutines and [SPDK](docs/design/build.md#chunkserver-storage-target) to submit and complete I/O.
- **Data protection.** Choose [replication or erasure coding](docs/design/sdk.md#redundancy-at-blob-creation) per Blob. CRC32C protects RPC payloads and stored pages.

A `cluster_id` identifies a physical cluster. Applications can reuse the same Blob name in different [namespaces](docs/guides/blob-namespaces.md). Omitting the namespace ID selects `default` (ID 1).

## Plugins

| Plugin | Use case | How it works |
| --- | --- | --- |
| [RocksDB](docs/guides/plugin-rocksdb.md) | Key-value engine | One Primary writes a shared database. Read-only Secondaries catch up independently. |
| [KiteCache](docs/guides/plugin-kitecache.md) | Distributed cache | Writers manage TTL and LRU per bucket. Read followers serve published data. |
| [NeoFS](docs/guides/plugin-neofs.md) | Distributed file system | Clients perform parallel I/O through native APIs, [HDFS adapters](docs/guides/plugin-neofs.md#use-the-hdfs-adapter) or an optional [Linux FUSE mount](docs/guides/plugin-neofs.md#mount-neofs-on-linux). |

After the core build, run the command for the plugin you need. Each command reuses the SDK in `output/release/sdk/` and writes to `output/<plugin>/`.

```sh
./build.sh --plugin rocksdb
./build.sh --plugin kitecache
./build.sh --plugin neofs
```

Use `./build.sh --list-plugins` to discover plugins and `./build.sh --plugin neofs --help` for build options. [Shared plugin capabilities](docs/design/plugin-runtime.md)

## Performance

In the five-node test, one Blob SDK client reached **731,106 IOPS** on 4 KiB random reads and **36.13 Gbit/s** on 64 KiB random reads with the SDK chunk cache disabled.

<details>
<summary>Show all six workloads, latency percentiles and cluster settings</summary>

On 2026-12-21, one C++ client ran on a five-node Alibaba Cloud ECS cluster in `cn-hangzhou-b`. Each result is the median of three 20-second trials. Gbit/s counts application payload. P50 and P99 measure the time from SDK submission to callback.

| Operation | I/O size | IOPS | Gbit/s | P50 (ms) | P99 (ms) |
|---|---:|---:|---:|---:|---:|
| Random read | 4 KiB | 731,106 | 23.96 | 0.992 | 1.728 |
| Sequential read | 4 KiB | 1,095,829 | 35.91 | 0.544 | 1.856 |
| Append | 4 KiB | 1,065,562 | 34.92 | 0.960 | 2.176 |
| Random read | 64 KiB | 68,905 | 36.13 | 1.344 | 2.688 |
| Sequential read | 64 KiB | 68,708 | 36.02 | 0.544 | 1.280 |
| Append | 64 KiB | 70,562 | 36.99 | 4.864 | 13.824 |

- **Cluster** — KyteStore `d2ba6c2`, TCP, one replica. One `ecs.c9i.2xlarge` ran Coordinator, MetaServer and PostgreSQL. Each of three `ecs.i4.2xlarge` storage nodes ran one ChunkServer with six RTC workers, 24 manually configured partitions and I/O depth 120. Each node used a 512 GiB SPDK AIO image on a 1,788 GiB local NVMe drive.
- **Client** — One SDK process ran on `ecs.c9i.16xlarge` with a 2 GiB SDK memory budget and the SDK chunk cache disabled. The C++20 benchmark used Clang 16 and libc++. Separate iperf3 runs across the three storage nodes measured 36.12 Gbit/s into the client and 37.70 Gbit/s out.
- **Workload** — The test started with 24 Blobs containing 1 GiB each. `AppendAsync` grew the dataset to 544.2 GiB. Reads used `PReadAsync` with sequential offsets or uniformly random offsets aligned to the I/O size. Each 4 KiB test used all 24 Blobs. The 64 KiB reads used 12. Queue depth (QD) is per handle. At this revision the CPU budget limited network workers. The [current SDK](docs/guides/configuration.md#size-blob-sdk-workers) counts all SDK-owned workers.
- **Timing and checks** — Blob creation, lookup, open, warm-up, final `SyncBlobMeta` and close ran outside the timed windows. The client checked each append receipt, verified a marker for the Blob and offset every 4 KiB on reads and compared full payloads in separate validation runs.

| Operation | I/O size | Handles × QD | CPU budget | Lane limit per disk | Max in-flight RPCs |
|---|---:|---:|---:|---:|---:|
| Random read | 4 KiB | 24 × 32 | 8 | 24 (auto) | 128 |
| Sequential read | 4 KiB | 24 × 32 | 8 | 24 (auto) | 128 |
| Append | 4 KiB | 24 × 48 | 8 | 16 | 128 |
| Random read | 64 KiB | 12 × 8 | 2 | 8 | 128 |
| Sequential read | 64 KiB | 12 × 4 | 3 | 6 | 128 |
| Append | 64 KiB | 24 × 16 | 8 | 16 | 128 |

</details>

[Multi-file NeoFS and KyteStore results](docs/benchmarks/README.md) · [Run a benchmark](tools/bench_tool/README.md) · [Cloud test lab](docs/guides/aliyun-cluster-lab.md)

## Documentation

| Get started | Develop | Operate |
| --- | --- | --- |
| [Build and install](docs/design/build.md) | [C and C++ Blob SDK](docs/design/sdk.md) | [Cluster administration](docs/guides/cluster-admin.md) |
| [Single-node deployment](docs/design/quickstart.md) | [Java 17 SDK](docs/guides/java-sdk.md) | [Process dashboards](docs/guides/process-dashboard.md) |
| [Configuration](docs/guides/configuration.md) | [Asynchronous reads](docs/design/sdk-examples.md#asynchronous-random-read) | [Inspect a Blob](docs/guides/cluster-admin.md#inspect-a-blob) |
| [AI agent manual](USER_SKILLS.md) | [Local SSD read cache](docs/guides/sdk-chunk-cache.md) | [Replica repair](docs/design/replica-repair.md) |

[All documentation](docs/README.md) · [Release notes](releases/README.md)

## Limitations

A Blob has one active writer, a name of 1–1,024 bytes and up to 128 GiB of retained data. An Append or PRead accepts up to 64 MiB. The SDK splits transfers above 8 MiB and does not guarantee atomicity across the resulting requests. MultiPRead accepts up to 128 ranges totaling 64 MiB. [SDK contracts](docs/design/sdk.md)

## Contributing

We welcome [bug reports](https://github.com/royguo/KyteStore2.0/issues), reproducible workloads and focused pull requests. See the [contribution guide](CONTRIBUTING.md), [coding rules](CODING_RULES.md) and [test and coverage guide](tests/README.md#hosted-coverage).

KyteStore 2.0 is an AI-assisted rewrite of the commercial KyteStore 1.0. [AGPL-3.0-only](LICENSE) · [Third-party notices](THIRD_PARTY.md)
