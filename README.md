# KyteStore

[![Basic and mock unit tests on main](https://github.com/royguo/kytestore2.0/actions/workflows/ci.yml/badge.svg?branch=main&event=push)](https://github.com/royguo/kytestore2.0/actions/workflows/ci.yml?query=branch%3Amain+event%3Apush)
[![Changed-line coverage gate on main](https://github.com/royguo/kytestore2.0/actions/workflows/coverage.yml/badge.svg?branch=main&event=push)](https://github.com/royguo/kytestore2.0/actions/workflows/coverage.yml?query=branch%3Amain+event%3Apush)
[![Last measured overall core C/C++ line coverage on main](https://raw.githubusercontent.com/royguo/kytestore2.0/coverage-badges/core-line-coverage.svg)](https://github.com/royguo/kytestore2.0/actions/workflows/coverage.yml?query=branch%3Amain+event%3Apush)

KyteStore is a plugin-first, general-purpose distributed BLOB storage system that can power your database, object store, and more.

[![Five-node Blob SDK benchmark. 4 KiB random reads reached 731,106 IOPS. 64 KiB random reads reached 36.13 Gbit/s.](assets/blob-sdk-benchmark.svg)](#five-node-blob-sdk)

*One Blob SDK client and three ChunkServers over TCP with a single replica. [Results and test setup](#five-node-blob-sdk) · [AdminServer topology](docs/guides/cluster-admin.md)*

**NOTE:**
- KyteStore (2.0) is a rewrite of the existing commercial product KyteStore 1.0 via AI-assisted coding.
- KyteStore is currently under active development, and all contributions are welcome.
- KyteStore is currently **NOT production ready**, please use it with caution.

[Get started](#build-from-source) · [AI agent manual](USER_SKILLS.md) · [C and C++ SDK guide](docs/design/sdk.md) · [Release notes](releases/README.md)

## Features

- **Plugin First.** Plugins build on the public Blob C API, directly or through its C++ wrapper. This lets adapters expose database or object-storage APIs while sharing the same Blob I/O path. [SDK plugin design](docs/design/sdk.md#sdk-plugins)
- **Append-only Blobs.** Append bytes, read one or more ranges by absolute offset, and publish the confirmed length with `SyncBlobMeta` or `Close`. The C11, C++17 and Java 17 SDKs support asynchronous reads, appends, [metadata publication and close](docs/design/sdk.md#asynchronous-publication-and-close).
- **Replication and erasure coding.** Choose the replica count or Reed–Solomon geometry per Blob. `EC_UAW` protects partial stripes with replicated redo and accepts byte-granular appends. `EC_AW` accepts full stripes. [Protection modes](docs/design/sdk.md#redundancy-at-blob-creation)
- **Local SSD read cache.** SDK handles can share a bounded, checksum-verified cache for repeated Blob reads. [Configure the Chunk cache](docs/guides/sdk-chunk-cache.md)
- **Zero-copy I/O.** ChunkFS shares DMA-backed pages with the RPC path for eligible transfers. CRC32C protects RPC payloads and stored pages. [Chunk layout](docs/design/chunk-layout.md)
- **Run-to-completion with SPDK.** One ChunkServer serves each disk. Photon coroutines submit I/O and handle SPDK completions on the disk's owner thread. The standard Linux configuration uses SPDK blobstore over direct AIO. [Storage configuration](docs/design/build.md#chunkserver-storage-target)

## Architecture

![Applications access the Blob SDK through C11, C++17 or JNI. The SDK plugins are RocksDB (KV Engine), KiteCache (Remote Cache) and NeoFS (Filesystem). Coordinator and MetaServer share a MetaStore. Its backends are labeled PostgreSQL, MySQL and FoundationDB. The SDK sends data directly to one ChunkServer process per disk.](assets/kytestore-architecture.png)

C applications call the public ABI in `libkytestore_sdk`. The C++17 wrapper and Java 17 JNI binding use the same ABI. Independent reads on a shared read-only handle can finish out of order. Choose [ordered read completion](docs/design/sdk.md#read-completion-order) if your application relies on FIFO callbacks. [SDK interface](docs/design/sdk.md#blob-interface) · [Java SDK guide](docs/guides/java-sdk.md)

The RocksDB plugin opens the same logical database directory from one Primary and multiple read-only Secondary processes. It builds separately against an installed KyteStore SDK. The [KiteCache Plugin](docs/guides/plugin-kitecache.md) provides the key-value cache API over the same Blob SDK. [RocksDB user guide](docs/guides/plugin-rocksdb.md)

The SDK discovers services through Coordinator and caches Chunk Group routes from MetaServer. With a cached route, the SDK sends Append and PRead directly to the ChunkServer process that owns the target disk. Each process runs Photon and ChunkFS and submits I/O through SPDK. ChunkServer can serve TCP, native RDMA or both on the same disk. The SDK tries TCP first by default. Set `SdkOptions::transport_protocol` to `TransportProtocol::kRDMA` to try RDMA first. If the selected protocol cannot connect, the SDK tries the other advertised port on the same disk and logs the reason and outcome. RDMA connections choose their scatter width and in-flight depth automatically. An SDK can override either setting or probe a live disk before issuing I/O. [Data transport configuration](docs/design/service-discovery.md#chunkserver-data-transports) · [SDK probe example](docs/design/sdk.md#rdma-payload-placement) · [System design and guides](docs/design/README.md)

Each physical cluster has one stable 64-bit `cluster_id`. Coordinator publishes it to MetaServer, ChunkServer and the SDK. Within that cluster, applications choose a business namespace by numeric ID. A Blob ID encodes the cluster ID (64 bits), namespace ID (16 bits) and a sequence reserved by MetaServer (48 bits).

[Coordinator](docs/design/coordinator.md) and [MetaServer](docs/design/metaserver.md) run as separate processes. Coordinator manages disk sessions, service discovery and SDK topology on TCP port 9700 by default. MetaServer manages the Blob catalog on port 9800. Both persist their state in [MetaStore](docs/design/metastore.md). See [Coordinator configuration](docs/design/service-discovery.md#coordinator-deployment-settings) for the executable, seed addresses and monitoring labels.

## Blob namespaces

Every cluster starts with namespace `default` (ID `1`). Omitting the namespace ID selects it. Two applications can use the same Blob name in different namespaces. With `blob_tool` on your path and `KYTE_COORDINATOR_ENDPOINTS` set, create a namespace before using its ID.

```sh
blob_tool namespace-create --namespace-id 42 --name orders --description "Order events"
blob_tool create --namespace-id 42 --name events/today --capacity 1048576
blob_tool lookup --namespace-id 42 --name events/today
blob_tool list --namespace-id 42 --prefix events/
blob_tool list --prefix events/
blob_tool namespace-list
```

The first `list` reads namespace 42. The second reads only `default`. An empty prefix lists every live binding in the selected namespace. `namespace-list` shows the ID, current name, soft-deletion flag and description. Renaming preserves the ID. Soft deletion preserves the namespace, its existing Blobs and the ability to create a late Blob using its ID. [Namespace usage and cluster topology](docs/guides/blob-namespaces.md)

To [unlink names by prefix](docs/guides/blob-namespaces.md#unlink-names-by-prefix), pause writers and supply an explicit namespace ID and a nonempty prefix. The Blob SDK preserves aliases outside that prefix and reports partial progress.

## Benchmarks

The local MetaStore comparison runs the same MetaServer operations on PostgreSQL and FoundationDB. The measurements include Blob creation, map reads, writer publication and Seal processing. [Single-host measurements](docs/benchmarks/single/2026-12-06-metastore.md)

### Five-node Blob SDK

On 2026-12-21, one C++ client ran three 20-second trials per workload on five Alibaba Cloud ECS instances in `cn-hangzhou-b`. The table reports the median of each metric. Gbit/s counts application payload. P50 and P99 come from histograms of time from SDK submission to callback.

| Operation | I/O size | IOPS | Gbit/s | P50 (ms) | P99 (ms) |
|---|---:|---:|---:|---:|---:|
| Random read | 4 KiB | 731,106 | 23.96 | 0.992 | 1.728 |
| Sequential read | 4 KiB | 1,095,829 | 35.91 | 0.544 | 1.856 |
| Append | 4 KiB | 1,065,562 | 34.92 | 0.960 | 2.176 |
| Random read | 64 KiB | 68,905 | 36.13 | 1.344 | 2.688 |
| Sequential read | 64 KiB | 68,708 | 36.02 | 0.544 | 1.280 |
| Append | 64 KiB | 70,562 | 36.99 | 4.864 | 13.824 |

<details>
<summary>Cluster, workload and SDK settings</summary>

- **Cluster** — KyteStore `d2ba6c2`, TCP, one replica. One `ecs.c9i.2xlarge` ran Coordinator, MetaServer and PostgreSQL. Each of three `ecs.i4.2xlarge` storage nodes ran one ChunkServer with six RTC workers, 24 manually configured partitions and I/O depth 120. Each node used a 512 GiB SPDK AIO image on a 1,788 GiB local NVMe drive.
- **Client** — One SDK process ran on `ecs.c9i.16xlarge` with a 2 GiB SDK memory budget and the SDK chunk cache disabled. The C++20 benchmark used Clang 16 and libc++. Separate iperf3 runs across the three storage nodes measured 36.12 Gbit/s into the client and 37.70 Gbit/s out.
- **Workload** — The test started with 24 Blobs containing 1 GiB each. `AppendAsync` grew the dataset to 544.2 GiB. Reads used `PReadAsync` with sequential offsets or uniformly random offsets aligned to the I/O size. Each 4 KiB test used all 24 Blobs. The 64 KiB reads used 12. Queue depth (QD) is per handle. In the benchmarked release the CPU budget limited network workers. The [current SDK](docs/guides/configuration.md#size-blob-sdk-workers) counts all SDK-owned workers.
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

### EC_UAW mini-cluster

| Role | Alibaba Cloud instances | Deployment |
|---|---|---|
| Storage | 8 × `ecs.i5.2xlarge` (8 vCPU, 64 GiB each) | One ChunkServer per local NVMe SSD, 20 Gbit/s per host |
| Clients | 4 × `ecs.c9ae.24xlarge` (96 vCPU, 192 GiB each) | 4 clients × 4 SDKs, 50 Gbit/s per host |
| Control | 1 × `ecs.g8i.4xlarge` (16 vCPU, 64 GiB) | Coordinator, MetaServer and PostgreSQL on tmpfs |

With EC_UAW 4+2 and 512 KiB I/O, the four clients sustained **8.631 GiB/s sequential append** and **15.919 GiB/s random read** over separate five-minute windows. A fresh-SDK read replay reached **15.779 GiB/s**. [Full report (2026-12-05)](docs/benchmarks/mini-cluster/2026-12-05-013753-CST.md) · [Reproduce the benchmark](docs/design/aliyun-lab.md) · [Local workloads](tests/README.md#benchmarks) · [Packaged workload examples](tools/bench_tool/README.md)

## Build from source

From the repository root on Linux, use `build.sh` to create a release package in `output/`. The default toolchain is Clang with libc++. [One-time dependency setup](docs/design/build.md#prepare-a-linux-build)

```sh
./build.sh --jobs 8
```

To include the Java JAR, Maven POM and JNI library in the SDK package, use `./build.sh --bindings=java` with a Linux JDK 17 or newer.

For a local installation, choose a prefix and use it for the single-node quickstart.

```sh
export KYTESTORE_PREFIX="$HOME/.local/kytestore"
./build.sh --install-only --output "$KYTESTORE_PREFIX"
"$KYTESTORE_PREFIX/bin/chunk_tools" --version
```

Daily builds run the full local test suite with PostgreSQL, Photon and SPDK before packaging. GitHub requires basic and mock unit tests to cover at least 90% of added or modified executable core C/C++ lines in `src/` and `include/`. The coverage check also reports the overall percentage for that scope. [Test and coverage guide](tests/README.md#hosted-coverage)

Run `./build.sh --help` for build options. [Packaging guide](docs/design/build.md#relocatable-linux-bundle)

## Plugin Design

Build the SDK once with `./build.sh`. Use `--list-plugins` to discover independent drivers, then select one with `--plugin NAME`. Each invocation runs that plugin's build and tests against the installed SDK and writes to `output/NAME/`. It skips the core build and other plugins.

```sh
./build.sh --list-plugins
./build.sh --plugin rocksdb
./build.sh --plugin kitecache
./build.sh --plugin neofs
```

The original `./build_plugins.sh --plugin NAME` entry point uses the same driver. The launcher prefers `output/release/sdk/` and falls back to `output/debug/sdk/`. Select one explicitly with `--release` or `--debug`, or use `--sdk PREFIX` for another installation. `--output DIR` selects the final plugin directory. Run `./build.sh --plugin NAME --help` for driver options. [Shared SDK, MS and Coordinator capabilities](docs/design/plugin-runtime.md)

### RocksDB Plugin

RocksDB produces a versioned archive and SHA-256 file in `output/rocksdb/`. Its package includes `db_bench`, `ldb` and `sst_dump`. Use `kyte-rocksdb-admin` for read-only inspection of a live logical database. [Operator commands](plugin/rocksdb/README.md#operator-tools) · [Run the Primary and Secondary example](plugin/rocksdb/examples/README.md)

The Primary and each Secondary open the same directory in the same business namespace. An open can register a missing namespace from its numeric ID and display name. Omitting the namespace selects `default` (ID 1). The SDKs resolve file locations through the control plane and read or write file bytes directly on the ChunkServers. [Open a database in a business namespace](docs/guides/plugin-rocksdb.md#choose-a-business-namespace)

![RocksDB clients use the Blob SDK for Coordinator discovery, MetaServer routing and direct I/O on three KyteStore storage nodes.](docs/guides/images/rocksdb-plugin-architecture.png)

### KiteCache Plugin

[KiteCache](docs/guides/plugin-kitecache.md) is a distributed key-value cache for data that applications can regenerate. Each business namespace has its own cache. Writers and read followers share one SDK and must each [specify their shards](docs/guides/plugin-kitecache.md#choose-shard-placement). Nonlocal reads rotate among serving writers and followers. Mutations take at most one peer hop to the owner, which enforces TTL, LRU and the bucket's share of the user byte limit. Loss of any shard lease stops the writer and its Coordinator heartbeat. [Restart it explicitly](docs/guides/plugin-kitecache.md#restart-a-stopped-writer).

![SDK A serves even buckets through Shard 0. SDK B serves odd buckets through Shard 1. SDK A forwards a read for Bucket 3 to SDK B over TCP and receives the result.](docs/guides/images/kitecache-plugin-architecture.png)

[Read-only Followers](docs/guides/plugin-kitecache.md#choose-a-read-path) let training workers read published data directly from KyteStore and tolerate some delay. The [KiteCache dashboard](docs/guides/cluster-admin.md#monitor-kitecache-applications) shows live SDK roles, reader freshness and writer grant losses.

RocksDB compaction runs on the writer and streams files directly between KyteStore Blobs. The default is one replica for user data. Policy indexes, directories and the instance descriptor always use three replicas. Confirmed file loss resets the affected bucket. Other healthy buckets keep serving. [Run the C++ example](docs/guides/plugin-kitecache.md#run-the-example) · [Recovery and retries](docs/guides/plugin-kitecache.md#recovery-and-retries)

### NeoFS Plugin

[NeoFS](docs/guides/plugin-neofs.md) provides C++ and C filesystem APIs with HDFS-style adapters and an optional [Java Hadoop FileSystem](docs/guides/plugin-neofs.md#use-the-java-sdk). A NeoFS MetaServer can serve several shards and take over vacant shards after the old leases expire. Clients can reuse cached Extent mappings to read immutable data directly through the Blob SDK. [Start a filesystem](docs/guides/plugin-neofs.md#start-a-filesystem) · [Monitor capacity and GC](docs/guides/cluster-admin.md#monitor-neofs) · [Read a training dataset](docs/guides/plugin-neofs.md#read-a-training-dataset) · [Recover a writer](docs/guides/plugin-neofs.md#recover-a-writer)

## Deploy a single-node cluster

Point Coordinator and MS at an existing FoundationDB cluster and use a filesystem that supports direct I/O for CS. PostgreSQL is available through an explicit backend setting. The quickstart creates the service schemas, starts all three servers and reads back a single-replica Blob. [Single-node quickstart](docs/design/quickstart.md)

Inspect a running service's queues, settings and logs through its management port. [Open a server dashboard](docs/guides/process-dashboard.md) · [Deploy the cluster console](docs/guides/cluster-admin.md)

For a single disk, run [`cs_bench local`](tools/bench_tool/README.md#single-disk-chunkserver) in an empty scratch directory to measure the ChunkServer storage path before deploying the cluster.

For an Alibaba Cloud benchmark, run `python3 deploy/aliyun/lab.py init` once, then `python3 deploy/aliyun/lab.py bench`. Review the mini-cluster price and time limit, and retrieve the Blob I/O results from OSS. [Cloud test lab](docs/design/aliyun-lab.md)

For multi-disk performance testing, preview a three-replica cluster with `python3 deploy/aliyun/lab.py bench --mode standard-cluster --preview`. Select `--mode full-cluster --clients 9` for 36 ChunkServer processes and nine load hosts. Both presets use three Coordinators, three MetaServers and FoundationDB. [Multi-disk cluster guide](docs/guides/aliyun-cluster-lab.md)

For a custom node count or instance type, use `python3 deploy/aliyun/lab.py dev --preview` to check inventory and cost. Use `rdma-link` to measure the network or `sdk-transport` to compare verified 4 KiB and 1 MiB Blob reads and appends over TCP and native RDMA on the same ECS pair. [Network benchmark](docs/guides/aliyun-dev-lab.md#verify-the-basic-rdma-link-and-tune-send-depth) · [SDK benchmark](docs/guides/aliyun-dev-lab.md#compare-small-and-large-blob-io-on-the-gpu-free-erdma-pair) Native RDMA uses RC SEND/RECV for control and small I/O. On eligible large SDK reads and appends, the CS transfers payloads directly between its storage pages and the SDK buffers using RDMA WRITE or READ. The SDK transport experiment supports independent concurrent Blob handles. [Transport configuration](docs/design/service-discovery.md#chunkserver-data-transports)

Give the SDK, MS and CS the Coordinator seeds for one cluster. The SDK accepts C or C++ options or a YAML file. All three servers accept startup flags and per-role YAML files. Coordinator can optionally register itself with a Consul agent after its metastore is ready. The packages include configuration examples under `share/kytestore/examples/`. [Service discovery and startup configuration](docs/design/service-discovery.md)

```sh
export PATH="$KYTESTORE_PREFIX/bin:$KYTESTORE_PREFIX/tools:$PATH"
```

### Asynchronous random read

This example reads two random bytes from an existing Blob with one `MultiPReadAsync` call. Link `KyteStore::sdk` and pass a Coordinator address and Blob name. [Build and run the C and C++ examples](docs/design/sdk-examples.md#build-and-run)

<details>
<summary>Complete C++17 example</summary>

```cpp
#include <kytestore/cpp/sdk.h>

#include <future>
#include <iostream>
#include <random>
#include <utility>

class Completion final : public kytestore::BlobCompletion {
 public:
  std::promise<kytestore::Status> result;
  void Done(kytestore::Status status) noexcept override {
    auto signal = std::move(result);
    signal.set_value(std::move(status));
  }
};

int main(int argc, char** argv) {
  if (argc != 3) return 2;
  kytestore::Sdk sdk;
  kytestore::BlobId id{};
  kytestore::BlobStat stat{};
  kytestore::BlobHandle reader;
  auto s = sdk.Initialize({argv[1]});
  if (s.ok()) s = sdk.LookupBlobId(argv[2], id);
  if (s.ok()) s = sdk.StatBlob(id, stat);
  if (s.ok()) s = sdk.OpenBlob(id, kytestore::BlobOpenMode::ReadOnly, reader);
  if (!s.ok()) return 1;
  if (stat.first_valid_offset == stat.used_size_bytes) return 0;

  std::random_device rng;
  std::uniform_int_distribution<uint64_t> pick(stat.first_valid_offset, stat.used_size_bytes - 1);
  unsigned char bytes[2]{};
  kytestore::BlobReadRange ranges[] = {{pick(rng), &bytes[0], 1, 0, {}}, {pick(rng), &bytes[1], 1, 0, {}}};
  Completion done;
  auto finished = done.result.get_future();
  s = reader.MultiPReadAsync(ranges, 2, done);
  if (!s.ok()) return 1;  // Only admitted requests deliver a callback.
  if (!finished.get().ok()) return 1;
  for (size_t i = 0; i < 2; ++i) {
    if (ranges[i].bytes_read != 1) return 1;  // The retained range may have changed since StatBlob.
    std::cout << ranges[i].offset << ' ' << static_cast<unsigned>(bytes[i]) << '\n';
  }
}
```

</details>

## Limitations

A Blob has one active writer, a name of 1–1,024 bytes and up to 128 GiB of retained data. An Append or PRead accepts up to 64 MiB. The SDK splits transfers above 8 MiB and does not guarantee atomicity across the resulting requests. MultiPRead accepts up to 128 ranges totaling 64 MiB. [SDK contracts](docs/design/sdk.md)

## Contributing

We welcome bug reports, reproducible workloads and focused pull requests. [Contribution guide](CONTRIBUTING.md) · [Coding rules](CODING_RULES.md) · [Issues](https://github.com/royguo/kytestore2.0/issues)

KyteStore is licensed under AGPL-3.0-only. [License](LICENSE) · [Third-party notices](THIRD_PARTY.md)
