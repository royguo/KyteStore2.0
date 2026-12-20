# Benchmark a multi-disk cluster on Alibaba Cloud

Run these commands at the repository root. The lab uses private ECS instances in one zone, the packaged Blob SDK, one ChunkServer per local NVMe and a three-host FoundationDB cluster. Use the [mini-cluster](../design/aliyun-lab.md) for the existing PostgreSQL baseline.

## Select a benchmark

Run `python3 deploy/aliyun/lab.py init` once to configure the CLI account, region and zone. The default is Hangzhou B. Run an offline check before requesting a quote.

```sh
python3 deploy/aliyun/lab.py bench --mode standard-cluster --describe
```

| Selection | Storage hosts | CS processes | SDK hosts | Total ECS | Default Blob protection |
|---|---:|---:|---:|---:|---|
| `--mode standard-cluster` | 4 | 16 | 2 | 9 | Three replicas |
| `--mode full-cluster` | 9 | 36 | 4 | 16 | EC_UAW 4+2 and two redo units |
| `--mode full-cluster --clients 9` | 9 | 36 | 9 | 21 | EC_UAW 4+2 and two redo units |

Use `--clients` to vary load independently of storage. Standard accepts 2–4 clients and full accepts 2–9. For a replication comparison on the same nine storage hosts, add `--protection replica3` to full. Each Group needs a distinct node per physical slot, including both redo units for EC_UAW. Both default layouts leave one additional eligible host. All storage hosts participate in ordinary placement. A lost host can still interrupt in-flight operations until discovery, lease expiry and recovery complete.

## Preview and run

The following commands request prices only. Select one for the next experiment.

```sh
python3 deploy/aliyun/lab.py bench --mode standard-cluster --preview
python3 deploy/aliyun/lab.py bench --mode full-cluster --preview
python3 deploy/aliyun/lab.py bench --mode full-cluster --clients 9 --preview
```

Each preview shows the role counts, image, workload, CNY price, round ceiling and a run ID. It reserves no capacity. Check the account's quota for the entire fleet. The two FDB presets require explicit approval even in an interactive terminal. Run the following command with the reviewed ID within 15 minutes to allocate the cluster. An expired preview, a controller change or a higher round ceiling requires a new preview.

```sh
python3 deploy/aliyun/lab.py bench --approve RUN_ID
```

To limit spending, lower `--budget` and `--campaign-budget` at preview. Use the same `--campaign` and local state directory across retries. The default campaign key is the current date. The following ceilings are safeguards in CNY. The provider determines the live price.

| Mode | Hourly | Round | Campaign |
|---|---:|---:|---:|
| Standard | 330 | 250 | 500 |
| Full | 700 | 530 | 1,060 |

The controller builds or verifies the clean server package and compiles the benchmark **before allocation**. Follow the [build guide](../design/build.md) and [cloud prerequisites](../design/aliyun-lab.md#approval-and-cleanup). The controller uses FoundationDB 7.4.8. It looks for `KYTE_FDB_SERVER` and `KYTE_FDB_CLI`, the binaries under `KYTE_FDB_ROOT/bin`, then executables on PATH. Missing tools are downloaded from the [pinned upstream release](https://github.com/apple/foundationdb/releases/tag/7.4.8) with SHA-256 verification. The private guests receive the executables through OSS.

The controller releases all resources together after collection or an error. The 45-minute ECS deadline limits the run even if the controller exits. Check `bench --status RUN_ID` and use `bench --release RUN_ID` if cleanup was interrupted. The controller verifies removal of the instances, boot disks, FDB volumes and private network. A failed cleanup keeps the reservation in the campaign ledger.

## Explore the throughput limit

Start with four clients on full, then raise the count to nine while holding the transport, protection and SDK settings constant. At nine clients both sides have 1.44 Tbit/s of aggregate nominal bandwidth per direction. Actual throughput depends on CPU, queue depth, disk service time and the physical bytes transferred by the protection scheme.

For an RDMA run use a build environment with librdmacm and libibverbs development files. The lab builds the RDMA variant automatically. To reuse a clean package, pass `--bundle PATH` at approval with the matching revision selected at preview.

```sh
python3 deploy/aliyun/lab.py bench --mode full-cluster --clients 9 --transport rdma --preview
```

The default data protocol is TCP. RDMA requests a primary ERI on each storage and SDK host, verifies the active device against its private IP, and enables both CS listeners. The guest needs access to the private Ubuntu mirror for the verbs provider and kernel modules. Management RPCs and the initial NIC calibration use TCP. A fallback, a mismatched connection log or missing transport evidence invalidates the SDK measurement.

| Step | What to check |
|---|---|
| TCP calibration, 65 seconds | Four streams to every storage host, distributed across the clients. Compare the measured rate to the NIC counters. |
| Append, 180 seconds | Sequential 512 KiB writes into 4 GiB Blobs with 64 MiB physical Chunk capacity. The clock starts after preflight. |
| Random PRead, 120 seconds per size | Each SDK host reads the next host’s published data at 4, 32 and 512 KiB. The driver validates the fetched bytes and the published length. |
| Report | Check logical GiB/s, calls/s, P50/P99, client and storage NIC rates, per-device throughput and queue depth, CS owner CPU and stage timing. FDB disk traffic is separate from CS disk totals. Mixed-host NIC counters include control traffic. |

Each client starts four SDK instances with four I/O workers each and 64 application lanes across the host. Vary `--lanes-per-client`, `--sdk-workers`, `--sdk-rpc-depth`, `--connections-per-disk` or CS `--io-depth` one at a time. Each disk process starts with its share of the physical cores in the storage CPU set and its share of the memory budget. The CS selects RTCs and queue depth [automatically](configuration.md#size-a-chunkserver-and-control-backpressure). Linux AIO uses eventfd. Dual TCP/RDMA listeners use a single RTC. RDMA reserves a registration budget per CS of 64 MiB plus 8 MiB per potential data stream. Nine clients with four SDKs each and eight connections per disk give 288 streams and a 2,368 MiB budget. This reservation is inside the CS memory envelope. Compare matching receipts with [report.py](../../deploy/aliyun/report.py). The controller prints the raw receipt and report paths. Use `--report-dir` at approval to put reports outside the source tree.

## Deployment and readiness

| Hosts | Services | Devices |
|---|---|---|
| First three storage hosts, `ecs.i5.16xlarge` | Four CS, one Coordinator and one FDB server per host | Four 3,576 GiB local NVMe disks and one dedicated 500 GiB ESSD PL2 for FDB data and logs |
| Remaining storage hosts, `ecs.i5.16xlarge` | Four CS per host | Four local NVMe disks |
| Three `ecs.g9i.4xlarge` | One MetaServer per host | System disk only |
| SDK hosts, `ecs.i5.16xlarge` | Benchmark and observer | Included NVMe disks stay untouched |

The controller checks the cloud inventory first. Each storage guest excludes the root device and verifies disk sizes and signatures. Each CS uses a separate ext4 mount and a 2,048 GiB SPDK AIO image. Four CS processes share one node configuration directory. The default aggregate CS budget is 75% of effective host RAM, divided equally among them. All four CS processes use the same [CPU placement policy](configuration.md#place-chunkserver-threads). The lab reserves the last 16 vCPUs for FDB, Coordinator and the OS, and excludes their SMT siblings from the storage pool. Mixed hosts use eight of the reserved vCPUs for FDB and two for Coordinator.

```mermaid
sequenceDiagram
    participant Lab
    participant FDB as FoundationDB × 3
    participant CO as Coordinator × 3
    participant MS as MetaServer × 3
    participant CS as Storage hosts
    participant SDK as SDK hosts
    Lab->>FDB: Start on dedicated volumes, configure double SSD once
    FDB-->>Lab: Three independent hosts, one host failure tolerated
    Lab->>CO: Apply schema once and start all instances
    Lab->>MS: Apply schema once and start with all CO seeds
    Lab->>CS: Start four disk processes per host
    CS->>CO: Register shared node ID and distinct disk IDs
    Lab->>CO: Check every directory and all MS endpoints
    Lab->>MS: Verify SDK namespace listing
    Lab->>SDK: Start synchronized workload
    SDK->>CO: Discover active MS endpoints
    SDK->>MS: Obtain mappings and publish writes
    SDK->>CS: Direct payload transfers
    SDK-->>Lab: Verified receipts and telemetry
```

All CO and MS processes share the FDB connection file and one physical KyteStore cluster ID. Each FDB host uses its own machine and locality zone ID. This setup tests host failures in one ECS availability zone. The benchmark leaves all hosts running during measurement. It never injects a failure automatically.
