# Alibaba Cloud storage benchmarks

Use `init` to configure the Alibaba Cloud CLI profile. Use `bench` to select a storage benchmark, see the live CNY quote and approve a run. The default preset is `mini-cluster`. For GPU inference experiments, see [GPU mini-cluster](#gpu-mini-cluster).

```sh
python3 deploy/aliyun/lab.py init --region cn-hangzhou --zone cn-hangzhou-b
python3 deploy/aliyun/lab.py bench --describe
python3 deploy/aliyun/lab.py bench --mode single --describe
python3 deploy/aliyun/lab.py bench --mode single --preview --campaign single-regression --budget 12
python3 deploy/aliyun/lab.py bench --approve RUN_ID
```

For multiple disks per host, three Coordinators, three MetaServers and FoundationDB, use [the standard and full cluster presets](../guides/aliyun-cluster-lab.md). The full preset can scale to nine client hosts for bandwidth tests.

## Deployment

| Preset | Hosts × SKU | vCPU / GiB per host | Sustained NIC | Services and data disk |
|---|---|---:|---:|---|
| mini-cluster | 8 × `ecs.i5.2xlarge` | 8 / 64 | 20 Gbit/s | One CS per host, 1,788 GiB local NVMe, 1 TiB image |
| mini-cluster | 4 × `ecs.c9ae.24xlarge` | 96 / 192 | 50 Gbit/s | Four SDKs per host |
| mini-cluster | 1 × `ecs.g8i.4xlarge` | 16 / 64 | 12 Gbit/s | Coordinator, MS and PostgreSQL |
| single | 1 × `ecs.i4r.4xlarge` | 16 / 128 | 8 Gbit/s | One Coordinator, MS, PostgreSQL, CS and SDK on the same host, 894 GiB local NVMe, 768 GiB image |

- Both presets use one sparse primary `device.img` on ext4 per CS with additional images created by the CS at format time, the default SPDK AIO engine and a 40 GiB PL1 boot disk per host. PostgreSQL and its WAL use a 16 GiB tmpfs.
- Mini-cluster uses EC_UAW 4+2 with two redo Chunks and 512 KiB stripes. Single uses one replica and local TCP. Both use 64 MiB Chunks and 4 GiB Blobs.
- In Hangzhou the presets use zone B for mini-cluster and J for single. Set `bench --zone ZONE` to override either, or use a different zone in `init`. Both use the x86-64 Ubuntu image `ubuntu_24_04_x64_20G_alibase_20261123.vhd`. Preview checks image and SKU availability before quoting. Availability and actual pricing depend on the account and zone. [Local NVMe instance specifications](https://www.alibabacloud.com/help/en/ecs/user-guide/instance-families-with-local-ssds)

## GPU mini-cluster

After `init`, run this command to check the GPU SKU, boot image and required disks in the selected zone. It quotes the storage and metadata groups at their respective quantities, sums their pay-as-you-go prices in CNY and estimates 30 and 45 minutes for the whole cluster. ECS applies minimum durations per billing window, and OSS charges separately for staging. Stock is confirmed at allocation time. Use `--describe` to inspect the topology offline. [ECS billing](https://help.aliyun.com/zh/ecs/pay-as-you-go-1)

```sh
python3 deploy/aliyun/lab.py gpu-mini-cluster --preview
```

The default is Hangzhou zone J. All four `ecs.gn8is.4xlarge` instances share a private vSwitch. Each has one NVIDIA L20 with 48 GB VRAM, 16 vCPUs, 128 GiB RAM, a 128 GiB PL1 ESSD boot disk and a 16 Gbit/s baseline private link. Use `--zone` to price another zone. [Instance specifications](https://help.aliyun.com/zh/ecs/user-guide/overview-of-instance-families#gn8is)

| GPU hosts | Inference processes on each host | KyteStore services | Storage |
|---|---|---|---|
| GPU 1–3 (`StorageNodes`) | vLLM, LMCache and the KyteStore adapter | One ChunkServer per host with a distinct node ID | One separately billed 1 TiB premium elastic ephemeral disk per host for KV data |
| GPU 4 (`MetadataNode`) | vLLM, LMCache and the same adapter | Coordinator, MetaServer and PostgreSQL | PostgreSQL data and WAL on the boot ESSD during the lab |

The ROS stack exports `InstanceIds` and `PrivateIps` for all four inference hosts, `StoragePrivateIps` for the three ChunkServers, and `MetadataPrivateIp` for the control services. Give every adapter the same `CoordinatorEndpoint` and cache namespace. At Blob creation set `replica_type = KYTESTORE_REPLICA` and set `replica_count` to the exported `CacheReplicaCount` (2). The SDK default is three. MS places each Chunk Group on two distinct eligible nodes. The SDK writes directly to both ChunkServers and needs both acknowledgements. A published range can be read from either eligible copy. The third CS provides a further placement candidate. Losing GPU 4 takes down discovery, the metadata service and its database together. [Blob SDK](sdk.md#redundancy-at-blob-creation) · [Elastic ephemeral disks](https://help.aliyun.com/zh/ecs/user-guide/elastic-ephemeral-disks)

Before loading the model, check the storage registrations from GPU 4 using the exported `CoordinatorEndpoint` as `Coordinator`. Expect one MS and three placement-eligible disks with distinct node IDs.

```sh
admin_tool topology --coordinator "$Coordinator"
```

For a cross-host trial use the same model revision, KV format and tensor-parallel layout (one GPU per inference instance). Publish a prefix from GPU 1, then request it with empty GPU and host caches on GPU 4. Every shared-cache payload read on GPU 4 must come from a remote CS. Repeat on the other workers and compare cold prefill, local reuse and shared reuse. Record P50/P95 time to first token, reused tokens, private NIC bytes and cache-disk throughput.

For infrastructure deployment, supply the quoted region, zone, image and a UTC ECS auto-release deadline. The default Ubuntu image is a base OS. Stage the NVIDIA driver, KyteStore services and SDK, compatible vLLM and LMCache builds, the adapter package and model through a prepared image or private storage. Price a prepared Linux image with `--image-id` and pass the same ID as `ImageId` to ROS. Delete the stack as soon as measurements are collected. [ROS template](../../deploy/aliyun/gpu-mini-cluster.ros.json)

## Measurement

The following workload and tuning tables cover the two PostgreSQL presets.

| Preset | Lanes per client host | I/O workers per SDK | RPC depth / memory per SDK | Connections per SDK/disk | SPDK AIO completion | I/O depth per CS |
|---|---:|---:|---|---|---|---:|
| single | 16 | 2 | 32 / 512 MiB | 8 | eventfd | auto |
| mini-cluster | 32 | 2 | 64 / 768 MiB | 8 | eventfd | auto |

Each lane issues one synchronous call at a time. The mini-cluster uses 128 application lanes across its four client hosts. The mini-cluster budget covers EC fan-out, dispatch and foreground encoding buffers. One CS process receives 50% of the smaller of host RAM and its effective cgroup allowance, including 256 MiB of RSS headroom. Its systemd unit enforces the same envelope with `MemoryMax`. A dedicated single-CS lab host can use `--cs-memory-percent 80`. When several CS processes share a host, divide its storage memory budget among them. The lab counts physical cores in the allowed storage CPU set and divides the budget among disks. Each CS derives workers and depth from its CPU budget, memory and partition count. With an explicit depth the lab caps the workers at one per available queue slot. Each eventfd wakes its submitting RTC when Linux AIO completes.

| Phase | SDK I/O | mini-cluster | single |
|---|---:|---:|---:|
| Client-to-CS TCP calibration | Four streams per target | 65 s | Omitted on local TCP |
| Sequential Append | 512 KiB | 300 s | 120 s |
| Random PRead, first pass | 4 KiB | 120 s | 120 s |
| Random PRead, second pass | 32 KiB | 120 s | 120 s |

- Publication completes before either read pass. Mini-cluster reads another client's closed Blobs. Single reads its own closed Blobs through a fresh SDK process. Each pass selects random offsets aligned to its own I/O size and validates every byte and the published EOF.
- The shared wall clock sets throughput. Histograms combine all participating SDKs. Each report includes logical GiB/s and calls/s, P50/P99, disk and NIC rates, disk queue depth, CPU-seconds per GiB, sampled memory and physical CS stage latency.
- Set `--lanes-per-client` (mini-cluster 4–128, single 1–128), `--sdk-workers` (1–64), `--connections-per-disk` (0 for the preset default of 8, or a positive ceiling), `--sdk-rpc-depth` (1–65,536), `--sdk-memory-mib`, `--cs-memory-percent` (1–90), `--aio-completion poll|eventfd`, or `--io-depth` (1–256) before requesting a quote. The execution, receipt and generated report use the approved settings.
- Reports from complete runs go under `docs/benchmarks/<mode>/YYYY-MM-DD-HHMMSS-CST.md`. Override the destination with `--report-dir`. Private raw receipts stay in the controller state directory and in `oss://BUCKET/kytestore-lab/RUN_ID/result.json`. Compare matching receipts with `python3 deploy/aliyun/report.py BASELINE.json CURRENT.json`.
- To use the original single-host concurrency and AIO settings on the current revision, pass `--mode single --lanes-per-client 16 --sdk-workers 4 --connections-per-disk 2 --aio-completion poll --io-depth 32`. For the original binaries and controller, check out revision `29bcde5`. [Single-host NVMe results](../benchmarks/single/2026-12-05-114605-CST.md)
- The [December 5 historical report](../benchmarks/mini-cluster/2026-12-05-013753-CST.md) measured 512 KiB reads. To repeat that workload, use the controller at Git revision `14f2a6b` with `bench --ref d870f85`. The current controller always uses the sizes in the table above.

## Approval and cleanup

- The controller needs Git, Python 3.10+, the Alibaba Cloud CLI with ossutil and the build dependencies for the selected KyteStore revision. Use `--bundle PATH --ref REVISION` for a clean prebuilt server package. Keep the controller running through teardown.
- `--describe` works offline. Approval binds the account, preset, benchmark and price ceiling for 15 minutes. All phases fit in a 15-minute measurement budget. Each ECS instance also gets a 45-minute auto-release deadline. First-format registration can use the remaining setup time after reserving the measurement windows and collection margin. The controller releases instances after collecting the result and verifies the boot disks and private network have gone.
- Manage a run with `bench --status RUN_ID` or `bench --release RUN_ID`. Use the same profile, state directory and campaign key on retries. The single and mini-cluster presets cap a round at CNY 52 and a campaign at CNY 100. The [FDB presets](../guides/aliyun-cluster-lab.md#preview-and-run) have separate limits. An uncertain release retains the full reservation in the locked ledger.
- The CLI profile needs STS caller identity, resource-group access, ECS image/pricing/lifecycle calls, Cloud Assistant, ROS private networking and read/write access to an unversioned same-region OSS bucket. Set a private bucket with `init --bucket NAME` or let the controller create one. There is no public IP or NAT gateway.
