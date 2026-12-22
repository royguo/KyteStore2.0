# Run a private experiment on Alibaba Cloud

The `dev` profile runs parameterized experiments on pay-as-you-go ECS instances in one VPC and zone. All steps in a run share the same machines, private addresses and release deadline. The controller collects their output and releases the resources together when the experiment ends.

## Preview and approve a run

Run `python3 deploy/aliyun/lab.py init` once to configure the CLI account. To inspect a plan offline or request current inventory and CNY pricing, use the following commands from the repository root.

```sh
python3 deploy/aliyun/lab.py dev --describe --experiment fio-rdma
python3 deploy/aliyun/lab.py dev --preview --experiment fio-rdma --zone cn-hangzhou-b --budget 2
```

Preview checks the selected image, instance and disk availability, eRDMA capability and the estimated cost for the selected lifetime. The printed estimate includes the system disks and a three-minute billing allowance. The final invoice follows ECS billing. A preview lasts 15 minutes and reserves neither capacity nor funds.

Review the account, zone, roles, cost and expiry. After the operator explicitly approves the purchase, pass the printed run ID to the execution command. A changed controller or plan, a higher hourly quote or an expired preview requires a fresh preview. The run records the scripts at preview time.

```sh
python3 deploy/aliyun/lab.py dev --approve RUN_ID
```

Each instance gets a private IP, a system disk and an independent ECS auto-release deadline. Cloud Assistant runs the scripts. The controller releases the instances and their private network after success or failure. If the controller stops, use the same run ID to inspect its last saved state or retry cleanup. The default deadline is 60 minutes. It can be set with `--ttl-minutes`, starting at 30 minutes.

```sh
python3 deploy/aliyun/lab.py dev --status RUN_ID
python3 deploy/aliyun/lab.py dev --release RUN_ID
```

## Five-node Blob SDK and NeoFS lab

Use the `runtime-five` preset to size repeated TCP tests of the two SDKs on the same machines.
It places all five instances in one zone, with a 55-minute auto-release deadline.

| Role | Count | Default instance type | Intended workload |
| --- | ---: | --- | --- |
| store | 3 | ecs.i4.2xlarge | One ChunkServer per local NVMe disk |
| meta | 1 | ecs.c9i.2xlarge | PostgreSQL, Coordinator, MetaServer and NeoFS MetaServer |
| client | 1 | ecs.g9i.16xlarge | Blob SDK and NeoFS clients, one workload at a time |

```sh
python3 deploy/aliyun/lab.py dev --describe --experiment runtime-five
python3 deploy/aliyun/lab.py dev --preview --experiment runtime-five --zone cn-hangzhou-b
```

Use the [matching NeoFS workload](../../plugin/neofs/bench/runtime-five.json) with the
[trial launcher](../../plugin/neofs/bench/README.md#five-node-runtime-trial) once the services are online.
Keep disk formatting in the initial provisioning step. A service manager can restart a process during
an OS update. Its saved command must reopen existing storage without `--format-spdk`. Check all
service PIDs, renewals and readback before resuming a measurement after any restart. On the
single-owner profile, wait for `kytestore_neofs_assigned_shards` to reach four. The metrics
listener can respond while journal recovery is still in progress.

Check for image initialization and package upgrades on all five hosts before timing.
Correlate connection failures with network, PostgreSQL and service restarts in the system journal.
If the machine restarted a dependency during a measurement, keep the logs and repeat the
interrupted phase only after all expected shards are serving again.

Plan disk image capacity for the cumulative bytes across all passes. Include replicas, new write
sets, metadata and data awaiting GC. Check each CS with `kytestore_chunkserver_disk_free_bytes`
and `kytestore_chunkserver_disk_physical_used_bytes` before another write phase. The write
watermark applies to the image even when the host filesystem has free space. Keep failed phases
out of throughput samples and retain their logs. On `OUTCOME_UNKNOWN` with cause `NO_SPACE`,
check the affected files after recovery before resuming or switching to a fresh workload directory.

Use `--role client=1@ecs.c9i.16xlarge` to change the client where available.
The built-in step records CPU, memory, disks and network devices without writing to the local disks.
An approved inventory run releases the cluster when the step finishes. For throughput tests, use the preset
as the starting point for a [custom experiment](#supply-a-custom-experiment) with application steps
in the same run. Compare both builds on preloaded data, keep the CPU budget and concurrency fixed,
and record network and disk counters alongside 4 KiB and 64 KiB results. A price preview applies
to the chosen billing mode and instance types.

## Compare eRDMA and TCP with fio

The preset starts one server and one client, each with an eRDMA-enabled primary network interface. Both engines use the same private addresses, block size, queue depth of one and byte count. The client runs fio's `rdma` engine with SEND/RECV and its `net` engine with TCP. The TCP receiver uses `netsplice` to drain full blocks across short stream reads. The receiver validates the transferred byte count. Each client is paired with a server by its zero-based index modulo the number of servers. Concurrent pairs on a server use different ports.

The default pair uses two `ecs.c9i.large` instances (2 vCPU, 4 GiB each). For an SDK experiment that also runs Coordinator, MetaServer, PostgreSQL and one ChunkServer, allow 4 vCPU and 8 GiB on the server. This example quotes the larger server with one client while retaining the raw network workload.

```sh
python3 deploy/aliyun/lab.py dev --preview --experiment fio-rdma --role server=1@ecs.c9i.xlarge --zone cn-hangzhou-b --param block_bytes=65536 --param size_mib=4096 --param rounds=3 --budget 2
```

Use an Ubuntu image with Cloud Assistant, the eRDMA kernel driver and userspace verbs provider. On Ubuntu the preflight can install fio, iproute2 and rdma-core packages if the image can reach its package mirror. A prepared image can be selected with `--image-id`. The preflight checks the fio engines and an active eRDMA device on the same interface that owns the experiment's private IP. [Alibaba Cloud CPU instance eRDMA setup](https://help.aliyun.com/zh/ecs/user-guide/configure-erdma-on-a-cpu-instance)

The rounds alternate the engine order. Each client's `results/compare/client-N.json` contains its peer, the samples and the median client IOPS, bytes/s and p99 I/O completion latency in microseconds. fio measures completion at the sender. These numbers characterize the network workload. To measure Blob performance, use the packaged `blob_fio` against a KyteStore deployment and record the actual transport of both endpoints. The CS transport metrics and SDK connection log identify the data transport. [KyteStore tools](../../tools/README.md)

## Verify the basic RDMA link and tune SEND depth

The `rdma-link` preset uses one `ecs.c9i.large` client and one `ecs.c9i.xlarge` server. One full pass includes both transports, three queue depths and the native benchmarks. Each fio case transfers 1 GiB per round by default. Use `--interactive` when you want to inspect the results and tune the workload on the same pair. Build the tools before requesting a quote. The build script uses an x86-64 Linux workstation with GCC, make, pkg-config, Autoconf, Automake, Libtool, curl, tar, dpkg and APT with Debian archive keys. It extracts its build dependencies into a private sysroot beside the archive. An existing compatible sysroot can also be passed as the first argument, followed by the build directory and archive path.

```sh
deploy/aliyun/dev/build-rdma-tools.sh output/rdma-lab-tools.tar.gz
python3 deploy/aliyun/lab.py dev --preview --experiment rdma-link --interactive --zone cn-hangzhou-b --bundle output/rdma-lab-tools.tar.gz --budget 1
python3 deploy/aliyun/lab.py dev --approve RUN_ID
```

After approval, Cloud Assistant transfers the same numbered binary parts to both private nodes. Each node verifies the archive and file hashes before using fio 3.33 and perftest. The guest uses the eRDMA kernel module for its running Ubuntu kernel. If missing, it tries the distribution's matching prebuilt module package via the regional mirror. The build, compiler and source trees stay on the workstation.

| Phase | Evidence or recovery |
| --- | --- |
| Before allocation | Check the archive hash, ERI capability, zone stock, image and price. Both machines use a 40 GiB system disk and have an ECS auto-release deadline. |
| First six minutes | Check that the route to the peer uses the expected private IP and that an active verbs device maps to its interface. A missing package or module gets one targeted installation attempt. A preparation failure releases the pair. |
| Measure | Use RDMA CM with a named device. Measure 64-byte SEND half-RTT, 64 KiB one-sided WRITE at depths 1 and 16, then fio SEND/RECV at matched client/server depths 1, 4 and 16 with a TCP baseline. Rotate the order and repeat three times. Run one additional 30-second WRITE window. |
| Confirm the data path | Check application byte counts on both endpoints, read eRDMA counters around each case and classify an AF_SMC connection on both endpoints using Linux SOCK_DIAG. A TCP fallback is recorded explicitly. |
| Finish | Save both endpoint results, validate the cases and print the comparison in the interactive terminal. Enter `finish` after the last pass to release both instances, disks and the private network together. The default auto-release deadline is 30 minutes. |

After the first comparison, enter `send-depth 1024` to repeat the fio sweep with 1 GiB per case, or `full 2048` to repeat all measurements with 2 GiB per fio case. Enter `finish` when the results are sufficient. Repeats keep the original instances, tool installation and deadline. A failed verification preserves that pass's results so you can retry in place. Terminal EOF or reaching the teardown reserve also starts cleanup. For an unattended run, omit `--interactive`. It releases the pair after the full pass.

The first pass is under `results/round-N/` and subsequent passes are under `passes/N/results/`. Each file records the operation, fio depth distribution, throughput, completion percentiles and available device counter deltas. Native WRITE reports decimal Gbit/s. Native SEND latency is half the ping-pong round-trip time. fio latency measures completion at the sender. A TCP socket can acknowledge a write into the send buffer, while the RDMA engine uses its completion queue. Use an application-level acknowledgement when comparing end-to-end latency.

Summarize a saved session with the following command. The report checks every expected client and receiver result and both fio byte counts before computing medians. It includes the pass number in the CSV and identifies failed passes separately.

```sh
python3 deploy/aliyun/dev/rdma_report.py ~/.local/state/kytestore/aliyun/dev-runs/RUN_ID --csv samples.csv
```

### Configure a Blob SDK client

Build the SDK and ChunkServer with `./build.sh --rdma` and the RDMA CM and verbs development libraries. Start the CS with `--listen-transports=tcp,rdma` and a distinct `--rdma-port`. The SDK discovers both ports for the same disk. Select the first protocol in the SDK YAML file and load it with C++ `InitializeFromFile`, Java `BlobClient.fromFile` or C `kytestore_blob_client_init_from_file`.

```yaml
coordinator-endpoints: ["10.0.0.12:9700"]
transport-protocol: RDMA
```

For `blob_fio`, set `KYTE_COORDINATOR_ENDPOINTS` and `KYTE_TRANSPORT_PROTOCOL=RDMA` or `TCP`. Compare identical single-replica Blobs on the same hosts. Check the selected transport in the client log and the CS per-transport connection counters. The separate `rdma-link` preset measures fio's native network engines and verbs. [Transport configuration](../design/service-discovery.md#chunkserver-data-transports) · [Blob fio usage](../../tools/README.md#cluster-fio)

### Compare small and large Blob I/O on the GPU-free eRDMA pair

Leave the SDK and CS queue parameters on `auto` for a first run. For a controlled comparison, set `rdma-max-sge` or `rdma-direct-depth` on the test SDK. The CS connection log `rdma_qp_config` records each lane's SDK request and the effective READ and WRITE widths and depths. [Configuration and limits](../design/service-discovery.md#chunkserver-data-transports)

Build the server and SDK with RDMA enabled. For three-way comparisons, run the same client workload with `TCP`, then `RDMA` with `KYTE_RDMA_DIRECT_MIN_BYTES=0` in the client process, and finally `RDMA` with the default threshold. A sampled CS trace reports `verbs_direct_bytes` and the negotiated QP limits. The experiment uses the local binaries and the verified eRDMA userspace archive built above. It runs PostgreSQL, Coordinator, MS and one dual-listener SPDK AIO CS on the server. The client uses the public Blob SDK via `blob_fio`. Both transports use single-replica Blobs and one outstanding request per handle. Pass `--param concurrency=8 --param rounds=4` to measure one and eight independent Blob handles on the same pair with balanced transport order. Single-lane trials finish before the parallel trials. Each transport receives the same settling interval. The report lists excluded fallback attempts and permits one retry with new Blobs. Each case transfers the same aggregate byte count across the selected jobs. The report includes fio total submission-to-completion p50 and p99 latency. Each read verifies the CRC32C data written by the preceding sequential Append.

```sh
deploy/aliyun/dev/build-sdk-transport-tools.sh "$BUILD" output/rdma-lab-tools.tar.gz output/sdk-transport.tar.gz
python3 deploy/aliyun/lab.py dev --preview --experiment sdk-transport --interactive --zone cn-hangzhou-b --bundle output/sdk-transport.tar.gz --budget 2
python3 deploy/aliyun/lab.py dev --approve RUN_ID
```

Each of three rounds alternates transport order for 4 KiB and 1 MiB I/O. The client checks the negotiated transport, exact I/O count and byte count before recording throughput and completion p50/p99 in `results/measure/client-0.json`. The server reports accepted connections by transport in `results/verify/server-0.json`. To compare a previous transport build on the same hardware, pass its SDK experiment archive as the fourth argument to the bundle script and add `--param compare_baseline=true` to the preview. Both builds use the same IPs, disk and original auto-release deadline. In interactive mode a failed upload or guest step can be retried on the existing pair. After all requested measurements and verification finish the controller releases both nodes.

Add `--param wire_trace=true` to the SDK transport preview to collect a separate diagnostic pass after all timed measurements. The candidate performs one 1 MiB Append and one CRC-verified Read per transport. The controller saves client wire lines in `results/diagnose/client-0.json` and CS wire lines and stage summaries in `results/collect/server-0.json` before release. Match them by `wire_id`, which appears as `trace_id` in the stage line. The native build includes RC data and credit counts. Use `--param batch_pages=256` to compare a larger SPDK submission batch with the 64-page default on both transports. Add `--param cpu_profile=true` for separate Linux perf counter passes on the SDK and CS. Each report identifies unavailable PMU events. [Wire trace fields](../design/sdk.md#trace-the-complete-data-transfer)

## Supply a custom experiment

Use `--spec` with a JSON file and executable shell or Python scripts in the same directory. Each step names a role, or `*` for all nodes. The next step starts after every selected host finishes the current step. Start long-lived servers in a guest service so their setup step can exit.

```json
{
  "name": "client-server",
  "roles": {
    "server": {"count": 1, "sku": "ecs.c9i.xlarge", "erdma": true},
    "client": {"count": 1, "sku": "ecs.c9i.large", "erdma": true}
  },
  "params": {"block_bytes": 4096},
  "steps": [
    {"name": "start", "role": "server", "script": "start-server.sh"},
    {"name": "measure", "role": "client", "script": "measure.py"}
  ]
}
```

```sh
python3 deploy/aliyun/lab.py dev --preview --spec experiments/client-server.json --role client=3@ecs.c9i.large --param block_bytes=65536
```

Set the role count and SKU with `--role NAME=COUNT@SKU`, select ERIs with `--rdma-role NAME`, and configure the location, image and system disk with `--region`, `--zone`, `--image-id` and `--boot-gib`. To inspect machines without writing a guest script, use the built-in `inventory` experiment.

Scripts receive `KYTE_LAB_HOSTS` as a JSON map of roles to private IP addresses, and `KYTE_LAB_PARAMS` as a JSON object. Command-line overrides of custom parameters are strings. `KYTE_LAB_ROLE`, `KYTE_LAB_INDEX`, `KYTE_LAB_STEP`, `KYTE_LAB_RUN` and `KYTE_LAB_EXPIRY` identify the current host, step and deadline in Unix seconds. Print a small JSON result or plain text to stdout. Guest scripts run with Cloud Assistant's privileges. Use a prepared image for application binaries and large inputs.

Results are saved locally under `~/.local/state/kytestore/aliyun/dev-runs/RUN_ID/results/STEP/ROLE-INDEX.json`. Set `--state-dir` to change the parent of `dev-runs` and pass it on each subsequent command. [Built-in experiment definitions and guest scripts](../../deploy/aliyun/dev/)
