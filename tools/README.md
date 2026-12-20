# Operator tools

| Command | Scope | Interface |
|---|---|---|
| `blob_tool` | Manage names and inspect published Blob data | Installed public C++ Blob SDK |
| `chunk_tools` | Inspect a disk, verify a physical Chunk, request repair, inspect an offline journal | CS RPC, admin endpoint and disk metadata |
| `admin_tool` | Check cluster health, inspect disks and Chunks, verify data, request repair and tail a local service log | Coordinator directory, MS metrics and identity-bound CS RPC |
| `bench_tool/cs_bench` | Single-disk storage, loopback TCP and running CS measurements | In-process RTCs or the Chunk client |
| `chunk_fio` | Single-disk sequential Append and random/sequential read | Direct C Chunk client |
| `blob_fio` | Cluster sequential Append and random/sequential PRead | Asynchronous public C Blob SDK |
| `aiops/skills.md` | Give an operator's own agent the commands and evidence needed to investigate a cluster | Native tools and the documentation shipped with the Server |
| `aiops/aiops` | Run a versioned, single-action diagnostic plan | Optional Python helper with a model-adapter interface |

Point your agent at `$KYTESTORE_PREFIX/aiops/skills.md` in the Server installation and give it the Coordinator seeds for your cluster. In a source checkout, use `tools/aiops/skills.md`. For example, ask it to list the first 20 Blob names under a prefix or verify a byte range of a particular Chunk on one disk. [Architecture and documentation](../docs/README.md)

## Choosing a workload

Use `bench_tool/` for routine performance tests, deployment sizing and comparisons between revisions.
Start single-disk CS tests with [`cs_bench local`](bench_tool/README.md#single-disk-chunkserver). Select `loopback` for single-RTC TCP diagnostics, or `pread` and `append` for a running CS.
The Chunk, Blob, MetaServer and Coordinator drivers prepare their workloads and report throughput and latency for the selected KyteStore operation.
The Alibaba Cloud lab builds the same directory's `mini_cluster_bench` and runs its Append and PRead phases.
[Workload examples](bench_tool/README.md) · [Alibaba Cloud lab](../docs/design/aliyun-lab.md)

Use `fio_tool/` when the test specifies a fio job, fio verification or an I/O-depth sweep. Its two engines translate fio requests to Chunk or Blob operations. `chunk_tool/` contains the separate `chunk_tools` command for inspection and repair.

## Build

Run `./build.sh` to build and package the SDK, tools, services and their runtime dependencies. The operator tools ship in `output/release/server/tools/` with the native workload drivers in its `bench_tool/` subdirectory. Use `./build.sh --debug` for debug symbols. For an existing configured build, use the targets below. The fio target on Linux builds the pinned fio 3.33 runner and the matching engine. The archive hash is verified at build time. For offline builds, pass `-DKYTE_FIO_SOURCE_DIR=/path/to/configured/fio-3.33` with its compiled `fio` and `config-host.h`. The complete package always includes both fio engines. [Build prerequisites](../docs/design/build.md) · [fio external engine interface](https://github.com/axboe/fio/blob/fio-3.33/engines/skeleton_external.c)

```sh
cmake --build "$BUILD" --target blob_tool admin_tool chunk_tools cs_bench chunk_fio blob_fio
export PATH="$BUILD:$PATH"
export KYTE_COORDINATOR_ENDPOINTS=127.0.0.1:17000
```

## Blob namespaces

Use `blob_tool namespace-create`, `namespace-list`, `namespace-rename` and `namespace-delete` to manage the registry. The list includes soft-deleted entries and their descriptions. Supply `--namespace-id` to `create`, `lookup` and `list` for a business namespace, or omit it for `default` (ID 1). Operations taking a Blob ID use its encoded namespace. [Namespace commands and examples](../docs/guides/blob-namespaces.md)

## Blob administration

Create and inspect a Blob by stable ID. Names are byte strings. Listing matches literal prefixes, including `%` and `_`, and prints one row per live name binding. Hard links share an ID. Use the last original name as the exclusive `--after` cursor. Each page reads a snapshot, so concurrent renames can affect later pages. Names in the CLI output use percent-escaping for bytes outside printable non-space ASCII and for `%`. Each SDK page holds at most 256 entries.

```sh
id=$(blob_tool create --name bench/run --capacity 1073741824 --copies 3)
blob_tool lookup --name bench/run
blob_tool list --prefix bench/ --limit 64
blob_tool list --prefix bench/ --after bench/run --limit 64
blob_tool stat --id "$id"
blob_tool check --id "$id"
blob_tool link --id "$id" --name bench/alias
blob_tool rename --id "$id" --name bench/alias --new-name bench/archive
blob_tool rename --id "$id" --name bench/archive --new-name bench/current --mode replace-existing
blob_tool unlink --id "$id" --name bench/archive
```

`check` reads from the first retained byte to the published EOF captured at the start, using a 1 MiB buffer. A short read or SDK error fails the check and reports the offset. A successful check establishes logical readability through the SDK, which may use another replica or EC reconstruction. Use physical Chunk verification for per-copy evidence. An empty Blob reports zero readable bytes. For explicit removal use `blob_tool delete --id "$id"` with the final name still present. [Blob API semantics](../docs/design/sdk.md)

## Cluster administration

```sh
admin_tool health --min-writable 3
admin_tool topology
admin_tool disk --node-id "$NODE" --disk-id "$DISK"
admin_tool inventory --node-id "$NODE" --disk-id "$DISK" --limit 32
admin_tool chunk-info --node-id "$NODE" --disk-id "$DISK" --chunk 42
admin_tool chunk-verify --node-id "$NODE" --disk-id "$DISK" --chunk 42 --offset 0 --length 4096
admin_tool disks --limit 64
admin_tool metrics --endpoint 127.0.0.1:18000
admin_tool logs --file /var/log/kytestore/metaserver.log --bytes 65536
chunk_tools --help
chunk_tools status --admin 127.0.0.1:19000
```

Topology streams all live disk pages. It distinguishes configured Coordinator seeds from discovered MS and CS addresses. Each disk carries its node, lease, session and placement eligibility. A full disk page supplies an exclusive continuation cursor. Metrics targets must be registered MS endpoints. Logs read up to 1 MiB from an explicitly named local file. Cluster-wide log aggregation, rack inventory and operator-driven drain or removal require additional service APIs. [Chunk tool commands and exit codes](../docs/design/chunk-tools.md)

For a diagnosed replica with an authoritative source, use `admin_tool chunk-repair --node-id "$NODE" --disk-id "$DISK" --chunk 42 --kind pages --first-page 12 --page-count 2`. Inventory reads at most 128 physical directory slots per request. Continue with the returned incarnation, position and ceiling, including after an empty page, until done. After a CS restart a stale cursor returns conflict. Restart from the first page. Both route resolution and the CS handshake bind the physical operation to the node and disk. Inspect the report and verify the affected bytes afterwards. Health reports MS reachability and Coordinator lease eligibility. A recent lease alone cannot confirm a CS read succeeds.

## Single-disk fio

Set the direct target and choose an unused numeric Chunk ID. Each writer job creates one Chunk and leaves it in place for follow-up reads. Use separate IDs and jobs for concurrency. The synchronous Chunk API uses depth one per job. The read job verifies data using fio's own headers.

```sh
export KYTE_CS_ENDPOINT=127.0.0.1:19000
chunk_fio --name=fill --filename=910000001 --rw=write --size=64m --bs=64k --iodepth=1 --verify=crc32c --do_verify=0 --verify_state_save=0
chunk_fio --name=check --filename=910000001 --rw=randread --size=64m --bs=64k --iodepth=1 --verify=crc32c --verify_state_load=0
```

## Cluster fio

Pre-create a dedicated Blob with the required layout and capacity. fio uses the selected job's `filename` as a Blob name. Supply a byte size and one Blob per job. The SDK opens one handle per job and holds fio buffers through async completion. Set `iodepth` for concurrent requests. Use distinct Blobs for concurrent writers. Writes must begin at the published EOF and proceed sequentially. A write to an occupied range, a random write, a mixed read/write job or fio unlink fails. Use a separate read or verification job after the writer closes. A failed or ambiguous Append fails the fio request and is never replayed by the engine.

```sh
blob_fio --name=fill --filename=bench/run --rw=write --size=64m --bs=64k --iodepth=8 \
  --verify=crc32c --do_verify=0 --verify_state_save=0
blob_fio --name=check --filename=bench/run --rw=randread --size=64m --bs=64k --iodepth=16 \
  --verify=crc32c --verify_state_load=0 --output-format=json
```

Set `KYTE_TRANSPORT_PROTOCOL=RDMA` or `TCP` before starting `blob_fio`. The client logs the transport selected for each data connection. The launcher selects the packaged SDK plugin. Leave the fio job's `ioengine` unset. The reported latency includes the SDK and cluster path. Hardware queue depth and physical bytes can differ with replication, EC or SDK batching. Run the operator regression against native PostgreSQL and real Coordinator, MS and SPDK AIO CS processes with `python3 tests/ut/with_postgres.py "$BUILD/kytestore_ut" --case operator_tools`. [fio job options](https://fio.readthedocs.io/en/latest/fio_doc.html)

### Disk admission

Use the remote `admin_tool disk-policy` command with a stable disk ID and its expected IP or node ID. It queries the same cluster-scoped policy on any Coordinator. The Coordinator operator configures the credential file on each Coordinator process. [Modes, deployment and recovery](../docs/design/disk-placement.md)

```sh
admin_tool disk-policy --coordinator "$Coordinator" --ip "$IP" --disk "$DISK" --token-file "$TOKEN"
admin_tool disk-policy --coordinator "$Coordinator" --ip "$IP" --disk "$DISK" --token-file "$TOKEN" --mode no-allocate
admin_tool disk-policy --coordinator "$Coordinator" --node "$NODE" --disk "$DISK" --token-file "$TOKEN" --mode offline
admin_tool disk-policy --coordinator "$Coordinator" --ip "$IP" --disk "$DISK" --token-file "$TOKEN" --mode active
```
