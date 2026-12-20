---
name: kytestore-operations
description: Use the installed KyteStore Linux tools to inspect cluster health, locate Blobs and replicas, interpret storage faults, and carry out requested maintenance.
---

# Operate a KyteStore cluster

Read this file with your own agent on a Linux management host. Give the agent the Server installation prefix and the Coordinator seeds for the target cluster. The native tools discover the registered MetaServers (MS) and ChunkServers (CS) through Coordinator. The host needs network routes to those endpoints. An agent with local command execution can call the tools directly.

For one process, open its configured management port at `/dashboard`. The queues, raw metrics and paginated logs are also available through read-only HTTP. Use `docs/guides/process-dashboard.md` for access examples, screenshots and sampling intervals.

To see which protocol a data connection used, find `chunk_transport_connected` in the SDK log. A `chunk_transport_fallback` warning identifies the original protocol, the alternate port, the reason for switching and the outcome. For native RDMA, find `rdma_qp_config` in the CS log for the accepted connection. Compare the effective `qp_read_sge` and `qp_read_depth` for Blob Append, or `qp_write_sge` and `qp_write_depth` for Blob Read, against the device limits, peer resources and per-SDK requests recorded on that line. See the ChunkServer data transports section in `docs/design/service-discovery.md` for queue options.

For a cluster-wide view, use the operator's AdminServer URL. Request `GET /api/v1/cluster?role=cs&offset=0` for the first page of disks. Advance by the returned `page_size` until reaching `matches`. Check `live` and the disk's lease before using a sample. The capacity total covers `sampled_disks` of `cs` registered disks. To inspect one disk, use `GET /api/v1/process/cs/DISK_ID/logs`. For an earlier page, send the returned `before` cursor and the `X-Kyte-Dashboard-Instance` response value as URL-encoded `before` and `instance` parameters. Refresh the tail on HTTP 409. The optional historical dashboard is at `/grafana/`. Deployment and dashboard interpretation are in `docs/guides/cluster-admin.md`.

Use `GET /metrics` on AdminServer to check `kytestore_admin_inventory_live` before interpreting disk leases. Use `kytestore_admin_registered_targets` as the fleet baseline. Grafana dashboard UIDs are `kytestore-cluster`, `kytestore-disks`, `kytestore-health`, `kytestore-control` and `kytestore-kitecache`. For a KiteCache incident, check the shard assignments and writer coverage in AdminServer before reviewing follower refresh metrics in Grafana. The disk and health dashboards link ranked disk IDs to the process log tail. Report lease incidents, I/O status codes and hardware diagnostics separately, and include capacity sample coverage with any physical-usage total.

## Start a session

Use the deployment's existing settings. For a new shell, replace these example values with the actual installation and cluster.

```sh
export KYTESTORE_PREFIX=/opt/kytestore-server
export KYTE_COORDINATOR_ENDPOINTS='coordinator-a.example:9700,coordinator-b.example:9700'
export PATH="$KYTESTORE_PREFIX/tools:$KYTESTORE_PREFIX/bin:$PATH"
chunk_tools --version
```

`admin_tool` and `blob_tool` also accept `--coordinator HOST:PORT,...` for one command. Use the requested business namespace ID for Blob name queries. Omitting it selects ID 1. The command `blob_tool namespace-list` includes the ID, name, description and soft-deletion flag. Start with the narrowest query that answers the request. Keep the physical cluster ID and the returned IDs with each result. For a follow-up such as “check the second disk”, reuse the node and disk IDs from the displayed row. Bind names to IDs before performing changes. Pass names and paths as individual arguments, including when they contain spaces.

An agent that already produces structured plans can list the optional Python helper's diagnostic actions with `"$KYTESTORE_PREFIX/aiops/aiops" capabilities`. For example, `"$KYTESTORE_PREFIX/aiops/aiops" run '{"version":1,"action":"health","args":{}}'` uses the configured Coordinator seeds.

## Choose the tool

| Operator request | Command or sequence | How to interpret the result |
|---|---|---|
| “Can the cluster place new groups?” | `admin_tool health --min-writable 3` when three eligible disks are required | Probes the registered MS endpoints and counts eligible disk leases. Exit 4 with `health=degraded` is a finding. Placement also depends on the protection layout and distinct eligible nodes. |
| “Which disks have stopped accepting new groups?” | `admin_tool disks --limit 64`. Select rows with `placement=0`. If an `after=` cursor is printed, repeat with `--after "$CURSOR"` | This pages through registered live disks. State the number inspected and whether the scan finished. Use `admin_tool topology` when the user requests the full directory. Health and topology both walk all disk pages. |
| “Where does this disk serve requests?” | `admin_tool disk --node-id "$NODE" --disk-id "$DISK"` | Returns the registered endpoint and session. An unexpired lease can briefly outlive a process. A targeted inventory or data read supplies additional evidence. |
| “Which Chunks are on this disk?” | `admin_tool inventory --node-id "$NODE" --disk-id "$DISK" --limit 32` | Each JSON page contains `units`. While `done=0`, pass back all three values using `--incarnation`, `--position` and `--ceiling`, even after an empty page. A stale cursor after restart returns `conflict`. Restart that disk's scan and keep the two scans distinct. |
| “Find the first 20 Blobs under orders/” | `blob_tool list --prefix 'orders/' --limit 20` | Entries contain BlobId and full name. The limit is 1–256. If more are requested and `has_more=1`, pass the last original name as the exclusive `--after` cursor. Decode the CLI's percent-escaped name bytes first. Hard links can yield several names with the same ID. |
| “How big is orders/today?” | `blob_tool lookup --name 'orders/today'`, then `blob_tool stat --id "$BLOB_ID"` with the returned ID | Report capacity, first retained offset (`start`) and published EOF. A full logical readability check uses `blob_tool check --id "$BLOB_ID"` and reads the entire retained interval. The SDK may use a different replica or EC reconstruction. |
| “Is MS falling behind?” | Take two timestamped samples of `admin_tool metrics --endpoint "$MS_ENDPOINT"` from the same registered MS | Compare changes in work attempts, retries and completed work with inflight packets and the configured limit. Start a new comparison after a process restart. Use the deployment's metrics history for questions about an earlier period. |
| “Show the disk queues or recent service log” | `chunk_tools status --admin "$CS_ADMIN" --json` or `admin_tool logs --file "$LOG_FILE" --bytes 65536` | Use the CS **admin** endpoint from the deployment configuration. The log command reads a file on the host executing it, up to 1 MiB. Identify that host in the answer. |

## Inspect and repair a physical replica

For a question about one copy, use the node ID, disk ID and numeric Chunk ID from the incident or the disk inventory. Keep the logical Blob ID separate. The following commands resolve the disk through Coordinator and check its identity in the CS handshake.

```sh
admin_tool chunk-info --node-id "$NODE" --disk-id "$DISK" --chunk "$CHUNK"
admin_tool chunk-verify --node-id "$NODE" --disk-id "$DISK" --chunk "$CHUNK" \
  --offset "$BYTE_OFFSET" --length "$BYTE_LENGTH"
```

Record the local `unique_id`, `phase`, `readable_eof`, `seal_revision` and `damaged_pages`. Verification uses logical byte offsets within the readable interval. On failure, `failed_range_offset` and `failed_range_bytes` identify the failed read batch. Fetch `chunk-info` again for the page ranges CS recorded. Read-time CRC detection can update the damage record.

For a requested page repair on an eligible sealed replica, use the reported zero-based data-page range. The destination CS obtains the authoritative seal and source topology. If it cannot obtain that decision, report the returned status.

```sh
admin_tool chunk-repair --node-id "$NODE" --disk-id "$DISK" --chunk "$CHUNK" \
  --kind pages --first-page "$FIRST_PAGE" --page-count "$PAGE_COUNT"
```

Other repair kinds are `missing-tail` for a missing suffix, `whole` for replacement and `install` for an absent replica. After a repair, fetch the destination info and verify the affected readable bytes. A whole replacement can change the local UID. After a timeout or an unknown outcome, inspect the destination before deciding whether another repair is needed. Report the command's result and the independent readback result separately.

## Name changes, offline work and performance tests

- For a requested Blob name change, resolve the name, then use the returned ID. `blob_tool rename --id "$BLOB_ID" --name "$OLD_NAME" --new-name "$NEW_NAME"` renames one binding. `link` adds a name and `unlink` removes one. Removing the last binding retires the Blob. `blob_tool delete --id "$BLOB_ID"` requires one remaining name. After an ambiguous result, check the original ID and the affected names before retrying.
- For a **stopped** local disk, run `chunk_tools meta check --disk-data-dir "$DATA_DIR" --disk-meta-dir "$META_DIR" --json` or `chunk_tools journal inspect --disk-data-dir "$DATA_DIR" --disk-meta-dir "$META_DIR" --from-sn 1 --limit 20 --json`. Both take shared inspection locks. Report `busy` if CS still owns the disk. A metadata check covers checkpoint and journal recovery. An online Chunk verification covers payload bytes.
- For a routine performance test use `tools/bench_tool/{cs,ms,coordinator,blob}_bench`. For a single CS disk, start with `cs_bench local --directory EMPTY_DIR` on a dedicated scratch filesystem. Use `cs_bench loopback` for a single-RTC TCP test and `cs_bench pread` or `append` for a running CS. Check the selected driver's `--help` for the workload and target. Use `chunk_fio` or `blob_fio` for fio job files, I/O-depth sweeps and fio verification. Choose an unused Chunk ID or a dedicated pre-created Blob for writes.

Keep the command, target, exit status and relevant result fields with the conclusion. `chunk_tools` supports `--json`. Its exits are 0 for success, 1 for an operation failure, 2 for usage, 3 for detected damage and 4 for an unavailable or inconclusive result. Inspect `code`, `cause` and `message` when present. `blob_tool` reports SDK failures on stderr. Bound a large investigation to the requested pages, bytes or objects and identify any remaining coverage.

## Read the matching documentation

The following paths are relative to the Server package root or the source checkout. Start with `README.md` for the architecture diagram and `docs/README.md` for the index.

| Question | Local reference |
|---|---|
| How do services find one another? Who owns leases, placement and Blob mappings? | `docs/design/service-discovery.md`, `docs/design/coordinator.md`, `docs/design/metaserver.md` |
| What does the SDK promise? What can a local replica repair? | `docs/design/sdk.md`, `docs/design/chunk-layout.md`, `docs/design/chunk-tools.md`, `docs/design/replica-repair.md` |
| Where do metrics, traces and configuration come from? | `docs/design/observability.md`, `docs/design/build.md`, `docs/design/metastore.md` |
| Which tool parameters and workloads can I run? | `tools/README.md` for the operator tools and fio engines, `tools/bench_tool/README.md` for the native benchmark drivers |
| How do I benchmark on Alibaba Cloud? | Run `python3 deploy/aliyun/lab.py init` to configure the controller. Use `bench --mode mini-cluster --preview` or `bench --mode single --preview` for storage benchmarks. Show the quote to the operator, then submit the approved run with `bench --approve RUN_ID`. Check progress with `bench --status RUN_ID`. Use `gpu-mini-cluster --preview` to price four GPU inference hosts sharing a two-copy cache across three ChunkServers. The fourth GPU hosts metadata. See `docs/design/aliyun-lab.md`. |
| Where can I find the system design, release changes and planned work? | `docs/design/README.md` for the architecture, `releases/README.md` for changes by version, `TODO.md` for planned work |

Use `docs/guides/` for operator instructions, `docs/design/` for interface contracts and the installed command's `--help` for options in this release. Documentation links into `src/`, `include/` or `tests/` refer to the source checkout identified by the package's `manifest.json`.
