# Open a server dashboard

Open `http://HOST:MANAGEMENT_PORT/dashboard` to inspect **one running KyteStore process**. A ChunkServer (CS) owns one disk. A MetaServer (MS) or Coordinator shows its own workers and PostgreSQL connections. The page is available during startup, including while a disk recovers or a service waits for its dependencies.

## Enable and open the dashboard

1. Set `dashboard-port` in the existing YAML configuration for each process you want to inspect. Choose an unused management port on that host. These examples match the sample configurations shipped in `share/kytestore/examples/`.

   | Process | YAML setting | Open on the service host |
   | --- | --- | --- |
   | ChunkServer, first disk | `dashboard-port: 19101` | `http://127.0.0.1:19101/dashboard` |
   | ChunkServer, second disk on the same host | `dashboard-port: 19102` | `http://127.0.0.1:19102/dashboard` |
   | MetaServer | `dashboard-port: 19800` | `http://127.0.0.1:19800/dashboard` |
   | Coordinator | `dashboard-port: 19700` | `http://127.0.0.1:19700/dashboard` |

2. Restart that process with its usual configuration. You can also pass the setting as a startup flag, for example `--dashboard-port=19101`. The listener is disabled when the port is omitted. With `dashboard-port: 0`, look up the assigned port in the `dashboard_ready` startup log entry.
3. Open the URL from the table. For a remote process using the default `dashboard-address: 127.0.0.1`, run the following on your workstation, substituting your SSH login and host. Leave the tunnel open and visit `http://127.0.0.1:19101/dashboard` in your browser.

   ```sh
   ssh -N -L 19101:127.0.0.1:19101 operator@storage-host
   ```

The dashboard is read-only and uses a separate HTTP listener from the service RPC port. If you bind it to a management interface, restrict access to operators who may read process settings and logs.

## Navigate the dashboard

The header shows the process type and the management address used by your browser. With an SSH tunnel, the address is the local end of the tunnel. Use **Dark** or **Light** to switch colors. If browser storage is available, the selection persists for that origin, including its port.

| Key | Action |
| --- | --- |
| `1` to `4` | Open Overview, Configuration, Metrics or Logs. With a tab focused, use the left and right arrows to switch tabs. |
| `/` | Focus the filter on Configuration or Metrics. Type normally in the filter and press `Esc` to return to the tab. |
| `R` | Refresh the current tab. In Logs, return to the latest entries. |
| `T` | Switch between dark and light colors. |

To share a specific tab, copy its URL, for example `/dashboard#metrics`. On narrow screens, scroll the queues table horizontally to see the remaining columns.

## Read the overview

Check the process identity and **Sampled** time first. When visible, Overview refreshes every five seconds. **Stale sample** means the process is reporting an outdated sample. Its last measurements can remain visible even when the disk owner has stalled. A CPU value of 1.00 represents one fully occupied core over the sample interval.

**Depth** is the value at the latest sample. **Peak** is the highest value the queue has recorded since its tracker started. The chart shows up to ten minutes of queue depth. Hover over it to see the peak within that window and the sample count. A dash means the source does not supply that measurement. The table omits **Bytes** and **Oldest** when no queue reports those measurements.

### ChunkServer

Match the **Node** and **Disk** IDs to the disk you are investigating. Follow a request through admission, Chunk write ownership, DMA buffers, I/O submission and coroutine resumption. Compare **I/O outstanding** with its limit to see how many submitted requests are awaiting completion.

![ChunkServer overview showing disk identity, capacity and the depth, limit and peak of each I/O queue](images/chunk-overview.png)

Free and usable capacity come from the last storage report. For an SPDK blobstore, their difference gives physical use. **Logical data** sums the live Chunk lengths on this disk. In the example, the blobstore has allocated 16 MiB for 68 KiB of logical data. The experimental file backend reports capacity for the shared mount and leaves per-process physical use blank.

To trace an individual Blob, open [AdminServer → Blobs](cluster-admin.md#inspect-a-blob). The disk observations expose the SPDK allocation size when known, the number of Chunks awaiting physical deletion and their logical lengths. A large allocated-to-live ratio with few pending deletions can mean overhead from many small Chunks. Use a disk's log to match `logical_deleted` to `physical_deleted` by Chunk ID, UID and the logical deletion journal sequence.

If reads return `BUSY` during space reclamation, open **Metrics** and filter for `kytestore_chunkserver_trim_`. Check whether `blocked_read_ranges_total` is increasing. Compare the [Trim protection times](../design/observability.md#trim-and-foreground-reads) with the time spent waiting for existing readers. SDK retries can hide some rejections from the application.

### MetaServer

Compare busy RPC workers and the TCP accept backlog with background physical RPCs and the three PostgreSQL pools. A pool's **connections** row counts slots in use. Its **waiters** row counts callers waiting for a slot. Check both rows to distinguish a busy pool from one where callers are already waiting.

![MetaServer overview showing foreground, physical and catalog PostgreSQL pool occupancy and waiters](images/meta-overview.png)

### Coordinator

Check `kytestore_coordinator_ready` on the process metrics page. A value of `1` means the membership schema is ready. Compare `kytestore_coordinator_rpc_errors_total` with `kytestore_coordinator_rpc_decisions_total` by operation to identify failing requests. In AdminServer, filter the control dashboard by `coordinator` and the advertised RPC endpoint.

Check the service state, busy workers, TCP accept backlog and membership store's PostgreSQL pool. In this capture the Coordinator has verified its schema, the accept backlog is zero and all four RPC workers are idle. Use the Metrics tab to check RPC errors and pool timeouts if requests later start failing.

![Coordinator overview showing serving state, RPC workers, accept backlog and PostgreSQL pool](images/coordinator-overview.png)

## Inspect settings, metrics and logs

| Tab | How to use it |
| --- | --- |
| **Configuration** | Filter by name or group and select **Overrides only**. Compare the [effective value](configuration.md) with the requested value and default. Check the source, limiting reason and update mode. Credential values are redacted. [Example showing the port setting and its source](images/configuration.png) |
| **Metrics** | Filter by metric name or series label. Select **Refresh** for the latest published snapshot or **OpenMetrics** for the full text at `/metrics`. MS and Coordinator sample counters every five seconds. CS reuses its metrics report, published every 30 seconds by default. Check `kytestore_metrics_snapshot_timestamp_seconds` for freshness and `disk_id` to identify the disk. [Example showing queue depths by disk](images/metrics.png) |
| **Logs** | Open the tab for the latest entries. Select **Earlier entries** to walk backward and **Refresh to latest** to return to the tail. Each page contains up to 100 entries and 64 KiB of log text. |

![ChunkServer Logs tab showing timestamped entries and the Earlier entries and Refresh to latest controls](images/logs.png)

For file-backed history, use one log per process. The dashboard reads the existing regular file selected by `dashboard-log-file`, or detects stderr redirected to a regular file. Under systemd it can read the journal for the current service invocation and PID. If a file rotation or truncation expires the history cursor, select **Refresh to latest**. For a process writing only to a terminal, redirect stderr to a regular file to make history available.

The same management port exposes these read-only endpoints for terminal use.

```sh
base=http://127.0.0.1:19101
curl -fsS "$base/api/status"
curl -fsS "$base/api/config/details"
curl -fsS "$base/metrics"
curl -fsS "$base/api/logs"
```

For the definitions behind ChunkServer counters, traces and reporting windows, see [ChunkServer observability](../design/observability.md).
