# Run the cluster console

The console discovers Coordinator, MetaServer and each disk's ChunkServer from a list of Coordinator **RPC** seeds. Operators use one browser origin to inspect the current topology, disk state, queues, configuration, metrics and log tail. The optional monitoring package embeds Grafana in **Metrics** and adds recent ChunkServer performance to **Cluster**.

Build from the repository root with the [AdminServer build dependencies](../../adminserver/README.md#build). Keep the extracted `bin/` and `libs/` directories together.

```sh
./build_admin_server.sh --with-monitoring
cd output/release/adminserver
tar -xzf kytestore-adminserver-monitoring-v2.2.0-linux-amd64.tar.gz
cd kytestore-adminserver-monitoring-v2.2.0-linux-amd64
./deploy.sh
```

Use a trusted management network. Enable each process dashboard with a reachable management address and port. Provision a dedicated PostgreSQL database for the console and grant its role permission to create schemas and tables. Enter the seeds, database URI and HTTP bind address when prompted. Choose **yes** to enable historical monitoring, then enter the console origin your browser uses for Grafana links. The default console listens on `http://127.0.0.1:9900/`. For unattended deployment, specify the same settings on the command line. The script checks the selected binaries, ports and PostgreSQL catalog before replacing the configuration. Use `--configure-only` to prepare a service manager configuration offline.

```sh
./deploy.sh --coordinator 10.0.0.11:9700,10.0.0.12:9700 \
  --pg 'postgres://kyte_admin@pg.internal:5432/kyte_admin?sslmode=verify-full' \
  --listen 0.0.0.0:9900 --public-url http://admin.internal:9900 --monitoring
```

The archive includes a standalone deployment reference in `README.md`.

## Read the cluster overview

Start on **Cluster**. The header covers the whole cluster, even when a directory filter matches one disk. The two CS processes in this example share a storage node. Both have live leases, serve requests and contribute a recent capacity sample.

![Cluster overview with one storage node, two disks, one MS, one Coordinator and the last five minutes of Read and Append RPCs](images/cluster-overview.png)

- Under **Needs attention**, select an observation to list the matching disks. A single disk can match more than one observation. Each affected node contributes once to the node count.
- **Topology** starts in **Node** view. Select a node to see its disks, then select a disk for the CS process. **Disk (CS)** lists disks across all nodes. **MetaServer** and **Coordinator** have separate endpoint lists.
- Filter by ID, endpoint or state. AdminServer groups disks by persistent node ID before paginating. The footer covers all matches, including rows on later pages. Each page contains up to 100 entries.
- In a list, press **/** to search, **↑** or **↓** to select a row and **Enter** to open it. Use **T** to switch themes and **R** to refresh when focus is in the console. The console remembers the theme in this browser. A directory refresh follows the selected node, disk or service endpoint even when rows move. If the entry leaves the page, use an arrow key to select another row before pressing **Enter**.

The default sampling interval is 30 seconds. AdminServer samples the control services first and rotates through the disks within its collection budget. Reading the overview or paging through a directory reuses those measurements. A separate task checks Coordinator before the shortest live lease expires, even during a long sampling round. A short lease does not cause extra process probes or PostgreSQL writes.

On **Cluster**, expand **AdminServer configuration** to see the console settings. In a process, open **Configuration** to [compare requested values, defaults and applied limits](configuration.md).

**Queues** refreshes automatically. Configuration, raw OpenMetrics and logs show when AdminServer received the snapshot and which process instance produced it. Press **R** for a new snapshot. Every ten seconds, a visible page checks the selected process against the cached directory. If its lease or identity becomes invalid, the page clears the previous data and log cursor. A replacement process starts with a fresh snapshot. Refresh the tail after log rotation.

| Observation | Interpretation |
| --- | --- |
| Live disk with placement paused | Coordinator still has a live lease. The disk reported that it cannot take new groups. Check its free capacity and journal state in the process view. |
| Lease unconfirmed | The locally known deadline has passed since the last complete Coordinator directory walk. The console suspends forwarding and removes the sample while awaiting Coordinator confirmation. |
| Expired disk | Coordinator retains the durable binding. Its process stops receiving log requests and Prometheus scrapes. |
| Partial capacity coverage | Physical totals cover the same measured disks. **Capacity samples / live** compares measured disks with live CS leases. **Unknown** in Process status means a live lease without a recent process sample. |
| Saved directory | The console can show its last PostgreSQL snapshot while discovery recovers. Live process reads resume after a complete Coordinator directory walk. |
| Missing throughput or latency | Check the Prometheus sample time and the number of successful scrapes. A rate needs at least two samples. Idle operations have no error percentage or P99. |

With monitoring enabled, one background query runs every 15 seconds for all open consoles. It computes each process's five-minute counter rates before summing them. The error rate divides failures by completions per operation. P99 comes from the combined histogram buckets for each operation. CS traffic includes replica work. A failed query clears these readings while discovery and process diagnostics continue.

## Inspect a Blob

Select **Blobs** or open `/blobs` on the AdminServer origin. This page works without Grafana. Keep it on a trusted management network. Blob names, host addresses and IDs in exported reports can identify workloads.

1. Use a 32-digit hexadecimal **Blob ID** or select **Exact name** and supply its business namespace ID. The default namespace is `1`. To investigate an I/O error, enter the absolute byte offset from the failing request. **Inspect** seeks directly to the Group covering the byte, starting at the first retained byte after front truncation.
2. Confirm the ID, links, layout, writer epoch, sealed prefix and published EOF. **Visible EOF** includes the confirmed part of an active tail. An SDK can still have newer unpublished appends. Compare **Writer & catalog** with **MS logs** before concluding that data is missing.
3. Choose a **Chunk Group** to see its range, placement, binding and seal revision. Each row shows a replica or EC unit, the MS read decision, disk lease, Chunk ID and UID. **Full IDs** expands the identifiers. Open the disk or its **Logs** to investigate a failed request.
4. Select **Check** on one row to query that CS for the current UID, health, phase, readable end, damage and journal sequence. This is a separate, later observation. A matching UID identifies the same physical instance. Payload integrity requires separate verification. If the binding changed, repeat **Inspect**. An unconfirmed result can mean that the target was unreachable.
5. Expand **Verify data with the CLI**. Verify that `KYTE_COORDINATOR_ENDPOINTS` selects the same cluster before running a command. `blob_tool check` reads the entire retained, published range and can use other replicas or EC reconstruction. After a matching seal observation, `admin_tool chunk-verify` verifies up to the first 4 KiB on that particular unit. Compare the reported UID with the snapshot. These [read operations](../../tools/README.md#cluster-administration) consume data bandwidth only when you run them.
6. Use **Copy link** to share the ID and the start of the selected Group, or **Export JSON** to preserve the current page and its explicit CS observations. The link resolves the latest state. Export before refreshing to retain evidence.

![AdminServer Blob inspector with a selected Group, three replica locations, a single CS observation and the cluster space sample](images/blob-inspector.png)

The page follows the resolved ID even if an application reuses the name. A lookup reads one bounded MS catalog snapshot. It returns at most eight mapped Groups, sixteen names and eight reclamation membership records per page, including retired Group markers and completed tickets. **First**, **Previous** and **Next** page through mappings. Under **Reclamation & repairs**, select **Next records** to inspect later tickets and their disk links. Each click reads a fresh snapshot. GC can remove records between requests. Return to **First records** to check newly scheduled work. A change to the map version or confirmed end invalidates pagination. A page of successful tickets alone cannot establish that a large Blob has no pending work.

| Observation | Next check |
|---|---|
| Name lookup fails after unlink | Inspect the original ID. A deleted record can remain until the last mapping, ticket and lease retire. After collection, lookup by ID also reports absence. |
| A slot is eligible but has no live disk observation | Compare the current disk lease and registration with the CS log. The catalog decision and sampled topology have separate timestamps. |
| A seal or length disagrees | Refresh and check the same Group and UID. Inspect the reported seal revision, recovery flags and repair tickets before considering any intervention. |
| The console reports a changed mapping, busy MS or unavailable directory | Refresh after the cluster stabilizes. Only an explicit absence from a live, matching MS gives a missing Blob result. |
| Disk use stays high after deletion | Check **Reclamation & repairs**, then compare MS and CS progress below. A logical delete can complete before physical removal and catalog collection. |

### Separate allocation overhead from delayed GC

**Storage footprint** compares mapped bytes with encoded unit spans including protection, page framing and seal pages. The rounded estimate requires all Groups on one page, sealed units and fresh SPDK allocation samples. A seal can occupy a separate final cluster on a thin device. A partial page, active tail or missing measurement hides the corresponding estimate. Holes, trimming, replacement units and temporary repair copies can change measured use.

**Cluster disk space** uses only live disks with comparable fresh observations. **Allocated / Live** divides disk allocation by the sum of live physical Chunk lengths on those same disks. Live lengths already include redundant units. A dash indicates missing coverage or a zero denominator. **Pending logical** sums the original lengths of tombstoned Chunks, so a zero-length Chunk can still consume storage. Disk totals cover every Blob on those disks.

| Symptom | Interpretation and action |
|---|---|
| Many small, sealed Blobs, little queued work | Check per-disk allocation size and the declared Blob capacity. Size new immutable Blobs to their known maximum. On a 1 MiB SPDK allocation unit, a sealed 4 KiB replica can occupy one cluster when the declared capacity is 4 KiB, or two when a large reservation places the footer in another cluster. Pack related small records into fewer Blobs when their lifetime permits it. Allow room for future appends where required. |
| A prefix remains pending or detached mappings persist | Check the control dashboard for retirement rates, the physical work queue, disk reachability and metadata GC age. Confirm there is no outstanding writer recovery or removal lease. |
| CS pending bytes rise faster than reclaimed bytes | In **GC trends**, compare the affected disks. Check journal and device errors, active reads and repair work. A failed reclaim is eligible for a later sweep. Never delete a storage object by hand. |
| CS allocation falls while the old Blob ID is still visible | Check Group receipts, catalog collection and the MS removal log. The metadata record has a separate lifetime from the disk object. |

## Use the historical dashboards

Open **Metrics** at `/?page=metrics`. Choose a dashboard and a time range from 15 minutes to seven days. The default is one hour. AdminServer loads one dashboard at a time. The console's regular directory refresh leaves the embedded dashboard in place.

- Filter in Grafana by node and disk, service and RPC endpoint, KiteCache application or NeoFS cluster, Namespace, filesystem, endpoint and NM. Switching dashboards carries matching filters and the selected range. Use **Clear filters** to remove a selection passed by the console.
- **Metrics** on a process pins its disk or service endpoint. A CS can switch between I/O and disk health. Select **Open Grafana** for the full dashboard in a separate tab. Ranked disk panels link back to the corresponding log tail.
- During a Grafana restart, the console retries automatically. **OpenMetrics** on the process remains available. A console-only deployment also shows the raw process snapshot in its **Metrics** tab. The console's own `/metrics` path exports inventory samples to Prometheus.

The monitoring package runs Prometheus and Grafana on loopback. The console proxies Grafana under `/grafana/` and permits embedding only from its own origin. If you deploy a reverse proxy, set `--public-url` to the browser-facing origin and preserve the host, path prefix, query parameters and data-source POST requests. Allow same-origin frames on `/grafana/`. Restrict the entire origin to trusted operators. Grafana uses an anonymous Viewer and the provisioned Prometheus data source.

| Dashboard | What to compare |
| --- | --- |
| KyteStore cluster | Registered processes, live leases and successful scrapes. Check inventory age and capacity coverage alongside weighted utilization, throughput, completions, error rates and P99 by operation. |
| ChunkServer I/O and capacity | Disk counts by utilization and usable capacity, used and free space by node, logical Chunk allocation and headroom to each disk's write stop. For slow I/O, compare per-disk throughput, request P50/P99, sampled stage means, queue depth and oldest queue entries. |
| Data health and repair | Unconfirmed leases, missing live samples, lease loss and administrative offline policy, disks returning I/O errors, individual RPC status codes, wire CRC errors, scrub findings, damaged Chunk states, repair bandwidth and pending repair or reclaim work. |
| MetaServer and Coordinator | Ready endpoints, busiest worker and metadata pools, RPC worker occupancy, accept backlog, requests and failures by operation, MS mean handling latency, Metadata pool utilization, waiters and timeouts, and MS physical work depth and outcomes. |
| NeoFS | Soft capacity, storage estimates, shard reporting, RPC latency, GC and optional SDK counters |
| KiteCache | Follower refreshes, reads sent to writers, grant changes, application request rates, P99 latency, Get outcomes, per-operation error percentages, eviction and cleanup. Filter by application endpoint, Namespace, Shard or SDK. |

Select **Metrics** on a node to compare its disks. In this example both disks fall in the lowest utilization band. The cards show the measured disk count, used and free space, and the smallest margin to the configured write stop.

![Embedded ChunkServer dashboard in light mode showing two measured disks on the selected node](images/grafana-disk-capacity.png)

| Reading | Definition and scope |
| --- | --- |
| Physical utilization | Total used backend bytes divided by total usable backend bytes across the **same measured disks**. The utilization and capacity distributions count each measured disk once. Band lower limits are inclusive. An empty measured disk contributes zero used bytes. An unmeasured disk contributes no capacity. |
| Write headroom | The disk's configured stop-writing percentage minus its measured utilization, in percentage points. A disk at 87% with a 90% write stop has 3 points of headroom. In-flight reservations and the size of a new allocation can trigger a rejection earlier. |
| Expired disk leases | Confirmed expired leases divided by registered disks in the latest confirmed directory, excluding administratively offline disks. Leases awaiting Coordinator confirmation stay out of the numerator. A no-allocate disk still serves requests and stays in scope. The health dashboard also breaks out registrations and expired leases for each policy. |
| Lease losses per 100 observed disk-hours | Observed live-to-expired transitions in the trailing hour divided by observed live disk-hours, multiplied by 100. An interval contributes time when its disk began live and neither end is administratively offline. First observations, restarts and directory gaps establish a new baseline. A sustained outage counts once. Outages between observations can go undetected. |
| RPC error rate | Failed completions divided by all completions of the same operation. The affected-disk percentage counts disks with an `io_error` or `io_timeout` among disks that completed RPCs in the window. Idle scopes have no percentage. These measure service outcomes. Confirm suspected hardware faults with device telemetry. |
| Coverage and freshness | The registered binding persists across lease expiry. A failed discovery or directory older than the greater of 15 seconds and three refresh intervals withdraws current inventory health and capacity series. The acquisition time of the last complete directory remains visible. Prometheus scrape success measures the HTTP route. |

For example, stopping one of two registered disk processes leaves two registrations. After the next confirmed directory observes lease expiry, the unavailability panel shows 50% if both disks have active policy. Grafana measures capacity coverage against all registered disks. If only the survivor supplies capacity, Grafana shows 50% coverage and **Cluster** shows one sample for one live disk. If Coordinator discovery subsequently fails, the console retains the registered count and current lease percentages show no data.

![One expired disk and one measured disk out of two registrations](images/grafana-lease-coverage.png)

```mermaid
sequenceDiagram
    participant Operator
    participant Admin
    participant Coordinator
    participant DB as Admin PostgreSQL
    participant P as Process dashboard
    participant Prom as Prometheus
    participant G as Grafana
    par Directory discovery
        Admin->>Coordinator: Page registrations before the earliest live deadline
        opt First complete discovery or checkpoint due
            Admin->>DB: Save complete cluster inventory
        end
    and Independent status sampling
        Admin->>P: Sample with bounded concurrency
        Admin->>Admin: Check the current lease and boot ID before publication
    end
    Operator->>Admin: Open a process or refresh its log tail
    Admin->>P: Read selected resource and verify boot identity
    Prom->>Admin: Discover live scrape targets
    Prom->>Admin: Scrape registered inventory, lease observations and capacity coverage
    Prom->>P: Scrape metrics for the expected process instance
    Admin->>Prom: Query five-minute CS rates and histogram every 15 seconds
    Operator->>Admin: Open Metrics with a dashboard and filters
    Admin->>G: Proxy the selected dashboard under /grafana/
    G->>Prom: Query the selected range and scope
```

The SQL Coordinator catalog requires schema version 7. Disk membership uses protocol KRS9. Before starting Coordinator on a version 6 catalog, run `schema apply` to install the plugin topology table. See the [Coordinator upgrade instructions](../design/coordinator.md). Deploy matching Coordinator, MS, CS, SDK and operator tools. For local diagnostics independent of AdminServer, see the [process dashboard guide](process-dashboard.md).

## Inspect ChunkServer IO sizes

Open **Metrics → ChunkServer I/O and capacity**. Select a storage node and disk, then compare the read and append RPC heatmaps with the backend read and write heatmaps over the same period. Each cell shows observations per second in a byte range. **Mean I/O size** divides the byte rate by the observation rate across the selected disks. **Sparse disk space** compares the blocks allocated to partition images with the admission budget and remaining filesystem space. Filter to one disk before interpreting free space on a shared mount.

The CS exports `kytestore_chunkserver_io_size_bytes` as a cumulative histogram in OpenMetrics and Prometheus Remote Write. Each RTC updates its own fixed counters. The reporter sums them once per disk, including when `metrics-sample-every=0`. The `operation` label identifies the initiating `read` or `append` RPC. The `stage` label selects the observation.

| Stage | What counts as one observation |
| --- | --- |
| `request` | One successful nonempty RPC payload. A MultiReadChunk or BatchRead frame contributes the combined length of its successful reads. |
| `multi_read_range` | One successful range in MultiReadChunk or one successful item in BatchRead. |
| `backend_read` | One submitted page read for an RPC, including reads needed by appends. A tail-cache hit can complete without submitting a read. |
| `backend_write` | One submitted page write for an append. A large call can submit many batches. |

For small reads across Chunks, `kytestore_chunkserver_batch_read_requests_total` counts executed BatchRead frames. Divide the rate of `kytestore_chunkserver_batch_read_items_total` by that frame rate to find the mean number of items per batch. Compare it with `kytestore_chunkserver_batch_read_size_total{items="…"}` for the size distribution and `kytestore_chunkserver_batch_read_failed_items_total` for individual errors. These counters exclude ordinary and same-Chunk sparse reads. One batch can still require several disk IOs.

Backend sizes include page headers, alignment and merged gaps. Submissions count even if completion later fails. These metrics cover data IO associated with the RPC. Use host device counters to include metadata, background work and any splits or merges below SPDK or the file backend.

For example, each 4 KiB CS page carries 4,082 payload bytes. A 4 KiB read often requires one 8 KiB backend submission. To see the share of backend reads up to and including 8 KiB across selected CS targets, use the cumulative bucket and count over the same interval.

```promql
sum(rate(kytestore_chunkserver_io_size_bytes_bucket{stage="backend_read",le=~"8192([.]0)?"}[5m]))
/
(sum(rate(kytestore_chunkserver_io_size_bytes_count{stage="backend_read"}[5m])) > 0)
```

The bounds include powers of two from 512 B through 8 MiB and extra page boundaries from 12 through 136 KiB. For example, the 68 KiB and 72 KiB buckets separate 17-page and 18-page reads. Subtract adjacent cumulative rates for a single size band. The `+Inf` bucket includes every observation. Use `_sum` divided by `_count` rates for the mean.

## Monitor NeoFS

Open **Plugins → NeoFS** at `/plugins/neofs`. Select a filesystem by cluster ID, Namespace and filesystem ID. The selection stays in place when you switch tabs.

| Tab | Operator task |
| --- | --- |
| [Storage capacity](#read-the-capacity-dashboard) | Compare file lengths, retained storage, amplification and GC. This is the default tab. |
| [File browser](#browse-neofs-files-and-extents) | Browse directories or inspect a file by absolute path, inode and extent. |
| NM & Shards | Filter by shard ID to find the current NM. Select its endpoint for RPC and GC history. |
| NeoFS metrics | Open Grafana for the selected filesystem. The global reports come from the owner of shard zero. |

1. Enable the AdminServer monitoring package. Set `--metrics-ip=10.0.0.8 --metrics-port=9109` on the first NM and choose the corresponding private address on each other NM. The default port is zero, which disables the listener. Allow Prometheus to reach `GET /metrics` only on the management network.
2. Register every NM, including standby owners, with the same `--state` directory used by `serve`. Run this from the AdminServer installation.

   ```sh
   ./bin/kytestore-admin plugin-targets --plugin neofs 10.0.0.8:9109 10.0.0.9:9109
   ```

3. Allow two 15-second intervals for discovery and scraping. The command replaces the full NeoFS list independently of KiteCache. Use `--plugin neofs --clear` to remove only NeoFS targets.
4. For SDK graphs, include each application endpoint in the same list. Serve `Client::GetMetricsText`, `neofs_get_metrics_text` or `NeoFileSystem.getMetricsText()` at `/metrics` with `Content-Type: application/openmetrics-text; version=1.0.0; charset=utf-8`. The SDK starts no HTTP listener. The graphs show direct Blob throughput, extent cache hits, peer traffic and errors.

| Observation | What to check |
| --- | --- |
| Missing or ambiguous totals | Verify scrape health and current ownership of shard zero. Check `space_route`, `space_report` and lease logs after an NM restart. |
| Stale or partial reports | Compare the local sample age, report failures and shard coverage. After three missed reporting periods, last known values are marked stale. Recheck after takeover. |
| User bytes above capacity | The [soft target](plugin-neofs.md#check-filesystem-space) allows writes. Review file lengths and separately inspect available CS space. |
| Physical usage stays high after deletion | Check open handles, pending unlinks and write grants. Compare GC backlog, committed Discard bytes and CS reclamation in order. `StatFS` uses the same reachable storage estimate as the NM. |
| Low NM throughput while a job is busy | Check the SDK graphs. Cached extent reads and direct writes reach CS without carrying the data through NM. |

**Plugins → NeoFS** compares the reported shard ranges from live NM targets with the configured shard count before showing **Current**. Missing and overlapping ranges can occur in the same scrape. The display also checks local sample freshness and the latest Coordinator view. A previously complete shard-zero report alone cannot establish coverage. The live page hides usage totals while coverage is incomplete. Use [neofs_doctor](plugin-neofs.md#check-nm-ownership-and-reporting) to list individual IDs.

**GC backlog** combines obsolete records in reachable Data Blobs and retired Blobs awaiting checkpoint publication, counted before replication. Backlog age is the longest continuously nonempty interval observed on a mounted shard. A remount resets its age. Data still pinned by a file handle or queued for unlink can take time to enter the backlog.

After the NM clears the backlog, follow `kytestore_chunkserver_reclaim_unmapped_bytes_total` and `kytestore_chunkserver_disk_free_bytes` on the affected CS disks. A partially occupied physical cluster can stay allocated. Other workloads also change these disk-wide counters.

Use the **Metrics → NeoFS** panels below with a single NM selected. The rates describe work completed over the graph window. Gauges show the scrape instant and can miss a short burst.

| Panel | Interpretation |
| --- | --- |
| NM Discard throughput | Requests can repeat previously submitted holes. Committed bytes count the new gaps once the NM WAL commit succeeds. |
| NM GC mean duration | Compare the wait from Discard plan selection through checkpoint publication, time inside Discard and time in the head sweep. Idle periods with no completions have no mean. |
| NM GC deferrals and errors | Grant skips count observations, including repeats. Check `NeoFS gc_discard` and `NeoFS gc_sweep` if errors rise. |
| NM sweep activity | Compare list calls and scanned names with acknowledged unlinks after checkpoint publication. A scan can find only live names. |
| NM handler P99 | The histogram includes admission and handler time. It excludes client networking and direct CS transfers. The highest finite bucket is 5 seconds. Check slow RPC logs for longer requests. |
| NM service faults | Compare `kytestore_neofs_rpc_faults_total` with `kytestore_neofs_rpc_errors_total`. The latter includes expected top-level misses and conflicts. Inspect per-item errors in batched replies separately. |
| NM topology status | Zero means the NM has no recent usable Coordinator view. Check reachability and the `nm_topology` transition logs. A failed scrape is a separate condition. |
| NM WAL admission and NM WAL admission delay | Compare live waiters with mean delay for completed waits. The delay series can be empty while reservations remain blocked. Check used bytes against the NM WAL budget. |
| NM admission and maintenance failures | Separate requests too large for the WAL budget, invalid shard envelopes and scheduled maintenance failures. Check configuration, client versions and storage errors respectively. |
| NM Peer concurrency | Compare active exchanges with the handler limit and inbound connections. Idle sockets use no handler slots. A suspended handler still holds its slot. A rise in `kytestore_neofs_nm_peer_throttle_total` records saturation. Check rejections separately. |
| NM Blob RPC pressure | Compare live and peak physical CS requests with the shared RPC limit. Use `kytestore_neofs_nm_blob_memory_reserved_bytes` and `kytestore_neofs_nm_blob_memory_limit_bytes` to check the managed memory budget. The process also uses memory outside that budget. |
| NM FIFO grouping | Compare requests per group for all queued operations and for deferred publications. Near one is expected with a single eligible stream. Only ready neighbors can merge. |
| NM queue and publication latency | Queue time is per request. Metadata application and commit times are per publication group. Compare them with SDK sync time and final `FSync` before changing the RPC limit. |

With metrics or tracing enabled, the NM logs RPCs taking at least 100 ms and top-level service faults under `nm_rpc stage=handle`. Each operation has separate ten-second log limits for slow successes and service faults. Explicit trace samples bypass these limits. Match namespace, NM, shard, peer and operation with the status and elapsed microseconds. These records contain byte counts and omit paths and payloads.

For a short diagnostic run, set NM `--trace-every` to a positive sampling interval. Search for `NeoFS nm_write stage=group` and compare the shard, request count, summed queue time, apply time, commit time and status. Use zero to disable sampling. Check `kytestore_neofs_nm_publish_failures_total` and lease logs before attributing a slow publication to storage.

### Read the capacity dashboard

Select **Storage capacity**. AdminServer reads current values and history from Prometheus. It hides incomplete totals when shard reports are missing, stale or ambiguous. Select **Space** or **Amplification** in the history chart and choose a time range from five minutes to seven days. The chart leaves gaps at incomplete samples and owner changes.

| Reading | Meaning |
| --- | --- |
| Space breakdown | The bar sums live Data Blob records with headers, Meta Blob bytes including inline data, obsolete records, and the extra bytes for replication and page rounding. Retired Blobs awaiting a checkpoint are outside the bar. |
| Space amplification | Estimated physical bytes of reachable Blobs divided by linked file lengths. Sparse holes can bring this below one. An empty filesystem has no ratio. |
| GC cleared | Average logical bytes per second confirmed by NM Discard commits and whole Data Blob retirements at checkpoint. These bytes can still occupy physical clusters. |
| Estimated GC inflow | Cleared bytes plus the change in backlog over the same uninterrupted sample period, divided by elapsed seconds. The rate is hidden on missing counters, observed counter resets or inconsistent samples. |
| Time to soft limit | The remaining logical budget divided by the fitted growth rate. The estimate requires continuous history spanning at least 75% of the selected period, four report cycles and four minutes. A flat or declining trend has no exhaustion date. The soft limit allows further writes. |

The optional **Shard heatmap** reads up to 64 cached reports at a time from the NM serving shard zero. Enable [inspection](#browse-neofs-files-and-extents) on that NM. Select logical size, physical estimate, GC backlog or file count. The color scale follows the largest value on the current page. Missing reports show a dash. Select a tile to open the shard index on its current owner. That NM must also have inspection enabled.

Follow **Disk capacity** to **Metrics → ChunkServer I/O** for two checks across all workloads.

- **Estimated time to full** ranks the ten disks with the shortest time remaining based on six hours of positive net growth. It requires a stable usable size, a baseline six hours ago and at least 80% of the expected 15-second samples. Write admission may stop earlier at the configured watermark.
- **CS physical reclamation** shows completed unmaps per second in bytes. Compare it with NM logical cleanup and free space on the affected disks. Concurrent writes can hide reclaimed space.

### Browse NeoFS files and extents

Select **File browser**. After [registering the NM targets](#monitor-neofs), launch each NM with `--inspect=on` and its nonzero `--metrics-port`. The default is `off`. Restrict the management port and console to trusted operators. The NM listener has no authentication. Inspection exposes names, metadata and storage locations. It never returns file contents, including inline bytes. Limit access to HTTP request logs that may contain paths.

| Starting point | Action | What to check |
| --- | --- | --- |
| Directory | Select **Browse /** or enter an absolute directory path. Open a name. Use **Parent** to return. | **Name shard** stores the directory entry. **Home shard** owns the inode. A move or hard link can put them on different shards. **On open** defers a remote size lookup until you select the file. |
| File | Enter an absolute path and select **Inspect path**. | Compare the resolved NM, home shard, inode, link count and file size. An empty file, inline content and a sparse hole have no Data Blob for those bytes. |
| NM or shard | Select an NM and a shard, then **Files** or **Directories**. | The index lists local inodes. Zero links can indicate an upload, an open unlinked file or pending deletion. **Meta Blob** opens the current journal head for the shard. |
| Extent | Choose a run in **Extent map** or its Data Blob ID. | Compare the file offset, payload offset, record start and stored bytes including record headers. **Open Blob inspector** locates the group containing the first payload byte. Follow a disk to **Topology**. |

Enable the MS dashboard on the same cluster for [Blob inspection](#inspect-a-blob). CS dashboards supply disk samples. Replica eligibility describes the MS mapping. Use the Blob inspector for explicit Chunk metadata checks.

Each page contains up to 24 entries. Directory order follows shard placement and the name hash. **Filter this page** searches only the current results. A sparse directory can have an empty page with **Next** available, since one request visits at most 32 shards. Direct path lookup accepts at most 4,096 bytes and 256 components. Browse deeper directories one level at a time.

The page shows live samples. A rename, overwrite or compaction may change the result between requests. **Inspect path** resolves the current name again. The console refreshes monitoring separately and clears selections on ownership changes. After a stale grant, wait for the next scrape and repeat the lookup. A busy NM limits concurrent inspection to one request while continuing to serve monitoring.

## Monitor KiteCache applications

Open **Plugins → KiteCache** or go to `/plugins/kitecache`. The live view needs the monitoring package. It reads from local Prometheus and works independently of Grafana. Without any targets it shows connection instructions. The core cluster dashboards need no plugin configuration.

Select **KiteCache metrics** for the chosen Namespace or click an application endpoint to open the dashboard for a single SDK. This example selects the endpoints of one Writer and two Followers in Namespace 1.

![Grafana in the console showing one active Writer, two Followers and their refresh activity](images/grafana-kitecache.png)

### Connect application endpoints

1. In the host application, expose HTTP `GET /metrics` on a trusted management interface accessible to Prometheus. Use a separate port from the SDK peer listener. Choose one of these options.
   - Start the optional [`MetricsEndpoint`](../../plugin/kitecache/include/kytestore/kitecache/metrics_endpoint.h) after opening the cache. For example, if the host also runs Prometheus, call `endpoint.Start(cache, 0x7f000001, 9108)` and check its status. The listener accepts loopback and private IPv4 addresses only. With port zero, register the port returned by `endpoint.Port()`. Call `endpoint.Stop()` before closing or reopening the cache.
   - Use an existing HTTP server to return the OpenMetrics document from [`KiteCache::GetMetricsText`](../../plugin/kitecache/include/kytestore/kitecache/kitecache.h) with `Content-Type: application/openmetrics-text; version=1.0.0; charset=utf-8`.
2. In another terminal in the extracted AdminServer directory, replace the example addresses with **all** application endpoints for this cluster. If the deployment uses a custom state directory, include `--state DIR` before the addresses.

   ```sh
   ./bin/kytestore-admin plugin-targets --plugin kitecache 10.0.0.8:9108 10.0.0.9:9108
   ```

3. Allow two 15-second intervals for discovery and scraping. Check **Targets up** across the deployment, then select a Namespace to inspect individual SDKs. **Down** indicates a failed scrape. **No samples** indicates an HTTP response without recognizable KiteCache metrics. Verify the port, the exported metric names and the `namespace_id`, `shard_id` and `sdk_id` labels.

The command accepts up to 1,024 distinct private or loopback IP and port pairs. Only an operator with local write access can replace the target list. An invalid update leaves the previous list intact. The `kytestore-plugin` job watches `admin-data/plugin-targets/kitecache.json` independently of Coordinator. It sends no credentials, follows no redirects and keeps only `kytestore_kitecache_*` application samples and scrape diagnostics. Limit access to this unauthenticated HTTP route to the monitoring network.

To withdraw all targets without restarting the console, run

```sh
./bin/kytestore-admin plugin-targets --plugin kitecache --clear
```

### Investigate a writer outage or stale follower

In **Plugins → KiteCache**, select a Namespace and check **Shard coverage**. The totals count Shard IDs. Adjacent IDs with the same Writer and Followers share one row. Enter an ID to see just that Shard and its share of the namespace's Buckets. The State filter narrows the table without changing the totals. Click an SDK to inspect its process metrics.

| State | What the registered scrape targets reported |
|---|---|
| Active | Exactly one SDK reported live Writer grants for the Shard. |
| No writer seen | The reporting SDKs supplied their assignments and none reported an active Writer for this Shard. Check that all application endpoints are registered before starting a replacement. |
| Overlap | More than one SDK reported active grants. Scrapes can straddle a restart. Check the current MS grants before intervening. |
| Unknown | Monitoring cannot confirm a Writer because a scrape or assignment is incomplete. Check the target and SDK version. |

**Observed gap** measures how long this page has continuously seen the same range without a Writer. A reload, failed query or long gap between updates resets the timer. After a target goes down, Prometheus can supply the last Shard count for up to 15 minutes. Old grants and counters never contribute to live totals. Namespaces with missing or contradictory geometry are flagged and excluded.

The process metric label `shard_id` and Grafana's **First shard** identify the lowest ID registered by the SDK. **Configured shards** lists every assigned ID, even on a stopped Writer. If MS rejects one grant, the Writer stops serving all of them. The rejection log identifies the failed Shard. Use [the local SDK snapshot](plugin-kitecache.md#routing-and-ownership) to compare assignments with live grants.

**Targets up** covers the whole deployment. The other live cards show only online SDKs in the selected Namespace. Each SDK counts events since its cache opened. Totals can drop if an application restarts or a scrape fails. Use **KiteCache metrics** to compare rates over time.

| Signal | Interpretation |
| --- | --- |
| Writer and owned buckets | Counts only buckets served under live grants. Compare the `grants` and `shard_ids` fields returned by `LocalShard` when bucket counts drop. |
| Follower and inactive writer | A Follower serves published views. Losing any grant stops the entire writer and its Coordinator heartbeat. Check `kitecache_writer_stopped` and [restart explicitly](plugin-kitecache.md#restart-a-stopped-writer). |
| Views and oldest check | Views include confirmed empty heads. Age measures time since confirmation of the least recently checked view. A dash indicates no view. Compare age with refresh errors and fallbacks to assess follower health. Age alone cannot measure data lag. |
| Fallbacks and grant losses | A fallback sends a read to a writer. Grant losses count the grants withdrawn from service. A writer holding four shards records four losses and emits one `kitecache_writer_stopped` event when a single grant fails. Use **KiteCache metrics** to compare acquisitions and losses. |
| Get hit rate and request errors | The hit rate divides total hits by hits plus misses across the selected SDKs. With no hits or misses the rate is undefined. Errors appear separately by operation. Compare P99 application latency and forwarded requests around the same time. |
| Keys removed | TTL counts expired keys removed. LRU counts live keys evicted under capacity pressure. |
| Remote names unlinked | House Cleaner counts confirmed removal of file names and reports interrupted scans separately. Physical storage reclamation is asynchronous. |
