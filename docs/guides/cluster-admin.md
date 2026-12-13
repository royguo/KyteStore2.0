# Run the cluster console

The console discovers RootServer, MetaServer and each disk's ChunkServer from a list of RootServer **RPC** seeds. Operators use one browser origin to inspect the current topology, disk state, queues, configuration, metrics and log tail. The optional monitoring package adds historical charts at `/grafana/` through that same origin.

```sh
./build_admin_server.sh --with-monitoring
cd output/release/adminserver
tar -xzf kytestore-adminserver-monitoring-v2.1.0-linux-amd64.tar.gz
cd kytestore-adminserver-monitoring-v2.1.0-linux-amd64
./deploy.sh
```

Use a trusted management network. Enable each process dashboard with a reachable management address and port. Provision a dedicated PostgreSQL database for the console and grant its role permission to create schemas and tables. Enter the seeds, database URI and HTTP bind address when prompted. Choose **yes** to enable historical monitoring, then enter the console origin your browser uses for Grafana links. The default console listens on `http://127.0.0.1:9900/`. For unattended deployment, specify the same settings on the command line. Use `--configure-only` to prepare a service manager configuration.

```sh
./deploy.sh --rs 10.0.0.11:9700,10.0.0.12:9700 \
  --pg 'postgres://kyte_admin@pg.internal:5432/kyte_admin?sslmode=verify-full' \
  --listen 0.0.0.0:9900 --public-url http://admin.internal:9900 --monitoring
```

The archive includes a standalone deployment reference in `README.md`.

In this local cluster, the two disk processes share a node ID and advertise distinct RPC endpoints. Select a process to inspect its queues or logs. **Metrics history** opens the Grafana dashboard in the same browser tab.

![Cluster console showing one RootServer, one MetaServer and two healthy disks on one storage node](images/cluster-overview.png)

| Observation | Interpretation |
| --- | --- |
| Live disk with placement paused | RS still has a live lease. The disk reported that it cannot take new groups. Check its free capacity and journal state in the process view. |
| Expired disk | RS retains the durable binding. Its process stops receiving log requests and Prometheus scrapes. |
| Partial capacity coverage | The physical usage total includes only disks that supplied a current sample. Inspect missing disks individually. |
| Saved directory | The console can show its last PostgreSQL snapshot while discovery recovers. Live process reads resume after a complete RS directory walk. |
| Metrics history | The bundled Prometheus scrapes process metrics directly. Grafana uses the provisioned data source, opens as an anonymous Viewer, and stores its settings in the console database. |

## Use the historical dashboards

Open **Metrics history** in the console. The five dashboards share one Prometheus data source. Their links carry the selected time range and any matching variables. Storage views filter by node and disk ID, including expired registrations. Control-plane views filter by service and advertised RPC endpoint. In a disk ranking, select the series and follow **Open disk log tail** to inspect the same disk in the console.

| Dashboard | What to compare |
| --- | --- |
| KyteStore cluster | Registered processes, live leases and successful scrapes. Check inventory age and capacity coverage alongside weighted capacity, throughput and failed reads or appends. |
| ChunkServer I/O and capacity | Disk counts by utilization and usable capacity, used and free space by node, logical Chunk allocation and headroom to each disk's write stop. For slow I/O, compare per-disk throughput, request P50/P99, sampled stage means, queue depth and oldest queue entries. |
| Data health and repair | Lease loss and administrative offline policy, disks returning I/O errors, individual RPC status codes, wire CRC errors, scrub findings, damaged Chunk states, repair bandwidth and pending repair or reclaim work. |
| MetaServer and RootServer | Ready state, RPC worker occupancy, accept backlog, requests and failures by operation, MS mean handling latency, Metadata pool utilization, waiters and timeouts, and MS physical work depth and outcomes. |
| KiteCache | Follower refreshes, reads sent to writers, grant changes, application request rates, P99 latency, cache hits, eviction and cleanup. Filter by application endpoint, Namespace, Shard or SDK. |

The local example below has two SPDK AIO disks on one node. One used 16 MiB and the other was empty. Both belong in the lowest utilization band. The individual readings show which disk holds the data.

![Grafana disk dashboard showing two disks under 50 percent utilization, 16 MiB allocated on the node and the per-disk write headroom](images/grafana-disk-capacity.png)

| Reading | Definition and scope |
| --- | --- |
| Physical utilization | Total used backend bytes divided by total usable backend bytes across the **same measured disks**. The utilization and capacity distributions count each measured disk once. Band lower limits are inclusive. An empty measured disk contributes zero used bytes; an unmeasured disk contributes no capacity. |
| Write headroom | The disk's configured stop-writing percentage minus its measured utilization, in percentage points. A disk at 87% with a 90% write stop has 3 points of headroom. In-flight reservations and the size of a new allocation can trigger a rejection earlier. |
| Expired disk leases | Expired divided by registered disks in the latest confirmed directory, excluding administratively offline disks. A no-allocate disk still serves requests and stays in scope. The health dashboard also breaks out registrations and expired leases for each policy. |
| Lease losses per 100 observed disk-hours | Observed live-to-expired transitions in the trailing hour divided by observed live disk-hours, multiplied by 100. An interval contributes time when its disk began live and neither end is administratively offline. First observations, restarts and directory gaps establish a new baseline. A sustained outage counts once. Outages between observations can go undetected. |
| RPC error rate | Failed completions divided by all completions of the same operation. The affected-disk percentage counts disks with an `io_error` or `io_timeout` among disks that completed RPCs in the window. Idle scopes have no percentage. These measure service outcomes. Confirm suspected hardware faults with device telemetry. |
| Coverage and freshness | The registered binding persists across lease expiry. A failed discovery or directory older than the greater of 15 seconds and three refresh intervals withdraws current inventory health and capacity series. The acquisition time of the last complete directory remains visible. Prometheus scrape success measures the HTTP route. |

For example, stopping one of two registered disk processes leaves two registrations. After the next confirmed directory observes lease expiry, the unavailability panel shows 50% if both disks have active policy. If only the survivor supplies capacity, sample coverage also reads 50%. If RS discovery subsequently fails, the console retains the registered count and current lease percentages show no data. [Two-disk outage screenshot](images/grafana-lease-coverage.png)

```mermaid
sequenceDiagram
    participant Operator
    participant Admin
    participant RS as RootServer
    participant DB as Admin PostgreSQL
    participant P as Process dashboard
    participant Prom as Prometheus
    Admin->>RS: Page RS, MS and disk registrations
    Admin->>DB: Save complete cluster inventory
    Admin->>P: Sample current status with bounded concurrency
    Operator->>Admin: Open a process or refresh its log tail
    Admin->>P: Read selected resource and verify boot identity
    Prom->>Admin: Discover live scrape targets
    Prom->>Admin: Scrape registered inventory, lease observations and capacity coverage
    Prom->>P: Scrape metrics for the expected process instance
    Operator->>Admin: Open historical charts at /grafana/
```

The inventory uses RS schema version 6 and membership protocol KRS9. Deploy matching RS, MS, CS, SDK and operator tools that speak to RS. Provision a fresh catalog for this version. For local diagnostics independent of AdminServer, see the [process dashboard guide](process-dashboard.md).

## Monitor KiteCache applications

Open **Plugins → KiteCache** or go to `/plugins/kitecache`. The live view needs the monitoring package. It reads from local Prometheus and works independently of Grafana. Without any targets it shows connection instructions. The core cluster dashboards need no plugin configuration.

### Connect application endpoints

1. In the host application, expose HTTP `GET /metrics` on a trusted management interface accessible to Prometheus. Use a separate port from the SDK peer listener. Choose one of these options.
   - Start the optional [`MetricsEndpoint`](../../plugin/kitecache/include/kytestore/kitecache/metrics_endpoint.h) after opening the cache. For example, if the host also runs Prometheus, call `endpoint.Start(cache, 0x7f000001, 9108)` and check its status. The listener accepts loopback and private IPv4 addresses only. With port zero, register the port returned by `endpoint.Port()`. Call `endpoint.Stop()` before closing or reopening the cache.
   - Use an existing HTTP server to return the OpenMetrics document from [`KiteCache::GetMetricsText`](../../plugin/kitecache/include/kytestore/kitecache/kitecache.h) with `Content-Type: application/openmetrics-text; version=1.0.0; charset=utf-8`.
2. In another terminal in the extracted AdminServer directory, replace the example addresses with **all** application endpoints for this cluster. If the deployment uses a custom state directory, include `--state DIR` before the addresses.

   ```sh
   ./bin/kytestore-admin plugin-targets --plugin kitecache 10.0.0.8:9108 10.0.0.9:9108
   ```

3. Allow two 15-second intervals for discovery and scraping. Check **Targets up** across the deployment, then select a Namespace to inspect individual SDKs. **Down** indicates a failed scrape. **No samples** indicates an HTTP response without recognizable KiteCache metrics. Verify the port, the exported metric names and the `namespace_id`, `shard_id` and `sdk_id` labels.

The command accepts up to 1,024 distinct private or loopback IP and port pairs. Only an operator with local write access can replace the target list. An invalid update leaves the previous list intact. The `kytestore-plugin` job watches `admin-data/plugin-targets/kitecache.json` independently of RS. It sends no credentials, follows no redirects and keeps only `kytestore_kitecache_*` application samples and scrape diagnostics. Limit access to this unauthenticated HTTP route to the monitoring network.

To withdraw all targets without restarting the console, run

```sh
./bin/kytestore-admin plugin-targets --plugin kitecache --clear
```

### Investigate a writer outage or stale follower

The `shard_id` metric label identifies the first shard registered by this SDK. A writer serves all its configured shards together. If MS rejects one grant, the writer stops serving all of them. The `shard_id` in the rejection log identifies the rejected shard and can differ from the metric label. Use [the local SDK snapshot](plugin-kitecache.md#routing-and-ownership) to inspect the full assignment.

**Targets up** covers the whole deployment. The other live cards show only online SDKs in the selected Namespace. Each SDK counts events since its cache opened. Totals can drop if an application restarts or a scrape fails. Use **KiteCache history** to compare rates over time.

| Signal | Interpretation |
| --- | --- |
| Writer and owned buckets | Counts only buckets served under live grants. Compare the `grants` and `shard_ids` fields returned by `LocalShard` when bucket counts drop. |
| Follower and inactive writer | A Follower serves published views. Losing any grant stops the entire writer and its RS heartbeat. Check `kitecache_writer_stopped` and [restart explicitly](plugin-kitecache.md#restart-a-stopped-writer). |
| Views and oldest check | Views include confirmed empty heads. Age measures time since confirmation of the least recently checked view. A dash indicates no view. Compare age with refresh errors and fallbacks to assess follower health. Age alone cannot measure data lag. |
| Fallbacks and grant losses | A fallback sends a read to a writer. Grant losses count the grants withdrawn from service. A writer holding four shards records four losses and emits one `kitecache_writer_stopped` event when a single grant fails. Use **KiteCache history** to compare acquisitions and losses. |
| Get hit rate and request errors | The hit rate divides total hits by hits plus misses across the selected SDKs. With no hits or misses the rate is undefined. Errors appear separately by operation. Compare P99 application latency and forwarded requests around the same time. |
| Keys removed | TTL counts expired keys removed. LRU counts live keys evicted under capacity pressure. |
| Remote names unlinked | House Cleaner counts confirmed removal of file names and reports interrupted scans separately. Physical storage reclamation is asynchronous. |
