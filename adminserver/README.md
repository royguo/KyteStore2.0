# KyteStore AdminServer

Open the console in a browser to inspect a KyteStore cluster. The cluster inventory, disk capacity and placement state, queue depths, settings, live metrics and process logs share one HTTP origin. The optional monitoring distribution also includes Prometheus and Grafana OSS for historical charts. Run the console on a trusted management network. It provides anonymous read-only access to process diagnostics and logs.

## Build

Build the C++20 console from the KyteStore checkout. The script configures a separate CMake project and compiles the shared Coordinator protocol directly. It needs no storage service build, SDK package or running database.

On Ubuntu 24.04 use Clang 16 with libc++, CMake 3.20+, Ninja, Boost headers including Beast and JSON (`libboost-dev`), `libpq-dev`, `libcurl4-openssl-dev` (7.85+), Python 3, binutils, patchelf, tar and sha256sum. The monitoring variant also uses curl to fetch the pinned Linux x86_64 archives. Choose one build command.

```sh
./build_admin_server.sh
./build_admin_server.sh --with-monitoring
```

The archive includes the console executable with embedded web assets, private runtime libraries under `libs/`, license notices and `deploy.sh`. Keep these directories together when relocating the package. The deployment host needs a compatible Linux architecture and glibc. It needs no compiler or container runtime.

The archive and its SHA-256 checksum are in `output/release/adminserver/`. Extract the chosen archive and run the commands below **inside the extracted directory**. The monitoring package can also run in console-only mode. The build accepts `--output DIR` and `--cache DIR`. Upstream archive names and hashes are in `monitoring.lock` in the source directory.

## Deploy

1. Provision a PostgreSQL database for the console. Give its role permission to create a schema and tables. When using Grafana, grant this role permission to create objects in the database's public schema as well. The same PostgreSQL instance can host cluster metadata in a separate database.
2. Enable the process dashboard on the Coordinator, MS and CS instances to inspect, for example with `--dashboard-address=0.0.0.0 --dashboard-port=9810`. Supply a reachable RPC advertise address when binding a wildcard. Give each CS disk process on a shared host its own management port, or choose port 0 for ephemeral ports. Coordinator discovers the actual bound port. Loopback process listeners work for a single-host cluster.
3. Run `./deploy.sh` to enter the Coordinator **RPC** addresses, PostgreSQL URI, console bind address and monitoring choice. When monitoring is enabled, also enter the browser-facing console origin for Grafana links, such as `https://admin.example.com`. This starts the selected services in the foreground. The default address is `http://127.0.0.1:9900/`.

For noninteractive deployment, supply flags. A PostgreSQL password can come from a private `.pgpass` file or an environment-provided URI. Use the TLS settings required by your PostgreSQL deployment.

```sh
./deploy.sh --coordinator 10.0.0.11:9700,10.0.0.12:9700 \
  --pg 'postgres://kyte_admin@pg.internal:5432/kyte_admin?sslmode=verify-full' \
  --listen 0.0.0.0:9900 --public-url http://admin.internal:9900 --monitoring
```

Live deployment checks the console port, the selected monitoring binaries and ports, and access to the PostgreSQL catalog before replacing `admin.json`. A failed check leaves the previous configuration in place. Use `--configure-only` to write a mode-0600 configuration for a service manager without binding ports or contacting PostgreSQL. Restart the same deployment with `./bin/kytestore-admin serve --config admin.json --state admin-data`. The process forwards shutdown to its children. The PostgreSQL URI can also be supplied through `KYTE_ADMIN_PG`. The foreground logs report recovery and dependency failures.

## Read the console

| View | What it shows |
| --- | --- |
| Cluster | Last complete Coordinator directory, current leases, serving processes and measured disk usage. With monitoring enabled it also shows five-minute CS Read and Append throughput, completions, error rates and P99 latency. |
| Topology | Start with one row per storage node. Select a node to see its disks, or choose **Disk (CS)** to list all registered disks. Expired registrations stay visible. |
| MetaServer and Coordinator | Each has its own endpoint list. Select any process for its queues, effective settings, historical metrics, raw OpenMetrics and log tail. Refresh the tail after log rotation or process replacement. |
| Plugins → KiteCache | Scrape health, SDK roles, Shard grants, follower views, Get hit rate, operation errors, key removal and House Cleaner activity. |
| Plugins → NeoFS | [Storage capacity](../docs/guides/cluster-admin.md#read-the-capacity-dashboard), file browser, NM and shard ownership, GC and Grafana trends. |
| Metrics | Select one of six embedded Grafana dashboards and a time range. **Open Grafana** opens the selected dashboard in a new tab with its filters. |

Use **T** to switch between dark and light themes and **R** to refresh. In a directory, press **/** to search, move with the arrow keys and press **Enter** to open a row. Automatic refresh follows the selected entry when rows move. If that entry leaves the page, use an arrow key to select a new row. Filtering a list changes its footer totals. The top strip always covers the cluster.

Process snapshots show their receipt time and instance ID. The console checks the selected route on every directory update and clears stale content on loss of authority or a process restart. **R** reloads the selected snapshot. Periodic checks on an unchanged process leave the log cursor in place.

**Metrics** at `/?page=metrics` loads a single Grafana dashboard from `/grafana/`. A process's **Metrics** tab fixes its disk ID or service and RPC endpoint. **OpenMetrics** fetches the process snapshot directly. When monitoring is disabled, the process's **Metrics** tab also shows this snapshot. The console's `/metrics` endpoint exports Prometheus samples.

If you use a reverse proxy, serve the console and `/grafana/` on the same origin. Set `--public-url` to that origin. Preserve the path prefix, host, query parameters and Grafana's data-source POST requests. Allow same-origin frames under `/grafana/`. Keep access restricted to the management network. The bundled anonymous Viewer can query the provisioned data source.

| Grafana dashboard | Questions it answers |
| --- | --- |
| KyteStore cluster | How many services are registered, leased and scraped? How much physical space is sampled? What throughput and error rate do reads and appends see? |
| ChunkServer I/O and capacity | How many disks fall in each capacity or utilization band? Which nodes hold the bytes? Which disk is closest to its configured write stop? How do RPC sizes compare with backend I/O after merging, alignment and cache hits? |
| Data health and repair | Which disks returned I/O errors? How often were leases lost per 100 observed disk-hours? Are CRC errors, damaged Chunks or a growing repair backlog visible? |
| MetaServer and Coordinator | Is an endpoint saturated in RPC workers, the TCP accept queue, the metadata connection pool or background work? Which operations are slow or failing? |
| NeoFS | Is capacity current? Which NM owns each shard? How do publication, cleanup and SDK traffic affect observed usage? |
| KiteCache | Which Shards have writers? Are followers refreshing, falling back or losing access? How do ownership changes affect Get hit rate, P99 latency, eviction and cleanup? |

Filter storage views by node and disk, or control services by role and RPC endpoint. Ranked disk panels link to the selected process log. Read error percentages use completed RPCs. Lease loss is an availability signal observed through Coordinator. Hardware diagnosis requires device telemetry. Capacity bands count only fresh samples; capacity coverage uses all selected registrations as its denominator.

AdminServer periodically saves a complete directory in `kyte_admin.catalog_v1` in its own database. After restart or discovery failure the console labels that view as historical and suspends process forwarding until live discovery succeeds. A package installation binds to one cluster per admin database. Both the database contents and `--state` belong to the deployment. Set the number of background status collectors with `--workers` (default 8). The `--refresh` interval (default 30 seconds) controls process sampling and limits how often PostgreSQL snapshots are written. Directory discovery runs independently, at most once per 250 ms. It runs earlier than the configured interval when needed to recheck short leases. A local deadline immediately withdraws its route until Coordinator confirms the next lease.

Prometheus scrapes each process directly using the boot-scoped target list at `/api/v1/prometheus/targets` (job `kytestore`). It also scrapes AdminServer's cached Coordinator inventory and disk observations at `/metrics` (job `kytestore-admin`). External Prometheus installations can configure the same two jobs for core services. Prometheus stores time series under `admin-data/prometheus` with seven-day and 5 GB retention limits. Grafana stores its settings in the admin PostgreSQL database. Both monitoring processes bind loopback; the default ports are 19090 and 13000. Use `--prometheus-port` and `--grafana-port` to change them. Set `--public-url` to the browser-facing origin for remote deployment. One background Prometheus query updates the Cluster page every 15 seconds. Multiple open consoles reuse the result. Missing rates and idle quantiles appear as dashes. A failed query clears those readings while the inventory remains available. The console withdraws process scrape targets when discovery fails. A service that has never registered is visible through its own process dashboard until its first successful heartbeat.

## Inspect a Blob

Open **Blobs** at `/blobs`. Supply the Blob ID or the exact name and namespace ID. An optional absolute offset jumps to the corresponding Group. Inspect the writer, retained range, layout, physical slots, pending retirement work and disk space. Each **Check** reads one CS metadata record for the selected Group and UID. It does not read user bytes, validate payload checksums or initiate repairs. Expand **Verify data with the CLI** to prepare read-only checks. Check the cluster endpoint and the current UID before interpreting the results. Use **Copy link** for a live lookup and **Export JSON** to retain the current observations.

The read-only endpoint accepts `GET /api/v1/blobs/inspect?id=<32-hex-digits>` or `?namespace_id=1&name=<URL-encoded-name>`. For pagination use the returned ID with `offset=<next>&stamp=<stamp>`. For an additional retirement page, pass the ID and stamp with `work_from=<next_work>` while the returned cursor is nonempty. The cursor seeks within one Blob. Both offsets and IDs retain their full precision as strings. A changed snapshot returns HTTP 409. A busy MetaServer can return HTTP 429. Treat an unavailable directory or missing inspection support as unknown. The page requires an updated MetaServer and uses current CS samples for allocation estimates. Keep exports private.

## Monitor NeoFS

Open **Plugins → NeoFS** at `/plugins/neofs`. **Storage capacity** opens by default. **File browser** and the shard heatmap require `--inspect=on` on a trusted management network. Start every NM with a private metrics endpoint, for example `--metrics-ip=10.0.0.8 --metrics-port=9109`. Run the following in the AdminServer installation with monitoring enabled.

```sh
./bin/kytestore-admin plugin-targets --plugin neofs 10.0.0.8:9109 10.0.0.9:9109
```

This replaces only the NeoFS target list. The `kytestore-neofs` job watches `admin-data/plugin-targets/neofs.json`. Include every potential owner of shard zero. Restrict the unauthenticated HTTP endpoints to the management network. Use **Metrics → NeoFS** to compare Peer concurrency, physical Blob RPC pressure, FIFO grouping and publication latency on one NM. For application metrics and troubleshooting see [Monitor NeoFS](../docs/guides/cluster-admin.md#monitor-neofs).

## Monitor KiteCache applications

Open **Plugins → KiteCache** at `/plugins/kitecache`. The page shows setup instructions before the first scrape. Each application opts into monitoring. Opening a cache leaves HTTP disabled.

1. Deploy AdminServer with `--monitoring`. After opening the cache, call `MetricsEndpoint::Start` to serve `GET /metrics` on a trusted loopback or private IPv4 interface. Use a separate port from SDK peer traffic. Keep the endpoint alive and call `Stop()` before closing the cache. Applications with an existing HTTP server can instead return `KiteCache::GetMetricsText` at the same path with `Content-Type: application/openmetrics-text; version=1.0.0; charset=utf-8`.
2. From the installed AdminServer directory, register **all** application endpoints for this cluster. Supply up to 1,024 private or loopback IP addresses with ports. If you use a custom state directory, pass `--state DIR` before the addresses and use the same directory as `serve`.

   ```sh
   ./bin/kytestore-admin plugin-targets --plugin kitecache 10.0.0.8:9108 10.0.0.9:9108
   ```

3. Allow two 15-second intervals for discovery and scraping. Check **Targets up** and select a Namespace. **Down** means the scrape failed. **No samples** means the endpoint responded without recognizable KiteCache metrics. Select **KiteCache metrics** for the current Namespace or an endpoint in the table for that SDK. The oldest check measures time since a follower last confirmed a local view. It cannot tell how far that view trails the writer.

[Shard coverage](../docs/guides/cluster-admin.md#investigate-a-writer-outage-or-stale-follower) groups adjacent IDs by Writer and Followers. Enter a Shard ID to find its SDKs and Bucket count. Check incomplete scrapes before acting on a missing Writer. The Grafana **First shard** filter selects processes by their lowest configured ID. Upgrade both the application plugin and AdminServer to display complete assignments.

The live totals include online SDKs in the selected Namespace. Each SDK counts events since the cache opened. Restarting an application or losing its scrape can lower the totals. Get hit rate excludes errors. The error card breaks down failed calls by operation. **Keys removed** separates expired keys from LRU evictions. **Remote names unlinked** counts House Cleaner removals. Physical space returns asynchronously.

The command atomically replaces `admin-data/plugin-targets/kitecache.json`. The `kytestore-plugin` job watches that file independently of Coordinator discovery. It sends no credentials, follows no redirects and retains only `kytestore_kitecache_*` application metrics alongside scrape health. Only the local operator can change the list. To withdraw all targets without restarting AdminServer, run

```sh
./bin/kytestore-admin plugin-targets --plugin kitecache --clear
```

The distribution includes upstream license notices. The corresponding monitoring sources are [Prometheus](https://github.com/prometheus/prometheus/tree/v3.5.3) and [Grafana OSS](https://github.com/grafana/grafana/tree/v13.3.2).
