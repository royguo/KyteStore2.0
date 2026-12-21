# Service discovery and startup configuration

The SDK, MetaServer and ChunkServer bootstrap from the Coordinator addresses for one cluster. A seed is a hostname or IPv4 address and a nonzero TCP port. Supply up to 32 seeds as a YAML sequence or a comma-separated string. The first successful Coordinator discovery binds the client to the physical cluster ID. Coordinator supplies the live MS directory and disk locations. The SDK uses its existing endpoint pool for retries and failover. [Coordinator membership and failover](coordinator.md)

## Coordinator deployment settings

Keep the existing cluster ID, metadata backend, disk identities and network addresses during an upgrade. The service name changed after v2.2.0. The Coordinator and MetaServer still start independently. Renaming the service requires no catalog migration, disk formatting or change to the membership protocol.

| Consumer | Setting |
| --- | --- |
| Coordinator process | Start `kytestore_coordinator` with [coordinator.yml](../../config/coordinator.yml). Set `cluster-id` or `KYTE_COORDINATOR_CLUSTER_ID`. Set the disk policy token path with `disk-admin-token-file` or `KYTE_COORDINATOR_DISK_ADMIN_TOKEN_FILE`. The default RPC port is 9700. |
| MetaServer and ChunkServer | Set `coordinator-endpoints` in YAML, `--coordinator-endpoints` on the command line or `KYTE_COORDINATOR_ENDPOINTS` in the environment. MS requires a valid seed list. CS uses standalone mode when no seeds are configured. |
| Blob SDK and plugins | Use `coordinator-endpoints` in YAML. Recompile C and C++ callers that set the public `coordinator_endpoints` field. The Java connection methods take the same endpoint string. |
| Operator tools | Pass `--coordinator HOST:PORT` or set `KYTE_COORDINATOR_ENDPOINTS` for `admin_tool`, `blob_tool` and `coordinator_bench`. The fio engine reads the environment variable. |
| AdminServer | Run [deploy.sh](../../adminserver/deploy.sh) with `--coordinator` and the management settings for this installation to update the `coordinators` list in `admin.json`. |
| Monitoring | Update custom alerts and queries to use `kytestore_coordinator_*` metrics and the `kyte_role="coordinator"` label on AdminServer discovery targets. The ChunkServer maintenance task label for membership renewals is `task="coordinator_heartbeat"`. The bundled [Grafana control dashboard](../../adminserver/monitoring/control.json) uses both. |

Replace `KYTE_ROOTSERVER_ENDPOINTS` with `KYTE_COORDINATOR_ENDPOINTS` before restarting a clustered CS. If only the old variable supplies seeds, CS rejects startup to prevent a disk from serving standalone. Verify that each clustered CS registers its disk.

For a rolling deployment, keep at least one reachable seed available for every client. Update Consul consumers if they rely on the default service name. Check [Coordinator readiness](../guides/process-dashboard.md#coordinator) and the [cluster directory](../guides/cluster-admin.md) before retiring a seed.

## Configure the SDK

Each SDK instance can use a separate YAML file. Only `coordinator-endpoints` is required. The C, C++ and Java interfaces initialize locally and first contact the cluster when an operation needs it.

```yaml
coordinator-endpoints:
  - "coordinator-a.example.net:9700"
  - "coordinator-b.example.net:9700"
io-threads: 2
max-inflight-rpcs: 128
```

| Language | From a file | From code |
| --- | --- | --- |
| C++17 | `sdk.InitializeFromFile("sdk.yml")` | Set `kytestore::SdkOptions::coordinator_endpoints` to `"coordinator-a.example.net:9700,coordinator-b.example.net:9700"` and call `sdk.Initialize(options)` |
| C11 | `kytestore_blob_client_init_from_file(path, &client)` with a borrowed string view and an initially null client | Set `kytestore_blob_sdk_options_t.coordinator_endpoints` and call `kytestore_blob_client_init`. Use `kytestore_blob_client_init_with_io_options` to supply I/O options too |
| Java 17 | `BlobClient.fromFile(Path.of("sdk.yml"))` | Call `BlobClient.connect("coordinator-a.example.net:9700,coordinator-b.example.net:9700")`. See the [Java SDK guide](../guides/java-sdk.md). |

Every public SDK startup option is available in YAML. Use the public field name with hyphens in place of underscores. In addition to the fields above, the keys are `request-timeout-ms`, `read-source-timeout-ms`, `read-source-cooldown-ms`, `max-memory-bytes`, `read-timeout-ms`, `write-timeout-ms`, `connections-per-disk`, `connection-idle-timeout-ms`, `max-ec-append-batch-bytes` and `transport-protocol`. Both entry points use the same validation, units and defaults. An explicit missing file returns `NotFound`. Invalid YAML, unknown keys or invalid option values return `InvalidArgument`. [SDK contract](sdk.md)

### ChunkServer data transports

The default ChunkServer listens on TCP. Set `listen-transports` to `tcp`, `rdma` or `tcp,rdma` in its YAML or use `--listen-transports=...`. Each disk registers one identity, one service IP and the ports of its active listeners. Coordinator and MS control RPCs use TCP in every mode.

| CS setting | Port assignment |
| --- | --- |
| `tcp` | `port` is the TCP data port. |
| `rdma` | Set `rdma-port` or use `port` for native RDMA. |
| `tcp,rdma` | `port` serves TCP. Set a distinct `rdma-port` for a stable RDMA endpoint. Zero selects an available RDMA port. |

RDMA queue pairs configure themselves on connection. The CS reads the selected device's scatter and queue limits, uses its storage block size, and negotiates RDMA READ resources with the SDK. With 64-page blocks and sufficient resources, a NIC with a READ scatter limit of 8 and a WRITE scatter limit of 32 uses READ width/depth 8/8 for Blob Append and WRITE width/depth 32/2 for Blob Read. Selecting RDMA in the SDK enables this negotiation. [Placement policy](sdk.md#rdma-payload-placement)

| Optional SDK or CS setting | Default | Effect |
|---|---|---|
| `rdma-max-sge` | `auto` | Positive integer limiting local scatter entries per WR in both directions. Device and storage batch limits still apply. |
| `rdma-direct-depth` | `auto` | Positive integer requesting outstanding one-sided WRs per direction. It can raise or lower the automatic depth. Each direction is bounded by its available resources and 64 slots. |

Set either key in SDK YAML to apply it to that SDK's connections. For example, `rdma-direct-depth: 8` requests eight outstanding WRs and leaves scatter width automatic. Omit a key or set it to `auto` for automatic sizing. Operators may configure the same keys on the CS to set a shared policy. When both sides specify a value, the smaller one applies before hardware and storage limits. The CS connection log `rdma_qp_config` shows the SDK request, CS policy, device limits and four effective values. A zero effective depth selects the stream for that direction. [SDK configuration](../../config/sdk.yml) · [CS configuration](../../config/chunkserver.yml)

The C++ field `SdkOptions::transport_protocol` and the YAML key `transport-protocol` select the first protocol for new data connections. The default `TransportProtocol::kTCP` (YAML `TCP`) tries TCP first and can fall back to RDMA. `TransportProtocol::kRDMA` (YAML `RDMA`) tries RDMA first and can fall back to TCP. When the selected port is absent or its connect or disk identity handshake fails, the SDK tries the other advertised port for the same disk within the original deadline.

The warning `chunk_transport_fallback` records the switch direction, host, port, reason for switching and status of the alternate attempt. For example, a warning containing `from=RDMA to=TCP`, `status=ok` and `reason=RDMA port is not advertised` confirms a verified TCP connection. A failed alternate attempt reports its error status. After each successful bind, `chunk_transport_connected` records the actual protocol. The connection pool reuses that stream. If an established RDMA stream fails, the next bind on that lane tries TCP first. A read can retry once within its remaining deadline. If a mutation has been sent and its reply is lost, the call returns `OutcomeUnknown`. A later connection can select a different transport.

C callers can pass per-instance settings to `kytestore_blob_client_init_with_rdma_params`. C++ callers set `SdkOptions::rdma_params`. Java callers use `BlobClient.Options.withRdmaParams`. The optional SDK probe establishes one verified data connection and returns its negotiated values. Each additional disk or reconnect negotiates independently. [C++ example and probe semantics](sdk.md#rdma-payload-placement) · [Java example](../guides/java-sdk.md#select-rdma-queue-settings)

Both listeners serve the same chunk store, RTC owner and admission limits. Enabling RDMA creates an accept coroutine. Photon polls RDMA completions on the existing owner, which consumes CPU when streams are active. For native RDMA, build both endpoints using `./build.sh --rdma` with Photon and rdma-core development libraries. The CS reserves `rdma-buffer-budget-mib` (default 64 MiB) in its memory plan for active RDMA connections. Each connection registers one local-write memory region with eight receive slots and five send slots, each holding up to 256 KiB plus a four-byte credit word (3.25 MiB + 52 bytes per connection). Reserve at least 4 MiB for one lane. The default 64 MiB can hold 19 stream slabs. CS registrations for direct storage-page transfers share this ceiling. The listener reclaims idle page mappings on demand. Raise the budget for a larger client population. Deploy a verbs provider matching the NIC and permit the service to lock registered memory. A dual-mode CS publishes its ports only after both are listening. Use the CS metrics `kytestore_chunkserver_transport_connections` and `kytestore_chunkserver_transport_connections_accepted_total` with the `transport` label to inspect actual usage.

The SDK sends Chunk RPC frames on a reliable-connected queue pair. Both endpoints prepost registered receive slots, return credit only after successful reposts, and use the stream for control and small requests. An inline 1 MiB Append with an 80-byte header takes five data SENDs at the 256 KiB message limit. A negotiated direct Append sends its descriptors and the CS pulls the payload from the SDK. A direct read places data in the SDK buffer before the CS sends the reply. CQ completions recycle transport buffers. The CS produces the business response after storage processing completes. The SDK checks that response and its CRC before reporting success. [SDK transport traces](sdk.md#trace-the-complete-data-transfer)

If the connection closes while an Append reply is arriving, the SDK drains bytes from completed receives. A complete, verified receipt supplies the business result even when the remaining receive slots are flushed. A truncated receipt or a CRC mismatch returns `OutcomeUnknown`. The SDK does not replay that Append on another connection.

## Start the servers

Each role reads one flat YAML mapping. The option names match the long command-line flags. Quote passwords, paths or hostnames that contain YAML punctuation. Duplicate file keys and additional YAML documents are rejected. The limit is 256 KiB per file.

| Process | Implicit file when present | Explicit file and example override |
| --- | --- | --- |
| Coordinator | `/etc/kytestore/coordinator.yml` | `kytestore_coordinator serve --config coordinator.yml --port=9700` |
| MS | `/etc/kytestore/metaserver.yml` | `kytestore_metaserver serve --config metaserver.yml --rpc-workers=8` |
| CS | `/etc/kytestore/chunkserver.yml` | `kytestore_chunkserver --config chunkserver.yml --port=19000` |

An explicit path must exist. For each option, precedence is command line, its supported environment variable, YAML, then the built-in default. CS also accepts its positional port. Coordinator and MS accept the same file for `schema apply`, `schema check` and `serve`. The package installs sample files under `share/kytestore/examples/`. The `chunkserver.conf` in the node identity directory is managed by CS separately.

Coordinator takes `cluster-id`. MS and CS take `coordinator-endpoints`. Coordinator and MS accept the same backend settings. The default FoundationDB provider requires `metastore-cluster-file`. Select SQL with `metastore-backend` and configure its connection with `metastore-host`, `metastore-port`, `metastore-database`, `metastore-user`, `metastore-password`, `metastore-tls-ca`, `metastore-pool-size`, `metastore-pool-wait-ms` and `metastore-io-timeout-seconds`. Operators can supply credentials via the existing backend environment variables such as `KYTE_PG_PASSWORD`. MS and CS can bind all interfaces and use `advertise-address` to select the IPv4 address they publish to Coordinator. [Database configuration](metastore.md) · [ChunkServer storage](build.md#chunkserver-storage-target)

## Publish Coordinator to Consul

External registration is off by default. Set the agent HTTP(S) origin on each Coordinator to enable it. For example, add these options to `coordinator.yml`:

```yaml
listen: "0.0.0.0"
advertise-address: "10.0.0.11"
discovery-consul-url: "http://127.0.0.1:8500"
discovery-service-name: "kytestore-coordinator-7401"
discovery-refresh-seconds: 30
```

The default service name is `kytestore-coordinator-<cluster-id>`. When overriding it in a shared Consul catalog, choose a distinct name per cluster. With a wildcard listener, set a reachable IPv4 `advertise-address`. Coordinator publishes the actual bound port, including when the configured port is zero. Its instance ID includes the cluster, advertised IP and port so multiple Coordinator instances can share one name. Use `discovery-token-file` for a Consul ACL token and `discovery-ca-file` for a private HTTPS CA. Consult the agent through its configured origin. The token file is reread on each registry call.

```mermaid
sequenceDiagram
    participant Coordinator
    participant DB as Metastore
    participant Agent as Consul agent
    participant App as SDK, MS or CS
    Coordinator->>DB: Verify cluster schema
    DB-->>Coordinator: Ready
    par Independent direct discovery
        App->>Coordinator: Discover through configured seeds
        Coordinator-->>App: Physical cluster ID and service endpoints
    and Background publication
        Coordinator->>Agent: Register service name, instance ID, address and TCP check
        Agent->>Coordinator: Probe the advertised RPC port
    end
```

Coordinator re-registers every 30 seconds by default, including after an agent outage. The existing readiness thread performs the bounded HTTP calls independently of RPC workers. The Consul agent checks TCP every 10 seconds with a two-second timeout. A clean shutdown sends a bounded deregistration while Coordinator still owns its port. If a process dies, Consul marks the failed check critical and schedules removal after it has remained critical for two minutes. Consumers of the registry should request passing instances, for example with `/v1/health/service/kytestore-coordinator-7401?passing=true`. The SDK, MS and CS can also use explicitly configured Coordinator seeds throughout a registry outage. [Consul agent service API](https://developer.hashicorp.com/consul/api-docs/agent/service) · [Consul health API](https://developer.hashicorp.com/consul/api-docs/health)
