# Coordinator membership

Coordinator is the discovery entry point for SDK, MS and CS. It owns the permanent node-to-disk binding and the current session and network address of each ChunkServer disk. Point every Coordinator at the same MetaStore. The configured provider can use FoundationDB (default), PostgreSQL or MySQL 8.4/InnoDB. Each Coordinator can register, renew, resolve and list disks. CS uses this service for membership and peer resolution. MS can use the same Client to discover candidate disks. Chunk placement, seal and trim decisions belong to MS.

Coordinator accepts startup flags or a YAML file and can publish its ready endpoint to a Consul agent. [Startup configuration and service registration](service-discovery.md)

## Deployment and startup

Build with Clang, libc++ and the client library for the selected provider. With SQL, point every Coordinator at the same fenced primary and apply the schema with DDL privileges. With FoundationDB, distribute the cluster connection file to each Coordinator and apply the Coordinator schema for the configured physical cluster ID. [Metastore configuration](metastore.md)

```sh
cmake -S . -B build-coordinator
cmake --build build-coordinator --target kytestore_coordinator
export KYTE_FDB_CLUSTER_FILE=/etc/foundationdb/fdb.cluster
export KYTE_COORDINATOR_CLUSTER_ID=7401
build-coordinator/kytestore_coordinator schema apply
build-coordinator/kytestore_coordinator serve --listen=127.0.0.1 --port=9700 --workers=4
```

Assign one nonzero unsigned 64-bit `cluster_id` to each physical KyteStore cluster. Configure every Coordinator in that cluster with the same value using `--cluster-id` or `KYTE_COORDINATOR_CLUSTER_ID`. MS, CS and the SDK learn it through Coordinator discovery. This ID is the high 64 bits of every Blob ID and must be stable for the lifetime of the data. `schema apply` registers it idempotently. `serve` and `schema check` require that registration. [Provisioning and keys](../../src/coordinator/sql/schema.cc)

Multiple clusters may share the same SQL database. Node identities, disk bindings, registration receipts, endpoint claims and MS leases are scoped by cluster. The database schema version is shared. Deploy these binaries against the scoped schema. Schema verification rejects the earlier unscoped tables. [Membership transactions](../../src/coordinator/sql/store.cc)

| Startup or outage | Process and request behavior |
|---|---|
| Coordinator starts before the database or schema deployment | Coordinator opens its listener and answers valid RPCs with `Unavailable`. A background schema check retries indefinitely, backing off from 100 ms to 3 s. The same PID begins serving after the check succeeds. `schema check` remains a one-shot deployment command. |
| CS starts before Coordinator | CS opens its local storage and listener. The maintainer retries registration. Chunk requests receive `Unavailable` until CS obtains a lease. Local configuration, disk identity and recovery checks still run. |
| CS starts before MS | After Coordinator issues a disk session, CS reports it to a discovered MS. A failed MS acknowledgement schedules another heartbeat within one second of completion. The CS continues local Chunk service while its Coordinator lease is valid. |
| A Coordinator disappears | The Client tries other configured endpoints within the call deadline. When all Coordinator instances are down, the CS keeps scheduling heartbeats. Its last confirmed lease bounds how long it may serve. |
| The database disappears or becomes read-only | Coordinator processes remain reachable. They cannot confirm ownership from local memory. Connections are reacquired on subsequent calls. Database unavailability and unknown disk identity have distinct results. |

The [SQL Coordinator catalog](../../src/coordinator/sql/schema.cc) requires schema version 7. On a version 6 catalog, run `schema apply` to add `rs_plugin_topology` before starting the new Coordinator. Disk membership uses protocol KRS9.

Each CS heartbeat includes `accepts_new_groups`. CS evaluates its allocation watermark and journal health before reporting. Coordinator stores the flag with the disk session and heartbeat sequence. A retry with the same sequence must carry the same flag. The live-disk directory includes the flag and remaining lease in microseconds. Resolve continues to return live disks that have stopped accepting new groups, so existing data remains routable. Operator restrictions persist across heartbeat replay, Coordinator restart and CS re-registration. [Disk policy and operation](disk-placement.md). [Membership contract](../../src/coordinator/membership.h)

Configure CS with `--coordinator-endpoints=coordinator-a.example:9700,coordinator-b.example:9700` or `KYTE_COORDINATOR_ENDPOINTS`. Up to 32 seeds can be specified. With an empty list CS uses standalone in-process membership. A clustered CS discovers MS endpoints from Coordinator for its scheduled heartbeat. The heartbeat and its acknowledgement carry the physical cluster ID and disk session. [MS heartbeat protocol](../../src/protocol/meta_heartbeat.h)

A clustered CS uses the ID learned during Coordinator registration to check the physical cluster ID on MS Seal batches before applying a decision. It addresses local data by Chunk ID and disk-local UID. SPDK assigns its own blob identifiers within each disk. [CS request handling](../../src/transport/photon_chunk_server.cc)

### How a disk joins the cluster

```mermaid
sequenceDiagram
    participant CS as ChunkServer
    participant Coordinator
    participant DB as MetaStore
    participant MS as MetaServer
    CS->>Coordinator: Register node, disk and advertised address
    Coordinator->>DB: Check ownership and incumbent lease
    alt A different address still owns the lease
        Coordinator-->>CS: Busy with a retry interval
        Note over CS: The maintainer retries registration
    else Registration commits
        DB-->>Coordinator: Disk session committed
        Coordinator-->>CS: Session and remaining lease
        CS->>MS: Heartbeat with node, disk and session
        MS->>Coordinator: Resolve the disk and verify the session
        Coordinator-->>MS: Current binding
        MS-->>CS: Acknowledge the matching session
    end
```

The Coordinator lease controls when a disk can serve requests. CS retries a missed MS heartbeat while that lease is valid. [CS membership](../../src/service/chunkserver_membership.cc) · [MS heartbeat handling](../../src/metaserver/control_rpc.cc)

## Client and consistency

Link the internal CMake target `kyte_coordinator_client` and include `client/coordinator_client.h`. MS uses its thread-safe native transport with asynchronous DNS. CS links the optional `kyte_coordinator_client_photon` transport and uses cooperative sockets on its owner thread. The default call budget is three seconds. Reads may supply a shorter timeout in microseconds. Each Client rotates among available endpoints. After a transport failure it may retry the same address once, then switch. A logical call shares an absolute deadline and up to five extra attempts with its discovery requests. The first attempt of a new directory page is ordinary work. Three consecutive endpoint failures open a client-local cooldown. The next caller after expiry probes the endpoint. Repeated failed probes increase the cooldown base from five seconds up to thirty, with jitter. A registration that receives a lease wait remembers the responding Coordinator for the next scheduled attempt. [Client interface](../../src/client/coordinator_client.h)

| Operation | Commitment and retry semantics |
|---|---|
| `Inventory(role, cursor, limit)` | Pages up to 256 registered Coordinator, MS or disk processes. Each row includes the last heartbeat, lease remaining, business endpoint and boot-scoped dashboard route. Expired disks remain visible. |
| `Discover(view)` | Returns the physical cluster ID and live MS addresses, including a successful empty directory. The Client reads ordered pages of up to 64 addresses under one deadline. It publishes the result only after all pages succeed. |
| `PublishMeta(report)` | A ready MS renews its address for two report intervals. A retry with the same instance, sequence and interval preserves its original expiry. Another instance can claim the address after expiry. |
| `Report(report, 0)` | A successful transaction permanently binds disk to node, assigns a session, updates the endpoint index and records the attempt. Replay the same attempt ID after an uncertain response. A superseded attempt receives `Conflict`. |
| `Report(report, session)` | Coordinator locks the disk row, checks the holder and orders renewals by heartbeat sequence. Replaying the same sequence and period returns the remaining lease without extending it. An older sequence or a changed period on a duplicate yields `Conflict`. A current but expired session yields `NotFound` and permits fresh registration. |
| `Resolve(node, disk, endpoint)` | One primary-key lookup returns the live address and session. An unknown binding yields `NotFound`. An expired or fenced binding yields `Unavailable`. A failed lookup leaves the caller's output untouched. |
| `ListDisks(page, disks)` | One primary read returns up to 1,024 live disks ordered by disk ID, including node, address and current session. The default page holds 64 rows. MS requests 1,024 for placement discovery. Begin with an empty cursor. Pass the last returned disk ID as the exclusive cursor. A short page ends the scan. Each page sees one snapshot. Concurrent membership changes may appear between pages. |
| Address change | A new registration at the same address can immediately fence its old incarnation. Reusing an address releases its previous disk's route in the same transaction. Changing a disk's port or a node's IP waits for conflicting incumbent leases. `Busy` includes a retry hint in microseconds. |
| Client failover | A business rejection such as an expired target disk leaves the responding Coordinator available. A shared database failure permits at most one alternate. Coordinator, MS catalog and MS heartbeat replies distinguish endpoint failures, dependency failures and authoritative outcomes. A lost mutation reply stays uncertain until the same request receives a confirmed result. |
| Unknown outcome or contention | A lost response after submission may return `OutcomeUnknown`. Retry the same intent. Confirmed transaction contention is retried with a fresh transaction up to three attempts within the retry budget. Sustained contention may return `Busy`. |

At 131,072 disks, a complete MS placement refresh reads 129 pages including the final empty page. The 384-byte disk records account for 48 MiB per reader before framing and transport overhead. Each MS maintains its own directory, so simultaneous cold starts multiply this traffic. [Wire format](../../src/protocol/control_frame.h) · [MS placement reader](../../src/metaserver/placement_directory.cc)

The first successful discovery binds a Client instance to its cluster. All subsequent Coordinator requests carry that ID, including registration and renewal. A reachable seed from a different cluster returns `ClusterMismatch` before executing an operation. Configure seeds belonging to the intended cluster since a new Client trusts its first successful discovery. [Wire contract](../../src/protocol/coordinator_rpc.h)

A caller that starts a lookup on Coordinator B after Coordinator A acknowledged its write observes that commit or a subsequent change. The mutation linearizes at database commit. For SQL disk membership, Coordinator uses READ COMMITTED transactions for updates. A disk lookup or live directory page uses a single autocommit statement and checks the database role in that same statement, including empty results. Coordinator has no membership read cache. An expired registration is a normal later change. Applications that retain a resolved address still verify the node and disk at the data connection.

[Plugin membership and resource assignments](plugin-runtime.md#coordinator-plugin-topology) use [SERIALIZABLE transactions on SQL](../../src/coordinator/topology/sql.cc). Each resource transfer commits the changes, revision and replay receipt together. A multi-page read pins the revision across transactions. If the revision changes, the SDK returns `CONFLICT` and preserves the previous snapshot.

## Leases and durable storage

The configurable heartbeat interval defaults to 60 seconds. A lease lasts two accepted intervals. The CS bounds its local expiry by its monotonic time at submission plus the remaining lease returned by Coordinator. A competing address also has to observe the same incumbent session and renewal counter for more than two periods on one Coordinator monotonic clock. Switching or restarting the observer can delay takeover. The Coordinator releases its transaction while the contender waits.

`rs_clusters` records one physical cluster ID per row. `rs_services` indexes Coordinator and MS business endpoints, dashboard routes and leases by cluster and role. `rs_nodes` serializes arrivals for a node within its cluster. `rs_disks` holds disk identity, address, renewal sequence, counters and expiry, with a unique index on the cluster and advertised endpoint. `rs_attempts` retains one receipt per successful registration so a late retry cannot reacquire a superseded session. Normal heartbeats update a disk row in place. Capacity telemetry, administrative draining and durable MS placement are outside the first membership schema.

Configure PostgreSQL or MySQL for durable acknowledged commits as described in the [metastore contract](metastore.md). InnoDB supports flushing redo on each commit with `innodb_flush_log_at_trx_commit=1`. For binary-log durability, use `sync_binlog=1`. A deployment that promotes a new primary must fence the old writer and preserve acknowledged transactions on the promoted member. Coordinator rejects reads and membership changes when the endpoint is read-only, redo is not flushed on commit, or an enabled binary log is not synchronized on commit. Keep primary clocks synchronized and coordinate session recovery before exposing a restored older database. These internal RPCs use plaintext TCP on the trusted cluster network. Both database drivers support verified TLS. [InnoDB durability](https://dev.mysql.com/doc/refman/8.4/en/innodb-parameters.html#sysvar_innodb_flush_log_at_trx_commit) · [Binary log durability](https://dev.mysql.com/doc/refman/8.4/en/replication-options-binary-log.html#sysvar_sync_binlog)

The process suite starts an SPDK AIO CS before Coordinator and its MS heartbeat test peer. The chaos suite runs three real Coordinator processes against PostgreSQL. It checks concurrent histories, response loss, database outages and row-lock isolation. When it owns the private PG instance, it also issues an immediate database stop and verifies acknowledged registrations after WAL recovery. [Running the tests](../../tests/README.md#coordinator-chaos)
