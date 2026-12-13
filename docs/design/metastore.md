# Control-plane metastore

Coordinator and MS open their role-specific catalogs through the same [MetaStore provider](../../src/metastore/provider.h). Coordinator and MS default to FoundationDB. Point both processes at the same cluster connection file. Local development and routine integration tests explicitly select PostgreSQL. Operators can also select PostgreSQL or MySQL 8.4/InnoDB at startup. The SDK discovers the physical cluster ID through Coordinator and uses one RPC contract with all three providers.

Both services accept database settings as `metastore-*` keys in their startup YAML or as command-line flags. The environment variables below allow the deployment to supply credentials and connection settings separately. [Startup configuration](service-discovery.md)

### FoundationDB

CMake enables the native FoundationDB provider by default. Set `KYTE_FDB_ROOT` when the C client is installed in a private prefix. Deploy the matching client library and a cluster connection file on each control server. Point both processes at the same FDB cluster. An operator provisions the FDB servers separately.

```yaml
metastore-backend: fdb
metastore-cluster-file: /etc/foundationdb/fdb.cluster
metastore-io-timeout-seconds: 3
```

The corresponding environment variables are `KYTE_METASTORE_BACKEND`, `KYTE_FDB_CLUSTER_FILE` and `KYTE_FDB_IO_TIMEOUT_SECONDS`. Apply the Coordinator schema with its configured cluster ID, start Coordinator, then apply the MS schema using the Coordinator endpoints. FDB keys separate physical clusters and roles. A catalog transaction verifies its role marker. A write using a previously verified FDB read version protects the exact marker key through commit. A populated, unversioned keyspace requires operator attention.

Coordinator and MS use a committed clock per cluster for lease and task expiry. A publisher advances the clock from a previously observed tick using monotonic elapsed time. During a database outage or when all control services stop, expiry can take longer. Serializability and exact-key uniqueness protect concurrent catalog decisions. Large writer receipts are checksummed, split into bounded values and committed in one transaction. The native transaction size and time limits still apply. A timeout before submission returns `DeadlineExceeded`. A timeout or cancellation after commit submission returns `OutcomeUnknown`, because the transaction can still commit. The caller resolves its original operation ID. [FoundationDB transaction errors](https://apple.github.io/foundationdb/developer-guide.html#non-retryable-errors)

A sequenced disk heartbeat reads the disk record, role marker and cluster clock in parallel at one fresh FDB snapshot. A new heartbeat updates one disk key and waits for commit. An identical replay returns the remaining lease without extending it. The disk read fences concurrent changes to ownership, policy and heartbeat sequence. First registration also maintains the node and endpoint indexes. [FDB disk registry](../../src/metastore/fdb/registry.cc)

Restore the FoundationDB catalog and its ID allocator counters from the same consistent backup. Keep writers stopped until the allocator state has been verified. A stale counter can reissue an ID whose old metadata was already reclaimed. No check of live records can detect every such reuse.

During [Blob sequence reservation](metaserver.md#id-allocation-within-a-cluster), MS probes the ordered Blob and reverse alias keys in parallel. It skips empty namespaces and stops after eight pairs of seeks to bound work on the shared refill worker. An observed overlap returns `Corruption` and leaves the counter unchanged. This precheck can miss later namespaces and writes that arrive after reservation.

Every FDB Create checks the full candidate ID. When MS samples the operation and name boundaries, it also finds the next occupied Blob or alias owner at the same read version. MS can reuse the empty interval before that owner for up to two seconds. A fixed-size cache uses the operation issuer and business namespace to locate a sample. Each hit still checks the issuer, full candidate ID and expiry. On a hit, the transaction registers read conflicts for the exact Blob key and the entire alias prefix for that ID without another read. A concurrent change aborts the commit. A fresh transaction resolves any existing receipt and name before checking the candidate again. An occupied ID returns `Corruption` without publishing a new name or success receipt. An uncertain commit still requires resolution by operation ID. [Create transaction](../../src/metastore/fdb/catalog.h) · [Reservation and conflict checks](../../src/metastore/fdb/catalog_transaction.h)

A Blob name belongs to one business namespace. MS can reuse an observed empty name interval only for that namespace at the observed FDB read version. A concurrent insertion by another MS invalidates the exact-key conflict check. Outside the interval, MS reads the requested key. Operation IDs and their receipts span all namespaces in the physical cluster.

Size Blob creation by successful acknowledgements per second from one SDK with concurrent callers. Measure fresh ordered names and randomly scattered names in a populated namespace, then verify every accepted binding. [Single-SDK benchmark](../../tools/bench_tool/README.md#single-sdk-blob-creation-throughput)

### Catalog decision replay

| Operation | First successful request | Retry or uncertain result |
|---|---|---|
| CreateBlob | Commit the Blob, name, reverse alias and final receipt together. | The SDK resolves its original operation ID and arguments through MS. A name rebound to a new Blob cannot change the original answer. |
| PrepareChunkGroup, CommitChunkGroup, DeleteBlob and other recorded mutations | Compute the business decision and conditionally insert the completed receipt in the same transaction. SQL uses its unique index. FDB overlaps an exact-key existence probe with the business reads. | Roll back the tentative effects before replaying the durable result. A changed method or arguments returns a conflict. A pending writer fence resumes under serializable isolation. |
| Physical SealChunk | CS checks the Chunk identity and applies the authoritative length. MS tracks the physical work ticket separately. | A repeated Seal and its evidence are fenced by the physical identity and task revision or generation. |

### SQL providers

| Setting | PostgreSQL | MySQL |
|---|---|---|
| Backend selector | `KYTE_METASTORE_BACKEND=postgres` | `KYTE_METASTORE_BACKEND=mysql` |
| Build dependency | libpq development files, `KYTE_ENABLE_POSTGRES=ON` | MariaDB Connector/C, `KYTE_ENABLE_MYSQL=ON` |
| Environment prefix | `KYTE_PG_` | `KYTE_MYSQL_` |
| Default address and port | `127.0.0.1:5432` | `127.0.0.1:3306` |

Append `HOST`, `PORT`, `DATABASE`, `USER`, `PASSWORD` or `TLS_CA` to the selected prefix. Set the database and user explicitly. The optional CA enables server certificate and hostname verification. PostgreSQL provisions tables in the database's `public` schema. Give the deployment account schema creation privileges and restrict schema DDL to trusted operators. Runtime accounts need access to the tables and the Coordinator registration sequence. Per-process pool options use the same prefix: `POOL_SIZE` (8 connections), `POOL_WAIT_MS` (2000 ms) and `IO_TIMEOUT_SECONDS` (3 s).

Coordinator makes lease decisions using the database clock and row locks at READ COMMITTED. MS uses SERIALIZABLE for catalog decisions, REPEATABLE READ for mapping snapshots and READ COMMITTED for worker claims on PostgreSQL. It fences a lost commit reply with an operation identity. Both drivers roll back unfinished transactions and release session locks when returning a pool lease. PostgreSQL bytea keys preserve binary ordering, catalog IDs retain the full unsigned 64-bit range and schema verification checks durable tables, columns, constraints and indexes. [Transaction API](../../src/metastore/sql.h)

Coordinator and MS require a writable primary. PostgreSQL checks recovery state, transaction read-only mode, `fsync=on`, `full_page_writes=on`, and `synchronous_commit=on` or `remote_apply`. MySQL requires `innodb_flush_log_at_trx_commit=1` and, when binary logging is enabled, `sync_binlog=1`. Authority failures return `Unavailable` on reads and writes. Configure database replication and promotion to retain acknowledged transactions and fence the old primary.

A pool or lock wait can return `Busy`. A PostgreSQL serialization or deadlock abort returns `Busy` with cause `Conflict`. For a read or an idempotent control mutation the Client can then retry the entire RPC on the same endpoint within the original deadline and attempt budget. A database disconnect before commit aborts the business transaction. Losing the reply to COMMIT or an autocommit mutation can return `OutcomeUnknown` with its cause. Retry the same business identity on an authoritative instance. Driver warnings identify the endpoint, stage, status and native error. PostgreSQL reports SQLSTATE. Repeated failures are rate limited and warnings omit bound data and credentials.

```mermaid
sequenceDiagram
    participant C as Control-plane caller
    participant S as Coordinator or MS
    participant DB as Writable SQL primary
    C->>S: Mutation with a stable operation identity
    S->>DB: Begin transaction and read the authoritative state
    S->>DB: Write the decision and its replay evidence
    S->>DB: COMMIT
    alt Commit acknowledged
        DB-->>S: Committed
        S-->>C: Confirmed result
    else Connection lost while awaiting the commit result
        S-->>C: OutcomeUnknown with cause
        C->>S: Retry the same intent and identity
        S->>DB: Look up the decision on the primary
        Note over S,DB: An existing receipt supplies the result. An absent receipt allows a new transaction.
    end
```

This sequence describes explicit transactions, including Coordinator disk registration. For a fresh Blob, PostgreSQL MS uses one parameterized `CALL` in an implicit transaction. The runtime account needs table access and execution rights on `public.kyte_ms_create_blob_v1`. Libpq sends the command and protocol synchronization in one exchange. MS waits for the complete result and an idle transaction before returning the Blob ID. This verified procedure uses transaction-local state, so a successful lease returns directly to the pool. Leases used for general SQL still reset session settings and release locks before reuse. [Create transaction](../../src/metaserver/catalog.cc) · [Coordinator registration transactions](../../src/coordinator/sql/store.cc) · [PostgreSQL protocol](https://www.postgresql.org/docs/15/protocol-flow.html#PROTOCOL-FLOW-EXT-QUERY)

Each service defines its current catalog format. `schema apply` takes the provisioning lock, initializes a fresh catalog and verifies the tables, indexes and service-specific objects before publishing its version. Reapplying the current version verifies it. `schema check` only reads the catalog. An incompatible version or populated unversioned catalog returns a conflict. A concurrent provisioner can retry a busy lock. [Schema manager](../../src/metastore/schema.cc)

CI uses a private native PostgreSQL primary with logged tables on Linux tmpfs. Configure `KYTE_TEST_POSTGRES_INTEGRATION=ON` and run `python3 tests/ut/with_postgres.py ctest --test-dir build --output-on-failure`. The wrapper selects a loopback port, supplies credentials and stops the server on exit. Each integration case creates its own database. For a disk-backed run, set `KYTE_TEST_PG_DATA_ROOT` to a directory on the test disk. For a preconfigured PostgreSQL test service, supply `KYTE_TEST_PG_USER` and optional `HOST`, `PORT` and `PASSWORD` under the same prefix and invoke the tests directly. [Test guide](../../tests/README.md)
