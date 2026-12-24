# MetaServer control API

MetaServer owns Blob names, writer leases, mappings, seal decisions, authoritative trim ranges and maintenance work. Link the in-process `kyte_metaserver` target and supply a transactional metadata store, a Coordinator membership Client and a ChunkServer control Client. All MS instances serving a cluster must share the same store, clock and layout configuration. An embedded host obtains its API from `MetaServer::Api()`. It can drive writer expiry and range reclamation with `Service::Maintain` and run physical work one ticket at a time with `Service::ProcessReplicaWork`. The standalone host runs catalog maintenance and `PhysicalWorker` independently. The worker batches eligible Seals by disk. Embedded hosts use the same MetaStore provider as the standalone service. The network host serves Create, Lookup, Stat, read views, mapping pages, writer sessions, progress, group creation, rotation and Close. It verifies CS heartbeats against Coordinator. [Host](../../src/metaserver/metaserver.h) · [Dependency contracts](../../src/metaserver/store.h)

| Area | Methods | Contract |
|---|---|---|
| Blob names | `CreateBlob`, `LookupBlobId`, `HardLinkBlob`, `RenameBlob`, `UnlinkBlob`, `ListBlobNames`, `DeleteBlob` | Create atomically publishes a reserved ID and its first name without contacting a disk. Names can share one Blob. Delete requires a single remaining name. Removing the last name hides the Blob and starts reclamation. |
| Sessions | `CreateSession`, `RenewSession`, `CloseSession` | Leases use store time. Replaying a renewal returns the remaining lifetime. Session loss fences previously authorized writers. |
| Reads | `OpenRead`, `RefreshReadMap` (wire), `StatBlob`, `GetChunks` | OpenRead returns a complete read-routing snapshot through the last confirmed active-tail byte. RefreshReadMap checks the Blob ID, retained start, EOF and map revision in one snapshot. It returns an unchanged indication or the complete new map in the same RPC. Large maps use consecutive CRC-checked frames after commit. GetChunks pages detailed group records. Stat reports the visible boundaries. |
| Writer publication | `OpenWrite`, `CheckinChunk`, `SyncWriter`, `ConfirmSync`, `CloseWriter` | One writer epoch controls an active group. Checkin validates per-slot evidence. Rotation records a boundary and successor together. Sync validates the acknowledged writer prefix and atomically publishes its read map and EOF. ConfirmSync revalidates the live writer, active Group and unchanged published EOF in one read-only transaction. A close with an uncertain append starts tail recovery. |
| Per-Group publication mode | `PrepareChunkGroup`, `CommitChunkGroup` | Stage at most one private candidate. Commit validates the previous group and atomically installs the successor. It can retain the sealed predecessor with its protected tail or adopt a verified copy of the tail in the successor. |
| Range changes and retries | `TruncateBlob`, `FTruncateBlob`, `DiscardBlob`, `QueryOperation` | Tail truncation uses an absolute EOF. Front truncation keeps the target group and its predecessor and returns the actual retained start. Query recovers a control decision by operation identity and arguments. |
| Disk observations and repair | `Heartbeat`, `RequestChunkCheck`, `ReportReplicaState`, `GetRepairTopology`, `GetDiskRepairTopology`, `WatchInstallation`, `AuthorizeInstall` | Validate disk sessions, report sequence, seal and trim revisions and target identity. Repair consumes the current sealed plan, eligible sources and complete trim ranges. |
| In-process work control | `ClaimWork`, `ReportWork` | An embedded caller can lease a ticket and record evidence for its generation. The standalone MS drives claiming and recording internally. |

The SDK-facing control contract covers catalog, sessions, reads, writer progress and atomic group changes. Ordinary Append and PRead use a cached plan and contact CS. The control API carries metadata and receipts. [Blob Client](../../src/metaserver/client.h) · [Maintenance Client](../../src/metaserver/maintenance.h) · [Shared types](../../src/metaserver/types.h)

MS GC turns committed range changes into conditional deletion or complete Cluster release. The SDK sends no cleanup RPC. See [range reclamation](#range-publication-and-physical-reclamation) for scheduling and recovery.

### Choosing disks for a new group

| Blob layout | Physical slots | Independent nodes required |
| --- | --- | --- |
| Replica with R copies | R replicas | R |
| EC AW with D data and P parity units | D data + P parity | D + P |
| EC UAW with D data and P parity units | D data + P parity + P redo | D + 2P |

MS samples one eligible disk uniformly per slot, then excludes every disk on the selected node for the rest of the group. A node with three eligible disks has three times the first-slot probability of a single-disk node. Disk ID order and the role of a slot confer no preference. Shortage returns `Unavailable` with the required node count and the available node and disk counts. CreateBlob can still reserve the name and Blob ID. Placement takes place at OpenWrite or PrepareChunkGroup. The selector uses node identity as its failure domain. [Placement policy](../../src/metaserver/placement.h)

The optional MS startup setting `--writer-group-disk-reuse=1` lets Groups in one private writer grant share some eligible disk targets. The default is `0`. With the option enabled, MS draws half the slots, rounded up, from the full directory. It takes the remaining slots in turn from a randomly ordered set sampled for this grant, skips occupied nodes and shuffles the roles. Every slot still belongs to a distinct node. Short grants, narrow directories, and replacement requests carrying isolation or failure hints use the full-directory policy. A subsequent grant gets a new sample. The SDK receives the exact selected targets in the existing grant reply. [Selection and thresholds](../../src/metaserver/placement.cc)

Each MS refreshes a complete, paginated Coordinator disk directory on its discovery thread, every five seconds by default (`--placement-refresh-ms`). A cold allocation can load the directory on demand. Concurrent callers share a single refresh. A snapshot expires at the earliest included placement lease or two refresh intervals, whichever comes first. Disks that decline new groups stay discoverable for existing data. CS enforces its own write watermark at submission. [Directory publication](../../src/metaserver/placement_directory.cc)

The Blob ID and mutation ID seed the ordered choice. The serializable candidate transaction persists the exact slots, endpoints, group ID and creation tag. Replaying that decision on another MS uses the stored candidate. The SDK checks each target's disk identity when it connects. Append and PRead within a known group use the existing mapping. [Group allocation](../../src/metaserver/groups.cc)

### SDK operation issuance and Create replay

MS allocates a distinct issuer per SDK from a durable, cluster-scoped counter. Its committed ranges can be cached by different MS instances. Losing an issuance reply abandons that issuer. The SDK assigns the low 64 bits locally and retains the entire ID across failover. A receipt key contains the operation scope, issuer and unsigned big-endian sequence. A Create commits its name, primary Blob, reverse alias and receipt together. The MS resolves a lost response using the receipt's method and argument digest even after the name is moved or reused.

| Backend | Normal Create | Conflict or uncertain response |
| --- | --- | --- |
| PostgreSQL | Insert the four catalog records in the existing stored procedure. | The shared MS service recovers an existing decision or records a name rejection. |
| MySQL | Conditionally insert the receipt and name, then insert the Blob and alias in the same transaction. | The same decision is available through the catalog RPC. |
| FoundationDB (default) | At one read version, sample the issuer’s last receipt and the first occupied name at or above the request. Fence new names in the observed empty interval and unseen receipts by exact key. Other names use an indexed point read. | On a definite conflict, check the current records. An uncertain commit remains unresolved until an authoritative receipt is observed. |

### SQL lock boundaries

CreateBlob claims the operation receipt and then the byte-exact name by primary key. A new name, its reverse alias, the Blob and its success receipt commit together. A different operation claiming an occupied name records its own `AlreadyExists` decision. Replaying the same operation and arguments returns the stored decision even after the name is reused. Insert-only publication protects existing Blob rows. Independent names use independent keys. [CreateBlob](../../src/metaserver/catalog.cc) · [Store contract](../../src/metaserver/store.h)

With a cached ID and an available connection, PostgreSQL publishes a new Blob in one MS-to-database exchange. The procedure pins the MS schema version and issues a single four-row insert. It checks the primary's WAL settings on entry and again before publication. A primary-key conflict rolls back all four tentative rows. MS then resolves the operation and name with the ordinary catalog transaction, using the remaining request budget. Losing the autocommit response returns `OutcomeUnknown`. Another MS can recover the durable result using the original operation ID and arguments. [PostgreSQL procedure](../../src/metaserver/sql/postgres_create.cc) · [Failure tests](../../tests/ut/metastore/postgres_metastore_test.cc)

OpenRead and GetChunks use a repeatable-read transaction. The Blob, ordered mappings, group batches and active tail come from one committed snapshot. A concurrent change to a group can commit while a reader builds its map. A new request that starts after Sync or Close commits sees the newly published view on the primary. A GetChunks continuation checks its map version again. MS pins the schema version for the transaction and checks primary authority before returning. [Read map](../../src/metaserver/read_map.cc) · [SQL store](../../src/metaserver/sql/store.cc)

Workers select due tickets with `FOR UPDATE SKIP LOCKED`. PostgreSQL and the usual row-logged MySQL configuration use read committed for this claim, which allows inserts past an empty queue. A primary configured for statement-only binary logging uses serializable isolation for the claim. On that configuration, even an empty range can hold an index gap until the worker commits. A worker may receive an empty batch while another worker holds eligible tickets. A selected ticket has an exclusive lock, and the associated group revision is protected by a shared lock through commit. After commit the worker can call CS. The result transaction rechecks the generation, decision and target. Successful ordinary Seals and UID-bound Deletes lock their existing tickets and Groups at read committed. Other results use the general write transaction. [Work claims](../../src/metaserver/background/work_claim.cc) · [Seal results](../../src/metaserver/unit_receipts.cc) · [SQL adapter](../../src/metaserver/sql/store.cc)

### Reading Blob maps

Each MS keeps a byte-bounded LRU of sealed prefixes. A fully sealed Blob can reuse its complete map. For a growing Blob, MS always reads the active Group from the same snapshot as the Blob, even when the map version matches. A Checkin can advance the confirmed EOF without changing that version. `--read-map-cache-bytes=N` sets its startup budget in bytes (default 16 MiB per process, zero disables it). The charge includes the blocks, arrays, target strings, indexing and allocation allowances. An in-progress copy or a reader holding an evicted entry retains its charge. Request and response buffers have separate lifetimes. Oversize entries and cache allocation failures skip admission. A cold MS can serve all requests from the catalog.

```mermaid
sequenceDiagram
    participant SDK
    participant MS
    participant DB as MetaStore
    SDK->>MS: OpenRead(Blob ID)
    MS->>DB: Read Blob in a consistent snapshot
    DB-->>MS: Identity, state, range, revision and layout
    alt Missing, deleted or invalid Blob
        MS-->>SDK: Error
    else Valid Blob
        alt Local sealed prefix matches
            MS->>MS: Copy sealed routes
        else Cold, stale, recovering, pending or forced reload
            MS->>DB: Read mappings and sealed Groups in the same snapshot
            DB-->>MS: Sealed routes
        end
        opt Active Group
            MS->>DB: Resolve the current Group in the same snapshot
            DB-->>MS: Confirmed length, placement and protection
            MS->>MS: Append active routes only to this response
        end
        alt Store accepts the snapshot
            MS->>MS: Publish eligible rebuilt prefix
            MS-->>SDK: Complete read map
        else Store rejects the snapshot
            MS-->>SDK: Error
        end
    end
```

The cache key includes the physical cluster and the entire Blob ID, including its namespace. Each hit must match the first retained offset, sealed end, capacity, map version and replication or EC geometry. Route changes such as isolation, replacement and first binding of an excluded slot advance the version in the same transaction. An older read cannot displace a newer resident map. A forced `OpenRead` from an SDK recovering from a data-source error bypasses local reuse. This path can detect mapping or Group corruption even when the Blob revision is unchanged. [Map construction](../../src/metaserver/read_map.cc) · [Cache ownership](../../src/metaserver/cache/read_map_cache.cc) · [Tests](../../tests/ut/metaserver/read_map_cache_test.cc)

For a Blob without an active Group, PostgreSQL can answer `StatBlob`, confirm an unchanged EOF stamp or validate a cached map with one statement checking primary authority, schema and the Blob together. A cold unconditional open goes directly to a full transaction. An absent or deleted Blob still returns `NotFound`. If MS needs additional rows after a point read, it discards the point snapshot and starts a complete transaction under the remaining deadline.

A separate [256-slot table](../../src/metaserver/cache/active_group_cache.h) remembers active Group IDs observed by successful reads. PostgreSQL skips the point probe for likely active Blobs. FoundationDB starts a speculative Group read alongside the Blob read in the same transaction. Only the exact Group selected by the authoritative Blob can supply the tail. A stale hint can cost an extra read. The table holds neither routes nor lengths and remains independent of the prefix budget. Forced reloads skip both optimizations. MySQL uses its normal transaction. [Point read](../../src/metaserver/sql/store.cc) · [StatBlob](../../src/metaserver/catalog.cc)

### Publishing a group

The default writer receives a private placement window from MS. Within that window the SDK can create the physical units on CS and start writing without a per-Group Prepare or Commit RPC. A refill can submit progress for the previous window and return the next grant in one call. Sync or Close publishes the acknowledged bindings and logical EOF. [Private Group grants](../../src/metaserver/private_groups.cc)

Creating a Blob publishes its name and ID. With `--writer-group-window=0`, opening the first write handle creates a writer session and installs the first group before returning. The same writer can append to its active group until it needs a successor. At that boundary the calling Append waits for the successor to be published. [SDK writer](../../src/sdk/core/blob_io.cc) · [Writer sessions](../../src/sdk/core/blob_sessions.cc)

OpenWrite, PrepareChunkGroup and CommitChunkGroup claim their operation receipt by unique key before changing the Blob. A replay on another MS validates the argument digest and can recover the original result. When a business rejection rolls back a newly inserted claim, MS claims the key again or returns the decision already recorded by a competing request. The first candidate and its commit skip the predecessor lookup when the locked Blob still has its initial mapping revision and empty history. A previously published Blob retains the indexed lookup when it has no active group.

During `OpenWrite`, the FoundationDB adapter overlaps independent reads of the Blob, Session and lease clock. Placement and publication use separate transaction snapshots. Publication checks the lease again before installing the writer. For per-Group publication, `PrepareChunkGroup` can also read the predecessor and replacement candidate in advance. Consuming a hinted catalog row registers its exact conflict key. Unused hints leave other writers free to update that row. [Writer admission](../../src/metaserver/groups.cc) · [FDB transaction](../../src/metastore/fdb/catalog_transaction.h)

For a sealed range starting at absolute offset zero, `OpenWrite` and `GetChunks` scan Mapping rows forward and require a first row at zero. A missing first row is catalog corruption. At a nonzero offset, MS first locates the Group covering that offset, then scans forward with the usual page and cursor checks. [Mapping lookup](../../src/metaserver/catalog.cc)

Placement takes the exact number of new Chunk IDs from the local cache. One catalog transaction then inserts the group and its physical reverse mappings together. Replica slots share a Chunk ID. Each EC slot, including redo, receives its own physical ID. A healthy predecessor's Seal tickets, ready keys and GC membership keys are inserted together with the map change. Each ticket can still be claimed and acknowledged separately. Fenced or damaged predecessors retain the per-slot ordering of inspection, Seal and repair. ID exhaustion or a collision with an existing immutable key rolls back the transaction. [Group allocation](../../src/metaserver/groups.cc) · [Operation replay](../../src/metaserver/service.cc) · [Seal work](../../src/metaserver/lifecycle.cc)

```mermaid
sequenceDiagram
    participant SDK as Writer SDK
    participant MS as MetaServer
    participant DB as Metastore
    participant CS as Selected ChunkServers
    alt First group on OpenWrite
        SDK->>MS: OpenWrite with session and Blob ID
        MS->>DB: Read receipt and placement inputs
        Note over MS: Select disks and obtain Chunk IDs outside the transaction
        MS->>DB: Revalidate and persist the candidate and receipt
    else Successor on PrepareChunkGroup
        SDK->>MS: PrepareChunkGroup with writer position and predecessor
        MS->>DB: Claim or replay operation, validate writer and predecessor
        alt Live placement snapshot and local IDs available for a healthy successor
            Note over MS: Select slots and take IDs locally
            MS->>DB: Register private group and complete receipt in the same transaction
        else Discovery, ID refill or replacement placement needed
            MS->>DB: Roll back the provisional claim and release locks
            Note over MS: Obtain placement and IDs within the remaining deadline
            MS->>DB: Recheck ownership and register or reuse the candidate
        end
    end
    MS-->>SDK: Candidate placement
    SDK->>CS: Create physical units in parallel
    CS-->>SDK: Per-disk instance identities
    SDK->>MS: CommitChunkGroup with the staged evidence
    MS->>DB: Bind the UIDs and atomically publish the new active group
    DB-->>MS: Commit confirmed
    MS-->>SDK: Active group and absolute append offset
    SDK->>CS: Append data and required protection
    CS-->>SDK: Per-unit receipts
```

A healthy successor requires two foreground catalog transactions from reservation to publication. Prepare validates the writer against the authoritative Blob and session, selects from the immutable live directory and reserves the private group in one transaction. After the SDK creates the units, Commit binds their actual instance IDs, adopts the predecessor EOF, publishes the map and queues Seal work in the other transaction. A concurrent Prepare can reuse the existing private candidate. A replay returns its stored group and creation tag even when Coordinator is unavailable. [Group registration](../../src/metaserver/groups.cc)

When placement needs discovery, a blocking ID refill or a search for replacement disks, Prepare rolls back its provisional claim before waiting. The subsequent transaction checks the operation, writer and predecessor again. A failed refresh leaves the prior private candidate intact. IDs consumed by an aborted registration can leave gaps in the allocator. First-group OpenWrite has a separate placement-input read and candidate write, followed by Commit. These counts exclude writer session creation and background ID range reservations. Transaction measurements (historical, `v2.0.2:docs/benchmarks/metaserver.md#optimistic-successor-prepare`)

Readers observe published placements. A prepared successor becomes visible when MS commits the transition. The writer tracks acknowledged bytes locally and checks in its progress for independent readers. A repair in a sealed predecessor can advance the read-map version independently. Writer operations validate the live session and epoch, current group or transition predecessor, placement revision and sealed prefix.

<a id="experimental-private-group-window"></a>

### Adaptive writer Group reservations

Create persists the optional `expected_blob_size_bytes` in the Blob row in its existing transaction. It issues zero placement or disk requests. A writer obtains the first ordered batch together with Open. MS calculates each batch from the retained bytes, estimated remaining size, remaining capacity and whole packets per physical Chunk. Zero selects a 4 GiB horizon. A larger estimate reserves the entire numeric ID range on the first write Open. The Blob row stores its unissued suffix. Complete placements are delivered in pages of up to 4 GiB, including after MS failover. Once the writer exceeds its estimate, subsequent pages cover up to 4 GiB each. A refill privately stages the actual confirmed prefix, including short UAW Groups. A clean empty writer can release every placement without contacting CS. Closing drops the unused numeric suffix. IDs remain unique and gaps consume no physical space.

The default `--writer-group-window=64` bounds the count per batch. Each batch also permits up to 256 physical targets and 256 KiB of encoded placements. The catalog uses pages of 16 Groups in the atomic transaction. With 64 MiB Chunks, 4 GiB uses 64 three-copy Groups, 16 EC_UAW 4+2 Groups or eight EC_UAW 8+3 Groups. Zero selects individual Prepare/Commit publication. An existing private writer can complete its epoch after a failover to a server with a smaller limit.

The SDK creates the physical units of each Group concurrently on its first extending Append. A writer can open an existing readable prefix while placement is unavailable. Its next extension requires a complete placement. With plans left in the grant, ordinary rollover needs zero Group RPCs to MS. The writer still renews its session and publishes at Sync or Close. [Grant sizing](../../src/metaserver/group_grant_policy.h) · [MS registration](../../src/metaserver/private_groups.cc) · [SDK rotation](../../src/sdk/core/blob_private_groups.cc)

A single Sync or Close carries the ordered receipts for all newly confirmed Groups, including a partially filled last Group. MS combines these with earlier refill receipts, reads up to 16 Group records at a time and saves each final state once. A short batch proceeds immediately. All batches share one transaction with the offsets, Blob EOF, map revision, physical Seal tickets and operation result. A rejected receipt rolls the entire publication back. Replaying an accepted Close with the same operation ID returns the recorded decision. If an Append outcome is unknown, MS publishes the confirmed predecessors and fences the unresolved suffix. [Writer decision](../../src/metaserver/lifecycle.cc) · [Publication and recovery tests](../../tests/ut/metaserver/metaserver_private_group_test.cc)

```mermaid
sequenceDiagram
    participant W as Writer SDK
    participant M as MetaServer
    participant C as ChunkServers
    participant R as Independent reader
    W->>M: OpenWrite
    M-->>W: Exclusive epoch and ordered private plans
    loop While granted Groups have space
        W->>C: Create tagged units on first use, then Append
        C-->>W: Instance identities and write receipts
    end
    opt More Groups needed
        W->>M: Refill with current window's receipts
        M-->>W: Next private plans
    end
    W->>M: Sync or Close with final receipts and dispatch count
    M->>M: Commit readable routes and EOF, plus Seal tickets for finished Groups
    M-->>W: Published EOF and decision
    R->>M: Refresh at cached EOF
    M-->>R: Published map
```

The writer can read acknowledged private bytes. Other readers see them when Sync or clean Close publishes their contiguous map and EOF. A refill checkpoints receipts while preserving the previous reader view. Sync publishes the confirmed active Group, including its UAW tail proof, and keeps its original bindings and lease. The next Append can extend it. A subsequent grant refill stages receipts for any unpublished extension separately until publication. Clean writer Close publishes confirmed progress, releases the lease and retires the handle session if it has no other writer. MS returns the adopted EOF and map version. Its durable ready index drives physical Seal. Physical receipts control durable donor eligibility. [Publication](../../src/metaserver/private_groups.cc) · [Writer grant cursor](../../src/sdk/core/blob_private_groups.cc)

Untouched plans consume metadata and IDs until release. A clean Close erases their Group rows and logs each confirmed erasure. It issues zero CS requests for them. Issued IDs remain gaps. The stored Open/refill decision still carries its replay result. A Create with an uncertain result follows conditional cleanup by creation tag and instance UID. When a writer disappears, MS uses the staged receipts, inspects the remaining plans in order, freezes instances and validates quorum and UAW tail evidence before allowing takeover. A missing target stays excluded from read routing. [Recovery](../../src/metaserver/lifecycle.cc) · [Grant and reclamation tests](../../tests/ut/metaserver/metaserver_private_group_test.cc)

### Replica health in published routes

MS keeps the slot mask that covers the adopted EOF in the group record. A CS observation can withdraw a damaged or logically deleted instance from new read maps. A healthy report can restore observed health within that coverage. MS also stores a 64-bit isolation mask. An isolated binding must pass an MS inspection or a verified replacement before it can enter a fresh route. The full read map and sealed range pages use the same mask. Repair source selection also requires a bound UID and a durable seal, and excludes the repair target. Existing reader snapshots see a change on their next map refresh. [Eligibility policy](../../src/metaserver/replica_health.cc) · [Read map](../../src/metaserver/read_map.cc)

MS verifies the disk session and physical binding before accepting a report. A change in published eligibility advances the Blob map version and, for a sealed group, the repair-source revision in the same transaction. Replaying the report preserves both versions. MS remembers damage reported on an active group and queues the repair at seal. The physical worker calls CS outside the transaction and returns installation evidence. MS validates the claim, instance, seal revision and full readable extent before adopting an installation. [Replica transactions](../../src/metaserver/replicas.cc) · [Work queue](../../src/metaserver/maintenance.cc)

### Investigating an unreachable unit

The internal `RequestChunkCheck` call identifies a Blob, group, slot, node, disk, physical unit ID and local UID. A matching hint creates or joins a durable task. A changed binding returns `Conflict`. Repeated MS physical-operation failures also schedule an inspection. The worker resolves the disk through Coordinator and probes the named unit outside the metadata transaction. An authoritative Coordinator reply that the disk is absent or offline counts as a failed check. A failed call to Coordinator or the metastore leaves the decision pending. [Checking and publishing bindings](../../src/metaserver/replica_isolation.cc)

MS records the first observed failure on the metastore clock. Repeated direct evidence withdraws the slot from new read maps and repair sources. A returning unit must match the bound identity, phase and readable extent. A sealed unit must also match the exact seal time, revision and length. A recovering active unit must present its writer epoch and `freeze_operation_id`. A probe does not supply the Lease Closer's Freeze receipt. [Work dispatch](../../src/metaserver/maintenance.cc) · [Physical inspection](../../src/metaserver/chunk_control.cc)

Set `--missing-chunk-grace-ms` on each MS. The default is 60000 and the setting takes effect at process startup. It controls the earliest replacement attempt after the first direct failure. The next scheduled check, available donors and a spare determine when replacement can finish. A live writer can resume on the same active group and UID after a verified return. An already ambiguous Append requires writer recovery. Writer lease expiry and the grant of a new epoch are separate decisions. Once the grace period has elapsed, a sealed group with reconstructible bytes can reserve a fresh unit on a spare node. The new binding becomes visible after the destination verifies and journals the sealed instance. MS publishes the new UID, target, read-map version and source revision together and queues a conditional deletion for the detached instance. If the authority changes during staging, MS cancels that assignment. The original group and creation revision embedded in UAW redo stay stable across moves. [Repair contract](replica-repair.md)

```mermaid
sequenceDiagram
    participant MS as MS worker
    participant DB as SQL metastore
    participant Old as Original CS
    participant New as Spare CS
    MS->>Old: Probe the bound unit
    MS->>DB: Record isolation and next check
    MS->>DB: Reserve a fresh sealed repair target after grace
    MS->>New: Schedule installation
    New->>MS: Fetch seal decision and eligible donors
    New->>New: Copy or decode, then verify by local readback
    New->>MS: Authorize one staging UID against current revisions
    New->>New: Commit local installation
    MS->>New: Inspect installed UID, revision and extent
    MS->>DB: Publish the new binding and enqueue old UID cleanup
    MS->>Old: Delete the detached UID when reachable
```

A private unit accepts one local UID. Replaying that authorization is safe if its reply is lost. If an authorized staging object disappears before its local journal commits, MS retires that assignment and allocates a new unit ID. A full spare disk triggers reselection immediately. An unreachable spare stays under observation for the grace period. [Inspection and publication](../../src/metaserver/replica_isolation.cc)

Both OpenRead and GetChunks derive eligibility from the same group body. OpenRead fetches up to 128 group bodies per SQL batch. GetChunks issues one batch for the requested page and uses the extra mapping key only as a cursor. Neither read path queries maintenance tickets. [Catalog](../../src/metaserver/catalog.cc) · Group batch measurements (historical, `v2.0.2:docs/benchmarks/metaserver.md#metaserver-group-fetch`)

### Interrupted physical creation

MS persists a private Group grant before the SDK creates its physical Chunks. The grant contains one opaque
64-bit creation tag derived from the cluster ID, the never-reused Group ID and a key held in the metastore.
The SDK passes the tag to CS. Each disk generates its own UID. For Replica, the physical Chunk ID equals the
Group ID. For EC_AW and EC_UAW, MS derives the Group ID from the physical ID and the shard ordinal.
This lets MS recognize a delayed private Create even after collecting the last Group row. The cluster key
and monotonic ID allocator must be restored together with the authoritative catalog.
[Tag derivation](../../src/metaserver/creation_authority.cc) · [Group placement](../../src/metaserver/groups.cc)

| Observation | MS action |
|---|---|
| Retired Group, Create reply missing | Probe the planned node and disk with the original tag. A matching UID schedules a conditional Delete or frozen-instance cleanup. After ten failed executions by default, park the probe and retain its deletion revision. |
| Disk offline, stale page or interrupted walk | Keep the parked ticket. A completed walk whose start time covers the handoff allows catalog GC to release the exact ticket and revision. The existing dependency checks then govern Group and Blob collection. |
| Disk entry has a catalog Group or physical binding | Preserve the entry. This includes a writer's unpublished private Group, which can have no reverse binding yet. |
| Both keys absent, creation tag matches this cluster and Group | Recheck disk registration and inspect the tag and UID on CS. Delete the matching incarnation. A frozen orphan first consumes its local freeze token through Seal. A later Create arriving after this walk is eligible on a subsequent walk. |
| Independent Create, installed repair replacement or a different UID | Preserve the local incarnation. Inventory cannot authorize deletion from a numeric Chunk ID alone. |

```mermaid
sequenceDiagram
    participant M as MS reconciler
    participant P as PostgreSQL
    participant D as Registered CS disk
    M->>P: Claim one disk page by session and generation
    M->>D: Read directory slots from cursor
    D-->>M: Physical IDs, UIDs, tags, profiles and next cursor
    M->>P: Batch-check Group and physical keys
    opt Retired managed incarnation with both keys absent
        M->>D: Check creation tag and observed UID
        M->>D: Finalize if frozen, then delete by UID
    end
    M->>P: Check generation and commit page or full-walk watermark
    Note over M,P: GC can release matching parked probes covered by the watermark
```

Set `--creation-probe-max-attempts` for the ordinary probe limit and `--inventory-interval-seconds` for the
interval between successful walks of a disk (default 86,400 seconds). During a catalog restore, set the interval
to zero on every MS to pause automatic inventory until catalog and disk ownership agree. Each CS reply covers at most 128 directory
slots. MS releases the database connection before disk I/O, uses a five-second claim for each page, and yields
between pages and when the foreground SQL pool is saturated. A full walk can certify a parked ticket while
the Group row still protects its physical Chunk. In that case a later walk collects the orphan after Group GC.
Permanently offline disks keep their parked evidence. Metrics under `kytestore_metaserver_inventory_` count
successful pages, observed units, reconciled orphan observations and failed page executions. Confirmed page
progress precedes the `event=inventory_orphan_reconciled` log with node, disk, Group, physical Chunk and UID.
[Reconciler](../../src/metaserver/background/disk_reconciliation.cc) · [GC](../../src/metaserver/metadata_gc.cc) · [CS wire contract](chunk-layout.md#disk-inventory)

### Physical Seal and Freeze execution

Clean writer Close commits the final Group mappings, public EOF, writer release, idle session retirement, replay result and physical tickets in one MS transaction. The SDK can release its handle after receiving the adopted EOF and map version. After the catalog reply, the writer may send the same decision to its bound disks in one-way batches. Only the MS worker records verified completion. Each physical ticket becomes eligible at the canonical Seal time. Deploy the matching SDK, MS and CS wire versions together. A new MS process can discover every outstanding ticket through the ready index. [Close transaction](../../src/metaserver/lifecycle.cc) · [SDK Close](../../src/sdk/core/blob_io.cc)

```mermaid
sequenceDiagram
    participant W as SDK writer
    participant M as MetaServer
    participant DB as Metastore
    participant D as ChunkServer
    W->>M: CloseHandle with acknowledged progress and operation ID
    M->>DB: Commit EOF, map, writer release, replay result and ready Seal tickets
    M-->>W: Adopted EOF, map version and optional Group Seal decisions
    opt Writer SDK still running
        W-)D: One-way Seal batch per disk with bound UID and canonical decision
    end
    M->>DB: Claim a bounded page of due tickets
    M->>D: Seal matching Chunk UIDs at canonical EOF, revision and time
    D->>D: Journal each successful physical decision
    D-->>M: Confirm successful slots in the RPC reply
    M->>DB: Commit durable slots, completed tickets and removal of ready keys
    opt Missing bit, lost reply or worker restart
        M->>D: Reissue the exact outstanding decision after retry or claim expiry
        D-->>M: Return the local result and observed EOF
    end
```

One coordinator owns the due cursor, the global RPC limit and each disk's packet budget. Once CS has returned
a successful ordinary Seal with a bound UID, the coordinator may hand off one page of receipts to a dedicated
SQL writer. The next claim can commit on the second physical SQL connection. A full handoff applies
backpressure. The coordinator drains that writer before processing mixed or exceptional work and before exit.
An uncommitted proof remains covered by its durable ticket and lease. [Physical worker](../../src/metaserver/background/physical_worker.cc)

The coordinator reads up to 256 due tickets from the indexed queue. It groups first-attempt healthy Seals by disk, with up to 32 independent decisions per RPC. The coordinator buffers one page. One Photon scheduler thread runs the packets. Each packet occupies one slot until its local outcome is available. Each MS admits at most two outstanding packets for one target disk. A stalled packet parks its own coroutine. A claim waiting locally expires at its lease deadline. [Physical worker](../../src/metaserver/background/physical_worker.cc) · [Claim policy](../../src/metaserver/background/work_claim.cc)

CS validates the target binding and each Chunk's local UID, revision, Seal time and physical EOF. CS processes the entries of one packet sequentially on its owner thread. Requests on separate connections can progress while another request awaits disk I/O. A successful bit acknowledges a locally journaled Seal. The worker records successful siblings and retries missing bits individually to obtain an exact error. A lost RPC reply or a process restart leaves each unresolved slot indexed. The next worker can replay the same decision, including an empty redo unit at EOF zero. [ChunkServer dispatch](../../src/transport/photon_chunk_server.cc) · [Receipt validation](../../src/metaserver/unit_receipts.cc)

Set the base lease with `--physical-claim-lease-ms` (default 30000, range 1–86400000). Each successful grant stores the MS process identity and increments the task's generation. Its expiry is the current database time plus the base lease multiplied by that generation. With the default, successive grants last 30, 60 and 90 seconds. Even if the database clock moves backwards during a scan, a worker can only take tickets already due at the newly sampled time. After a confirmed regrant the MS logs `event=work_reclaimed`.

MS accepts a matching receipt after lease expiry until another worker claims the task. A failure releases ownership and schedules a retry with backoff. After release or takeover, a receipt from the old grant returns `Conflict`, including one arriving after the new owner completes. A matching receipt for an already completed grant succeeds again. If the CS performed the action but the reply was lost, another worker can execute the same physical decision against the same bound Chunk. Seal uses its UID, EOF and revision, Freeze uses the same operation token, and destructive operations verify the UID or creation tag. The database transaction ends before the first disk RPC. [Claim policy](../../src/metaserver/background/work_claim.cc) · [Individual receipts](../../src/metaserver/maintenance.cc)

Only retired unbound `InspectCreation` tickets enter `AwaitingReconciliation`. They leave the normal due index across restarts. UID-bound Delete, Seal and repair retain their individual retry policies. [Inventory handoff](#interrupted-physical-creation)

The physical SQL pool reserves two connections per claim worker so a coordinator can claim the next page while its receipt writer commits. Catalog expiry and range reclamation share a separate maintenance connection with GC. On PostgreSQL a claim reads a bounded page from the physical ticket due index, locks the selected tickets and skips contended Groups. The coordinator revisits skipped rows on its next sweep. When the foreground connection pool is full, it admits up to two tickets per free execution lane, capped at 32 tickets per 250 ms across the process. It retains that limit for 250 ms after observing saturation and continues recording pending receipts. Operators can observe `kytestore_metaserver_physical_claim_busy_rows_total` by row family and `kytestore_metaserver_physical_foreground_yields_total`. [Physical scheduler](../../src/metaserver/background/physical_worker.cc) · [Transaction and pool selection](../../src/metaserver/sql/store.cc)

The worker can commit a subset of the successful ordinary Seal and UID-bound Delete receipts from one claim. It can flush this subset while another disk is still responding. The completion transaction locks the returned tickets and checks the decision, slot, physical UID and EOF before publishing a new donor. A matching Delete success or absence clears the retired slot’s pending deletion revision. Each touched Group is saved once per transaction. Creation-tag probes, conditional cleanup, failed RPCs and superseded generations go through individual reconciliation. The counters `kytestore_metaserver_healthy_delete_batches_total` and `kytestore_metaserver_batched_delete_receipts_total` count committed batches containing new Delete completions and the number of newly completed slots. The row counts below apply to a single ticket on PostgreSQL. [Batch receipts](../../src/metaserver/unit_receipts.cc) · [PostgreSQL regression](../../tests/ut/metastore/postgres_metastore_test.cc)

| Receipt | Physical ticket | Group |
|---|---|---|
| First durable proof for this slot and UID | Clear the due time and mark complete | Publish the durable slot |
| Pending ticket for an already confirmed donor | Mark complete | Preserve the existing donor revision |
| Replay of the same completed grant | Preserve the completed row | Preserve the current Group |
| No result received yet | Keep the lease expiry in the due index | Preserve the current Group |

A batch containing only completed replays reads the Work rows and skips the Group lookup. Existing donor confirmations and replayed receipts do not advance the Group's source revision. A missing success bit follows individual error handling and retry. Freeze, repair and installation keep their own validation and state transitions. [Disk execution](../../src/metaserver/background/physical_executor.cc) · [Recovery decisions](../../src/metaserver/lifecycle.cc)

Seal and Freeze use bound Chunk clients indexed by node and disk identity. The adapter reuses up to 128 disk clients and evicts idle entries in least-recently-used order. Two shared Photon network threads dispatch the calls. Reconnection uses Coordinator discovery in the original cluster and verifies the physical endpoint identity. Initial Coordinator discovery, short-lived identity inspections and expensive EC verification use up to four shared native helpers. Duplicate opens on a cold disk park separately under each caller's deadline. Catalog maintenance, GC and the physical coordinator keep blocking PostgreSQL calls off the Photon scheduler. The current and peak `kytestore_metaserver_physical_inflight_packets` and `kytestore_metaserver_physical_peak_inflight_packets` gauges count issued packets awaiting collection. [Physical adapter](../../src/metaserver/chunk_control.cc) · [Connection cache](../../src/metaserver/control_disks.cc)

#### Monitoring one MetaServer

The standalone MS starts eight foreground RPC worker threads. Set `--rpc-workers=N` (1–128) at startup. The PostgreSQL connection pool and the background physical dispatch depth have independent limits.

Inspect a running MS with the following command. It returns process-local OpenMetrics counters and gauges. Use successive samples to calculate rates.

```sh
kytestore_metaserver metrics --coordinator-endpoints=127.0.0.1:9700 --endpoint=127.0.0.1:9800
```

| Question | What to measure |
|---|---|
| Which foreground operations are slow or failing? | Group `rpc_requests_total` by `operation` and `outcome`. Divide the change in `rpc_processing_microseconds_total` by completed attempts for the same operation to get mean server processing time. Retries count as separate dispatches. The time excludes socket admission and reply delivery. Heartbeats and scrapes have separate paths. |
| Are sealed prefixes reused? | Compare `read_map_cache_lookups_total` by `result` (hit, miss, stale, bypass, ineligible). Check `read_map_cache_used_bytes` against `read_map_cache_limit_bytes`, plus `read_map_cache_evictions_total` and `read_map_cache_skipped_total`. For eligible rebuilds, divide changes in `read_map_build_bytes_total` and `read_map_build_microseconds_total` by `read_map_builds_total` for average memory charge and elapsed build time. |
| Is foreground SQL waiting or retrying? | `postgres_pool_waits_total`, `postgres_pool_wait_microseconds_total` and `postgres_pool_timeouts_total` count waits for a free connection in each pool. `postgres_rejections_total` distinguishes serialization failures (40001) and deadlocks (40P01) by pool. An RPC that returns Busy with Conflict also increments its `busy_conflict` outcome. An internal retry can consume a SQL rejection and still return OK. |
| Where is physical work spending time? | Compare changes in `physical_stage_microseconds_total` and `physical_stage_calls_total` by claim, execute and report. `physical_claimed_tickets_total` includes regrants. `physical_foreground_yields_total` counts observations of foreground pool saturation. `last_due_page_age_microseconds` retains the most recent nonempty page sample, including when the queue subsequently empties. |
| How well does Seal batching work? | Divide the change in `physical_seal_batched_slots_total` by the change in `physical_seal_rpc_batches_total` for the mean number of items per multi-item RPC. Single-item RPCs are excluded. `batched_seal_receipts_total` counts newly completed ordinary Seal tickets confirmed in bulk SQL transactions. The receipt batch may include results from different disks. |
| Which physical operations need attention? | `physical_work_attempts_total` distinguishes completed, retry, unconfirmed, obsolete and awaiting-reconciliation attempts. Sampled failure logs identify the task, Blob, Group, physical Chunk, decision revision and target disk. Inflight packet gauges and disk-client reuse, dial and eviction counters give additional context. |

All metric names in the table start with `kytestore_metaserver_`. The existing catalog maintenance loop emits one `event=ms_performance` INFO line approximately every 30 seconds. Set `--metrics-log-interval-seconds=N` (0–86400) at startup. Zero disables summaries and leaves metric collection and scraping enabled. Each line identifies the MS instance, cluster, readiness and worker count. Counters and accumulated times are deltas over the reported `window_ms`. In-flight packets and the last sampled due age are gauges. Concurrent work can accumulate more processing time than wall time. Sampling uses in-memory counters and issues no database query. [Network options](../../src/metaserver/metaserver.h) · [Physical work metrics](../../src/metaserver/background/work_driver.cc)

#### Sizing the physical worker

Both physical scheduler settings apply at process startup. In a multi-MS deployment, restart one
instance at a time and verify its effective gauges before moving to the next instance.

| Startup flag | Default | Range on a Photon MS | What it controls |
|---|---:|---:|---|
| `--physical-claim-workers` | 1 | 1–16 | SQL coordinators that claim work and commit receipts. Effective count is the smaller of this setting and the RPC depth. |
| `--physical-max-inflight` | 128 | 1–256 | Total outstanding background RPC **packets** per MS. One packet can carry up to 32 ordinary Seals for one disk. Native-thread builds cap the effective depth at 32. |

For example, `--physical-claim-workers=4 --physical-max-inflight=128` uses four SQL coordinators
that share 128 RPC lanes. Unclaimed work stays in the durable database queue. One worker uses the global due-time index.
With multiple workers, each coordinator walks a set of indexed Group buckets in round-robin order
and keeps a cursor for each bucket. All slots of a Group share a bucket. The persisted routing is
stable across MS restarts and across MS instances configured with different worker counts.
PostgreSQL can open up to two maintenance connections per effective claimant, in addition to the
foreground and catalog pools. The process still uses a single Photon owner, the same total RPC
depth and up to two packets per target disk. Foreground pool pressure allows one small claim wave
across the process per interval. The `kytestore_metaserver_physical_claim_workers` gauge reports
the effective count. Size this using both Close latency and the physical backlog on your workload.

Start with the default and compare `kytestore_metaserver_physical_inflight_packets` with `kytestore_metaserver_physical_inflight_limit` while tracking the age of pending tickets and foreground Close p99. If depth stays full and the backlog grows, check CS and PostgreSQL latency before raising it. If foreground Close latency rises under shared database load, lower the depth. At depth one a stalled packet occupies the only slot until its deadline. A depth above two leaves room for other disks when one disk stalls.

An initial estimate is `target Seals/s ÷ mean Seals per packet × mean packet latency in seconds`. For example, 4,000 Seals/s at eight Seals per packet and 20 ms per reply require about ten packets in flight across at least five disks. The startup log and the effective-depth gauge report the selected limit. [Physical worker](../../src/metaserver/background/physical_worker.cc) · Benchmark history (historical, `v2.0.2:docs/benchmarks/metaserver.md`)

### Sizing a single MS

Measure physical bytes written per disk and the workload that generates the writes. With full
EC_UAW 4+2 Groups, six 64 MiB Chunks carry 384 MiB of data and parity. Closing the Group schedules
eight physical Seals, including its two redo Chunks. At 3 GiB/s of physical writes this is
64 Seals/s per disk. A fresh 4 GiB Blob fills 16 Groups, so each such disk also generates
0.5 new Blobs and writer Sessions per second. With half-full Groups or smaller Blobs, measure the
actual Groups per byte, Seals per Group and Sessions per Blob. Include any extra Syncs, Deletes,
repairs, or cold map reads in the deployment workload.

For each independently limited operation or queue, divide its measured sustainable rate by its
demand per disk. Use the lowest result and reserve the capacity required for bursts and failover.
For Seals, measure confirmed slots per second during live foreground traffic, independently of
the number of RPC packets. A benchmark that finishes its backlog after writers stop gives a burst
rate. Qualify a sustained rate on the deployed PG storage and network over several lease and GC
cycles. Keep foreground p99 and errors within budget, and verify that the count and oldest age of
eligible physical, Session-expiry and GC tasks return to their baseline across those cycles.
The `last_due_page_age_microseconds` metric samples a scanned page. For the oldest outstanding
task, use the first due row in the queue's indexed order. An unexpired lease or a future GC deadline
can legitimately leave a row in the table.
Measured rates and the 100-host sizing model (historical, `v2.0.2:docs/benchmarks/metaserver.md#single-ms-disk-budget`)

For example, set the psql variable `cluster_id` to the deployed cluster and sample this
query at a low frequency. It returns the age in seconds of the oldest eligible Session-expiry job,
or zero when the queue is caught up. The composite due index supports the ordered lookup.

```sql
WITH clock AS (
  SELECT (EXTRACT(EPOCH FROM statement_timestamp()) * 1000000)::bigint AS now_us
)
SELECT COALESCE((
  SELECT (clock.now_us - t.available_at_us) / 1000000.0
  FROM ms_task_catalog_maintenance AS t, clock
  WHERE t.cluster_id = :cluster_id AND t.action = 14 AND t.available_at_us <= clock.now_us
  ORDER BY t.available_at_us, t.owner_id, t.subject_id
  LIMIT 1
), 0) AS oldest_due_session_seconds;
```

### Range publication and physical reclamation

The sparse read map and range responses require the `KBI25` MS protocol. Upgrade SDKs, MetaServers, AdminServer and ChunkServers together before allowing discards. Older MS frames fail version checks. Stop instances running an older collector before opening a catalog with sparse records.

A healthy writer owner can submit its progress and relinquish its epoch in the same transaction as a shortening tail cut. MS checks the lease, epoch, Group placement and write receipts. A foreign or unresolved writer goes through the existing fence protocol. A front cut advances the first valid offset and leaves the owner and EOF in place. The published interval determines logical available capacity immediately.

```mermaid
sequenceDiagram
    participant A as SDK
    participant M as MS
    participant P as PostgreSQL
    participant C as CS
    A->>M: Submit the cut or Discard (SDK pins the version for Discard)
    M->>P: Commit boundary, operation result and cleanup identities or prefix cursor
    P-->>M: Commit confirmed
    M-->>A: Committed logical result
    Note over M: Periodic GC turn
    M->>P: Claim pending cleanup
    M->>C: Conditional physical work on the recorded instance
    C-->>M: Result
    M->>P: Confirm completion or retain outstanding work
```

A suffix can immediately reuse the same Blob offsets. MS removes the old mappings in the foreground transaction and records their original Group IDs for reclamation. PostgreSQL deletes exact mapping keys in pages of up to 128 within that transaction. Each removed mapping retains its own post-commit audit event. A short Close also removes unused private grant keys together, after accounting for every dispatched Create. A partial boundary Group retains all physical bytes needed for replica or EC reads.

A front cut advances a monotonic cursor. A tail cut detaches the removed Groups and contributes the missing suffix of its boundary Group to the discard coverage. A full interior discard replaces a sealed replica Group with an empty mapping under a new Group ID. Reads of the hole return `RANGE_DISCARDED`. The previous Group is reclaimed by its old ID, even after immediate offset reuse. A GC sweep checks the state, Blob identity and release boundary before publishing per-slot work. The catalog transaction publishes the task and its progress together. The CS deletion receipt confirms a durable tombstone and local maintenance completes physical removal.

MS retains byte ranges relative to each Group. For each physical Cluster it counts only fully covered pages after excluding the header and the final recovery page. With the current 4,096-byte page and 4,082-byte payload, the first releasable 1 MiB Cluster spans payload pages 255 through 510 inclusive. One missing byte prevents release. A second request can close that gap across an MS restart. Partial coverage creates no Trim RPC. Repair sees the cumulative physical projection. EC does not participate in partial physical reclamation.

One immutable Trim ticket carries all newly covered runs for a replica. A newer marker waits behind unfinished work for that replica while other replicas advance. A new claim generation fences late replies. MS retains an unsupported Trim result on its ticket, logs `trim_unsupported` and stops retrying that ticket. The logical discard remains visible. Whole-Group retirement can still release the space. Before accepting a batch the CS checks the UID, sealed length, all bounds and alignment. A replay skips already absent thin mappings. SPDK returns each mapping to Blobstore and verifies its removal. The bdev must guarantee a zeroed suffix on reuse. Sparse Linux AIO images use hole punching. Other devices clear the range before returning the mapping. Net free space can also change due to concurrent allocations.

The inspection page reports discarded bytes, clipped tail bytes and eligible versus planned Clusters per replica. `kytestore_metaserver_reclaim_trim_batches_total` and `kytestore_metaserver_reclaim_trim_bytes_total` count committed work with replicas. `kytestore_chunkserver_reclaim_unmapped_bytes_total` counts actual thin mappings removed on a server. Check disk free space separately. Replays of an absent mapping add no bytes.

## Catalog storage

The default build includes FoundationDB and PostgreSQL. Coordinator and MS select FoundationDB unless configured otherwise. For schema provisioning, call `CoordinatorClient::Discover`, open the catalog through `metastore::Provider::Open(options, view.cluster_id, workers, store)` and invoke `ApplySchema()`. The SQL schema is shared across physical clusters. FoundationDB stores a schema marker per cluster and role. For a network host, pass `MetaServerNetworkOptions` with the Coordinator seeds and the MS listener address, along with the database settings and CS control Client, to `MetaServer::Initialize`. `Start()` opens the listener and schedules discovery. The host retries missing Coordinator or storage dependencies and publishes its endpoint after binding the discovered cluster and verifying storage. Its default heartbeat interval is 60 seconds. The C++ service receives the cluster as an immutable constructor argument. [Network host](../../src/metaserver/metaserver.h) · [Database settings](metastore.md)

Every MS call, including session creation, carries the physical cluster ID returned by Coordinator. A mismatched cluster is rejected before accessing Blob metadata. The high word of a newly allocated BlobId is the cluster ID, and the low word contains the business namespace ID in bits 63–48 and a nonzero cluster-wide allocation sequence in bits 47–0. IDs can have gaps and can become visible in any order across MS instances. Creating a Blob commits its metadata in the selected MetaStore. It issues no CS allocation. CS heartbeats resolve the reporting disk and current session with one indexed Coordinator lookup. [Catalog](../../src/metaserver/catalog.cc) · [Network dispatch](../../src/metaserver/control_rpc.cc)

MS keeps positive namespace membership in memory. A cold miss scans registry IDs on a committed MetaStore snapshot. Warm and soft-deleted IDs share the same creation path. Names and aliases use the Blob's business namespace for lookup and replacement. `ListBlobs` bounds both ends of its name index scan by the selected namespace ID, including when the prefix is empty. Omitting the ID selects `default` (ID 1). [Registry, requests and topology](../guides/blob-namespaces.md)

### ID allocation within a cluster

All MS instances sharing a cluster reserve IDs from a high-water mark per ID kind. SQL uses the composite primary key of `ms_id_allocator(cluster_id, id_kind, reserved_through)`. FoundationDB uses an eight-byte counter under the cluster prefix for each kind. Zero is reserved. Values may have gaps and become visible out of order across instances. An ID's kind and cluster are part of its identity.

| Kind | What one allocation identifies | Where the ID is taken |
|---|---|---|
| Blob | A 48-bit sequence in the low word of a BlobId | Create checks the registered namespace ID, takes one cluster-wide sequence from its reserved range and packs both into the low word before writing the catalog. |
| Chunk | A group, its physical EC units, or a replacement unit | A healthy successor takes an available local span during registration. A blocking placement refill runs outside the catalog transaction. Replica slots share the group ID. EC needs one group ID plus one per slot, including UAW redo. A replacement takes one ID. |
| Task | A maintenance ticket | A healthy Seal and a batch of ordinary Deletes can each take their ticket IDs in one span. The due-time index determines execution order. |
| Session | An SDK session | Session creation takes one ID. The writer epoch controls ownership. |
| OperationIssuer | The high word of an SDK operation ID | `AcquireOperationIssuer` takes one ID. The SDK assigns the sequence within that issuer. |

One background worker per MS serves the five kinds on demand. Each kind keeps up to two local ranges, with two 64-bit integers per range. Startup options `--id-batch-size` and `--id-low-watermark` default to 1,000,000 and 100,000. The low watermark accepts zero through batch size minus one. A request for a wider contiguous span raises the refill size. SQL locks the counter row until commit. FoundationDB reads the counter with conflict tracking and retries confirmed contention. A [bounded Blob check](metastore.md#foundationdb) can reject an overlapping reservation before the counter advances. A slow database request on the shared worker can delay other cold kinds on that MS. Cache hits continue during the refill. An unacknowledged reservation is discarded and retried. Unused IDs are abandoned on restart. Back up both the allocator and the catalog and promote a primary containing their acknowledged commits.

```mermaid
sequenceDiagram
    participant C as CreateBlob or group placement
    participant L as Local cache for the ID kind
    participant W as MS refill worker
    participant DB as MetaStore
    C->>L: Take a contiguous span
    alt Enough committed IDs
        L-->>C: Return immediately
        opt Low watermark reached
            L--)W: Request refill
        end
    else No span fits
        L--)W: Request or join refill
        W->>DB: Advance the high-water mark for this cluster and kind
        DB-->>W: Confirm commit
        W-->>L: Publish range and wake waiters
        L-->>C: Return local span
    end
    C->>DB: Commit the catalog operation and its replay receipt
```

Create and placement wait outside the catalog transaction, subject to the call deadline. A durable mutation receipt can settle a replay even when the local cache is empty. Operations that discover a ticket, replacement or session ID requirement inside a transaction consume local IDs first. On a cold cache they reserve just the required span on the transaction's existing connection and request a background refill. This keeps a full connection pool from waiting on itself. The GroupRecord holds the lifecycle revision used by fencing and repair, independently of ID range reservations.

Metrics use a fixed `kind` label on `kytestore_metaserver_ids_available`, `kytestore_metaserver_id_refills_total`, `kytestore_metaserver_id_waits_total` and `kytestore_metaserver_id_inline_attempts_total`. [Allocator](../../src/metaserver/id_allocator.cc) · [Group placement](../../src/metaserver/groups.cc)

### Group decision revisions

Each logical Chunk Group owns a 64-bit lifecycle counter in its durable GroupRecord. MS locks the group, advances the counter and persists it with the state change and work tickets in one transaction. Zero means no decision has been issued. Two groups can each issue revision 1. One Seal shares its revision across all slots and each slot has its own task ID. Freeze, Seal, Trim, donor changes, repair and cleanup retain their respective current revisions. A Trim or a completed donor receipt can advance the counter while older Seal tasks for other slots remain valid. Replacing a disk binding preserves the counter. Exhaustion rejects the new decision for that group. [Group record](../../src/metaserver/store.h) · [Task validation](../../src/metaserver/maintenance.cc)

The SDK assigns one operation ID per metadata mutation and reuses it across retries. MS owns lifecycle revisions, including decisions made after a writer exits. A repair authority token includes the cluster, logical group ID and the seal, binding, trim and donor revisions. Workers verify the task, claim generation and target. CS verifies the local physical UID and the stored Seal or Freeze decision. [Repair authority](../../src/metaserver/maintenance.h) · [Cross-group regression](../../tests/ut/metaserver/metaserver_group_decision_test.cc)

### Catalog storage and authority

PostgreSQL and InnoDB use the catalog primary key `(cluster_id, record_key)`. The binary key orders record type, unsigned owner, unsigned index and exact name bytes. The catalog stores names, Blobs, Groups, mappings, Sessions and operation receipts. PostgreSQL stores physical work in `ms_task_chunk_lifecycle`, with separate tables for catalog maintenance and metadata GC. Point reads use the owning table's key. Range scans use its index ordering. The access mode determines the locks taken by each backend. Each versioned catalog body includes a CRC32C over its cluster, key and payload. A damaged or misplaced body returns `Corruption`. A missing SQL table returns `Unavailable`. A missing business key can return `NotFound` only after a successful database read.

With private Group windows enabled, PostgreSQL can grant the first writer on a newly created Blob
under `READ COMMITTED`. OpenWrite reads placement inputs from a snapshot and computes placement
outside the write transaction. It then reserves the operation ID, locks the Blob, rechecks its
initial map, empty grant history and lack of an owner, and verifies the live Session under lock
before committing the epoch and Group window. A competing grant or an existing ownership history
uses the serializable decision path. Every grant locks the Session before adding an owner.
When Close checks for the last owner under that lock, it sees previously committed grants to sibling Blobs.
[Writer grants](../../src/metaserver/groups.cc)

On PostgreSQL, Sync and CloseHandle can publish a confirmed private Group prefix under `READ COMMITTED`.
MS reserves the scoped operation ID and locks the Blob, Session and affected Groups. A tail already
visible after Sync qualifies when it still belongs to this writer and passes the health checks under
its Group lock. MS validates the slot receipts and atomically commits the map, EOF, required Seal
tickets and operation decision. Sync retains the writer. CloseHandle also releases it. A replay,
uncertain Append, ownership change or failed publication check uses the serializable path. Any staged
writes roll back before fallback. A lost commit reply can be resolved with the same operation ID.
[Writer publication](../../src/metaserver/lifecycle.cc) · [Transaction entry](../../src/metaserver/service.cc)

```mermaid
sequenceDiagram
    participant W as SDK writer
    participant MS as MetaServer
    participant PG as PostgreSQL
    participant CS as ChunkServer
    W->>MS: CloseHandle with operation ID and Append receipts
    alt Confirmed private publication
        MS->>PG: Reserve operation and lock Blob, Session and granted Groups
        MS->>PG: Commit EOF, map, Seal work, writer release and decision
        PG-->>MS: Durable commit acknowledged
        par Foreground reply
            MS-->>W: Adopted EOF and optional Seal hints
        and Background physical work
            MS->>CS: Send committed Seal instructions
            CS-->>MS: Per-Chunk physical results
            MS->>PG: Confirm matching Group slots and complete their tickets
        end
    else Replay, unresolved Append or changed ownership
        MS->>PG: Resolve through the serializable decision path
        MS-->>W: Existing decision, pending recovery or error
    end
```

PrepareChunkGroup and CommitChunkGroup each begin a separate serializable transaction. Before the first mutation, MS reads primary and WAL settings and pins the schema version with a shared row lock. The two phases can run on different MS instances, with physical CS creation in between. MS reports success for each phase after its own authority checks and durable COMMIT acknowledgement. The entry check issues a SELECT. PG manages WAL flushing and can group concurrent commits. A second check immediately before COMMIT catches changes to durability settings during the transaction. [PostgreSQL WAL](https://www.postgresql.org/docs/15/wal-intro.html)

In the general PostgreSQL transaction, MS establishes a savepoint before the first write. An ordinary completed transition conditionally inserts its final receipt in the business transaction. A rejection or conflicting receipt rolls back the tentative writes before MS looks up the saved decision or records the rejection. For example, Commit can accept the predecessor progress before detecting a zero candidate UID. The previous EOF remains visible and a later retry through another MS receives the same rejection. A savepoint adds one database exchange to the successful path. It stays inside the existing transaction. [PostgreSQL savepoints](https://www.postgresql.org/docs/15/sql-savepoint.html) · [PG publication and failure tests](../../tests/ut/metastore/postgres_metastore_test.cc)

Storage failures abort the transaction. A lost commit acknowledgement returns `OutcomeUnknown` with the database cause. A fresh MS can query the decision before replaying it. The store invokes the callback at most once per attempt. Database time supplies lease timestamps. The configured socket and lock waits can outlast an individual RPC budget. An expired budget detected before COMMIT rolls back the transaction. [Transaction implementation](../../src/metaserver/sql/store.cc) · [Recovery tests](../../tests/ut/integration/run_mysql_ms.py)

## Retrying an operation

If `CreateSession` runs out of Session IDs, MS rolls back the attempt and checks the operation
receipt in a read-only transaction. A matching success returns the original Session ID and the
remaining lease at store time. A closed or expired session has zero time left. Replaying the
receipt never extends the lease. Reusing the operation ID with a different client instance
returns `Conflict`. If no receipt exists, MS returns `MetadataLimitExceeded`.

For PostgreSQL `CreateBlob`, `Busy` with cause `Conflict` means the database rejected that
transaction. Its operation receipt, Blob row, name and reverse name binding all roll back.
The public SDK returns a Blob ID only on success. Its internal control retries reuse the same
operation ID across MS endpoints. If an earlier submitted attempt has an unknown outcome, the
client preserves `OutcomeUnknown` until it obtains a definitive decision. A discarded candidate
can leave a gap in the Blob ID sequence.
[Create transaction](../../src/metaserver/sql/postgres_create.cc) · [SDK retry rules](../../src/client/control_endpoint_pool.cc)

Keep the same operation ID, method, scope and business arguments when retrying a control mutation on either MS. The public SDK uses a read-only operation query after an accepted final Unlink or Delete. The query verifies the original method, BlobId and argument digest against the durable receipt. A new binding can reuse the retired name while the original writer fence finishes. Deletion follows the writer-blocking rules below. State changes, the original result and any resulting work commit together. A failed pre-commit transaction rolls back. If a commit reply is lost, the caller may receive `OutcomeUnknown` and replay the mutation. An argument mismatch returns `Conflict`. An `OK` call carrying `Pending` requires another attempt or operation query before the SDK can complete the public operation. Missing, pending and completed decisions have distinct types. Checkin uses its writer epoch and monotonic receipts. [Decision handling](../../src/metaserver/service.cc)

MS builds its placement index from ordered Coordinator pages of up to 1,024 disks. The background directory walk has a total budget of two refresh intervals or three seconds, whichever is greater, capped by the next heartbeat. Each Coordinator call still has a three-second cap. Only a complete directory becomes visible, and leases that expired during the walk are excluded. Writers reuse the published index. [Directory reader](../../src/metaserver/placement_directory.cc) · [Discovery loop](../../src/metaserver/metaserver.cc)

### Final name removal with an active writer

MS persists the Blob tombstone, removes the name, captures the current writer lease expiry on the metastore clock, and schedules cleanup of the sealed prefix and private candidate in the removal transaction. Each SDK writer renews for a named BlobId. A renewal for a retired Blob fails, and a renewal for another Blob cannot move the recorded deadline. Ordinary Append and PRead use their existing data path. [Scoped renewal](../../src/metaserver/service.cc) · [Removal decision](../../src/metaserver/lifecycle.cc)

| Active group | Durable Freeze evidence sufficient to block every subsequent nonempty SDK Append |
|---|---|
| Replica or EC_AW | One bound frozen unit. Every Append needs every replica or formal unit in these layouts. |
| EC_UAW | All data units, or at least one formal parity unit and one redo unit. Each Append touches data. Completing a stripe needs every parity unit, while extending a partial stripe needs every redo unit. |

With sufficient evidence MS retires the active group and completes the original operation atomically. If even that evidence is unavailable, the next fence decision after the captured lease expires can do the same. Failed physical attempts also drive that decision. The SDK bounds each grant on its local monotonic clock from the time it sent the request and checks the deadline before sending data and after collecting acknowledgements. Expiry-based completion relies on a continuous metastore clock. When promoting a database primary with uncertain clock continuity, drain old writers or wait their full last lease interval before enabling expiry-based decisions. Worker backoff, scheduling and an unavailable metastore can delay confirmation. A disconnected disk keeps its own retryable cleanup ticket. On return, cleanup verifies its old binding and UID and finalizes an already frozen instance with its original token. Takeover and an unresolved Close or Truncate collect fence evidence for the prefix that future readers will see. [Freeze policy](../../src/metaserver/frozen_quorum.cc) · [Conditional cleanup](../../src/metaserver/chunk_control.cc)

## Closing an expired writer

The network host scans the ordered session expiry index once per second, using the metastore clock. Create and renewal update the session and its expiry key in one transaction. Explicit Close marks the session inactive immediately. Each scan visits at most 16 expired sessions and 16 owned Blobs in total. A persisted cursor continues a large session on the next turn. Prefix reclamation also detaches up to 16 released mappings per turn. Independent MS instances share these indexes. [Lease closer](../../src/metaserver/lease_closer.cc)

```mermaid
sequenceDiagram
    participant MS as Any MetaServer
    participant DB as Metastore
    participant CS as ChunkServers
    MS->>DB: Recheck expired owner and committed active group
    MS->>DB: Persist freeze operation ID and per-slot work atomically
    loop As physical receipts arrive
        MS->>CS: Freeze exact disk and UID with writer epoch and freeze operation ID
        CS-->>MS: Journal sequence, stable length, health, readable extent
        MS->>DB: Record the observation under the current claim
    end
    opt Nonempty common redo stream
        MS->>CS: Read frozen data and redo equations at the selected cut
        MS->>MS: Verify the reconstructed tail digest outside the transaction
    end
    alt Sufficient evidence
        MS->>DB: Publish EOF, release writer and enqueue final seals atomically
        MS->>CS: Seal each unit at its decided end using the freeze token
    else Unavailable or conflicting evidence
        MS->>DB: Retain the old view and schedule a retry
    end
```

A writer with an unpublished Prepare/Commit candidate and no active Group or private grants can release its lease immediately. Its candidate enters the reclamation queue. An SDK with private grants can already have acknowledged bytes before publication. MS adopts the staged prefix and then fences its private grants in order. A physical worker claims a bounded batch of ready units, runs RPCs outside the transaction and checks each claim generation on report. If a coordinator dies after Freeze, its successor uses the same physical token. Failures use capped, jittered backoff, with no overall recovery expiry. Membership heartbeats and discovery continue while this worker waits for storage. A confirmed empty frozen instance receives Seal at zero before Delete. A planned instance with no verified UID remains pending for reconciliation. [Work execution](../../src/metaserver/background/physical_executor.cc) · [Finalization](../../src/metaserver/lifecycle.cc)

For an unused private UAW Group with no confirmed bytes, MS requires at least D empty formal slots. For the partial-stripe path it also requires an empty D0 and one empty redo stream, or an empty observation from every configured redo stream. An empty vote comes from a matching healthy frozen instance at EOF zero or a tagged lookup that found no matching local instance. A timeout supplies no vote. Any observed payload sends the Group through the regular data and redo recovery path. Once the first unused Group is proven empty, MS can retire the remaining reservations and release the writer. [Frozen quorum](../../src/metaserver/frozen_quorum.cc) · [Private grant recovery](../../src/metaserver/private_groups.cc)

MS evaluates each receipt against the original placement, UID, epoch and freeze operation. The last accepted Checkin sets a lower bound. The read map, EOF, writer release and final seal decisions become visible in the same transaction. Existing readers can keep reading their published prefix during recovery. A successor creates a fresh group at the adopted offset. Already isolated slots retain their direct-inspection backoff when MS schedules the freeze. A matching durable Freeze receipt survives retry backoff. A successful direct inspection can restore its vote immediately, including after an MS restart.

| Layout | Evidence for takeover |
| --- | --- |
| Replica with N copies | A strict majority of the original N must agree on EOF. Multiple copies compare SHA-256 over the suffix after Checkin. Any slot can supply the winning evidence. Only agreeing copies enter the initial read route. |
| EC AW with D data rows | At least D distinct frozen formal rows must cover each adopted whole stripe. The D-th largest complete packet count gives the recoverable prefix. |
| EC UAW | Whole stripes use the same formal-row rule. A partial stripe also needs a bound redo record and enough independent data and redo equations. An MS worker reads a bounded window from each selected redo, reconstructs the logical tail, verifies its SHA-256, and publishes only matching routes. Unwritten rows in the partial stripe are known zeros. If every redo is unavailable, a frozen first data row ending exactly at the complete-stripe boundary can exclude a subsequent acknowledged partial stripe. |

An unconfirmed suffix can survive when the same evidence proves it readable. Insufficient evidence keeps the acquisition pending. Until a successor takes ownership, an excluded unit can rejoin the sealed historical group by consuming the original freeze token and final seal. Replicas verify the adopted suffix, partial EC data rows verify their fragment, and redo units verify the versioned window and parity equation. Granting the next writer epoch atomically retires bindings still excluded from that decision. Their late receipts lose authority. On return, cleanup inspects and deletes the old UID. Healthy certified copies remain readable and a new writer appends to a fresh group. A replacement from repair follows the existing conditional installation protocol. Recovery tasks, hashes and rechecks run on the maintenance path. [Quorum policy](../../src/metaserver/frozen_quorum.cc) · [UAW verification](../../src/metaserver/tail_verification.cc) · [Finalization](../../src/metaserver/chunk_control.cc)

## UAW layout version 2

UAW is enabled by default. The Blob's persisted geometry determines the roles, packet size, Reed–Solomon rows and receipt boundaries for subsequent groups. A group has `k` data units, `m` parity units and `m` redo units. Its plan binds each slot to a disk and a physical Chunk ID. Completing a stripe retires its logical redo window. The physical redo streams continue from their own EOF. A sealed unaligned group retains the redo window of its adopted tail. Successful normal appends use direct I/O. Durable physical Seal receipts are collected separately. A candidate can either use the existing durable-tail-transfer protocol or start empty at the exact end of a retained sealed predecessor. The SDK uses the latter when switching groups. [Validation and publication](../../src/metaserver/groups.cc) · [Redo format](../../src/protocol/uaw_redo.h)

The per-stream recovery window follows the group's geometry. With stripe size `S`, fragment size `F`, redo count `m` and trailer size `T`, its byte limit is `min(S + ceil(S / 4096) * T, 2 * F + T + floor(2 MiB / m))`. For 8+3 with 64 KiB fragments this is 539,520 bytes. The SDK snapshots when another delta would exceed the limit or cross a fragment. Physical redo capacity still limits the stream and can trigger group rotation. The writer, reader, MS and repair client use the same policy. Upgrade these components together. The MS data RPC uses the version declared by `MetaIoWire` in the [wire header](../../src/protocol/meta_io.h). UAW plans require layout 2. [Redo window policy](../../src/protocol/uaw_redo.h)

With a metadata provider and Photon enabled, the release includes `kytestore_metaserver`. Configure the cluster's Coordinator seeds and the same database that Coordinator uses. Both `schema apply` and `serve` accept `--config metaserver.yml` and per-option command-line overrides. [Startup configuration](service-discovery.md)

[MS record format 23](../../src/metaserver/record_format.h) stores TCP and RDMA ports in data routes. It also persists the size hint, remaining numeric ID range, ordered writer grants, absolute staged EOF, and the creation evidence needed to inspect a private Group after owner loss. Group-local decision counters, repair authorities and the claim state of each physical ticket, the cluster creation key and the disk inventory cursor also use this format.

MetaServer requires schema 36 on PostgreSQL. For an empty catalog, `schema apply` installs the creation procedure and verifies its identity, body, invoker settings and the physical tables before publishing the version. Repeating the command verifies that same format. A different version or populated unversioned catalog is rejected. PostgreSQL stores binary keys and row envelopes in logged tables. The optional MySQL backend uses schema 33 with InnoDB and needs at least 8 KiB pages with the DYNAMIC row format to index a 1024-byte Blob name. Deploy matching SDK and MS wire versions for either window setting. [Schema definition](../../src/metaserver/sql/store.cc) · [Wire format](../../src/protocol/meta_io.h)

```sh
kytestore_metaserver schema apply --coordinator-endpoints=127.0.0.1:9700
kytestore_metaserver serve --coordinator-endpoints=127.0.0.1:9700 --port=9800
```

A disk resolves its sealed repair topology through the network host, including physical UIDs, slot roles, geometry, protected tail and discard revision. Before a whole-unit journal switch, it registers a durable installation observation in MS. The standalone worker verifies the healthy installed instance and its sealed extent on the bound disk, then publishes the replacement UID transactionally. A separate MS worker queries disk directories to reconcile retired private Creates. [Standalone host](../../tools/metaserver.cc) · [Physical work](../../src/metaserver/chunk_control.cc)

## Metadata garbage collection and deletion audit

PostgreSQL stores durable background work in three tables. The MS business decision and the jobs it creates share one transaction. The SDK can finish Close as soon as MS confirms that decision.

| Table | Work item and lookup |
|---|---|
| `ms_task_chunk_lifecycle` | One ticket per physical action. Receipts locate it by cluster and ticket ID. A partial index covers pending jobs and lease expiries. An owner index covers all tickets for a Blob and Group, including completed tickets awaiting collection. |
| `ms_task_catalog_maintenance` | One job per active Session expiry, released Blob prefix or detached Group. The natural key coalesces repeated requests. Each transaction advances one bounded page and commits the resulting physical work. |
| `ms_task_gc` | One candidate per cluster, object type and object ID. Its due time and Group cursor or closed Session renewal hint survive restarts. Rescheduling moves that same row. |

Closing the last write handle or explicitly closing an ownerless Session moves its expiry ticket directly to GC in
the Close transaction. The Session becomes inactive at commit. Its body and last renewal sequence remain available
until the original grant expires. Closing one of several handles leaves the shared Session live. Closing an entire
Session that still owns Blobs queues immediate writer fencing through catalog maintenance. The same fencing path
repairs abandoned leases. [Session transitions](../../src/metaserver/service.cc) · [Writer Close](../../src/metaserver/lifecycle.cc)

For each Session in a due page, PostgreSQL looks up its exact ticket and encoded Session body and
checks the first key in its Blob-owner range. A live owner, a different body or a locked row leaves
the Session available for rechecking. The same statement removes the locked bodies and tickets and
checks both deletion counts. A rollback preserves both rows. If the commit reply is lost, the next
scan observes the durable result. [Session collection](../../src/metaserver/sql/session_gc.cc)

The [range GC manager](../../src/metaserver/gc/manager.cc) can use spare capacity within one prefix retirement transaction to retire Groups from several small Blobs. It examines at most four markers and takes at most four mapped Groups in total. It advances the cursor after the last marker visited and publishes progress only after commit. A separate bounded pass handles detached suffixes.

The [GC worker](../../src/metaserver/metaserver.cc) schedules range reclamation and catalog collection independently. No foreground range change wakes it. Accepted CS heartbeats report the percentage of free disk units. The [pressure policy](../../src/metaserver/gc/policy.h) uses the lowest reported free percentage over 30 seconds. With the default interval, GC checks for new work every 10 seconds above 30% free, every 6 seconds at 21–30%, every 3 seconds at 11–20%, and once per second at 10% or below. A shorter configured interval takes precedence. Old observations expire. Deadline checks read memory only. A successful range sweep with work can continue its backlog in bounded slices after at least 5 ms, yielding for one second under foreground pressure. An unsuccessful sweep retains its cursors and backs off for one second. Session expiry and offline disk processing run independently.

After removing the final membership anchor of a deleted Blob, the collector schedules that parent again in the same transaction. The Blob sweep still rechecks every dependency and owner. A duplicate hint or a candidate that outlives its object is safe to consume.

A retired Group keeps a catalog membership anchor until GC has checked its mappings and outstanding physical obligations. Within each bounded page, GC retires all parked creation probes covered by a completed inventory that started after their handoff. It commits their ticket removals and slot revisions together. A disk without covering evidence keeps its decision. Back up the three tables together with the catalog, allocator and schema metadata. [Physical storage](../../src/metaserver/sql/physical_tasks.cc) · [Catalog and GC storage](../../src/metaserver/sql/catalog_tasks.cc)

| Setting or limit | Behavior |
|---|---|
| `--metadata-gc-interval-seconds=10` | Idle and persistent-error interval in seconds, configurable at startup from 1 through 86400. Busy or timed-out GC retries after one second. A successful Session batch schedules a short follow-up. |
| Foreground isolation | One maintenance SQL connection per participating MS, shared with catalog expiry and reclamation. Discovery locks the coordinator lease. PostgreSQL can collect expired, ownerless Sessions on that connection at READ COMMITTED. The immutable closed body must match the cluster, key, expiry, renewal sequence and checksum. Blob and Group dependency checks use separate serializable transactions. Contended rows yield to foreground work. A saturated local foreground connection pool makes GC yield. |
| Scheduling | One five-second lease per cluster. The due index supplies up to 256 candidates. Eligible closed Sessions share one PostgreSQL transaction. The remaining candidates receive individual checks, up to 32 per slice and eight tickets per Group. The worker yields between individual checks after 20 ms. A ticket walk yields after about 256 KiB of decoded bodies at record boundaries. With a backlog and spare foreground connections, a slice rests for its elapsed duration or 5 ms, whichever is longer. A saturated pool or a contended record extends the rest to nine times the elapsed duration with a 50 ms floor. A single large record or lock wait can exceed the slice target. |
| Dependencies | Final unlink or delete schedules the old Blob ID. Final physical receipts, detached mappings, private placements, completed work and closed writer sessions have separate owners. A blocked object is rechecked after 60 seconds. An unreachable UID or unresolved creation tag preserves its own evidence. After either truncate operation a live Blob can release retired groups. A CS deletion receipt acknowledges the durable deletion decision for the physical instance. The CS maintainer returns its storage blocks to the disk independently. |
| Replay | Mutation receipts, reserved ID ranges, authority revisions and disk registrations survive collection. Replaying the original Create returns its original ID, including after name reuse. A new report for a collected ticket or a new Close for a collected session can return NotFound. |

After a confirmed commit and release of the database connection, MS writes each actual row erasure to its ordinary INFO log as `event=metadata_removed`. Final unlink also emits `event=blob_logically_deleted`. Each line includes the cluster, wall-clock time in microseconds, trace ID, key family and coordinates, reason, and available Blob, Group, task, revision and physical identities. The suffix is hex encoded to preserve arbitrary name bytes. For long suffixes, join `key_part` fragments by the emitting MS process and `key_id`.

A rollback, a discarded savepoint or an absent key emits no removal. Loss of the commit acknowledgement or a crash between commit and logging can leave a gap. The database stores replay decisions, physical work and Seal evidence. Log retention and collection use the normal MS process log pipeline. [Commit boundary](../../src/metaserver/sql/store.cc) · [Log format](../../src/metaserver/metadata_audit.cc)

The `kytestore_metaserver metrics` command reports candidate outcomes, GC errors, elapsed time and the oldest sampled due age. The collector also emits rate-limited progress summaries. [Collector](../../src/metaserver/metadata_gc.cc) · Historical GC measurements (historical, `v2.0.2:docs/benchmarks/metaserver.md#schema11-gc`)
