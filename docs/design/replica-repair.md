# Chunk replica repair

The maintainer selects a damaged local replica with a seal decision and requests one snapshot containing the target geometry, source topology and complete discard list. A cluster-connected disk discovers MS through Coordinator and requests the sealed group by local Chunk ID, node and disk. Standalone tests can supply the same contract through an explicit mock. An internal caller can also submit `InternalChunkClient::Repair` with the logical Chunk ID, a repair kind and, for page repair, a page range. [Client entry points](../../src/client/internal_chunk_client.h) · [Repair and topology interfaces](../../src/client/repair_client.h)

| Repair kind | When it applies | Publication |
|---|---|---|
| `Pages` | The local replica is Sealed and BrokenReadOnly, its only recorded damage is page CRC failure, and its EOF matches the authoritative sealed source. The interval starting at zero-based `first_page` with positive `page_count` must fit within one recorded damaged range and avoid authoritative discards. | Rewrites the selected pages in place and retains the local UID. Each verified repair retires precisely that interval. The last range requires verification of every retained page and the footer before health returns to Healthy. |
| `MissingTail` | The only recorded damage is a missing suffix, the seal decision requires a longer Chunk, and the existing prefix is readable. | Uses the adjacent page's write sequence, checks any shared boundary-page prefix against the source, and verifies the written suffix and footer. Earlier prefix pages retain their usual read-time CRC checks. |
| `WholeChunk` | A damaged target is locally Sealed or has a durable client seal decision and needs full reconstruction. | Builds a new local instance, validates it, journals the switch and retires the old storage. An eligible old instance can continue serving reads before publication. |
| `InstallReplica` | The target logical ID is absent and topology describes a sealed replica to install. | Reserves the ID and metadata capacity, builds and verifies the new instance, then publishes it. |

An unavailable topology defers repair. A successful snapshot with an empty discard list permits the maintainer to select page or missing-tail repair from the local damage. Any nonempty list selects whole replacement for an automatic repair, even when the damage and discarded pages are disjoint. The replacement skips those pages on all donors, verifies their zero contents in the new instance, and rechecks the full list before publication. Explicit page repair returns `Conflict` for overlaps and leaves disjoint abandoned pages as they were. [Maintenance selection and verification](../../src/chunkserver/chunk_repair.cc)

If a retained boundary page fails local validation during missing-tail repair, the target journals its page index alongside the missing-suffix reason and returns the validation error. If a valid shared page disagrees with the source, it records an unknown damage range. In either case the next maintenance pass selects whole replacement, including after a restart. Donor read failures follow the source retry policy. [Boundary checks](../../src/chunkserver/chunk_repair.cc) · [SPDK AIO regression](../../tests/chaos/replica_faults.py)

Structural checks during in-place repair also update the local damage record. A missing physical object or invalid identity makes the instance unavailable. A damaged footer on an identifiable object permits CRC-checked reads. Both findings select whole replacement on the next pass. A failure inspecting a private replacement leaves the published instance in its prior state. [Repair verification](../../src/chunkserver/chunk_repair.cc)

Ordinary reads and scrubs use local data. A discarded all-zero interior page fails its Read and the scrubber skips it. ChunkServer keeps no local Trim list in Chunk Meta, its journal or its checkpoint, and runs no periodic Trim reconciliation. [Read path](../../src/chunkserver/local_chunk.cc) · [Scrub](../../src/chunkserver/chunk_scrubber.cc)

The repair topology supplies each source's node ID, disk ID and an address hint. The internal Client verifies the node and disk before it opens a source read view. A stale address can be refreshed through the supplied Coordinator client. Losing an open connection ends its pinned view. A subsequent repair attempt opens and validates a new one. [Topology contract](../../src/client/repair_client.h) · [Source connection](../../src/client/replica_client.cc)

The target checks its sealed revision, physical extent, creation UID and capacity. MS supplies the redundancy layout. For replication, MS returns eligible sealed copies other than the target. The target needs one healthy donor. A single-copy Blob has no remote source for this repair. An EC target can recover a formal unit from D independent formal rows. A partial UAW data unit additionally uses the selected data and redo windows, validates the entire tail digest, and retains only its own suffix. Each donor read binds its own UID and verified immutable view. The local Chunk journal and page writer consume a stream of verified bytes. [Distributed source selection](../../src/client/repair_sources.cc) · [Local publication](../../src/chunkserver/chunk_repair.cc)

A whole replacement registers an installation watch with MS after staging and verification and before the local journal switch. The watch is conditional on disk, previous UID, seal, placement and trim revision. MS polls for a healthy installed instance and updates the read map after checking the receipt. A crash after the local switch leaves recoverable work in MS. A missing nonempty historical redo stream currently needs a verified copy of that same unit. EC repairs with authoritative logical discards await per-unit range translation. In both cases repair stays pending. [MS authority](../../src/metaserver/replicas.cc) · [Disk adapter](../../src/client/meta_repair_topology.cc)

### Retrying a repair

Foreground PRead and the sealed repair client share physical-slot eligibility rules and the EC decoder. Each repair round rotates the initial order of equivalent donors, pins their views and uses the process repair bandwidth budget. Only MS authorizes replacement. Local Chunk I/O validates the local UID, range and CRC. [Repair donor client](../../src/client/meta_repair_topology.cc) · [Source selection](../../src/client/repair_sources.cc)

A failed donor open can fall through to another candidate immediately. If an opened donor stops serving data, or a retryable target transfer or readback fails, the target makes up to three attempts by default with the current candidates. Set `repair-source-attempts` to 1–8 at startup or online. The value includes the first attempt and takes effect at the start of each source round. Each attempt opens fresh views and repeats the requested repair range. After exhausting the configured attempts the target queries the topology provider again. Revision, length, seal time, target profile and discarded ranges must still match. [Retry policy and selection](../../src/chunkserver/chunk_repair.cc)

For replicated data, the target selects another replica. For EC it can switch from a same-shard mirror to D distinct formal source indices, or replace a failing member of the decoding set. A donor error excludes that replica for the rest of the job. When only the set is implicated, the target rotates one member and keeps the other shards eligible. EC reconstruction starts again with the new decoding matrix. All attempts share the process repair bandwidth budget. [Repair options](../../src/service/chunkserver_options.h) · [Source reselection tests](../../tests/ut/chunkserver/storage/chunk_repair_test.cc)

One job tries up to nine rounds of candidates. It can finish earlier when no alternative supplies the sealed data. Whole replacement and installation reuse one private staging object throughout the job. Each publication requires local readback and a fresh check of the authoritative decision. A changed target, an uncertain local journal outcome, shutdown or the caller's deadline ends the attempt. The maintainer can revisit an eligible damaged Chunk on a later sweep. For an MS-assigned missing unit, the durable MS worker resubmits after interruption. The target maintains one owner-local installation slot and wakes its existing repair task, including with periodic scrub disabled. The scheduling reply acknowledges admission. Publication requires the installed local UID and verified seal. [Repair and publication](../../src/chunkserver/chunk_repair.cc)

For explicit page repair, the target checks the local damage record before contacting a source. A request that includes a healthy page returns `Conflict`. Repairing the middle of a range retains the two damaged edges. If the split would exceed the eight-range metadata budget, the operation returns `MetadataLimitExceeded` before IO. A caller can repair from either edge in that case. [Damage ranges](../../src/chunkserver/chunk_types.h)

The target takes replacement bytes from pinned sources, generates the target page headers and CRCs, synchronizes storage, then compares the readback checksum with the source payload checksum. In-place page repair also rechecks the local instance and damage record before each write batch. Each repair kind rechecks the local target and the authoritative topology before journaling publication. The receipt contains `verified_bytes`, the local `unique_id` and `published`. For `Pages`, a successful partial repair reports `published=false` while damage remains. [Repair implementation](../../src/chunkserver/chunk_repair.cc) · [Mirror and EC tests](../../tests/ut/chunkserver/storage/chunk_repair_test.cc)

The single-node Chunk SDK writes through Append with the cached local instance UID and a required expected offset. Internal clients request repairs by logical ID, repair kind and range. The target selects the sources and writes the pages. [Chunk SDK](../../src/client/include/kytestore/chunk_sdk.h) · [Internal Client](../../src/client/internal_chunk_client.h)

### Repairing a sealed local replica

```mermaid
sequenceDiagram
    participant M as Maintainer or internal caller
    participant T as Target ChunkServer
    participant A as Authoritative topology client
    participant S as Source ChunkServers
    participant D as Target disk
    M->>T: Select repair kind and damaged range
    T->>A: Read seal decision, topology and discarded ranges
    A-->>T: Versioned repair plan
    T->>S: Pin source views and read required ranges
    S-->>T: Verified source bytes
    alt Page repair
        T->>D: Rewrite and verify selected damaged pages
    else Whole replacement or installation
        T->>D: Build and verify a private instance
    end
    T->>A: Recheck the decision before publication
    T->>D: Journal the verified local result
    T-->>M: Repair receipt with UID, verified bytes and publication status
```

A failed or superseded attempt requires fresh evidence before the target can publish it.

## From a failed read to a sealed repair

1. A foreground Read or a scrub that detects a data-page CRC failure records the zero-based page range and marks the Unsealed instance BrokenReadOnly. The failing Read returns `CrcFailed` without payload. Other readable pages are still checked on each Read. Append returns `ChunkBroken`.
2. The client reconciles the replicas and calls Seal with its chosen final length, revision, seal time and local UID. Until that decision is durable, automatic repair skips the damaged Unsealed instance and an explicit repair request returns `Conflict`. A sealed source in the topology alone cannot authorize replacement.
3. Seal returns `SealNeedsRepair` when the decision is durable and the selected data still needs repair. A missing or damaged footer can leave the local phase Unsealed or Frozen during this interval. A freeze on its own supplies no final size for repair. The repairer checks the topology against the recorded length, revision and time before installing a healthy Sealed instance. A physically Sealed replica with only recorded page damage can be repaired in place. [Damage and Seal](../../src/chunkserver/local_chunk.cc) · [Repair eligibility and publication](../../src/chunkserver/chunk_repair.cc)

A donor opens a pinned read view only for a healthy Sealed instance with a positive revision. Opening a healthy Writable instance returns `Conflict` before acquiring a pin. Subsequent reads validate the pinned instance, range and page CRCs. [Source view](../../src/chunkserver/local_chunk.cc)

## Maintenance scheduling and resource limits

An automatic repair has no overall time limit. It can spend multiple bandwidth windows receiving, writing and verifying the same replica. Shutdown wakes bandwidth waiters. Each topology lookup and donor RPC has its own deadline. Local data I/O gets a fresh queue-admission deadline from `recovery-io-timeout-us` for each batch; submitted device I/O retains its buffers until completion. Explicit Repair RPCs additionally honor the caller's end-to-end `timeout_us`, which defaults to 300 seconds. [Repair execution](../../src/chunkserver/chunk_repair.cc) · [Donor client](../../src/client/replica_client.cc)

The maintainer's timer wakes the scrubber's own coroutine on the disk owner. Each healthy-scan tick checks the header or a bounded batch of data pages. The defaults are one tick every 10 ms and up to eight 4 KiB pages per batch. This allows at most about 3.1 MiB/s of healthy data-page scanning before scheduling and header checks. `scrub-interval-us`, `scrub-pages` and `repair-io-mib-per-second` can be changed at runtime. A zero scrub interval pauses the sweep. GetInfo, foreground QPS and occupied SDK request slots do not suspend the timer. Concurrent changes to the same instance are checked before publishing damage. [Host scheduling](../../src/service/chunkserver_host.cc) · [Scrubber](../../src/chunkserver/chunk_scrubber.cc)

Each ChunkServer admits ordinary Read and Append independently. All SDKs addressing that process share the per-direction limits. Foreground EC reconstruction consumes Read credits on each source contacted.

| Dynamic CS setting | Default | Unit |
|---|---:|---|
| `max-read-qps` / `max-write-qps` | 500,000 / 200,000 | Read / Append requests per second |
| `read-mib-per-second` | 0 (unlimited) | Requested logical MiB read per second |
| `write-mib-per-second` | 0 (unlimited) | Logical MiB submitted per second |
| `max-control-qps` | 200,000 | Other foreground RPCs per second |

Foreground reads and appends have no byte-rate cap by default. The QPS, in-flight request and memory limits still apply. Set a positive MiB/s value at startup or through the runtime configuration to cap either direction independently. Set the corresponding value to `0` or `-1` to remove that cap. Previously configured positive limits remain in effect.

When a rate limit is exhausted, the CS returns `Busy` before execution. Rejected calls consume no credits. Admitted requests consume credits even if execution fails. Each enabled byte bucket holds one millisecond of credit. One indivisible request larger than that burst may use a full bucket and must repay its bytes over time. Use the per-operation `kytestore_chunkserver_foreground_throttled_total` counter with `limit="qps"` or `limit="bandwidth"` to identify the cause. Older configurations using `max-qps` must select explicit per-direction and control limits. [Admission](../../src/service/admission.cc) · [Configuration loader](../../src/service/chunkserver_config.cc)

The source and target use a separate maintenance admission path for repair control RPCs and reads through a pinned source view. Ordinary internal reads and writes use foreground admission. Source reads have a 64 MiB aggregate in-flight logical byte limit per process. Excess demand receives `Busy` and can retry on the same connection. Each target disk runs one repair at a time. The process bandwidth budget defaults to 128 MiB/s and accounts for scrub, donor reads and sends, and target transfer, write and verification. The CPU, physical IO queue, DMA pool and listener connection limit are shared. [RPC admission](../../src/transport/photon_chunk_server.cc) · [Bandwidth accounting](../../src/chunkserver/repair_bandwidth.cc)

Prometheus exposes scan progress with `scrub_pages_total` and `scrub_passes_total`, and repair outcomes with `scrub_repair_attempts_total` and `scrub_repair_completed_total`. `scrub_deferred_total` counts healthy-scan steps deferred by the maintenance bandwidth budget. The `repair_rpc` queue reports in-flight calls, logical read bytes and oldest age. `repair_read_budget_rejections_total` counts donor read budget rejections. These series use the `kytestore_chunkserver_` prefix. [Metrics encoder](../../src/service/metrics_encoder.cc)

`replica_repair_retries_total` counts additional transfer attempts inside a repair job. `replica_repair_source_reselections_total` counts successful selections of alternate candidates after a topology refresh. Both use the same prefix and the `kind` label. The `repair_source_reselect` log records the Chunk, revision, round, remaining candidates and previous failure. [Metrics encoder](../../src/service/metrics_encoder.cc)
