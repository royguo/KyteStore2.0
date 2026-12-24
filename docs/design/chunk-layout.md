# Chunk disk layout

Format version 8 uses 4,096-byte pages and little-endian fields. Each spdk blob reserves physical page 0 for the lifetime of a Chunk. Its header contains the `KYTECHNK` magic, layout version, preallocation flag, logical Chunk ID, local 64-bit `unique_id`, creation time in microseconds, capacity, replica type, EC shard index and an optional 64-bit creation tag at bytes 52–59. The tag is an opaque value supplied at Create. The disk still generates the local instance UID. The replica type and shard index are opaque diagnostic hints. Placement and repair policy come from MS. The final four bytes contain a CRC32C over the preceding 4,092 bytes. [Chunk header codec](../../src/protocol/chunk_header.h)

## Logical disk partitions

The [disk layout](../../src/service/partition/layout.cc) stores a checksummed `partitions.v1` table under the locked metadata directory. It binds the disk identity, image length, hash version and partition identities. A legacy single-store disk keeps its original layout. A partitioned disk uses `device.img` for partition zero and sparse `device.img.part-N` files for the rest. Each image has its own SPDK Blobstore and matching `part-N` metadata directory. All partitions share the same physical filesystem and disk write watermark. A missing, swapped or damaged member prevents registration.

The [TCP bind](../../src/protocol/rtc_route.h) returns the persistent partition count and current worker count. For a Chunk ID, the SDK computes `partition = hash64(id) % partition_count` and `worker = partition % rtc_workers`. The first listener transfers each additional connection to its owner once. Create, read, append, seal, repair and delete stay on that RTC. Batch Seal splits by worker and restores the original acknowledgement positions. Inventory interleaves local directory slots with a fresh cursor incarnation after every restart.

Each [RTC](../../src/service/partition/runtime.cc) owns a Photon event loop, SPDK thread, poller and bounded DMA pools. Each assigned partition owns its I/O channel, Chunk directory, journal and checkpoint history. Lifecycle records use direct, data-synchronous AIO. Recovery completes on all workers before registration. A restart can change RTC assignments without moving any data or rewriting the table.

## Data pages

Logical data page 0 starts at physical page 1. Each data page holds up to 4,082 user bytes.

| Byte range | Field | Meaning |
|---|---|---|
| `[0, 4)` | `crc32c` | Binds the page contents to the format version, logical Chunk ID, local instance and logical page index |
| `[4, 6)` | `used` | Number of valid user bytes, from 1 through 4,082 |
| `[6, 14)` | `write_seq_sn` | Nonzero 64-bit write sequence |
| `[14, 4096)` | `payload` | User data followed by zero padding |

```text
page_index       = user_offset / 4082
blob_byte_offset = (1 + page_index) * 4096 + 14 + user_offset % 4082
page_crc32c      = CRC32C(LE64(8) || LE64(chunk_id) || LE64(unique_id)
                          || LE64(page_index) || page[4:4096])
```

Division in the address calculation is integer division. The default 64 MiB logical Chunk capacity requires 16,441 data pages. With one header page, one footer page and 1 MiB allocation clusters, a full preallocated spdk blob occupies 65 MiB. [Page codec and capacity calculation](../../src/protocol/chunk_format.h)

For a standalone CS Create without an explicit capacity, `--spdk-chunk-mib=0` selects the 64 MiB logical default. A positive value specifies the physical reservation size, from which CS derives the usable payload after format overhead. MS defaults each data, parity and redo unit to 64 MiB of logical capacity and can override the data and redo budgets independently with `--unit-capacity-bytes` and `--redo-capacity-bytes`. Already created Chunks retain the capacity in their header. [CS configuration](../../src/service/chunkserver_config.cc) · [MS group allocation](../../src/metaserver/groups.cc)

## Write sequence and disk identity

Each nonempty Append assigns one disk-local sequence to all pages it writes, including a rewritten tail. Writes to other Chunks can leave gaps between successive values. In-place repair uses the nearest preceding trustworthy page's sequence, or the following page's sequence when the preceding one is absent. It skips known damage and empty discarded pages. A CRC-valid neighboring page on a replica that missed Trim still constrains the local write order. With neither neighbor available it allocates a fresh sequence. Conflicting neighbor sequences stop repair. [Append](../../src/chunkserver/local_chunk.cc) · [Repair sequence selection](../../src/chunkserver/chunk_repair.cc)

The RPC receiver places Append payload bytes into their final DMA page slots. An unaligned Append copies the published prefix of its first page before recomputing that page's CRC. When an Append extends the same cached tail page, cache maintenance copies the header and newly added suffix. A Read that includes a cached tail pins that immutable page until the TCP send finishes. Only the historical pages need request DMA. A concurrent Append can replace the cached page, and pinned versions still count against the tail cache capacity until their last reader releases them. [Read and Append buffers](../../src/chunkserver/local_chunk.cc) · [Shared page representation](../../src/chunkserver/chunk_types.h)

At mount, the first available number is the greatest of 1, the startup Unix time in nanoseconds and the previous persistent high-water mark plus one. The disk reserves up to `2^40` numbers at a time and persists the upper bound before serving them. The owner then advances the counter in memory. A restart skips the unused portion of the previous reservation. Sequence exhaustion returns `NoSpace`. [Sequence allocation](../../src/chunkserver/local_chunk.h) · [Range reservation](../../src/chunkserver/local_chunk.cc)

The disk identity record starts with `KYTE-DISK-2\n` and stores the disk ID, owner node ID, reserved sequence upper bound and checksum. The ChunkServer publishes the metadata directory’s `disk.conf` by syncing a temporary file, renaming it and syncing the directory. SPDK uses the Blobstore type `KyteChunkV7` and persists the identity record on its super spdk blob. [Identity format](../../src/protocol/metadata_format.h) · [Metadata directory](../../src/service/store_identity.cc) · [SPDK backend](../../src/chunkserver/spdk_chunk.cc)

## Seal and restart

The footer records the footer magic, layout version, logical Chunk ID, sealed length, seal time, local instance ID and a CRC32C. Sealed recovery checks the permanent header and footer. Data reads verify the requested pages. [Footer codec](../../src/protocol/chunk_format.h)

```mermaid
sequenceDiagram
    participant CS as ChunkServer at startup
    participant Meta as Local metadata
    participant Disk as spdk blob
    CS->>Meta: Load the chunk meta checkpoint and replay the operation journal
    Meta-->>CS: Known Chunks, identities, states and length hints
    loop Known Chunks, with bounded parallel I/O
        CS->>Disk: Open the mapped instance and validate its header
        alt Sealed
            CS->>Disk: Verify the footer against the journaled seal
        else Frozen
            CS->>Disk: Verify the mapped identity and addressable extent
            CS->>CS: Preserve the journaled EOF and writer freeze identity
        else Writable
            CS->>Disk: Check for a seal and scan data pages from the recovery boundary
        end
        alt Inspection succeeds
            CS->>CS: Publish the recovered state and readable end
        else Local I/O still fails after bounded retries
            CS->>CS: Record the affected Chunk and continue startup
        end
    end
```

After loading the disk identity, physical mappings, chunk meta checkpoint and operation journal, startup inspects known Chunks in parallel on the disk owner. `--recovery-io-timeout-us` sets the time allowed for one recovery IO stage and defaults to 5,000,000 µs. Opening a mapped spdk blob, reading the Chunk header, probing the footer and reading each Writable scan batch have independent waits. A successful batch renews the deadline for the next batch. A completed local IO error can be retried up to two times. A read still owned by the device retains its fiber, DMA, handle and IO credit. Retries observe that pending operation. A late completion releases its resources and cannot publish a new state. [Recovery supervisor](../../src/chunkserver/chunk_recovery.cc) · [SPDK inspection](../../src/chunkserver/spdk_chunk.cc)

When local inspection exhausts its attempts, the CS logs the UID and stage, records BrokenReadOnly and continues startup. An interrupted Writable scan exposes its verified prefix through `readable_end`. Reads past that point return ReadPastEnd. A sealed replica retains its journaled size and verifies the page CRC on each read. If the header was unreadable, serving bytes also requires confirming the replica identity. A five-second maintainer recheck can reopen a replica isolated for a transient storage error after completing its inspection and storage barrier. A confirmed checksum or footer failure retains its specific damage evidence for repair. If all device slots remain busy, the RPC endpoint can serve metadata while data IO needs a free slot. Failures mounting the disk or replaying the authoritative journal are disk-level startup failures. [Read bounds and recheck](../../src/chunkserver/local_chunk.cc)

Writable recovery starts at the last data page indicated by the checkpoint EOF hint and includes its predecessor when available. It scans forward, checking page identity, CRC, used length and nondecreasing write sequence. A zero page or a valid short page ends the scan. A damaged page or a sequence decrease marks the replica read-only. A decrease also bounds readable data at the start of the out-of-order page. Recovery establishes an observed prefix, which may include only part of an interrupted Append. [Recovery scanner](../../src/chunkserver/chunk_recovery.h) · [Recovery publication](../../src/chunkserver/chunk_recovery.cc)

For example, if a zero page follows A and precedes an old page C, recovery stops after A. If a later Append fills the gap with a full page X and the next scan reaches C, a decrease from X to C reveals the stale suffix. A CRC-valid sequence that remains ordered can require comparison with another replica to establish its history. [SPDK AIO restart tests](../../tests/chaos/aio.py)

## Freezing a physical Chunk

A controller can freeze one physical instance before choosing its final size. The target consists of the bound node and disk, the Chunk ID and the local UID. The first freeze records the controller-supplied writer epoch and freeze operation ID. A frozen instance remains readable up to its local readable end and stays closed to ordinary writes across restart. Replica health is independent of this lifecycle phase. The local EOF is measured in bytes of this unit. Combining observations from data, parity and redo units into a Blob EOF belongs to the controller.

```mermaid
sequenceDiagram
    participant Controller
    participant CS as ChunkServer
    participant Disk as Local storage
    Controller->>CS: FreezeChunk(uid, writer_epoch, freeze_operation_id)
    CS->>CS: Reject queued writers and drain the executing mutation
    CS->>Disk: Persist Frozen, local EOF and freeze identity in the operation journal
    alt Local tail is settled
        CS-->>Controller: Local EOF, readable end, health and journal sequence
    else An earlier Append has an unverified suffix
        CS-->>Controller: OutcomeUnknown, stable observation withheld
    end
    Controller->>CS: SealChunk(uid, same freeze identity, size, revision, time)
    CS->>Disk: Persist the final decision
    alt Local prefix covers the chosen size and is healthy
        CS->>Disk: Write and flush the final footer, then journal Sealed
        CS-->>Controller: OK
    else The replica needs repair
        CS-->>Controller: SealNeedsRepair and observed local EOF
    end
```

The ordinary close path can seal a Writable instance directly. Freezing a settled local tail adds one lifecycle journal record. It leaves the data pages and footer untouched. A repeat with the same identity observes the existing freeze. A different freeze operation ID or writer epoch conflicts. An executing device request retains its IO resources until completion. A freeze that expires waiting for that request supplies no evidence. If the final decision was persisted before the process stopped, the maintainer resumes that exact decision. [Local transitions](../../src/chunkserver/local_chunk.cc) · [Crash and restart tests](../../tests/ut/chunkserver/spdk/spdk_recovery_test.cc)

## Deletion and disk space

A Frozen Chunk rejects Delete while writer recovery owns its final size. If the matching Seal
decision is durable and the Chunk needs repair, MS can retire that UID even when its footer could
not be written. Online deletion and journal replay enforce the same rule. The usual two-stage
deletion then reclaims its SPDK blob. [Lifecycle implementation](../../src/chunkserver/local_chunk.cc) · [Journal replay regression](../../tests/ut/chunkserver/journal/chunk_journal_test.cc)

Each partition owner keeps a [fixed queue of 256 recent deletions](../../src/chunkserver/reclaim_queue.h).
It adds a hint only after the logical delete is durable and visible in the directory. Hints carry the Chunk ID, UID and logical deletion journal sequence. The owner rechecks all three before calling the same reclamation routine used by recovery. An old hint cannot reclaim a reused ID.

The existing maintenance coroutine checks the queue every 100 ms. It yields between attempts and stops starting work after 32 attempts or a time budget of 3 ms with foreground work and 25 ms while idle. An individual operation can finish later. Every five seconds a full retry pass takes priority. The checkpoint, lifecycle journal and in-memory directory cover restarts, failed attempts and queue overflow. No correctness decision depends on a hint.

For a newly granted replica, MS limits the physical unit capacity to the grant's initial logical capacity. The grant can shrink during publication. Expansion of the retained address range after front truncation does not enlarge an existing grant. This preserves existing Chunk formats, EC packet and redo sizes, and previous reservations. A short immutable Blob can avoid using an extra cluster solely for the SPDK footer. A small append into a large reservation can still incur that cost.

Foreground Create and nonempty Append stop at `--stop-writing-capacity-rate=90` by default. The option takes an integer percentage from 1 through 100. Use `KYTE_STOP_WRITING_CAPACITY_RATE` at startup or set `stop_writing_capacity_rate` through the loopback admin `/config` endpoint at runtime. A runtime change applies to new admissions and lasts until restart.

For a single SPDK Blobstore, the denominator is its usable data clusters. For a partitioned disk, the denominator counts the image capacity once and deducts the metadata overhead of every Blobstore. All partitions draw from that shared budget. At startup and during background recovery, CS samples the allocated filesystem blocks across all images and the space available on the mount. Growth is bounded by the smaller of remaining image capacity and available mount space. Adding already charged clusters gives the effective admission capacity, capped by usable clusters. A failed sample blocks growth until a successful refresh. Reserve headroom for concurrent activity between samples. The numerator includes allocated clusters for live, staged and pending-deletion objects. A thin Create needs a header cluster; a thick Create reserves the rounded physical extent including the footer. Before the first storage operation, the server checks the entire request's projected growth and reserves it against concurrent foreground requests. A request may land exactly on the watermark. At or above it, a nonempty Append into an already allocated cluster also returns `NoSpace`. Contention for outstanding reservations can return `Busy`. Reads, empty Appends, Seal, Trim, Delete, reclamation and authorized repair remain available within actual device capacity. Physical reclamation or raising the configured rate reopens write admission. The experimental directory engine uses the data filesystem's occupied and available blocks, excluding free blocks reserved by the filesystem. [Admission](../../src/chunkserver/local_chunk.cc)

On a partitioned Linux AIO disk, SPDK clears released clusters by punching holes in regular files. Reads of holes return zero. The partition owner reconciles charged clusters after physical deletion, including on a standalone disk. The next filesystem sample reflects released blocks. Existing idle allocations left by earlier versions count toward the limit. Migrate to a fresh disk if necessary. Never punch holes manually or reformat a live disk.

Compare `kytestore_chunkserver_disk_image_allocated_bytes`, `kytestore_chunkserver_disk_filesystem_available_bytes` and `kytestore_chunkserver_disk_admission_bytes` for a partitioned disk. The first includes image metadata, the second covers the mount and the third is the effective allocation budget before applying the configured write watermark.

Per-disk metrics include `kytestore_chunkserver_disk_usable_bytes`, `kytestore_chunkserver_disk_free_bytes`, `kytestore_chunkserver_disk_stop_writing_percent` and `kytestore_chunkserver_disk_write_watermark_rejections_total`. The periodic `disk_space` log includes the same measurements. [Metrics encoder](../../src/service/metrics_encoder.cc)

The chunk operation journal and chunk meta checkpoint use metadata format 18. Both preserve the creation tag, layout tag and shard ordinal across restart and journal compaction. The physical Chunk header retains its existing format. A checkpoint record remains 256 bytes. Its CRC covers the tag and lifecycle policy. Delete flushes a `logical_deleted` record containing the local instance UID before publishing the tombstone. The mandatory local recovery pass visits pending tombstones alongside replicas awaiting a recheck. After current readers release their references, it deletes the spdk blob, confirms durable absence, then flushes a `physical_deleted` record referencing the original logical deletion's `chunk_journal_sn`. Only then can the directory release the slot and accept a new Create for that ID. Replaying either a checkpoint or the journal can resume this sequence, including a restart after the device already freed the object. [Local operations](../../src/chunkserver/local_chunk.cc) · [Recovery](../../src/chunkserver/chunk_recovery.cc)

The directory accounts for live logical EOF bytes and declared live capacity on each state change. Both drop at logical deletion. Physical usage counts allocated spdk blobstore data clusters, including allocations pending deletion and repair objects. Thin replicas consume clusters as they grow. Each chunk meta checkpoint records totals for the logical records it contains and the most recent physical sample. Startup rebuilds logical totals from recovered metadata and samples the mounted device for current physical usage. [Directory](../../src/chunkserver/local_kv.cc) · [Checkpoint](../../src/chunkserver/photon_chunk_meta_checkpoint.cc)

Periodic `disk_space` logs and the `kytestore_chunkserver_disk_logical_used_bytes`, `kytestore_chunkserver_disk_logical_capacity_bytes` and `kytestore_chunkserver_disk_physical_used_bytes` gauges report these values per disk. An unavailable physical sample omits that gauge and sets `physical_known=0` in the log. [Metrics](../../src/service/metrics_encoder.cc)

The standalone single-replica `TrimChunk` preserves the sealed EOF and declared capacity. The default SPDK engine consults the spdk blob allocation map, writes zeroes to the allocated portions of the requested range and flushes. Existing clusters stay allocated and holes in a thin replica stay sparse, including on repeated Trim. The physical usage and write watermark therefore stay the same for this operation. A whole repair can create a thinner replacement by skipping entire discarded clusters. The old instance counts toward physical usage until reclamation. [SPDK Trim and cluster accounting](../../src/chunkserver/spdk_chunk.cc)

For a managed Blob use [DiscardBlob](sdk.md). Only MS issues `TrimRanges` for fully covered Clusters, with the replica UID and a bounded list of payload page runs. CS checks the UID, sealed length, header shift, recovery tail and alignment of every run before deallocating pages. It keeps the [whole Chunk protected against reads](observability.md#trim-and-foreground-reads) until the storage operation finishes.

The [SPDK backend](../../src/chunkserver/spdk_chunk.cc) pins the Blob once, skips holes and verifies each whole Cluster after UNMAP. It issues one explicit device Flush for the complete batch. The [directory backend](../../src/chunkserver/file_chunk_fs.cc) punches all ranges on one file descriptor and calls `fdatasync` once. CS can acknowledge success only after that final barrier. A failed batch can leave a subset of its ranges released. MS can replay the same ticket against the same replica UID. Even an all-hole replay must complete the barrier because the earlier Flush may have failed. Use the disk allocation gauges to measure net space after concurrent writes and reclamation.

## Disk inventory

MS calls the internal `Inventory` RPC on an identity-bound connection to a registered disk. The first
request supplies an empty cursor and a slot limit of 1–128. CS captures the directory incarnation and
its exclusive slot ceiling. Each page advances by the number of slots examined, including empty or
logically deleted slots. A page with no live entries can still have a successor. A changed directory
incarnation returns `Conflict` so MS restarts at slot zero. Creates outside the captured ceiling or in
already visited slots are visible to later walks.

On a partitioned disk, the cursor interleaves slots from the individual directories. Slot `i` in
partition `p` has position `i * partition_count + p`. Each RTC reads its own in-memory directories.
The inventory RPC gathers these results on RTC 0. Regular Chunk I/O needs no such coordination.
Each live entry carries the Chunk ID, local UID,
opaque Create tag and physical creation profile. Installed repair replacements carry zero inventory
tag. The reply has a 24-byte cursor and 32 bytes per entry, up to 4,120 bytes before RPC framing.
The existing frame CRC covers the response. CS reads no payload pages for this operation. Conditional
Delete uses the existing journal and local reclamation path.
[Wire format](../../src/protocol/chunk_inventory.h) · [Directory walk](../../src/chunkserver/local_kv.cc) · [MS decisions](metaserver.md#interrupted-physical-creation)

## Disk metadata capacity

Budget the per-disk `--disk-meta-dir` independently of the SPDK data image. A checkpoint body for **N records** has a 256-byte header, N 256-byte records and a 256-byte footer. The logical file size is exactly `256 × (N + 2)` bytes. Count pending logical deletions until physical reclamation is journaled. The durable head selects the current and previous generations. While a new one is built, allow for three bodies if retention has caught up. Filesystem allocation can round each file up. [Checkpoint encoding](../../src/protocol/metadata_format.h) · [Publication and retention](../../src/chunkserver/chunk_journal.cc)

| Data image occupancy | Maximum number of full 64 MiB Chunks | One checkpoint body | Three bodies at that count |
|---|---:|---:|---:|
| 90% of 8 TiB | 116,149 | 28.36 MiB | 85.07 MiB |
| 100% of 8 TiB | 129,055 | 31.51 MiB | 94.52 MiB |

These upper bounds use binary TiB, a 1 MiB allocation cluster and 65 MiB of physical space per full Chunk. They exclude the blobstore's own overhead. For thin or partially filled Chunks, use the actual metadata record count. At the maximum configurable 10,000,000 records the format would require 2.38 GiB per body, or 7.15 GiB for three. The default 64 MiB in-memory metadata budget also limits how many records can coexist. [Metadata options](../../src/service/chunkserver_options.h)

Each journal segment has a 4 KiB header and one 4 KiB record per persisted lifecycle transition. Ordinary data Appends and Reads add no lifecycle records. At the default 65,536 records per segment, a full file occupies 256 MiB + 4 KiB. As a sizing example, two full segments and three 129,055-record checkpoint bodies total about 607 MiB, plus small identity and head files. The default admission threshold of 32 segments represents 8 GiB of journal record payload past the selected checkpoint. Recovery, older archives needed by the previous checkpoint, and outstanding cleanup also consume space. [Journal format](../../src/protocol/metadata_format.h) · [Segment size](../../src/service/chunkserver_options.h) · [Admission](../../src/chunkserver/chunk_journal.cc)

The directory has no enforced byte quota. If a checkpoint body becomes durable but publishing its head repeatedly fails, each retry can leave a complete unpublished generation. Persistent retention failures can also accumulate old files. With the default segment settings and this Chunk density, 16 GiB per disk is a starting provision for a monitored metadata filesystem. Size shared metadata volumes for the number of disk processes they serve and monitor filesystem free space and checkpoint/retention failures. The data image's 90% stop-writing watermark measures SPDK clusters inside the image. [Checkpoint staging](../../src/chunkserver/photon_chunk_meta_checkpoint.cc) · [Watermark accounting](../../src/chunkserver/spdk_chunk.cc)

A lifecycle journal write that encounters a full filesystem can return `outcome_unknown` with cause `no_space`. The CS fences the store after an uncertain journal write. Data operations can then return `journal_unavailable`; the admin endpoint remains available. Free space and restart the CS to replay the durable state. Inspect the target Chunk before retrying the original operation. The full-filesystem regression fills a disposable ext4 mount, interrupts the CS and checks acknowledged bytes after restart. [Regression](../../tests/chaos/run-meta-enospc.sh) · [Offline inspection](chunk-tools.md)
