# KyteTree

KyteTree is a C++20 ordered byte-string index for a single metadata owner. Its design borrows logical pages and delta records from the [Bw-tree](https://www.microsoft.com/en-us/research/publication/the-bw-tree-a-b-tree-for-new-hardware-platforms/). One FIFO writer publishes immutable snapshots for concurrent readers. The index has no dependency on NeoFS types, process lifecycle or RPC.

## Integration

Link the installed CMake target and include [tree.h](../../../include/kytestore/tree/tree.h).

```cmake
find_package(KyteStoreClient CONFIG REQUIRED COMPONENTS tree)
target_link_libraries(my_metadata_service PRIVATE KyteStore::tree)
```

Pass an existing `BlobSdkRuntime` from `Sdk::GetRuntime` and an exclusively owned [Storage](../../../include/kytestore/tree/storage.h) to `Tree::Open`. Check every returned status. The storage must preserve immutable segment ranges, atomic manifest publication and durable batch ordering. The supplied local implementation uses one dedicated directory per tree and holds an exclusive directory lock.

Call the methods from a runtime coroutine. The tree creates no threads. It posts at most one outstanding maintenance task per tree to the supplied runtime. Waiters on a writer permit, a page miss or shutdown suspend through SDK primitives. A local caller must pass a disk dispatcher that runs blocking work off the runtime worker and waits for completion. The [test adapter](../../../tools/bench_tool/kyte_tree/disk_loop.h) uses the application main thread and an SDK event.

1. Acquire a short-lived `ReadView` with `Read()`. It captures the current sequence. Get and MultiGet use exact keys. Floor and MultiFloor find predecessors within an inclusive lower bound. Scan supports an exclusive continuation key. Batched results retain request order.
2. Make related edits in one `WriteBatch`. Duplicate keys keep the last edit. Use `Overlay` for private reads of uncommitted edits. Pass the original view's sequence to `Commit` for read-modify-write operations. On conflict, recompute the edits from a new view.
3. A successful commit has synced one WAL frame and published one complete root. `Flush` waits for earlier writers. `Checkpoint()` also persists the page table and reclaims covered WAL bytes. `Checkpoint(true)` repacks all live records.
4. Release views promptly. Call `Close` to stop admission and drain maintenance. Release the tree, all views and the storage before shutting down the dispatcher or the SDK. A successful close can leave committed batches to replay.

For an externally sequenced owner, `OpenSequenced` also supports `Prepare` followed by `CommitPrepared`. The move-only result holds an encoded frame and a private snapshot. The owner may use that snapshot to compute dependent edits during the WAL write. Ordinary readers observe only committed roots. A replaced root (including a checkpoint) invalidates a prepared frame. Discard all dependent work on failure and reopen on an unknown outcome. Keep checkpoint work serialized when `RequiresCheckpoint()` is true.

### Hosts with an existing write sequencer

[NeoFS](../../../plugin/neofs/src/storage/tree/index.cc) uses `Tree::OpenSequenced`. The host runs
all tree calls on one shard FIFO in its existing runtime. Only the host can initiate work.
Automatic checkpoints run on that same coroutine under WAL or memory pressure. A private
`ReadView::Overlay` makes staged edits visible to subsequent requests before the group commit.
A host that needs concurrent writers or maintenance tasks should use `Tree::Open`.

## Choose a storage backend

Both backends implement the same [storage contract](../../../include/kytestore/tree/storage.h). Use
`OpenLocalStorage(directory, dispatch, store)` for a dedicated local directory. To place all page
segments, the manifest and the WAL in KyteStore, pass an initialized shared SDK and an existing
namespace to [OpenBlobStorage](../../../include/kytestore/tree/blob.h). Run this example on that
SDK's runtime.

```cpp
#include "kytestore/tree/blob.h"
#include "kytestore/tree/tree.h"

kytestore::Status Mount(std::shared_ptr<const kytestore::Sdk> client, uint16_t ns,
                         std::unique_ptr<kytestore::tree::Tree>& tree) {
  kytestore::BlobSdkRuntime runtime;
  if (auto s = client->GetRuntime(runtime); !s.ok()) return s;
  std::shared_ptr<kytestore::tree::Storage> store;
  if (auto s = kytestore::tree::OpenBlobStorage(client, ns, "index_01", {}, store); !s.ok()) return s;
  kytestore::tree::Options options;
  options.memory_bytes = 128ull << 20;
  return kytestore::tree::Tree::Open(runtime, std::move(store), options, tree);
}
```

Reserve the prefix `kytetree.<name>.` in this namespace. Use 1 to 96 ASCII letters, digits,
underscores or hyphens for the name. Keep the SDK running until every tree, view and storage
reference has been released. Opening an empty store initializes a tree. A second live owner
gets `KYTESTORE_BUSY`. Mounting the same identity again recovers the published state.

| Blob | Contents | Publication rule |
| --- | --- | --- |
| `p.<generation>` | Immutable base and delta pages | Finish and sync before the manifest can refer to this generation. |
| `h.<fence>.<ordinal>` | Versioned, checksummed manifest followed by WAL frames | Sync before switching the MS lease head. A successful foreground commit has appended a complete WAL frame and confirmed its exact end with `SyncBlobMeta`. |

The [Blob backend](storage/blob.cc) lists only the reserved prefix on mount. The lease head selects the
only authoritative log. A missing referenced head or page segment fails recovery. An unpublished
candidate cannot replace a valid head. The SDK opens immutable page readers on demand and groups
ranges by segment for `MultiPRead`. Each Blob uses the SDK capacity ceiling. Keep a single checkpoint
generation and an individual head within that ceiling.

The [lease](storage/blob_lease.h) uses one renewal coroutine on the SDK runtime. A missed deadline or
failed renewal stops new reads and writes. Stop serving this owner on lease loss and acquire a fresh store.
Previously issued read views remain local snapshots and do not prove current ownership. A previous SDK session can still
hold an append handle after its tree lease expires. Recovery reads only the MS-confirmed prefix through
a read handle. The first new mutation copies that prefix to a fresh head under the new fence. A torn
last frame is excluded. There is no wait for the old Blob writer session to time out.

During a checkpoint the writer can keep committing to the old head while pages are written. Under the
writer permit, the backend copies the exact WAL suffix after the frozen snapshot and publishes the new
head with the MS fence. It retains both candidates after an uncertain publication. Successful publication
permits unlinking the retired head. Mount retries orphan head cleanup. The engine reclaims page generations
after all referencing snapshots are gone.

## Page and recovery model

- The [directory](index/directory.h) maps sorted lower fences to logical pages. Snapshots share unchanged directory branches. Each leaf references a base, persisted deltas in order and at most one active in-memory delta. Each commit replaces that delta with an immutable version. An edit can split a page when that active delta outgrows half a page.
- [Images](page/page.h) hold the serialized records together with a transient offset index. A sorted batch can splice unchanged ranges into its new active delta. Equal-width keys sharing a prefix use a four-byte ordering suffix. Other keys use full bytewise comparisons. Callers receive owned results.
- Each lookup gather routes up to 256 keys and pins each leaf chain once. A predecessor search with at least 32 requests for the same chain folds it temporarily to avoid walking the same deleted keys repeatedly. Ordered batches advance one directory cursor.
- The [cache](page/cache.cc) prefers retaining clean deltas over bases. Dirty images stay pinned until publication. Eviction drops clean images only. Concurrent misses on a fragment share the same read. Point reads check newest first. Predecessor searches honor tombstones across leaf boundaries.
- A [checkpoint](maintenance/checkpoint.cc) freezes a root, writes dirty images sequentially and consolidates long chains one leaf at a time. Writers can proceed during the build. When an edit replaces just the active delta, publication can reuse the flushed base if both snapshots reference the same in-memory image. A split or a different base keeps the newer mapping. The final publication preserves later commits and discards only the WAL prefix covered by the new manifest. Under sustained pressure a writer can run an exclusive checkpoint before retrying admission.
- The latest manifest, current root and outstanding views keep their segments live. Maintenance retries cleanup of unreferenced segments. When the segment count reaches the configured threshold a full repack can reclaim space across sparse pages. Long-lived snapshots can delay reclamation.
- The [local store](storage/local.cc) orders segment sync, manifest replacement and WAL replacement. Open replays complete batches newer than the manifest, truncates an incomplete final frame and rejects checksum failures. Page checksums are validated on demand. After an ambiguous WAL or manifest write the owner returns `KYTESTORE_OUTCOME_UNKNOWN`. Reopen and inspect the durable state before resubmitting an operation.

## Scope and limits

The resident directory has two levels. Updating disjoint leaves still uses one ordered writer per tree. The serialized page size is fixed at creation. Each key and value must fit in one page with its frame and lengths. A WAL batch body is limited to 64 MiB. With `Tree::Open`, a batch exceeding the decoded page budget after checkpointing is rejected before logging. A sequenced owner can admit one such group and flush it before returning. A failed flush after the WAL barrier yields an unknown outcome and requires a reopen.

The memory budget covers the current dirty images and clean decoded cache. Size the process separately for the directory, old views, in-flight reads, batch construction, WAL replay and checkpoint buffers. Checkpointing serializes the full directory. Both backends copy the surviving WAL suffix at publication. These costs matter as the tree grows.

See the [tests](../../../tests/ut/core/kytetree/tree_test.cc) and [workload driver](../../../tools/bench_tool/README.md#kytetree-local-metadata) for reproducible examples.
