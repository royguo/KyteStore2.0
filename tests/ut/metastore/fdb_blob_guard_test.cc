#include <cassert>

#include "../common/fdb_peer.h"
#include "metastore/fdb/catalog.h"

namespace kytestore::tests::fdb_peer {
Image InitialImage() { return {{"mock/ms/schema", std::string(kyte::metastore::fdb::Catalog::kSchemaVersion)}}; }
}  // namespace kytestore::tests::fdb_peer

namespace kytestore::tests::fdb_blob_guard {
using namespace kyte::meta;
using namespace kyte::metastore::fdb;
static constexpr Call call{7, 1'000'000};
static uint64_t Id(uint64_t ns, uint64_t sequence) { return ns << KYTESTORE_BLOB_SEQUENCE_BITS | sequence; }

static BlobCreateRows Create(uint64_t id, std::string name) {
  BlobRecord record;
  record.state.blob = {call.cluster_id, id};
  record.state.capacity_bytes = 8192;
  OperationRecord op{MutationMethod::CreateBlob, {}, CompletedOperation{{}, record.state.blob}};
  return {{StoreKey::Operation(0, {1, id & kMaxBlobSequence}), op},
          {{Table::Name, id >> KYTESTORE_BLOB_SEQUENCE_BITS, 0, name}, id},
          {{Table::Blob, id}, record},
          {{Table::Alias, id, 0, name}, id}};
}

static void RejectCollision(Catalog& store, const BlobCreateRows& rows) {
  assert(!store.TryCreateBlob(call, rows));  // Ask MS to retry against the current snapshot.
  auto status = store.Run(call, true, [&](Transaction& tx) -> Status {
    assert(tx.InsertIfAbsent(rows.operation.first, rows.operation.second));
    assert(tx.InsertIfAbsent(rows.name.first, rows.name.second));
    tx.InsertNew({rows.blob, rows.alias});
    return {};
  });
  assert(status.code == KYTESTORE_CORRUPTION);
  std::optional<StoreRow> found;
  assert(store.ReadOne(call, rows.name.first, found).ok() && !found);
  assert(store.ReadOne(call, rows.operation.first, found).ok() && !found);
}

static void Creation() {
  Catalog store(call.cluster_id, "mock", "", 3, true);
  // A pre-existing owner bounds the gap. Subsequent insertions inside it must invalidate
  // only their own IDs, even if an orphaned alias has a different name.
  assert(store
             .Run(call, true,
                  [](Transaction& tx) -> Status {
                    tx.Put({Table::Alias, Id(1, 5), 0, "prior"}, Id(1, 5));
                    return {};
                  })
             .ok());
  assert(store.TryCreateBlob(call, Create(Id(1, 1), "a")).value().ok());
  assert(store
             .Run(call, true,
                  [](Transaction& tx) -> Status {
                    tx.Put({Table::Alias, Id(1, 3), 0, "other"}, Id(1, 3));
                    tx.Put({Table::Blob, Id(1, 4)}, BlobRecord{});
                    return {};
                  })
             .ok());
  IoCounters io;
  current_stage = &io;
  assert(store.TryCreateBlob(call, Create(Id(1, 2), "b")).value().ok());
  assert(io.ranges == 0 && io.gets == 0);
  RejectCollision(store, Create(Id(1, 3), "c"));
  RejectCollision(store, Create(Id(1, 4), "d"));
  assert(io.conflicts == 2);
  RejectCollision(store, Create(Id(1, 5), "e"));
  assert(io.conflicts == 2);  // Already occupied at the probe version, no speculative commit.
  current_stage = nullptr;
  const auto clear = Create(Id(1, 6), "f");
  assert(store
             .Run(call, true,
                  [&](Transaction& tx) -> Status {
                    tx.InsertNew({clear.blob, clear.alias});
                    return {};
                  })
             .ok());
}

static void AlternatingNamespaces() {
  Catalog store(call.cluster_id, "mock", "", 3, true);
  // The same SDK alternates between two populated namespaces. Each has its own name
  // and owner gap, but operation IDs are still unique across both namespaces.
  assert(store.TryCreateBlob(call, Create(Id(2, 1), "a")).value().ok());
  assert(store.TryCreateBlob(call, Create(Id(1, 2), "a")).value().ok());
  IoCounters io;
  current_stage = &io;
  const auto right = Create(Id(2, 3), "b");
  assert(store.TryCreateBlob(call, right).value().ok());
  assert(store.TryCreateBlob(call, Create(Id(1, 4), "b")).value().ok());
  assert(!io.ranges && !io.gets && io.commits == 2);
  auto replay = Create(Id(1, 5), "c");
  replay.operation = right.operation;
  assert(!store.TryCreateBlob(call, replay) && io.conflicts == 1);
  current_stage = nullptr;
}

static void WriterReadAhead() {
  Catalog store(call.cluster_id, "mock", "", 3, true);
  const BlobId id{call.cluster_id, Id(1, 1)};
  const auto created = Create(id.low, "hint");
  assert(store.TryCreateBlob(call, created).value().ok());
  IoCounters io;
  current_stage = &io;
  auto status = store.Run(call, false, [&](Transaction& tx) -> Status {
    tx.HintWriterInputs({call.cluster_id + 1, id.low}, 9);
    tx.HintWriterInputs(id, 0);
    assert(!io.gets);
    tx.HintWriterInputs(id, 9);
    assert(io.gets == 2);  // Both catalog reads are in flight before the caller asks for either row.
    tx.HintWriterInputs(id, 9);
    assert(tx.Required<BlobRecord>(created.blob.first).state.blob.low == id.low);
    assert(!tx.Find({Table::Session, 9}) && io.gets == 2);
    tx.HintWriterInputs(id, 9, ChunkKey{10}, ChunkKey{11});
    assert(io.gets == 4);
    assert(!tx.Find({Table::Group, 10}) && !tx.Find({Table::Group, 11}) && io.gets == 4);
    return {};
  });
  current_stage = nullptr;
  assert(status.ok());
  // This mock has no lease clock. Only a caller actually checking expiry should observe that error.
  status = store.Run(call, false, [&](Transaction& tx) -> Status {
    tx.HintWriterInputs(id, 9);
    tx.NowMicros();
    return {};
  });
  assert(status.code == KYTESTORE_CORRUPTION);
}

static void Reservations() {
  Catalog store(call.cluster_id, "mock", "", 3, true);
  IdRange ids;
  assert(store.ReserveIds(call, IdKind::Blob, 3, ids).ok());
  assert(store
             .Run(call, true,
                  [](Transaction& tx) -> Status {
                    tx.Put({Table::Blob, Id(1, 12)}, BlobRecord{});
                    tx.Put({Table::Alias, Id(UINT16_MAX, 9), 0, "tail"}, Id(UINT16_MAX, 9));
                    return {};
                  })
             .ok());
  assert(store.ReserveIds(call, IdKind::Blob, 6, ids).code == KYTESTORE_CORRUPTION && !ids.remaining && !ids.last);
  assert(store.ReserveIds(call, IdKind::Task, 9, ids).ok());
  assert(store.ReserveIds(call, IdKind::Blob, 5, ids).ok() && ids.last == 8);
  // Old rows in many namespaces consume the advisory probe budget. Publication still checks
  // a candidate outside that budget and refuses the previously unseen alias at sequence 9.
  assert(store
             .Run(call, true,
                  [](Transaction& tx) -> Status {
                    for (uint64_t ns = 2; ns <= 20; ++ns) tx.Put({Table::Blob, Id(ns, 1)}, BlobRecord{});
                    return {};
                  })
             .ok());
  IoCounters io;
  current_stage = &io;
  assert(store.ReserveIds(call, IdKind::Blob, 1, ids).ok() && ids.last == 9);
  current_stage = nullptr;
  assert(io.ranges == 16);
  RejectCollision(store, Create(Id(UINT16_MAX, 9), "new"));
}
}  // namespace kytestore::tests::fdb_blob_guard

int main() {
  kytestore::tests::fdb_blob_guard::Creation();
  kytestore::tests::fdb_blob_guard::AlternatingNamespaces();
  kytestore::tests::fdb_blob_guard::WriterReadAhead();
  kytestore::tests::fdb_blob_guard::Reservations();
}
