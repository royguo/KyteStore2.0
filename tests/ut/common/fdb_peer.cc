#include "fdb_peer.h"

#include <cassert>
#include <vector>

#include "metastore/fdb/database.h"

// Model point reads, key selectors, conflict ranges and commits. Keep every committed
// image so a test can pin a historical read version while newer writes become visible.
using kytestore::tests::fdb_peer::Image;
struct FDB_database {
  // Indexed by read version. Version 1 contains the fixture's initial catalog.
  std::vector<Image> images{{}, kytestore::tests::fdb_peer::InitialImage()};
  std::map<std::string, int64_t> changed;  // Last write version per key, including identical writes.
};
struct FDB_transaction {
  FDBDatabase* db;                                         // Borrowed from the enclosing store.
  int64_t version;                                         // Pinned read version, independent of subsequent commits.
  Image writes;                                            // Pending sets, applied together after conflict detection.
  std::vector<std::pair<std::string, std::string>> reads;  // Half-open conflict ranges.
  const Image& Snapshot() const { return db->images.at(version); }
};
struct FDB_future {
  std::string bytes;     // Owned key or value, valid until the future is destroyed.
  bool present = false;  // Distinguishes a missing key from an empty value.
  int64_t version = 0;   // Read version for get_read_version.
  int error = 0;         // FDB completion status, including not_committed.
};
static std::string Copy(const uint8_t* p, int n) { return {reinterpret_cast<const char*>(p), size_t(n)}; }

extern "C" {
int fdb_setup_network() { return 0; }
int fdb_run_network() { return 0; }
int fdb_stop_network() { return 0; }
int fdb_create_database(const char*, FDBDatabase** db) {
  *db = new FDBDatabase;
  return 0;
}
void fdb_database_destroy(FDBDatabase* db) { delete db; }
int fdb_database_create_transaction(FDBDatabase* db, FDBTransaction** out) {
  *out = new FDBTransaction{db, int64_t(db->images.size() - 1)};
  return 0;
}
void fdb_transaction_destroy(FDBTransaction* tx) { delete tx; }
int fdb_transaction_set_option(FDBTransaction*, FDBTransactionOption option, const uint8_t*, int) {
  assert(option == FDB_TR_OPTION_TIMEOUT);
  return 0;
}
void fdb_transaction_set_read_version(FDBTransaction* tx, int64_t version) { tx->version = version; }
FDBFuture* fdb_transaction_get_read_version(FDBTransaction* tx) { return new FDBFuture{.version = tx->version}; }
int fdb_transaction_add_conflict_range(FDBTransaction* tx, const uint8_t* lo, int l, const uint8_t* hi, int h,
                                       FDBConflictRangeType kind) {
  assert(kind == FDB_CONFLICT_RANGE_TYPE_READ);
  tx->reads.emplace_back(Copy(lo, l), Copy(hi, h));
  return 0;
}
FDBFuture* fdb_transaction_get(FDBTransaction* tx, const uint8_t* data, int n, int snapshot) {
  const auto key = Copy(data, n);
  if (!snapshot) tx->reads.emplace_back(key, key + char(0));
  auto it = tx->Snapshot().find(key);
  return it == tx->Snapshot().end() ? new FDBFuture : new FDBFuture{it->second, true};
}
FDBFuture* fdb_transaction_get_key(FDBTransaction* tx, const uint8_t* data, int n, int equal, int offset,
                                   int snapshot) {
  assert(snapshot && !equal && (offset == 0 || offset == 1));
  const auto& image = tx->Snapshot();
  auto it = image.lower_bound(Copy(data, n));
  if (!offset) {
    if (it == image.begin()) return new FDBFuture;
    --it;
  }
  return new FDBFuture{it == image.end() ? "\xff" : it->first};
}
void fdb_transaction_set(FDBTransaction* tx, const uint8_t* k, int n, const uint8_t* v, int m) {
  tx->writes[Copy(k, n)] = Copy(v, m);
}
FDBFuture* fdb_transaction_commit(FDBTransaction* tx) {
  if (tx->writes.empty()) return new FDBFuture;
  auto& db = *tx->db;
  for (const auto& [lo, hi] : tx->reads) {
    for (auto it = db.changed.lower_bound(lo); it != db.changed.end() && it->first < hi; ++it)
      if (it->second > tx->version) return new FDBFuture{.error = 1020};  // not_committed
  }
  auto next = db.images.back();
  for (const auto& [key, value] : tx->writes) {
    next[key] = value;
    db.changed[key] = db.images.size();
  }
  db.images.push_back(std::move(next));
  return new FDBFuture;
}
int fdb_future_block_until_ready(FDBFuture*) { return 0; }
int fdb_future_get_error(FDBFuture* f) { return f->error; }
void fdb_future_destroy(FDBFuture* f) { delete f; }
int fdb_future_get_int64(FDBFuture* f, int64_t* out) {
  *out = f->version;
  return 0;
}
int fdb_future_get_key(FDBFuture* f, const uint8_t** out, int* n) {
  *out = reinterpret_cast<const uint8_t*>(f->bytes.data());
  *n = f->bytes.size();
  return 0;
}
int fdb_future_get_value(FDBFuture* f, int* found, const uint8_t** out, int* n) {
  *found = f->present;
  return fdb_future_get_key(f, out, n);
}
}
