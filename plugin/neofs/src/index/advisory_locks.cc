#include "index/advisory_locks.h"

#include "index/filesystem.h"
#include "index/lease_record.h"

namespace neofs {
Status FileSystem::RecoverLocks() {
  locks_.clear();
  if (!config_.inode_attributes) return {};
  Position cursor;
  for (;;) {
    ScanRows rows;
    auto s = journal_.Rows().Scan(kFileLocks, cursor, kScanRows, rows, true);
    if (!s.ok()) return s;
    for (const auto& [key, row] : rows) {
      locks::Grants grants;
      if (!NumericKey(key.name) || key.rank != NumberAt(key.name, 1) || NumberAt(key.name, 9) || IsStriped(key.rank) ||
          !Local(key.rank) || !grants.Restore(row.data) || !locks_.insert(key.rank).second)
        return Corrupt();
    }
    if (rows.size() < kScanRows) return {};
    cursor = rows.rbegin()->first;
  }
}

static Status Load(Tables& t, Inode id, locks::Grants& grants) {
  std::string bytes;
  auto s = t.Get(kFileLocks, id, 0, bytes);
  if (!s.ok()) return s;
  return grants.Restore(bytes) ? Status{} : Error(KYTESTORE_CORRUPTION);
}

// Closing a description and retiring the associated grants must be a
// single WAL edit. An expired client cannot strand a lock after takeover.
Status FileSystem::ReleaseLocks(Tables& t, Inode id, uint64_t token) {
  if (!token || !locks_.contains(id)) return {};
  locks::Grants grants;
  auto s = Load(t, id, grants);
  // Several pins for this inode may expire in the same maintenance edit.
  if (s.code == KYTESTORE_NOT_FOUND) return {};
  if (!s.ok()) return s;
  const auto before = grants.Rows().size();
  grants.Remove([&](const auto& g) { return g.token == token; });
  if (before == grants.Rows().size()) return {};
  if (!grants.Rows().empty()) return t.Put(kFileLocks, id, 0, grants.Encode());
  t.RevokeOnStage(locks_, id);
  return t.Drop(kFileLocks, id);
}

Status FileSystem::LockFile(const Request& r, Reply& out) {
  if (!config_.inode_attributes) return Error(KYTESTORE_UNSUPPORTED);
  if (!r.sender) return Error(KYTESTORE_INVALID_ARGUMENT);
  const auto id = r.parent;
  const bool query = r.op == Op::GetLock;
  Tables t(journal_, query ? Tables::Access::Point : Tables::Access::Edit, Now());
  auto s = CheckOpen(t, id, r.token, r.sender);
  if (!s.ok()) return s;
  locks::Grant request{r.sender, r.token, {}};
  if (!locks::Decode(r.Bytes(), request.range)) return Error(KYTESTORE_INVALID_ARGUMENT);
  locks::Grants grants;
  const bool exists = locks_.contains(id);
  std::string before;
  if (exists) {
    s = Load(t, id, grants);
    if (!s.ok()) return s;
    before = grants.Encode();
    // Check the lease itself. A periodic sweep can run later, and the
    // shard may have changed owners since the previous acquisition.
    std::vector<Position> keys;
    for (const auto& g : grants.Rows()) keys.push_back(NumberKey(id, g.token));
    if (auto status = t.Prefetch(kOpenFiles, keys); !status.ok()) return status;
    grants.Remove([&](const locks::Grant& g) {
      if (!s.ok() || g.token == r.token) return false;
      auto status = CheckOpen(t, id, g.token, g.peer);
      if (status.code == KYTESTORE_CLOSED) return true;
      if (!status.ok()) s = status;
      return false;
    });
    if (!s.ok()) return s;
  }
  auto* blocked = grants.Conflict(request);
  if (query) {
    auto result = blocked ? blocked->range : sdk::AdvisoryLock{};
    result.owner = 0;
    out.data = locks::Encode(result);
    return {};
  }
  if (blocked) return Error(KYTESTORE_CONFLICT);
  if (!grants.Apply(request)) return Error(KYTESTORE_METADATA_LIMIT_EXCEEDED);
  if (grants.Rows().empty()) {
    if (!exists) return {};
    s = t.Drop(kFileLocks, id);
    t.RevokeOnStage(locks_, id);
  } else {
    auto image = grants.Encode();
    if (image == before) return {};
    s = t.Put(kFileLocks, id, 0, std::move(image));
  }
  // A durable lock must always have a durable description with the same
  // identity. A query, conflict or unlock never promotes a volatile reader.
  auto until = readers_.Deadline(id, r.token);
  if (until && request.range.type != sdk::LockType::kUnlock) {
    Encoder e;
    e.U64(until);
    if (s.ok()) s = t.Put(kOpenFiles, id, r.token, std::move(e.bytes));
  } else {
    until = 0;
  }
  if (s.ok()) s = t.Stage(config_.capacity);
  if (s.ok() && until) readers_.Remove(id, r.token);
  if (s.ok() && !exists) locks_.insert(id);
  return s;
}
}  // namespace neofs
