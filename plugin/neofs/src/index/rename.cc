#include "index/filesystem.h"

namespace neofs {
Status FileSystem::LocalMove(const Request& r, Tables& t, bool defer) {
  if (intents_.Blocks(r)) return Error(KYTESTORE_BUSY);
  if (!parents_.Contains(r.parent) || !parents_.Contains(r.destination)) return Error(KYTESTORE_NOT_FOUND);
  if (defer && r.op != Op::Rename) return Error(KYTESTORE_INTERNAL);
  const Record *source, *dest;
  auto from = Key(r.name), to = Key(r.data);
  auto s = t.Fetch(r.parent, from, source);
  if (!s.ok()) return s;
  if (!source) return Error(KYTESTORE_NOT_FOUND);
  if (r.parent == r.destination && r.name == r.data) return {};
  auto moved = *source;
  // Parent changes can involve foreign ancestors even if the two names
  // reside on one owner. Serialize these moves with distributed cycle checks.
  if (moved.directory && r.parent != r.destination) {
    // A deferred edit only changes names. Leave parent links and cycle
    // checks to the ordered path, even on a single-shard filesystem.
    if (defer || config_.options.shard_count > 1) return Error(KYTESTORE_UNSUPPORTED);
    for (auto cur = r.destination; cur != kRoot; cur = parents_.Ancestor(cur))
      if (cur == moved.inode) return Error(KYTESTORE_INVALID_ARGUMENT);
  }
  s = t.Fetch(r.destination, to, dest);
  if (!s.ok()) return s;
  Inode removed = 0;
  if (dest) {
    if (r.op != Op::Replace) return Error(KYTESTORE_ALREADY_EXISTS);
    if (dest->directory != moved.directory) return Error(KYTESTORE_INVALID_ARGUMENT);
    // POSIX replace between aliases succeeds without removing either name.
    if (!moved.directory && moved.inode == dest->inode) return {};
    if (!Local(dest->inode) || IsStriped(dest->inode)) return Error(KYTESTORE_UNSUPPORTED);
    removed = dest->inode;
    if (moved.directory) {
      if (intents_.ParentInUse(removed)) return Error(KYTESTORE_BUSY);
      if (auto empty = RequireEmpty(removed); !empty.ok()) return empty;
      s = t.Drop(kDirectoryTimes, removed);
      if (!s.ok()) return s;
    } else {
      s = DropLink(t, removed);
      if (!s.ok()) return s;
    }
  }
  s = t.Set(r.parent, std::move(from), std::nullopt);
  if (s.ok()) s = t.Set(r.destination, std::move(to), moved);
  if (defer) return s;
  if (s.ok()) s = t.Stage(config_.capacity);
  if (s.ok() && moved.directory) {
    if (removed) parents_.Erase(removed);
    if (r.parent != r.destination) parents_.Move(moved.inode, r.destination);
  }
  return s;
}

Status FileSystem::Rename(const Request& r, Reply& out) {
  if (r.batch.empty()) {
    Tables t(journal_, Tables::Access::Edit, Now());
    return LocalMove(r, t);
  }
  out.results.reserve(r.batch.size());
  // Ordinary files keep their inode when moving between directories.
  // Gather both name indexes in one pass, then resolve dependencies in
  // caller order against a private edit. No parent links change here.
  if (r.op == Op::Rename && (r.parent == r.destination || r.batch.size() > 1) && parents_.Contains(r.parent) &&
      parents_.Contains(r.destination)) {
    Tables t(journal_, Tables::Access::Edit, Now());
    std::vector<Position> keys;
    std::vector<PageKey> targets;
    keys.reserve(r.batch.size());
    targets.reserve(r.batch.size());
    for (const auto& item : r.batch) {
      keys.push_back(Key(item.name));
      targets.push_back({r.destination, Key(item.data)});
    }
    auto s = t.Prefetch(r.parent, keys, targets);
    if (!s.ok()) return s;
    for (const auto& item : r.batch) {
      s = LocalMove({r.op, r.parent, item.name, r.destination, item.data}, t, true);
      if (s.code == KYTESTORE_UNSUPPORTED || s.code == KYTESTORE_BUSY) break;
      if (!s.ok() && s.code != KYTESTORE_NOT_FOUND && s.code != KYTESTORE_ALREADY_EXISTS) return s;
      out.results.push_back({s, {}, {}});
    }
    if (out.results.size() == r.batch.size()) {
      s = t.Stage(config_.capacity);
      if (s.code != KYTESTORE_NO_SPACE) return s;
    }
    // A directory changed parent or the combined edit did not fit. No
    // prefix was staged, so discard tentative results before trying singly.
    out.results.clear();
  }
  // Replacements can retire an inode and a change of parent can affect
  // cycle checks. Finish each such edit before interpreting the next pair.
  for (const auto& item : r.batch) {
    Tables t(journal_, Tables::Access::Edit, Now());
    auto s = LocalMove({r.op, r.parent, item.name, r.destination, item.data}, t);
    if (s.code == KYTESTORE_CORRUPTION || s.code == KYTESTORE_CRC_FAILED || s.code == KYTESTORE_INTERNAL) return s;
    out.results.push_back({s, {}, {}});
  }
  return {};
}
}  // namespace neofs
