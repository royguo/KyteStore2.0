#include "index/filesystem.h"

namespace neofs {
static Status Conflict() { return Error(KYTESTORE_CONFLICT); }

Status FileSystem::BuildNamespaceEdit(Tables& t, const NamespaceEdit& m, bool preview, uint64_t admission) {
  // Prepare serializes the writer check with new grants on the victim
  // owner. A committed decision must replay without rechecking the clock.
  if (admission) {
    if (m.directory || m.edit.op != Op::Replace ||
        (admission != kOpenReplace && admission != (kOpenReplace | kOpenSingleWriter)))
      return Error(KYTESTORE_INVALID_ARGUMENT);
    if (m.target && Local(m.target)) {
      auto s = CheckWriters(t, m.target, static_cast<uint32_t>(admission));
      if (!s.ok()) return s;
    }
  }

  auto& r = m.edit;
  auto count = config_.options.shard_count;
  const bool rename = IsRename(r.op);
  const bool link = r.op == Op::Link;
  // The two inspection RPCs do not share a snapshot. Validate both names
  // again under Prepare even when replace will leave two aliases untouched.
  const bool aliases = r.op == Op::Replace && m.source == m.target;
  auto src = Route(r.parent, r.name, count);
  auto dst = HasTargetName(r.op) ? Route(r.destination, r.data, count) : src;
  // A remote parent is checked at its home. The participant set includes
  // the home even if a partial stripe excludes it from the name index.
  const bool freeze = r.op == Op::FreezeDirectory;
  const auto directory = m.VictimDirectory();
  if (preview && intents_.Conflicts(m)) return Error(KYTESTORE_BUSY);
  if (directory && !freeze) {
    if (auto s = RequireEmpty(directory); !s.ok()) return s;
    // Removal already prepares every stripe. Delete its timestamp in this
    // same transaction, including on a stripe whose last child is gone.
    if (config_.inode_attributes && IsStriped(directory)) {
      auto s = t.Drop(kDirectoryActivity, directory);
      if (!s.ok() && s.code != KYTESTORE_NOT_FOUND) return s;
    }
  }
  for (auto id : {r.parent, r.destination})
    if (id && id != kRoot && Local(id) && !parents_.Contains(id)) return Error(KYTESTORE_NOT_FOUND);
  auto verify = [&](Inode parent, const std::string& name, Inode expected) -> Status {
    const Record* row;
    auto s = t.Fetch(parent, Key(name), row);
    if (!s.ok()) return s;
    if (!row) return expected ? Conflict() : Status{};
    // An insert between Inspect and Prepare still loses to a no-replace destination.
    if (!expected && (link || r.op == Op::Rename)) return Error(KYTESTORE_ALREADY_EXISTS);
    return row->inode == expected && row->directory == m.directory ? Status{} : Conflict();
  };
  if (src == config_.shard) {
    auto s = verify(r.parent, r.name, m.source);
    if (s.ok() && !freeze && !link && !aliases) s = t.Set(r.parent, Key(r.name), std::nullopt);
    if (!s.ok()) return s;
  }
  if (HasTargetName(r.op) && dst == config_.shard) {
    auto s = verify(r.destination, r.data, m.target);
    if (s.ok() && !aliases) s = t.Set(r.destination, Key(r.data), Record{m.source, m.directory, {}});
    if (!s.ok()) return s;
  }
  if (link && Local(m.source)) {
    auto s = AddLink(t, m.source);
    if (!s.ok()) return s;
  }
  // A committed freeze records the exact binding, allowing a new SDK to
  // resume after a partial walk. It is removed in the guarded final rmdir.
  if (freeze) {
    if (Local(m.source) && parents_.ParentOf(m.source) != r.parent) return Conflict();
    auto s = t.Put(kTransactions, kFrozen, m.source, m.Encode());
    if (!s.ok()) return s;
  } else if (directory && intents_.Draining(directory)) {
    auto s = t.Drop(kTransactions, kFrozen, directory);
    if (!s.ok()) return s;
  }
  const auto victim = freeze || link || aliases ? 0 : rename ? m.target : m.source;
  if (victim && Local(victim)) {
    if (m.directory) {
      if (parents_.ParentOf(victim) != (rename ? r.destination : r.parent)) return Conflict();
      auto drop = t.Drop(kDirectoryTimes, victim);
      if (!drop.ok()) return drop;
      if (dst != config_.shard) {
        auto s = t.Drop(kParentLinks, victim);
        if (!s.ok()) return s;
      }
    } else {
      auto s = DropLink(t, victim, m.serial);
      if (!s.ok()) return s;
    }
  }
  // A local name already encodes its directory's parent. Only a foreign
  // name needs an extra durable parent edge on the directory home.
  const bool source_home = rename && m.directory && Local(m.source);
  if (source_home) {
    if (parents_.ParentOf(m.source) != r.parent) return Conflict();
    Status s;
    if (dst != config_.shard) {
      Encoder e;
      e.U64(r.destination);
      s = t.Put(kParentLinks, m.source, 0, std::move(e.bytes));
    } else if (src != config_.shard)
      s = t.Drop(kParentLinks, m.source);
    if (!s.ok()) return s;
  }
  return {};
}

Status FileSystem::PublishNamespaceEdit(const NamespaceEdit& m) {
  const auto& r = m.edit;
  const auto directory = m.VictimDirectory();
  const bool freeze = r.op == Op::FreezeDirectory;
  const bool source_home = IsRename(r.op) && m.directory && Local(m.source);
  // Only the inode homes change their links, after staging the edit and its Applied marker.
  // A same-parent move can change the durable representation while keeping this link intact.
  if (!freeze && directory && Local(directory)) parents_.Erase(directory);
  if (source_home && r.parent != r.destination) parents_.Move(m.source, r.destination);
  if (freeze) {
    if (!intents_.Freeze(m.source, {r.parent, r.name})) return Error(KYTESTORE_CORRUPTION);
  } else if (directory)
    intents_.Remove(directory);
  return {};
}
Status FileSystem::Participate(const Request& r, Reply& out) {
  auto phase = static_cast<Phase>(r.limit);
  if (phase == Phase::Inspect) {
    if (intents_.Global() || intents_.NamePending(r.parent, &r.name)) return Error(KYTESTORE_BUSY);
    Tables t(journal_);
    const Record* row;
    auto s = t.Fetch(r.parent, Key(r.name), row);
    if (s.ok() && row) out.entries.push_back(row->Describe(r.name));
    return s;
  }
  if (phase == Phase::Parent) {
    auto parent = parents_.ParentOf(r.parent);
    if (!parent) return Error(KYTESTORE_NOT_FOUND);
    Encoder e;
    e.U64(parent);
    out.data = std::move(e.bytes);
    return {};
  }
  return participant_.Handle(
      r, out, journal_, config_, Now(),
      [this](Tables& t, const NamespaceEdit& m, bool preview, uint64_t admission) {
        return BuildNamespaceEdit(t, m, preview, admission);
      },
      [this](const NamespaceEdit& m) { return PublishNamespaceEdit(m); });
}
}  // namespace neofs
