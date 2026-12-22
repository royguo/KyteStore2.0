#include "index/filesystem.h"

namespace neofs {
using directory_transaction::Lock;
using directory_transaction::Receipt;
static constexpr uint64_t kParticipant = 1, kDecision = 2, kFrozen = 3;
static Status Conflict() { return Error(KYTESTORE_CONFLICT); }

Status FileSystem::Open(PublishedPrefix expected) {
  auto s = journal_.Recover(
      parents_, expected, [this] { return config_.verify_on_open ? gc::VerifyCatalog(journal_, config_) : Status{}; });
  if (!s.ok()) return s;
  s = RecoverWriters();
  if (!s.ok()) return s;
  Tables t(journal_);
  // Restore all participant fences before peer admission, even when the
  // coordinator is unreachable. Released receipts bound delayed messages.
  std::vector<std::pair<uint64_t, std::string>> rows;
  s = t.Scan(kTransactions, kParticipant, 0, rows, kEditSlots + 1);
  if (!s.ok()) return s;
  for (const auto& [slot, bytes] : rows) {
    Receipt receipt;
    if (slot >= kEditSlots || !receipt.Decode(bytes, config_.options.shard_count) || EditSlot(receipt.serial) != slot ||
        (receipt.intent.serial && !receipt.intent.Participates(config_.shard, config_.options.shard_count)))
      return Error(KYTESTORE_CORRUPTION);
    intents_.Install(slot, std::move(receipt));
  }
  if (!config_.shard) {
    // Do a single bounded scan. A disconnected participant only occupies its
    // own slot, including immediately after coordinator restart.
    rows.clear();
    s = t.Scan(kTransactions, kDecision, 0, rows, kEditSlots + 1);
    if (!s.ok()) return s;
    for (const auto& [slot, bytes] : rows) {
      NamespaceEdit m;
      if (slot >= kEditSlots || !m.Decode(bytes, config_.options.shard_count) || EditSlot(m.serial) != slot)
        return Error(KYTESTORE_CORRUPTION);
      if (m.state != Decision::Idle) recovery_[slot].emplace(m.edit.parent, m.edit.name);
    }
  }
  uint64_t start = 0;
  do {
    rows.clear();
    s = t.Scan(kTransactions, kFrozen, start, rows, kMaxBatch);
    if (!s.ok()) return s;
    for (const auto& [id, bytes] : rows) {
      NamespaceEdit m;
      if (!m.Decode(bytes, config_.options.shard_count) || m.edit.op != Op::FreezeDirectory ||
          m.state != Decision::Committed || m.source != id ||
          !m.Participates(config_.shard, config_.options.shard_count) ||
          !intents_.Freeze(id, {m.edit.parent, m.edit.name}))
        return Error(KYTESTORE_CORRUPTION);
      if (id == UINT64_MAX) return {};
      start = id + 1;
    }
  } while (rows.size() == kMaxBatch);
  // Service startup can finish while MS is still fencing an old SDK.
  // Process short tails now and yield the rest to normal maintenance.
  if (!intents_.Global()) {
    for (unsigned i = 0; i < 8 && !journal_.blobs.writing.empty(); ++i) {
      bool changed = false;
      s = RecoverStreams(changed);
      if (!s.ok() || !changed) return s;
      s = Commit(0);
      if (!s.ok()) return s;
    }
  }
  return {};
}
Status FileSystem::StageNamespaceEdit(const NamespaceEdit& m, bool preview) {
  Tables t(journal_, Tables::Access::Edit, Now());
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
  const size_t slot = EditSlot(m.serial);
  const auto directory = m.VictimDirectory();
  if (preview && intents_.Conflicts(m)) return Error(KYTESTORE_BUSY);
  if (directory && !freeze) {
    if (auto s = RequireEmpty(directory); !s.ok()) return s;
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
  Receipt applied{m.serial, Lock::Applied, m.Scoped() ? m : NamespaceEdit{}};
  auto s = t.Put(kTransactions, kParticipant, slot, applied.Encode());
  if (s.ok()) s = t.Stage(config_.capacity, preview);
  if (!s.ok() || preview) return s;
  // Only the inode homes change their links, after staging the edit and its Applied marker.
  // A same-parent move can change the durable representation while keeping this link intact.
  if (m.directory && victim && Local(victim)) parents_.Erase(victim);
  if (source_home && r.parent != r.destination) parents_.Move(m.source, r.destination);
  if (freeze) {
    if (!intents_.Freeze(m.source, {r.parent, r.name})) return Error(KYTESTORE_CORRUPTION);
  } else if (directory)
    intents_.Remove(directory);
  intents_.Install(slot, std::move(applied));
  return {};
}
Status FileSystem::Participate(const Request& r, Reply& out) {
  auto phase = static_cast<Phase>(r.limit);
  auto count = config_.options.shard_count;
  Tables t(journal_);
  if (phase == Phase::LoadDecision || phase == Phase::SaveDecision) {
    if (config_.shard) return Conflict();
    if (phase == Phase::LoadDecision) {
      if (r.destination >= kEditSlots) return Conflict();
      auto s = t.Get(kTransactions, kDecision, r.destination, out.data);
      if (s.code == KYTESTORE_NOT_FOUND) {
        out.data = NamespaceEdit{r.destination << 56}.Encode();
        return {};
      }
      return s;
    }
    NamespaceEdit m;
    if (!m.Decode(r.data, count)) return Error(KYTESTORE_INVALID_ARGUMENT);
    auto s = t.Put(kTransactions, kDecision, EditSlot(m.serial), r.data);
    return s.ok() ? t.Stage(config_.capacity) : s;
  }
  if (phase == Phase::Inspect) {
    if (intents_.Global()) return Error(KYTESTORE_BUSY);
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
  NamespaceEdit m;
  if (!m.Decode(r.data, count) || m.state == Decision::Idle || !m.Participates(config_.shard, count))
    return Error(KYTESTORE_INVALID_ARGUMENT);
  const auto slot = EditSlot(m.serial);
  const auto& previous = intents_.At(slot);
  const auto serial = previous.serial;
  const auto lock_state = previous.lock;
  if (m.serial < serial) return Conflict();
  if (m.serial == serial && previous.intent.serial) {
    auto copy = m;
    copy.state = previous.intent.state;
    if (copy.Encode() != previous.intent.Encode()) return Conflict();
  }
  auto persist = [&](Lock lock) {
    Receipt next{m.serial, lock, lock != Lock::Released && m.Scoped() ? m : NamespaceEdit{}};
    auto s = t.Put(kTransactions, kParticipant, slot, next.Encode());
    if (s.ok()) s = t.Stage(config_.capacity);
    if (s.ok()) intents_.Install(slot, std::move(next));
    return s;
  };
  if (phase == Phase::Prepare) {
    if (m.serial == serial) return lock_state == Lock::Prepared ? Status{} : Conflict();
    if (lock_state != Lock::Released || m.state != Decision::Preparing) return Conflict();
    if (intents_.Global()) return Error(KYTESTORE_BUSY);
    // Prepare serializes the writer check with new grants on the victim
    // owner. A committed decision must replay without rechecking the clock.
    if (r.destination) {
      if (m.directory || m.edit.op != Op::Replace ||
          (r.destination != kOpenReplace && r.destination != (kOpenReplace | kOpenSingleWriter)))
        return Error(KYTESTORE_INVALID_ARGUMENT);
      if (m.target && Local(m.target)) {
        auto s = CheckWriters(t, m.target, static_cast<uint32_t>(r.destination));
        if (!s.ok()) return s;
      }
    }
    auto s = StageNamespaceEdit(m, true);
    return s.ok() ? persist(Lock::Prepared) : s;
  }
  if (phase == Phase::Apply) {
    if (m.serial != serial || m.state != Decision::Committed) return Conflict();
    // Release only follows a full set of acknowledged applies. Repeating
    // recovery after partial unlock cannot execute an old edit twice.
    return lock_state == Lock::Prepared ? StageNamespaceEdit(m, false) : Status{};
  }
  if (phase != Phase::Release) return Error(KYTESTORE_INVALID_ARGUMENT);
  if (m.serial == serial && lock_state == Lock::Released) return {};
  if ((lock_state != Lock::Released && m.serial != serial) ||
      ((m.state == Decision::Committed) != (lock_state == Lock::Applied)))
    return Conflict();
  // Record even an abort that overtook a delayed prepare.
  return persist(Lock::Released);
}
}  // namespace neofs
