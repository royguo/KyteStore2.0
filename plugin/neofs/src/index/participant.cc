#include "index/filesystem.h"

namespace neofs {
static constexpr uint64_t kParticipant = 1, kDecision = 2;
static Status Conflict() { return Error(KYTESTORE_CONFLICT); }
static std::string Marker(uint64_t id, uint8_t state) {
  Encoder e;
  e.U64(id);
  e.U8(state);
  return std::move(e.bytes);
}
Status FileSystem::Open(PublishedPrefix expected) {
  auto s = journal_.Recover(
      parents_, expected, [this] { return config_.verify_on_open ? gc::VerifyCatalog(journal_, config_) : Status{}; });
  if (!s.ok()) return s;
  s = RecoverWriters();
  if (!s.ok()) return s;
  Tables t(journal_);
  std::string bytes;
  s = t.Get(kTransactions, kParticipant, 0, bytes);
  if (s.code == KYTESTORE_NOT_FOUND) return {};
  if (!s.ok()) return s;
  Decoder d(bytes);
  serial_ = d.U64();
  lock_ = static_cast<Lock>(d.U8());
  if (!serial_ || lock_ > Lock::Applied || !d.Done()) return Error(KYTESTORE_CORRUPTION);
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
  // The parent may be an immutable striped anchor owned elsewhere. Its
  // own participant verifies existence before a decision can be recorded.
  for (auto id : {r.parent, r.destination})
    if (id && id != kRoot && Local(id) && !parents_.Contains(id)) return Error(KYTESTORE_NOT_FOUND);
  auto verify = [&](Inode parent, const std::string& name, Inode expected) -> Status {
    const Record* row;
    auto s = t.Fetch(parent, Key(name), row);
    if (!s.ok()) return s;
    if (!row) return expected ? Conflict() : Status{};
    if (link && !expected) return Error(KYTESTORE_ALREADY_EXISTS);
    return row->inode == expected && row->directory == m.directory ? Status{} : Conflict();
  };
  if (src == config_.shard) {
    auto s = verify(r.parent, r.name, m.source);
    if (s.ok() && !link && !aliases) s = t.Set(r.parent, Key(r.name), std::nullopt);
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
  const auto victim = link || aliases ? 0 : rename ? m.target : m.source;
  if (victim && Local(victim)) {
    if (m.directory) {
      if (IsStriped(victim)) return Error(KYTESTORE_UNSUPPORTED);
      if (parents_.ParentOf(victim) != (rename ? r.destination : r.parent)) return Conflict();
      if (!Empty(victim)) return Error(KYTESTORE_BUSY);
      auto drop = t.Drop(kDirectoryTimes, victim);
      if (!drop.ok()) return drop;
      if (dst != config_.shard) {
        auto s = t.Drop(kParentLinks, victim);
        if (!s.ok()) return s;
      }
    } else {
      auto s = DropLink(t, victim);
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
  auto s = t.Put(kTransactions, kParticipant, 0, Marker(m.serial, static_cast<uint8_t>(Lock::Applied)));
  if (s.ok()) s = t.Stage(config_.capacity, preview);
  if (!s.ok() || preview) return s;
  // Only the inode homes change their links, after staging the edit and its Applied marker.
  // A same-parent move can change the durable representation while keeping this link intact.
  if (m.directory && victim && Local(victim)) parents_.Erase(victim);
  if (source_home && r.parent != r.destination) parents_.Move(m.source, r.destination);
  lock_ = Lock::Applied;
  return {};
}
Status FileSystem::Participate(const Request& r, Reply& out) {
  auto phase = static_cast<Phase>(r.limit);
  auto count = config_.options.shard_count;
  Tables t(journal_);
  if (phase == Phase::LoadDecision || phase == Phase::SaveDecision) {
    if (config_.shard) return Conflict();
    if (phase == Phase::LoadDecision) {
      auto s = t.Get(kTransactions, kDecision, 0, out.data);
      if (s.code == KYTESTORE_NOT_FOUND) {
        out.data = NamespaceEdit{}.Encode();
        return {};
      }
      return s;
    }
    NamespaceEdit m;
    if (!m.Decode(r.data, count)) return Error(KYTESTORE_INVALID_ARGUMENT);
    auto s = t.Put(kTransactions, kDecision, 0, r.data);
    return s.ok() ? t.Stage(config_.capacity) : s;
  }
  if (phase == Phase::Inspect) {
    if (lock_ != Lock::Released) return Error(KYTESTORE_BUSY);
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
  if (!m.Decode(r.data, count) || m.state == Decision::Idle || !m.Participants(count).contains(config_.shard))
    return Error(KYTESTORE_INVALID_ARGUMENT);
  if (m.serial < serial_) return Conflict();
  auto persist = [&](Lock lock) {
    auto s = t.Put(kTransactions, kParticipant, 0, Marker(m.serial, static_cast<uint8_t>(lock)));
    if (s.ok()) s = t.Stage(config_.capacity);
    if (s.ok()) {
      serial_ = m.serial;
      lock_ = lock;
    }
    return s;
  };
  if (phase == Phase::Prepare) {
    if (m.serial == serial_) return lock_ == Lock::Prepared ? Status{} : Conflict();
    if (lock_ != Lock::Released || m.state != Decision::Preparing) return Conflict();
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
    if (m.serial != serial_ || m.state != Decision::Committed) return Conflict();
    // Release only follows a full set of acknowledged applies. Repeating
    // recovery after partial unlock cannot execute an old edit twice.
    return lock_ == Lock::Prepared ? StageNamespaceEdit(m, false) : Status{};
  }
  if (phase != Phase::Release) return Error(KYTESTORE_INVALID_ARGUMENT);
  if (m.serial == serial_ && lock_ == Lock::Released) return {};
  if ((lock_ != Lock::Released && m.serial != serial_) ||
      ((m.state == Decision::Committed) != (lock_ == Lock::Applied)))
    return Conflict();
  // Record even an abort that overtook a delayed prepare.
  return persist(Lock::Released);
}
}  // namespace neofs
