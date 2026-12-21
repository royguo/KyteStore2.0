#include "server/service.h"

namespace neofs {
Status Service::Exchange(uint16_t shard, const Request& r, Reply& out, components::FanoutGroup* group) {
  if (!Healthy()) return Error(KYTESTORE_UNAVAILABLE);
  if (shard != shard_) return exchange_ ? exchange_(shard, r, out, group) : Error(KYTESTORE_UNAVAILABLE);
  // The FIFO can wait on a native condition. Only the caller may enter it,
  // even when a helper picks up the coordinator's own participant.
  Job job;
  job.request = r;
  Status s;
  auto submit = [&] { s = Submit(job); };
  if (group)
    group->OnCaller(submit);
  else
    submit();
  if (!s.ok()) return s;
  out = std::move(job.reply);
  return Error(job.code);
}
Status Service::Save(const NamespaceEdit& m) {
  Reply out;
  auto& slot = edits_[EditSlot(m.serial)];
  if (m.state != Decision::Idle) slot.pending.emplace(m.edit.parent, m.edit.name);
  auto s = Exchange(0, Command(Phase::SaveDecision, m.Encode()), out);
  if (s.ok() && m.state == Decision::Idle) slot.pending.reset();
  return s;
}
Status Service::Broadcast(const NamespaceEdit& m, Phase phase, uint32_t admission) {
  auto owners = m.Participants(count_);
  const auto command = Command(phase, m.Encode(), admission);
  auto call = [&](uint16_t owner, components::FanoutGroup* group = nullptr) {
    Reply reply;
    return Exchange(owner, command, reply, group);
  };
  // Stop issuing positive confirmations before invalidating any remote copy.
  // The home is a participant even when outside the directory stripe.
  if (phase == Phase::Prepare && m.VictimDirectory()) {
    const auto home = static_cast<uint16_t>(m.VictimDirectory());
    auto s = call(home);
    if (!s.ok()) return s;
    owners.erase(home);
  } else if (phase == Phase::Apply && (m.edit.op == Op::Rmdir || m.edit.op == Op::Unlink)) {
    // Remove the name before retiring a foreign inode. A reader may still
    // have an open handle, but a new lookup cannot return a dangling name.
    const auto parent = Route(m.edit.parent, m.edit.name, count_);
    auto s = call(parent);
    if (!s.ok()) return s;
    owners.erase(parent);
  }
  std::vector<uint16_t> ids(owners.begin(), owners.end());
  std::vector<Status> replies(ids.size());
  size_t width = m.VictimDirectory() ? std::min<uint32_t>(4, config_.read_parallelism) : 1;
  if (width == 1 || ids.size() < 2) {
    for (size_t i = 0; i < ids.size(); ++i) replies[i] = call(ids[i]);
  } else {
    components::FanoutGroup group;
    helpers_.Run(
        ids.size(), width, [&](size_t i) { replies[i] = call(ids[i], &group); }, {}, &group);
  }
  for (const auto& s : replies)
    if (!s.ok()) return s;
  return {};
}

Status Service::Finish(NamespaceEdit& m) {
  if (m.state == Decision::Idle) return {};
  // Keep the affected names reserved until every journal contains the edit. Recovery
  // aborts undecided edits and replays committed ones, including count updates.
  if (m.state == Decision::Committed) {
    auto s = Broadcast(m, Phase::Apply);
    if (!s.ok()) return s;
  }
  auto s = Broadcast(m, Phase::Release);
  if (!s.ok()) return s;
  m.state = Decision::Idle;
  return Save(m);
}
Status Service::Coordinate(size_t slot, const Request* edit, Inode expected, uint32_t admission) {
  if (shard_) return Error(KYTESTORE_INVALID_ARGUMENT);
  Reply out;
  auto s = Exchange(0, Command(Phase::LoadDecision, {}, slot), out);
  if (!s.ok()) return s;
  NamespaceEdit m;
  if (!m.Decode(out.data, count_) || EditSlot(m.serial) != slot) return Error(KYTESTORE_CORRUPTION);
  if (m.state == Decision::Idle)
    edits_[slot].pending.reset();
  else
    edits_[slot].pending.emplace(m.edit.parent, m.edit.name);
  s = Finish(m);
  if (!s.ok() || !edit) return s;
  auto probe = [&](Inode parent, const std::string& name, Entry& entry) {
    auto q = Command(Phase::Inspect);
    q.parent = parent;
    q.name = name;
    Reply result;
    auto status = Exchange(Route(parent, name, count_), q, result);
    if (status.ok() && !result.entries.empty()) entry = result.entries.front();
    return status;
  };
  Entry src{}, dst{};
  s = probe(edit->parent, edit->name, src);
  if (!s.ok()) return s;
  if (!src.inode) return Error(KYTESTORE_NOT_FOUND);
  // Prepare verifies this same identity again under the participant lock.
  if (expected && src.inode != expected) return Error(KYTESTORE_CONFLICT);
  if (edit->op == Op::Link) {
    // A link never consumes the target. Check absence under its owner's
    // Prepare lock, saving a separate destination lookup.
    if (src.directory) return Error(KYTESTORE_INVALID_ARGUMENT);
    if (edit->parent == edit->destination && edit->name == edit->data) return Error(KYTESTORE_ALREADY_EXISTS);
  } else if (IsRename(edit->op)) {
    if (edit->parent == edit->destination && edit->name == edit->data) return {};
    s = probe(edit->destination, edit->data, dst);
    if (!s.ok()) return s;
    if (dst.inode && edit->op != Op::Replace) return Error(KYTESTORE_ALREADY_EXISTS);
    if (dst.inode && src.directory != dst.directory) return Error(KYTESTORE_INVALID_ARGUMENT);
  } else {
    if (src.directory != (edit->op != Op::Unlink)) return Error(KYTESTORE_INVALID_ARGUMENT);
  }
  if ((m.serial & kEditSerialMask) == kEditSerialMask) return Error(KYTESTORE_NO_SPACE);
  m = {m.serial + 1, Decision::Preparing, *edit, src.inode, dst.inode, src.directory};
  s = Save(m);
  if (!s.ok()) return s;
  s = Broadcast(m, Phase::Prepare, admission);
  // Only this coordinator changes a directory's parent. Prepared destination
  // parents cannot disappear. Unrelated ancestors can still serve traffic.
  if (s.ok() && m.directory && IsRename(edit->op)) {
    std::set<Inode> visited;
    for (auto id = edit->destination; id != kRoot;) {
      if (id == m.source) {
        s = Error(KYTESTORE_INVALID_ARGUMENT);
        break;
      }
      if (!visited.insert(id).second) {
        s = Error(KYTESTORE_CORRUPTION);
        break;
      }
      auto q = Command(Phase::Parent);
      q.parent = id;
      Reply parent;
      s = Exchange(static_cast<uint16_t>(id), q, parent);
      if (!s.ok()) break;
      Decoder d(parent.data);
      id = d.U64();
      if (!d.Done() || !ValidDirectory(id, count_)) {
        s = Error(KYTESTORE_CORRUPTION);
        break;
      }
    }
  }
  if (!s.ok()) {
    auto abort = Finish(m);
    return abort.ok() ? s : Error(KYTESTORE_UNAVAILABLE);
  }
  m.state = Decision::Committed;
  s = Save(m);
  // Never infer abort from a lost decision reply. The next pass reloads
  // the durable coordinator record before sending any participant command.
  if (!s.ok() || !Finish(m).ok()) return Error(KYTESTORE_OUTCOME_UNKNOWN);
  return {};
}
}  // namespace neofs
