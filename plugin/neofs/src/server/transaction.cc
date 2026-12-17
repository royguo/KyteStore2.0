#include "server/service.h"

namespace neofs {
Status Service::Exchange(uint16_t shard, const Request& r, Reply& out) {
  if (!Healthy()) return Error(KYTESTORE_UNAVAILABLE);
  if (shard != shard_) return exchange_ ? exchange_(shard, r, out) : Error(KYTESTORE_UNAVAILABLE);
  Job job;
  job.request = r;
  auto s = Submit(job);
  if (!s.ok()) return s;
  out = std::move(job.reply);
  return Error(job.code);
}
Status Service::Save(const NamespaceEdit& m) {
  Reply out;
  return Exchange(0, Command(Phase::SaveDecision, m.Encode()), out);
}
Status Service::Finish(NamespaceEdit& m) {
  if (m.state == Decision::Idle) return {};
  auto owners = m.Participants(count_);
  auto send = [&](Phase phase) {
    auto command = Command(phase, m.Encode());
    Status result;
    for (auto owner : owners) {
      Reply out;
      auto s = Exchange(owner, command, out);
      if (!s.ok()) result = s;
    }
    return result;
  };
  // All homes stay locked until every journal contains the edit. Recovery
  // aborts undecided edits and replays committed ones, including count updates.
  if (m.state == Decision::Committed) {
    auto s = send(Phase::Apply);
    if (!s.ok()) return s;
  }
  auto s = send(Phase::Release);
  if (!s.ok()) return s;
  m.state = Decision::Idle;
  return Save(m);
}
Status Service::Coordinate(const Request* edit, Inode expected, uint32_t admission) {
  if (shard_) return Error(KYTESTORE_INVALID_ARGUMENT);
  std::unique_lock guard(moves_, std::try_to_lock);
  if (!guard) return Error(KYTESTORE_BUSY);
  Reply out;
  auto s = Exchange(0, Command(Phase::LoadDecision), out);
  if (!s.ok()) return s;
  NamespaceEdit m;
  if (!m.Decode(out.data, count_)) return Error(KYTESTORE_CORRUPTION);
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
    if (IsStriped(dst.inode)) return Error(KYTESTORE_UNSUPPORTED);
  } else {
    if (src.directory != (edit->op == Op::Rmdir)) return Error(KYTESTORE_INVALID_ARGUMENT);
    if (IsStriped(src.inode)) return Error(KYTESTORE_UNSUPPORTED);
  }
  if (m.serial == UINT64_MAX) return Error(KYTESTORE_NO_SPACE);
  m = {m.serial + 1, Decision::Preparing, *edit, src.inode, dst.inode, src.directory};
  s = Save(m);
  if (!s.ok()) return s;
  for (auto owner : m.Participants(count_)) {
    Reply reply;
    s = Exchange(owner, Command(Phase::Prepare, m.Encode(), admission), reply);
    if (!s.ok()) break;
  }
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
