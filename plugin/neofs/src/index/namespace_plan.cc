#include "index/namespace_plan.h"

#include "codec.h"

namespace neofs {
std::optional<uint16_t> NamespaceEdit::First(Phase phase, uint16_t count) const {
  // Stop remote confirmations at the directory home before invalidating copies.
  if (phase == Phase::Prepare && VictimDirectory()) return static_cast<uint16_t>(VictimDirectory());
  // Hide a foreign name before dropping its inode or decrementing its link count.
  if (phase == Phase::Apply && (edit.op == Op::Rmdir || edit.op == Op::Unlink))
    return Route(edit.parent, edit.name, count);
  return {};
}
Status NamespacePlan::Parse(const Request& request, uint16_t count) {
  auto& edit = edit_;
  if (!DecodeRequest(request.data, edit)) return Error(KYTESTORE_INVALID_ARGUMENT);
  expected_ = 0;
  if (Removal(edit.op) && !edit.data.empty()) {
    // Keep the guard in the decision. Every participant must distinguish
    // a recursive cleanup from an unconditional deletion after restart.
    if (!ValidRemovalGuard(edit.data, count, edit.op != Op::Unlink)) return Error(KYTESTORE_INVALID_ARGUMENT);
    expected_ = ExpectedInode(edit.data);
  }
  // Only a guarded CreateOrReplace may attach admission flags to an
  // exact replace. Older coordinators reject nonzero edit.limit.
  admission_ = 0;
  if (edit.op == Op::Link && request.destination) {
    expected_ = request.destination;
    if (!Sequence(expected_) || !ValidDirectory(expected_, count) || IsStriped(expected_))
      return Error(KYTESTORE_INVALID_ARGUMENT);
  } else if (edit.op == Op::Replace && edit.limit) {
    expected_ = request.destination;
    if (!Sequence(expected_) || !ValidDirectory(expected_, count) || IsStriped(expected_) ||
        (edit.limit != kOpenReplace && edit.limit != (kOpenReplace | kOpenSingleWriter)))
      return Error(KYTESTORE_INVALID_ARGUMENT);
    admission_ = edit.limit;
    edit.limit = 0;
  } else if (request.destination)
    return Error(KYTESTORE_INVALID_ARGUMENT);
  if (!ValidNamespaceEdit(edit, count)) return Error(KYTESTORE_INVALID_ARGUMENT);
  return {};
}
Status NamespacePlan::Inspect(uint16_t count, const transaction::Exchange& send, NamespaceEdit& m) const {
  const auto& edit = edit_;
  auto probe = [&](Inode parent, const std::string& name, Entry& entry) {
    auto q = Command(Phase::Inspect);
    q.parent = parent;
    q.name = name;
    Reply result;
    auto status = send(Route(parent, name, count), q, result);
    if (status.ok() && !result.entries.empty()) entry = result.entries.front();
    return status;
  };
  Entry src{}, dst{};
  auto s = probe(edit.parent, edit.name, src);
  if (!s.ok()) return s;
  if (!src.inode) return Error(KYTESTORE_NOT_FOUND);
  // Prepare verifies this same identity again under the participant lock.
  if (expected_ && src.inode != expected_) return Error(KYTESTORE_CONFLICT);
  if (edit.op == Op::Link) {
    // A link never consumes the target. Check absence under its owner's
    // Prepare lock, saving a separate destination lookup.
    if (src.directory) return Error(KYTESTORE_INVALID_ARGUMENT);
    if (edit.parent == edit.destination && edit.name == edit.data) return Error(KYTESTORE_ALREADY_EXISTS);
  } else if (IsRename(edit.op)) {
    if (edit.parent == edit.destination && edit.name == edit.data) return {};
    s = probe(edit.destination, edit.data, dst);
    if (!s.ok()) return s;
    if (dst.inode && edit.op != Op::Replace) return Error(KYTESTORE_ALREADY_EXISTS);
    if (dst.inode && src.directory != dst.directory) return Error(KYTESTORE_INVALID_ARGUMENT);
  } else {
    if (src.directory != (edit.op != Op::Unlink)) return Error(KYTESTORE_INVALID_ARGUMENT);
  }
  if ((m.serial & kEditSerialMask) == kEditSerialMask) return Error(KYTESTORE_NO_SPACE);
  m = {m.serial + 1, Decision::Preparing, edit, src.inode, dst.inode, src.directory};
  return {};
}
Status NamespacePlan::Validate(uint16_t count, const transaction::Exchange& send, const NamespaceEdit& m) const {
  // Only this coordinator changes a directory's parent. Prepared destination
  // parents cannot disappear. Unrelated ancestors can still serve traffic.
  if (!m.directory || !IsRename(edit_.op)) return {};
  std::set<Inode> visited;
  for (auto id = edit_.destination; id != kRoot;) {
    if (id == m.source) return Error(KYTESTORE_INVALID_ARGUMENT);
    if (!visited.insert(id).second) return Error(KYTESTORE_CORRUPTION);
    auto q = Command(Phase::Parent);
    q.parent = id;
    Reply parent;
    auto s = send(static_cast<uint16_t>(id), q, parent);
    if (!s.ok()) return s;
    Decoder d(parent.data);
    id = d.U64();
    if (!d.Done() || !ValidDirectory(id, count)) return Error(KYTESTORE_CORRUPTION);
  }
  return {};
}

// Source alone is sufficient to select a pending slot. It cannot identify a
// retry of a rename to a different destination or a guarded replacement.
bool NamespacePlan::Matches(const NamespaceEdit& prior) const {
  const auto& r = prior.edit;
  return edit_.op == r.op && edit_.parent == r.parent && edit_.name == r.name && edit_.destination == r.destination &&
         edit_.data == r.data && (!expected_ || prior.source == expected_);
}
}  // namespace neofs
