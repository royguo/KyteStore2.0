#include <map>

#include "index/filesystem.h"

namespace neofs {
// All slices have been checked for overlap. They reference the original
// Peer jobs, which stay alive until Commit. No concatenated payload is needed.
Status Files::WriteAligned(Inode id, File& file, const components::WritePlan& plan) {
  size_t count = 0;
  for (const auto& part : plan.Slices()) count += part.bytes.size() / kMaxFileBytes;
  std::vector<Payload> addresses(count);
  std::vector<DataLog::Pending> pending;
  pending.reserve(count);
  for (const auto& part : plan.Slices()) {
    auto index = part.offset / kMaxFileBytes;
    auto bytes = part.bytes;
    while (!bytes.empty()) {
      pending.push_back({id, index++, bytes.substr(0, kMaxFileBytes), &addresses[pending.size()]});
      bytes.remove_prefix(kMaxFileBytes);
    }
  }
  // Cut only covered runs. Gaps between positioned writes may contain
  // existing data, including an unaligned tail.
  for (size_t i = 0; i < count && pending[i].index < file.Blocks();) {
    const auto first = pending[i++].index;
    auto end = first + 1;
    while (i < count && pending[i].index == end) {
      ++end;
      ++i;
    }
    auto s = Discard(id, file, first, end);
    if (!s.ok()) return s;
  }
  auto s = log_.AppendMany(t_, pending);
  if (!s.ok()) return s;
  s = Place(file, pending);
  if (!s.ok()) return s;
  file.size = plan.End();
  return Store(id, file);
}

Status FileSystem::TryWriteRanges(std::span<const Request* const> requests, std::span<uint64_t> offsets, bool& staged) {
  staged = false;
  if (requests.size() != offsets.size()) return Error(KYTESTORE_INTERNAL);
  if (lock_ != Lock::Released || requests.size() < 2) return {};
  struct Target {
    File file;                   // Original image until all requests pass admission.
    components::WritePlan plan;  // Shared by names, redirects and handles for the same inode.
    explicit Target(File image) : file(std::move(image)), plan(file.size, kMaxFileBytes) {}
  };
  Tables tables(journal_);
  Files files(tables, data_, config_.inlined_filesize_upper_limit);
  std::map<Inode, Target> targets;
  // Resolve names, validate each individual lease and assign every append
  // offset in FIFO order before changing either the index or the data tail.
  for (size_t i = 0; i < requests.size(); ++i) {
    const auto& r = *requests[i];
    if ((r.op != Op::Append && r.op != Op::PWrite) || !Validate(r, config_.shard, config_.options.shard_count).ok())
      return {};
    Inode id = r.parent;
    if (!r.direct) {
      Attach(r);
      if (!parents_.Contains(r.parent)) return {};
      Record entry;
      auto s = tables.Find(r.parent, Key(r.name), entry);
      if (!s.ok()) return s.code == KYTESTORE_NOT_FOUND ? Status{} : s;
      if (entry.directory || !Local(entry.inode)) return {};
      id = entry.inode;
    }
    if (r.token) {
      auto s = CheckOpen(tables, id, r.token);
      if (!s.ok()) return s.code == KYTESTORE_CLOSED ? Status{} : s;
    }
    auto it = targets.find(id);
    if (it == targets.end()) {
      File image;
      auto s = files.Load(id, image);
      if (!s.ok()) return s.code == KYTESTORE_NOT_FOUND ? Status{} : s;
      if (!image.small.empty()) return {};
      it = targets.try_emplace(id, std::move(image)).first;
    }
    auto& target = it->second;
    if (target.file.unlinked && !r.token) return {};
    std::optional<uint64_t> offset;
    if (r.op == Op::PWrite) offset = r.destination;
    if (!target.plan.Add(offset, r.Bytes(), offsets[i])) return {};
  }
  for (auto& [id, target] : targets)
    if (!target.plan.Order()) return {};

  auto mark = data_.Save();
  // The preceding group may end with B. Place B's continuation before A
  // even if this group contains only one queued request per file. Place()
  // still proves physical and logical adjacency, including Blob rollover.
  auto first = targets.find(mark.tail.inode);
  if (first != targets.end() && (mark.tail.length != kMaxFileBytes ||
                                 first->second.plan.Slices().front().offset / kMaxFileBytes != mark.tail.index + 1))
    first = targets.end();
  Status s;
  if (first != targets.end()) s = files.WriteAligned(first->first, first->second.file, first->second.plan);
  for (auto it = targets.begin(); s.ok() && it != targets.end(); ++it) {
    if (it == first) continue;
    s = files.WriteAligned(it->first, it->second.file, it->second.plan);
  }
  if (s.ok()) {
    s = tables.Stage(config_.capacity);
    if (s.ok()) {
      staged = true;
      return {};
    }
    // A metadata capacity rejection occurs before publication or data IO.
    // Return each caller's normal FIFO result under pressure.
    if (s.code == KYTESTORE_NO_SPACE) s = {};
  }
  data_.Rollback(mark);
  return s;
}
}  // namespace neofs
