#include <map>

#include "index/extent_index.h"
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
  std::vector<FileExtent> retired;
  ExtentIndex index(t_, id);
  for (size_t i = 0; i < count && pending[i].index < file.Blocks();) {
    const auto first = pending[i++].index;
    auto end = first + 1;
    while (i < count && pending[i].index == end) {
      ++end;
      ++i;
    }
    auto s = index.Cut(file.first, first, std::min(end, file.Blocks()), retired);
    if (!s.ok()) return s;
  }
  // Match the old addresses emitted by Cut without probing the index again.
  // AppendMany retains only previously cached blocks, after a successful
  // commit. An abandoned group may evict a hit but cannot publish new bytes.
  size_t j = 0;
  for (const auto& old : retired) {
    while (j < pending.size() && pending[j].index < old.block) ++j;
    for (auto block = old.block; block < old.End(); ++block, ++j) {
      if (j == pending.size() || pending[j].index != block) return Error(KYTESTORE_CORRUPTION);
      addresses[j] = old.At(block);
      pending[j].replaces = true;
    }
  }
  // One catalog edit per source Blob even for scattered replacements.
  std::sort(retired.begin(), retired.end(),
            [](const auto& a, const auto& b) { return std::tie(a.segment, a.offset) < std::tie(b.segment, b.offset); });
  auto s = log_.ReleaseMany(t_, retired);
  if (s.ok()) s = log_.AppendMany(t_, pending);
  if (!s.ok()) return s;
  s = Place(file, pending);
  if (!s.ok()) return s;
  file.size = plan.End();
  file.times.modified = t_.EditTime();
  return Store(id, file);
}

Status Files::WriteMany(Inode id, File& file, std::span<const BatchItem> ranges) {
  // All ranges share the lease and one private Tables edit. Fast-path
  // full blocks. For partial overlaps, each read-modify-write must see
  // all prior writes in this request, including bytes still in DataLog.
  components::WritePlan plan(file.size, kMaxFileBytes);
  bool aligned = file.small.empty();
  for (const auto& item : ranges) {
    uint64_t assigned;
    if (!aligned || !plan.Add(WriteOffset(item), item.Bytes(), assigned)) {
      aligned = false;
      break;
    }
  }
  if (aligned && plan.Order()) return WriteAligned(id, file, plan);
  for (const auto& item : ranges) {
    auto s = Write(id, file, WriteOffset(item), item.Bytes());
    if (!s.ok()) return s;
  }
  return {};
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
  Tables tables(journal_, Tables::Access::Edit, Now());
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
    } else {
      // Decline the entire optimization. The FIFO will return BUSY only to
      // conflicting path writes and still process the admitted neighbors.
      auto s = CheckWriters(tables, id);
      if (!s.ok()) return s.code == KYTESTORE_BUSY ? Status{} : s;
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
    if (!target.file.nlink && !r.token) return {};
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
