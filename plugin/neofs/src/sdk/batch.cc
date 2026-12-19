#include <map>

#include "sdk/client_impl.h"

namespace neofs::sdk {
Status Client::StatPaths(std::span<const std::string> paths, std::vector<PathInfo>& out) const {
  if (!impl_->info.filesystem_id) return Error(KYTESTORE_CLOSED);
  const auto cwd = impl_->paths.Get();
  std::vector<PathInfo> result(paths.size());
  // Bound temporary name storage. Parent views refer to the fixed-size
  // result array and remain stable through all lookups in this window.
  for (size_t first = 0; first < paths.size(); first += kMaxReadBatch) {
    struct Group {
      std::vector<size_t> slots;       // Positions in caller order.
      std::vector<std::string> names;  // Basenames for one parent resolution.
    };
    std::map<std::string_view, Group> groups;
    const auto end = std::min(paths.size(), first + kMaxReadBatch);
    for (size_t i = first; i < end; ++i) {
      std::string_view path = paths[i];
      auto& row = result[i];
      std::string storage;
      if (!impl_->paths.Normalize(path, storage, cwd)) return Error(KYTESTORE_INVALID_ARGUMENT);
      row.path.assign(path);
      if (path == "/") {
        row.file = {"/", kRoot, true, 0};
        continue;
      }
      internal::Leaf leaf;
      if (!leaf.Split(row.path)) return Error(KYTESTORE_INVALID_ARGUMENT);
      auto& group = groups[leaf.parent];
      group.slots.push_back(i);
      group.names.emplace_back(leaf.name);
    }
    for (auto& [parent, group] : groups) {
      std::vector<StatResult> rows;
      auto s = StatMany(parent, group.names, rows, ReadOrder::kDirectoryHash);
      if (!s.ok()) return s;
      if (rows.size() != group.slots.size()) return Error(KYTESTORE_PROTOCOL_ERROR);
      for (size_t i = 0; i < rows.size(); ++i) {
        if (!rows[i].status.ok()) {
          auto failure = rows[i].status;
          if (failure.message.empty()) failure.message = result[group.slots[i]].path;
          return failure;
        }
        result[group.slots[i]].file = std::move(rows[i].entry);
      }
    }
  }
  out = std::move(result);
  return {};
}

Status Client::StatMany(DirectoryRef parent, const std::vector<std::string>& names, std::vector<StatResult>& out,
                        ReadOrder order) const {
  return impl_->At(parent, [&](Inode id) { return impl_->ops.LookupMany(id, names, out, order); });
}
Status Client::PRead(DirectoryRef parent, const std::vector<std::string>& names, std::vector<BatchResult>& out,
                     ReadOrder order) const {
  return impl_->At(parent, [&](Inode id) { return impl_->ops.PRead(id, names, out, order); });
}
Status Client::MultiPRead(DirectoryRef parent, const std::vector<RangeInput>& ranges,
                          std::vector<BatchResult>& out) const {
  return impl_->At(parent, [&](Inode id) { return impl_->ops.MultiPRead(id, ranges, out); });
}
std::future<ReadBatchResult> Client::PReadAsync(DirectoryRef parent, const std::vector<std::string>& names,
                                                ReadOrder order) const {
  std::string storage;
  if (!impl_->Normalize(parent, storage))
    return internal::ReadQueue::Failure<ReadBatchResult>(KYTESTORE_INVALID_ARGUMENT);
  return impl_->reads ? impl_->reads->Files(parent, names, order)
                      : internal::ReadQueue::Failure<ReadBatchResult>(KYTESTORE_CLOSED);
}
std::future<ReadBatchResult> Client::MultiPReadAsync(DirectoryRef parent, const std::vector<RangeInput>& ranges) const {
  std::string storage;
  if (!impl_->Normalize(parent, storage))
    return internal::ReadQueue::Failure<ReadBatchResult>(KYTESTORE_INVALID_ARGUMENT);
  return impl_->reads ? impl_->reads->Ranges(parent, ranges)
                      : internal::ReadQueue::Failure<ReadBatchResult>(KYTESTORE_CLOSED);
}
Status Client::CreateFiles(DirectoryRef parent, const std::vector<FileInput>& files,
                           std::vector<BatchResult>& out) const {
  return impl_->At(parent, [&](Inode id) { return impl_->ops.CreateFiles(id, files, out); });
}
Status Client::IngestFiles(DirectoryRef parent, const std::vector<std::string>& paths, std::vector<BatchResult>& out,
                           IngestOptions options) const {
  return impl_->At(parent, [&](Inode id) { return impl_->ops.IngestFiles(id, paths, out, options); });
}
Status Client::IngestFiles(DirectoryRef parent, const std::vector<FileSource>& files, std::vector<BatchResult>& out,
                           IngestOptions options) const {
  return impl_->At(parent, [&](Inode id) { return impl_->ops.IngestFiles(id, files, out, options); });
}
Status Client::WriteFiles(DirectoryRef parent, const std::vector<FileInput>& files,
                          std::vector<BatchResult>& out) const {
  return impl_->At(parent, [&](Inode id) { return impl_->ops.WriteFiles(id, files, out); });
}
Status Client::UnlinkMany(DirectoryRef parent, const std::vector<std::string>& names,
                          std::vector<BatchResult>& out) const {
  return impl_->At(parent, [&](Inode id) { return impl_->ops.UnlinkMany(id, names, out); });
}
Status Client::RenameMany(DirectoryRef parent, DirectoryRef new_parent, const std::vector<RenameInput>& moves,
                          std::vector<BatchResult>& out, RenameMode mode) const {
  return impl_->Parents(parent, new_parent,
                        [&](Inode src, Inode dst) { return impl_->ops.RenameMany(src, dst, moves, out, mode); });
}
}  // namespace neofs::sdk
