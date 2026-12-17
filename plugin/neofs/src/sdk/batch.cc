#include "sdk/client_impl.h"

namespace neofs::sdk {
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
