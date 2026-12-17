#include "sdk/client_impl.h"

namespace neofs::sdk {
bool FileInfo::IsStriped() const { return directory && neofs::IsStriped(inode); }
Client::Client() : impl_(std::make_unique<Impl>()) {}
Client::~Client() = default;
Status Client::Open(const Options& options) { return impl_->Open(options); }
Status Client::GetUri(std::string& out) const {
  if (!impl_->info.filesystem_id) return Error(KYTESTORE_CLOSED);
  out = impl_->paths.Uri();
  return {};
}
Status Client::GetWorkingDirectory(std::string& out) const {
  if (!impl_->info.filesystem_id) return Error(KYTESTORE_CLOSED);
  out = impl_->paths.Get();
  return {};
}
Status Client::SetWorkingDirectory(std::string_view path) {
  std::string absolute;
  auto s = ResolvePath(path, absolute);
  if (!s.ok()) return s;
  // A working directory may be selected before mkdir. Existence and type
  // belong to each subsequent operation, including after a rename.
  impl_->paths.Set(std::move(absolute));
  return {};
}
Status Client::ResolvePath(std::string_view path, std::string& out) const {
  if (!impl_->info.filesystem_id) return Error(KYTESTORE_CLOSED);
  std::string storage;
  if (!impl_->paths.Normalize(path, storage)) return Error(KYTESTORE_INVALID_ARGUMENT);
  out.assign(path);
  return {};
}
Status Client::MakeQualified(std::string_view path, std::string& out) const {
  std::string absolute;
  auto s = ResolvePath(path, absolute);
  if (s.ok()) out = impl_->paths.Qualified(absolute);
  return s;
}
Status Client::GetFilesystemInfo(FilesystemInfo& out) const { return impl_->ops.GetFilesystemInfo(out); }
Status Client::StatFS(FilesystemUsage& out) const { return impl_->ops.StatFS(out); }
Status Client::GetStatus(FilesystemStatus& out) const {
  FilesystemStatus status;
  // The segment limit bounds metadata only. Data Blobs can keep growing.
  auto s = StatFS(status.used);
  if (s.ok()) out = status;
  return s;
}
Status Client::GetStats(uint16_t shard, Stats& out) const { return impl_->ops.GetStats(shard, out); }
ClientStats Client::GetClientStats() const {
  auto stats = impl_->ops.GetClientStats();
  if (impl_->reads) impl_->reads->Statistics(stats);
  return stats;
}
}  // namespace neofs::sdk
