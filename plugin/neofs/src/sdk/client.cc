#include "sdk/client_impl.h"
#include "space/usage.h"

namespace neofs::sdk {
bool FileInfo::IsStriped() const { return directory && neofs::IsStriped(inode); }
Client::Client() : impl_(std::make_unique<Impl>()) {}
Client::~Client() = default;
Status Client::Open(const Options& options) { return impl_->Open(options); }
Status Client::GetScheme(std::string& out) const {
  if (!impl_->info.filesystem_id) return Error(KYTESTORE_CLOSED);
  const auto& uri = impl_->paths.Uri();
  out.assign(uri, 0, uri.find(':'));
  return {};
}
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
Status Client::ResolveExistingPath(std::string_view path, std::string& out) const {
  std::string absolute;
  auto s = ResolvePath(path, absolute);
  if (!s.ok()) return s;
  FileInfo info;
  s = Stat(absolute, info);
  if (s.ok()) out = std::move(absolute);
  return s;
}
Status Client::HasPathCapability(std::string_view path, std::string_view capability, bool& supported) const {
  if (capability.empty()) return Error(KYTESTORE_INVALID_ARGUMENT);
  std::string absolute;
  auto s = ResolvePath(path, absolute);
  if (!s.ok()) return s;
  std::string key(capability);
  for (char& c : key)
    if ('A' <= c && c <= 'Z') c += 'a' - 'A';
  supported = key == "fs.capability.paths.append" || key == "fs.capability.paths.truncate" ||
              key == "fs.capability.lease.recoverable" || key == "fs.capability.virtual.block.locations";
  return {};
}
Status Client::MakeQualified(std::string_view path, std::string& out) const {
  if (!impl_->info.filesystem_id) return Error(KYTESTORE_CLOSED);
  std::string storage;
  if (!impl_->paths.Normalize(path, storage)) return Error(KYTESTORE_INVALID_ARGUMENT);
  out = impl_->paths.Qualified(path);
  return {};
}
Status Client::GetFilesystemInfo(FilesystemInfo& out) const { return impl_->ops.GetFilesystemInfo(out); }
Status Client::StatFS(FilesystemUsage& out) const {
  SpaceUsage usage;
  auto s = GetSpaceUsage(usage, 0);
  return s.ok() ? space::Reachable(usage, out) : s;
}
Status Client::GetSpaceUsage(SpaceUsage& out, uint32_t max_age_ms) const {
  return impl_->ops.GetSpaceUsage(out, max_age_ms);
}
Status Client::GetStatus(FilesystemStatus& out) const {
  SpaceUsage usage;
  auto s = GetSpaceUsage(usage);
  if (!s.ok()) return s;
  FilesystemStatus status;
  if (auto ready = space::Reachable(usage, status.used); !ready.ok()) return ready;
  // Only visible file lengths count towards the soft capacity.
  status.used.logical_bytes = usage.user_bytes;
  if (usage.capacity_bytes) {
    status.capacity_bytes = usage.capacity_bytes;
    status.remaining_bytes = usage.capacity_bytes - std::min(usage.capacity_bytes, usage.user_bytes);
  }
  out = status;
  return {};
}
Status Client::GetStats(uint16_t shard, Stats& out) const { return impl_->ops.GetStats(shard, out); }
ClientStats Client::GetClientStats() const {
  auto stats = impl_->ops.GetClientStats();
  if (impl_->reads) impl_->reads->Statistics(stats);
  if (impl_->writes) impl_->writes->Statistics(stats);
  return stats;
}
}  // namespace neofs::sdk
