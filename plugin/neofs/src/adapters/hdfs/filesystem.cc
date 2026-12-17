#include "neofs/hdfs/filesystem.h"

#include <utility>

namespace neofs::sdk::hdfs {
static FileStatus Attributes(std::string path, const FileInfo& row) {
  return {std::move(path),          row.size,          row.directory, row.BlockSize(), row.Replication(),
          row.modification_time_ms, row.access_time_ms};
}

Status FileSystem::GetUri(std::string& uri) const { return client_.GetUri(uri); }
Status FileSystem::GetWorkingDirectory(std::string& path) const { return client_.GetWorkingDirectory(path); }
Status FileSystem::SetWorkingDirectory(std::string_view path) const { return client_.SetWorkingDirectory(path); }
Status FileSystem::ResolvePath(std::string_view path, std::string& absolute) const {
  return client_.ResolvePath(path, absolute);
}
Status FileSystem::MakeQualified(std::string_view path, std::string& uri) const {
  return client_.MakeQualified(path, uri);
}
uint64_t FileSystem::GetDefaultBlockSize() const { return client_.GetDefaultBlockSize(); }
uint16_t FileSystem::GetDefaultReplication() const { return client_.GetDefaultReplication(); }
Status FileSystem::GetStatus(FsStatus& out) const {
  FilesystemStatus usage;
  auto s = client_.GetStatus(usage);
  if (s.ok()) out = {usage.capacity_bytes, usage.used.physical_bytes, usage.remaining_bytes};
  return s;
}
Status FileSystem::GetFileStatus(std::string_view path, FileStatus& out) const {
  // Capture the shared working directory once. Use that same absolute path
  // for the lookup and its result even if another thread changes the cwd.
  std::string absolute;
  auto s = client_.ResolvePath(path, absolute);
  if (!s.ok()) return s;
  FileInfo row;
  s = client_.Stat(absolute, row);
  if (s.ok()) out = Attributes(std::move(absolute), row);
  return s;
}
Status FileSystem::Exists(std::string_view path, bool& found) const { return client_.Exists(path, found); }
Status FileSystem::IsFile(std::string_view path, bool& found) const { return client_.IsFile(path, found); }
Status FileSystem::IsDirectory(std::string_view path, bool& found) const { return client_.IsDirectory(path, found); }
Status FileSystem::Delete(std::string_view path, bool recursive) const {
  return recursive ? client_.RemoveTree(path) : client_.Remove(path);
}
Status FileSystem::Rename(std::string_view source, std::string_view destination) const {
  return client_.Move(source, destination);
}
Status FileSystem::GetFileBlockLocations(std::string_view path, uint64_t start, uint64_t length,
                                         BlockList& blocks) const {
  return client_.GetFileBlocks(path, start, length, blocks);
}
Status FileSystem::ListLocatedStatus(std::string_view path, const LocatedVisitor& visit) const {
  if (!visit) return {KYTESTORE_INVALID_ARGUMENT, {}};
  return client_.ListStatus(path, [&](std::string_view name, const FileInfo& row) {
    return visit({Attributes(std::string(name), row), BlockList::ForFile(row)});
  });
}
Status FileSystem::SetTimes(std::string_view path, int64_t mtime_ms, int64_t atime_ms) const {
  return client_.SetTimes(path, mtime_ms, atime_ms);
}
Status FileSystem::Mkdirs(std::string_view path) const { return client_.MkdirAll(path); }
Status FileSystem::GetContentSummary(std::string_view path, ContentSummary& summary) const {
  return client_.GetContentSummary(path, summary);
}

// Reuse the attributes already returned in each native listing page.
// Preserve the native visitor validation and cancellation status.
static Client::Visitor Forward(const FileSystem::Visitor& visit) {
  if (!visit) return {};
  return [&visit](std::string_view path, const FileInfo& row) { return visit(Attributes(std::string(path), row)); };
}
Status FileSystem::ListStatus(std::string_view path, const Visitor& visit) const {
  return client_.ListStatus(path, Forward(visit));
}
Status FileSystem::GlobStatus(std::string_view pattern, const Visitor& visit) const {
  return client_.GlobStatus(pattern, Forward(visit));
}
Status FileSystem::ListFiles(std::string_view path, bool recursive, const Visitor& visit) const {
  return client_.ListFiles(path, recursive, Forward(visit));
}
Status FileSystem::CreateNewFile(std::string_view path) const {
  Entry entry;
  return client_.CreateFile(path, entry);
}
Status FileSystem::RecoverLease(std::string_view path, bool& recovered) const {
  return client_.RecoverLease(path, recovered);
}
Status FileSystem::IsFileClosed(std::string_view path, bool& closed) const {
  return client_.IsFileClosed(path, closed);
}
Status FileSystem::Truncate(std::string_view path, uint64_t length) const { return client_.Shrink(path, length); }
Status FileSystem::Open(std::string_view path, InputStream& stream) const {
  return stream.Bind(client_, path, Stream::Mode::Read);
}
Status FileSystem::Create(std::string_view path, OutputStream& stream) const { return Create(path, false, stream); }
Status FileSystem::Create(std::string_view path, bool overwrite, OutputStream& stream) const {
  return stream.Bind(client_, path, overwrite ? Stream::Mode::Replace : Stream::Mode::Create);
}
Status FileSystem::Append(std::string_view path, OutputStream& stream) const {
  return stream.Bind(client_, path, Stream::Mode::Append);
}
}  // namespace neofs::sdk::hdfs
