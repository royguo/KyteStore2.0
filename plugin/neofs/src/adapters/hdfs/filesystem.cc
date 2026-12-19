#include "neofs/hdfs/filesystem.h"

#include <type_traits>
#include <utility>

namespace neofs::sdk::hdfs {
static FileStatus Attributes(std::string path, const FileInfo& row) {
  return {std::move(path),          row.size,          row.directory, row.BlockSize(), row.Replication(),
          row.modification_time_ms, row.access_time_ms};
}

Status FileSystem::GetScheme(std::string& scheme) const { return client_.GetScheme(scheme); }
Status FileSystem::GetUri(std::string& uri) const { return client_.GetUri(uri); }
Status FileSystem::GetHomeDirectory(std::string& home) const {
  return qualifier_ ? qualifier_->MakeQualified("/", home) : client_.ResolvePath("/", home);
}
Status FileSystem::GetWorkingDirectory(std::string& path) const {
  return qualifier_ ? qualifier_->MakeQualified(".", path) : client_.GetWorkingDirectory(path);
}
Status FileSystem::SetWorkingDirectory(std::string_view path) const { return client_.SetWorkingDirectory(path); }
Status FileSystem::ResolvePath(std::string_view path, std::string& absolute) const {
  if (!qualifier_) return client_.ResolveExistingPath(path, absolute);
  std::string resolved;
  auto s = client_.ResolveExistingPath(path, resolved);
  return s.ok() ? qualifier_->MakeQualified(resolved, absolute) : s;
}
Status FileSystem::HasPathCapability(std::string_view path, std::string_view capability, bool& supported) const {
  return client_.HasPathCapability(path, capability, supported);
}
Status FileSystem::MakeQualified(std::string_view path, std::string& uri) const {
  return client_.MakeQualified(path, uri);
}
uint64_t FileSystem::GetDefaultBlockSize() const { return client_.GetDefaultBlockSize(); }
uint16_t FileSystem::GetDefaultReplication() const { return client_.GetDefaultReplication(); }
Status FileSystem::GetStatus(FsStatus& out) const {
  FilesystemStatus usage;
  auto s = client_.GetStatus(usage);
  if (s.ok()) out = {usage.capacity_bytes, usage.used.logical_bytes, usage.remaining_bytes};
  return s;
}
Status FileSystem::GetUsed(uint64_t& bytes) const {
  FsStatus status;
  auto s = GetStatus(status);
  if (s.ok()) bytes = status.used;
  return s;
}
Status FileSystem::GetUsed(std::string_view path, uint64_t& bytes) const {
  ContentSummary summary;
  auto s = client_.GetContentSummary(path, summary);
  if (s.ok()) bytes = summary.length;
  return s;
}
Status FileSystem::GetFileStatuses(std::span<const std::string> paths, std::vector<FileStatus>& out) const {
  std::vector<PathInfo> rows;
  auto s = client_.StatPaths(paths, rows);
  if (!s.ok()) return s;
  std::vector<FileStatus> result;
  result.reserve(rows.size());
  for (auto& row : rows) {
    if (qualifier_) {
      s = qualifier_->MakeQualified(row.path, row.path);
      if (!s.ok()) return s;
    }
    result.push_back(Attributes(std::move(row.path), row.file));
  }
  out = std::move(result);
  return {};
}
Status FileSystem::GetFileStatus(std::string_view path, FileStatus& out) const {
  // Capture the shared working directory once. Use that same absolute path
  // for the lookup and its result even if another thread changes the cwd.
  std::string absolute;
  auto s = client_.ResolvePath(path, absolute);
  if (!s.ok()) return s;
  FileInfo row;
  s = client_.Stat(absolute, row);
  if (s.ok() && qualifier_) s = qualifier_->MakeQualified(absolute, absolute);
  if (s.ok()) out = Attributes(std::move(absolute), row);
  return s;
}
Status FileSystem::Exists(std::string_view path, bool& found) const { return client_.Exists(path, found); }
Status FileSystem::IsFile(std::string_view path, bool& found) const { return client_.IsFile(path, found); }
Status FileSystem::IsDirectory(std::string_view path, bool& found) const { return client_.IsDirectory(path, found); }
Status FileSystem::Delete(std::string_view path, bool recursive) const {
  return recursive ? client_.RemoveTree(path) : client_.Remove(path);
}
Status FileSystem::Delete(std::string_view path, bool recursive, bool& removed) const {
  if (recursive) return client_.RemoveTree(path, removed);
  auto s = client_.Remove(path);
  if (!s.ok() && s.code != KYTESTORE_NOT_FOUND) return s;
  removed = s.ok();
  return {};
}
Status FileSystem::Rename(std::string_view source, std::string_view destination) const {
  return client_.Move(source, destination);
}
Status FileSystem::Rename(std::string_view source, std::string_view destination, bool& renamed) const {
  auto s = client_.Move(source, destination);
  if (!s.ok() && s.code != KYTESTORE_NOT_FOUND && s.code != KYTESTORE_ALREADY_EXISTS) return s;
  renamed = s.ok();
  return {};
}
Status FileSystem::Rename(std::string_view source, std::string_view destination, RenameMode mode) const {
  if (mode != RenameMode::kNoReplace && mode != RenameMode::kReplace) return {KYTESTORE_INVALID_ARGUMENT, {}};
  return client_.Rename(source, destination, mode);
}
Status FileSystem::GetFileBlockLocations(const FileStatus& file, uint64_t start, uint64_t length,
                                         BlockList& blocks) const {
  if (!file.directory && !file.block_size) return {KYTESTORE_INVALID_ARGUMENT, {}};
  blocks = BlockList::ForLength(file.length, file.directory ? 0 : file.block_size, start, length);
  return {};
}
Status FileSystem::GetFileBlockLocations(std::string_view path, uint64_t start, uint64_t length,
                                         BlockList& blocks) const {
  return client_.GetFileBlocks(path, start, length, blocks);
}
Status FileSystem::ListLocatedStatus(std::string_view path, const LocatedVisitor& visit) const {
  return ListLocatedStatus(path, {}, visit);
}
Status StatusIterator::Next(std::optional<LocatedFileStatus>& out) {
  for (;;) {
    std::optional<FileInfo> row;
    std::string path;
    auto s = cursor_.Next(path, row);
    if (!s.ok()) return s;
    if (!row) {
      out.reset();
      return {};
    }
    if (qualifier_) {
      s = qualifier_->MakeQualified(path, path);
      if (!s.ok()) return s;
    }
    if (filter_ && !filter_(path)) continue;
    out = LocatedFileStatus{Attributes(std::move(path), *row), BlockList::ForFile(*row)};
    return {};
  }
}
Status StatusIterator::Next(std::optional<FileStatus>& out) {
  std::optional<LocatedFileStatus> row;
  auto s = Next(row);
  if (s.ok()) {
    if (row)
      out = std::move(row->status);
    else
      out.reset();
  }
  return s;
}
Status FileSystem::ListStatusIterator(std::string_view path, StatusIterator& out, uint32_t page_size,
                                      PathFilter filter) const {
  auto s = client_.ListStatusIterator(path, out.cursor_, page_size);
  if (s.ok()) {
    out.filter_ = std::move(filter);
    out.qualifier_ = qualifier_;
  }
  return s;
}
Status FileSystem::ListFiles(std::string_view path, bool recursive, StatusIterator& out, uint32_t page_size) const {
  auto s = client_.ListStatusIterator(path, out.cursor_, page_size, recursive, true);
  if (s.ok()) {
    out.filter_ = {};
    out.qualifier_ = qualifier_;
  }
  return s;
}
// Format only the path returned by the native page. Neither path qualification
// nor logical block listing needs another lookup. Visitors run synchronously.
template <class Visit>
static Client::Visitor Forward(const Client* qualifier, const Visit& visit, const PathFilter& filter = {}) {
  if (!visit) return {};
  return [qualifier, &visit, &filter](std::string_view name, const FileInfo& row) {
    std::string path;
    if (qualifier) {
      auto s = qualifier->MakeQualified(name, path);
      if (!s.ok()) return s;
      name = path;
    }
    if (filter && !filter(name)) return Status{};
    if (!qualifier) path.assign(name);
    auto status = Attributes(std::move(path), row);
    if constexpr (std::is_same_v<Visit, FileSystem::LocatedVisitor>)
      return visit({std::move(status), BlockList::ForFile(row)});
    else
      return visit(status);
  };
}
Status FileSystem::ListLocatedStatus(std::string_view path, const PathFilter& filter,
                                     const LocatedVisitor& visit) const {
  return client_.ListStatus(path, Forward(qualifier_, visit, filter));
}
Status FileSystem::ListFilesLocated(std::string_view path, bool recursive, const LocatedVisitor& visit) const {
  return client_.ListFiles(path, recursive, Forward(qualifier_, visit));
}
Status FileSystem::SetTimes(std::string_view path, int64_t mtime_ms, int64_t atime_ms) const {
  return client_.SetTimes(path, mtime_ms, atime_ms);
}
Status FileSystem::Mkdir(std::string_view path) const { return client_.Mkdir(path); }
Status FileSystem::Mkdirs(std::string_view path) const { return client_.MkdirAll(path); }
Status FileSystem::GetContentSummary(std::string_view path, ContentSummary& summary) const {
  return client_.GetContentSummary(path, summary);
}

Status FileSystem::ListStatus(std::string_view path, const PathFilter& filter, const Visitor& visit) const {
  return client_.ListStatus(path, Forward(qualifier_, visit, filter));
}
Status FileSystem::ListStatus(std::span<const std::string_view> paths, const PathFilter& filter,
                              const Visitor& visit) const {
  if (!visit) return {KYTESTORE_INVALID_ARGUMENT, {}};
  for (auto path : paths) {
    auto s = ListStatus(path, filter, visit);
    if (!s.ok()) return s;
  }
  return {};
}
Status FileSystem::GlobStatus(std::string_view pattern, const PathFilter& filter, const Visitor& visit) const {
  return client_.GlobStatus(pattern, Forward(qualifier_, visit, filter));
}
Status FileSystem::ListStatus(std::string_view path, const Visitor& visit) const {
  return client_.ListStatus(path, Forward(qualifier_, visit));
}
Status FileSystem::GlobStatus(std::string_view pattern, const Visitor& visit) const {
  return client_.GlobStatus(pattern, Forward(qualifier_, visit));
}
Status FileSystem::ListFiles(std::string_view path, bool recursive, const Visitor& visit) const {
  return client_.ListFiles(path, recursive, Forward(qualifier_, visit));
}
Status FileSystem::CreateNewFile(std::string_view path) const {
  bool created;
  auto s = client_.CreateEmptyFile(path, created);
  return s.ok() && !created ? Status{KYTESTORE_ALREADY_EXISTS, {}} : s;
}
Status FileSystem::CreateNewFile(std::string_view path, bool& created) const {
  return client_.CreateEmptyFile(path, created);
}
Status FileSystem::RecoverLease(std::string_view path, bool& recovered) const {
  return client_.RecoverLease(path, recovered);
}
Status FileSystem::IsFileClosed(std::string_view path, bool& closed) const {
  return client_.IsFileClosed(path, closed);
}
Status FileSystem::Truncate(std::string_view path, uint64_t length) const { return client_.Shrink(path, length); }
Status FileSystem::Open(std::string_view path, InputStream& stream) const { return Open(path, kMaxRangeBytes, stream); }
Status FileSystem::Open(std::string_view path, uint32_t buffer_bytes, InputStream& stream) const {
  return stream.stream_.Open(client_, path, buffer_bytes);
}
Status FileSystem::OpenWithHint(std::string_view path, uint32_t initial_bytes, InputStream& stream) const {
  return stream.stream_.Open(client_, path, kMaxRangeBytes, initial_bytes);
}
Status FileSystem::Create(std::string_view path, OutputStream& stream) const { return Create(path, true, stream); }
Status FileSystem::Create(std::string_view path, bool overwrite, OutputStream& stream) const {
  return stream.stream_.Create(client_, path, overwrite, true);
}
Status FileSystem::CreateNonRecursive(std::string_view path, bool overwrite, OutputStream& stream) const {
  return stream.stream_.Create(client_, path, overwrite, false);
}
Status FileSystem::Append(std::string_view path, OutputStream& stream) const {
  return stream.stream_.Append(client_, path);
}
}  // namespace neofs::sdk::hdfs
