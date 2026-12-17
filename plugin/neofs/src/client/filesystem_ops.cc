#include "neofs/sdk.h"
#include "protocol.h"

namespace neofs {
Status Sdk::GetStatus(FilesystemStatus& out) const {
  FilesystemStatus status;
  // The segment limit bounds metadata only. Data Blobs can keep growing.
  auto s = StatFS(status.used);
  if (s.ok()) out = status;
  return s;
}

Status Sdk::ReadFully(const FileHandle& h, uint64_t offset, size_t length, std::string& out) const {
  if (offset > INT64_MAX || length > INT64_MAX - offset) return Error(KYTESTORE_INVALID_ARGUMENT);
  std::string result;
  if (length > result.max_size()) return Error(KYTESTORE_REQUEST_TOO_LARGE);
  // A single range can move directly into the caller's string. Never
  // reserve an untrusted multi-range length before observing the file.
  do {
    const auto n = std::min<size_t>(length - result.size(), kMaxRangeBytes);
    std::string part;
    auto s = PRead(h, offset + result.size(), n, part);
    if (!s.ok()) return s;
    if (part.size() != n) return Error(KYTESTORE_READ_PAST_END);
    if (result.empty())
      result = std::move(part);
    else
      result += part;
  } while (result.size() < length);
  out.swap(result);
  return {};
}

Status Sdk::ListStatus(std::string_view path, const Visitor& visit) const {
  return Walk(path, false, false, visit, nullptr);
}
Status Sdk::ListFiles(std::string_view path, bool recursive, const Visitor& visit) const {
  return Walk(path, recursive, true, visit, nullptr);
}
Status Sdk::GetContentSummary(std::string_view path, ContentSummary& out) const {
  ContentSummary result;
  auto s = Walk(path, true, false, {}, &result);
  if (s.ok()) out = result;
  return s;
}

Status Sdk::Walk(std::string_view path, bool recursive, bool files_only, const Visitor& visit,
                 ContentSummary* counts) const {
  if (!visit && !counts) return Error(KYTESTORE_INVALID_ARGUMENT);
  std::string absolute;
  auto s = ResolvePath(path, absolute);
  if (!s.ok()) return s;
  FileInfo start;
  s = Stat(absolute, start);
  if (!s.ok()) return s;
  auto emit = [&](const FileInfo& info) -> Status {
    if (!counts) return files_only && info.directory ? Status{} : visit(absolute, info);
    auto& number = info.directory ? counts->directory_count : counts->file_count;
    if (number == UINT64_MAX || info.size > UINT64_MAX - counts->length) return Error(KYTESTORE_LENGTH_OVERFLOW);
    ++number;
    counts->length += info.size;
    return {};
  };
  if (!start.directory) return emit(start);
  if (counts) counts->directory_count = 1;
  FilesystemInfo fs;
  s = GetFilesystemInfo(fs);
  if (!s.ok()) return s;
  // One bounded page per ancestor. Descend using the identity already
  // returned by the parent page, without looking up each child again.
  struct Frame {
    DirectoryHandle directory;  // Stable even if an ancestor moves.
    size_t path_length;         // Prefix of the shared absolute path.
    Listing page;               // Direct children and the next opaque cursor.
    size_t slot = 0;            // Next child within the page.
  };
  std::vector<Frame> stack;
  auto push = [&](Inode id) -> Status {
    DirectoryHandle dir;
    dir.cluster_ = fs.cluster_id;
    dir.filesystem_ = fs.filesystem_id;
    dir.directory_ = id;
    stack.push_back({dir, absolute.size(), {}});
    return ListFiles(dir, {}, 64, stack.back().page);
  };
  s = push(start.inode);
  while (s.ok() && !stack.empty()) {
    auto& current = stack.back();
    absolute.resize(current.path_length);
    if (current.slot == current.page.entries.size()) {
      if (current.page.next.empty()) {
        stack.pop_back();
      } else {
        s = ListFiles(current.directory, current.page.next, 64, current.page);
        current.slot = 0;
      }
      continue;
    }
    const auto& item = current.page.entries[current.slot++];
    if (absolute.size() != 1) absolute += '/';
    absolute += item.name;
    if (absolute.size() > kMaxPathBytes) return Error(KYTESTORE_REQUEST_TOO_LARGE);
    s = emit(item);
    if (s.ok() && recursive && item.directory) s = push(item.inode);
  }
  return s;
}
}  // namespace neofs
