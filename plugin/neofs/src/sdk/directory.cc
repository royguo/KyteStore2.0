#include <thread>

#include "sdk/client_impl.h"
#include "sdk/path/summary.h"

namespace neofs::sdk {
Status Client::SetTimes(std::string_view path, int64_t mtime, int64_t atime) const {
  if (mtime < -1 || atime < -1) return Error(KYTESTORE_INVALID_ARGUMENT);
  if (atime != kTimeUnavailable) return Error(KYTESTORE_UNSUPPORTED);
  if (mtime == kTimeUnavailable) {
    FileInfo info;
    return Stat(path, info);
  }
  std::string storage;
  if (!impl_->paths.Normalize(path, storage)) return Error(KYTESTORE_INVALID_ARGUMENT);
  if (path == "/") return Error(KYTESTORE_UNSUPPORTED);
  internal::Leaf leaf;
  if (!leaf.Split(path)) return Error(KYTESTORE_INVALID_ARGUMENT);
  return impl_->At(leaf.parent, [&](Inode parent) { return impl_->ops.SetTimes(parent, leaf.name, mtime); });
}
Status Client::OpenDir(std::string_view path, DirectoryHandle& out) const {
  Inode id;
  auto s = impl_->Resolve(path, id);
  if (!s.ok()) return s;
  BindDirectory(id, out);
  return {};
}
void Client::BindDirectory(Inode id, DirectoryHandle& out) const {
  out.cluster_ = impl_->info.cluster_id;
  out.filesystem_ = impl_->info.filesystem_id;
  out.directory_ = id;
}
Status Client::OpenDir(std::string_view path, DirectoryStream& out, uint32_t page_size) const {
  if (!page_size || page_size > kMaxList) return Error(KYTESTORE_INVALID_ARGUMENT);
  DirectoryHandle handle;
  auto s = OpenDir(path, handle);
  return s.ok() ? OpenDir(handle, out, page_size) : s;
}
Status Client::OpenDir(const DirectoryHandle& directory, DirectoryStream& out, uint32_t page_size) const {
  if (!page_size || page_size > kMaxList) return Error(KYTESTORE_INVALID_ARGUMENT);
  Inode id;
  auto s = impl_->Resolve(directory, id);
  if (!s.ok()) return s;
  static std::atomic<uint64_t> next{1};
  out.identity_ = next.fetch_add(1, std::memory_order_relaxed);
  out.directory_ = directory;
  out.limit_ = page_size;
  out.offset_ = 0;
  out.page_ = {};
  out.headers_.clear();
  out.end_ = false;
  return {};
}
Status Client::GetDirHandle(const DirectoryStream& stream, DirectoryHandle& out) const {
  if (!stream.limit_) return Error(KYTESTORE_CLOSED);
  return impl_->At(stream.directory_, [&](Inode) {
    out = stream.directory_;
    return Status{};
  });
}
Status Client::ReadDir(DirectoryStream& stream, std::optional<FileInfo>& entry) const {
  return ReadNext(stream, entry, nullptr);
}
Status Client::ReadNext(DirectoryStream& stream, std::optional<FileInfo>& entry, InodeAttributes* fields) const {
  if (!stream.limit_) return Error(KYTESTORE_CLOSED);
  return impl_->At(stream.directory_, [&](Inode id) -> Status {
    if (stream.offset_ == stream.page_.entries.size() && !stream.end_) {
      // Walk publishes its page only after every contributing owner replies.
      // A failed fetch leaves even a cross-shard cursor retryable.
      auto s =
          impl_->ops.ListFiles(id, stream.page_.next, stream.limit_, stream.page_, fields ? &stream.headers_ : nullptr);
      if (!s.ok()) return s;
      if (!fields) stream.headers_.clear();
      stream.offset_ = 0;
      stream.end_ = stream.page_.next.empty();
    }
    if (stream.offset_ < stream.page_.entries.size()) {
      // A mixed stream can ask for attributes in the middle of a plain
      // page. Resolve a missing header before advancing the cursor.
      if (fields) {
        if (stream.headers_.empty() || !stream.headers_[stream.offset_]) {
          InodeAttributes remote;
          auto s = impl_->ops.GetAttributes(stream.page_.entries[stream.offset_].inode, remote);
          if (!s.ok()) return s;
          remote.extended.clear();
          *fields = std::move(remote);
        } else
          *fields = *stream.headers_[stream.offset_];
      }
      // Keep the last returned name available for an optional TellDir.
      entry = stream.page_.entries[stream.offset_];
      ++stream.offset_;
    } else {
      entry.reset();
    }
    return {};
  });
}
Status Client::ReadDir(DirectoryStream& stream, std::optional<FileInfo>& entry, DirectoryHandle& child,
                       InodeAttributes* fields) const {
  auto status = ReadNext(stream, entry, fields);
  if (status.ok()) {
    child = {};
    if (entry && entry->directory) BindDirectory(entry->inode, child);
  }
  return status;
}
Status Client::TellDir(const DirectoryStream& stream, DirectoryPosition& out) const {
  if (!stream.limit_) return Error(KYTESTORE_CLOSED);
  return impl_->At(stream.directory_, [&](Inode id) {
    // At page boundaries Walk may already have crossed to the next shard.
    // Within a page resume just after the last name in hash order.
    const bool boundary = stream.offset_ == stream.page_.entries.size();
    out.next_ =
        boundary ? stream.page_.next : impl_->ops.CursorAfter(id, stream.page_.entries[stream.offset_ - 1].name);
    out.end_ = boundary && stream.end_;
    out.stream_ = stream.identity_;
    return Status{};
  });
}
Status Client::SeekDir(DirectoryStream& stream, const DirectoryPosition& position) const {
  if (!stream.limit_) return Error(KYTESTORE_CLOSED);
  if (position.stream_ != stream.identity_) return Error(KYTESTORE_INVALID_ARGUMENT);
  return impl_->At(stream.directory_, [&](Inode) {
    stream.page_ = {{}, position.next_};
    stream.headers_.clear();
    stream.offset_ = 0;
    stream.end_ = position.end_;
    return Status{};
  });
}
Status Client::RewindDir(DirectoryStream& stream) const {
  if (!stream.limit_) return Error(KYTESTORE_CLOSED);
  return impl_->At(stream.directory_, [&](Inode) {
    stream.page_ = {};
    stream.headers_ = {};
    stream.offset_ = 0;
    stream.end_ = false;
    return Status{};
  });
}
Status Client::CloseDir(DirectoryStream& stream) const {
  auto s = RewindDir(stream);
  if (s.ok()) {
    stream.identity_ = 0;
    stream.limit_ = 0;
    stream.directory_ = {};
  }
  return s;
}
Status Client::Exists(std::string_view path, bool& found) const { return HasType(path, std::nullopt, found); }
Status Client::HasType(std::string_view path, std::optional<bool> directory, bool& found) const {
  std::string storage;
  if (!impl_->info.filesystem_id) return Error(KYTESTORE_CLOSED);
  if (!impl_->paths.Normalize(path, storage)) return Error(KYTESTORE_INVALID_ARGUMENT);
  if (path == "/") {
    found = directory.value_or(true);
    return {};
  }
  internal::Leaf leaf;
  if (!leaf.Split(path)) return Error(KYTESTORE_INVALID_ARGUMENT);
  // Identity-only lookup avoids fetching attributes from a moved inode's home.
  Entry row;
  auto s = impl_->At(leaf.parent, [&](Inode parent) { return impl_->ops.ResolveName(parent, leaf.name, row); });
  if (!s.ok() && s.code != KYTESTORE_NOT_FOUND) return s;
  found = s.ok() && (!directory || row.directory == *directory);
  return {};
}
Status Client::IsFile(std::string_view path, bool& found) const { return HasType(path, false, found); }
Status Client::IsDirectory(std::string_view path, bool& found) const { return HasType(path, true, found); }

BlockList BlockList::ForFile(const FileInfo& file, uint64_t start, uint64_t length) {
  return ForLength(file.size, file.BlockSize(), start, length);
}
BlockList BlockList::ForLength(uint64_t size, uint64_t block, uint64_t start, uint64_t length) {
  if (!block || !length || start >= size) return {};
  const auto first = start / block;
  const auto last = (start + std::min(length, size - start) - 1) / block;
  return {first * block, last - first + 1, size, block};
}
std::optional<BlockLocation> BlockList::At(uint64_t index) const {
  if (index >= count || !block_size || first >= file_size || index > (file_size - first - 1) / block_size)
    return std::nullopt;
  const auto start = first + index * block_size;
  return BlockLocation{start, std::min(block_size, file_size - start)};
}
Status Client::GetFileBlocks(std::string_view path, uint64_t start, uint64_t length, BlockList& blocks) const {
  FileInfo file;
  auto s = Stat(path, file);
  if (s.ok()) blocks = BlockList::ForFile(file, start, length);
  return s;
}
Status Client::MkdirAll(std::string_view path, DirectoryOptions options) const {
  if (!impl_->info.filesystem_id) return Error(KYTESTORE_CLOSED);
  std::string normalized;
  if (!impl_->paths.Normalize(path, normalized) || !options.Valid(impl_->info.shard_count))
    return Error(KYTESTORE_INVALID_ARGUMENT);
  return impl_->EnsureDirectory(path, options, nullptr);
}
Status Client::Impl::EnsureDirectory(std::string_view path, DirectoryOptions options, DirectoryHandle* out) const {
  Inode parent = kRoot;
  while (path.size() > 1) {
    auto name = internal::NextName(path);
    FileInfo item;
    auto s = ops.ResolveName(parent, name, item);
    if (s.code == KYTESTORE_NOT_FOUND) {
      s = ops.Mkdir(parent, name, item, path.empty() ? options : DirectoryOptions{});
      // The winner may have created a file. Verify its type and use its actual inode.
      if (s.code == KYTESTORE_ALREADY_EXISTS) s = ops.ResolveName(parent, name, item);
    }
    if (!s.ok()) return s;
    if (!item.directory) return Error(out ? KYTESTORE_INVALID_ARGUMENT : KYTESTORE_ALREADY_EXISTS);
    parent = item.inode;
  }
  if (out) {
    out->cluster_ = info.cluster_id;
    out->filesystem_ = info.filesystem_id;
    out->directory_ = parent;
  }
  return {};
}
Status Client::Remove(std::string_view path) const {
  internal::Leaf leaf;
  std::string storage;
  if (!impl_->paths.Normalize(path, storage) || !leaf.Split(path)) return Error(KYTESTORE_INVALID_ARGUMENT);
  return impl_->At(leaf.parent, [&](Inode parent) {
    // Resolve identity first. Do not invalidate file mappings for an empty
    // directory or remove a replacement that raced this lookup.
    Entry child;
    auto s = impl_->ops.ResolveName(parent, leaf.name, child);
    return s.ok() ? impl_->ops.RemoveChecked(parent, child) : s;
  });
}

Status Client::Stat(std::string_view path, FileInfo& out) const {
  std::string root_storage;
  if (!impl_->paths.Normalize(path, root_storage)) return Error(KYTESTORE_INVALID_ARGUMENT);
  if (path == "/") {
    if (!impl_->info.filesystem_id) return Error(KYTESTORE_CLOSED);
    out = {"/", kRoot, true, 0};
    return {};
  }
  internal::Leaf leaf;
  if (!leaf.Split(path)) return Error(KYTESTORE_INVALID_ARGUMENT);
  return Stat(leaf.parent, leaf.name, out);
}
Status Client::Stat(DirectoryRef parent, std::string_view name, FileInfo& out, DirectoryHandle& child,
                    InodeAttributes* fields) const {
  auto status = impl_->At(parent, [&](Inode id) { return impl_->ops.ResolveFile(id, name, {&out, fields}); });
  if (status.ok()) {
    // A second path walk could open a replacement instead of this child.
    child = {};
    if (out.directory) BindDirectory(out.inode, child);
  }
  return status;
}
Status Client::Stat(DirectoryRef parent, std::string_view name, FileInfo& out) const {
  return impl_->At(parent, [&](Inode id) { return impl_->ops.ResolveFile(id, name, {&out}); });
}
Status Client::Mkdir(std::string_view path) const {
  if (!impl_->info.filesystem_id) return Error(KYTESTORE_CLOSED);
  std::string storage;
  if (!impl_->paths.Normalize(path, storage)) return Error(KYTESTORE_INVALID_ARGUMENT);
  if (path == "/") return {};
  internal::Leaf leaf;
  if (!leaf.Split(path)) return Error(KYTESTORE_INVALID_ARGUMENT);
  return impl_->At(leaf.parent, [&](Inode parent) {
    Entry item;
    auto s = impl_->ops.Mkdir(parent, leaf.name, item, DirectoryOptions{});
    if (s.code != KYTESTORE_ALREADY_EXISTS) return s;
    // Another creator may have installed either a directory or a file.
    s = impl_->ops.ResolveName(parent, leaf.name, item);
    return s.ok() && !item.directory ? Error(KYTESTORE_ALREADY_EXISTS) : s;
  });
}
Status Client::Mkdir(std::string_view path, Entry& out, DirectoryOptions options) const {
  internal::Leaf leaf;
  std::string storage;
  if (!impl_->paths.Normalize(path, storage) || !leaf.Split(path)) return Error(KYTESTORE_INVALID_ARGUMENT);
  return Mkdir(leaf.parent, leaf.name, out, options);
}
Status Client::Mkdir(std::string_view path, Entry& out, DirectoryLayout layout) const {
  internal::Leaf leaf;
  std::string storage;
  if (!impl_->paths.Normalize(path, storage) || !leaf.Split(path)) return Error(KYTESTORE_INVALID_ARGUMENT);
  return Mkdir(leaf.parent, leaf.name, out, layout);
}
Status Client::Mkdir(DirectoryRef parent, std::string_view name, Entry& out, DirectoryOptions options) const {
  return impl_->At(parent, [&](Inode id) { return impl_->ops.Mkdir(id, name, out, options); });
}
Status Client::Mkdir(DirectoryRef parent, std::string_view name, Entry& out, DirectoryLayout layout) const {
  return impl_->At(parent, [&](Inode id) { return impl_->ops.Mkdir(id, name, out, layout); });
}
Status Client::Mkdir(DirectoryRef parent, std::string_view name, Entry& out, DirectoryHandle& child,
                     DirectoryOptions options) const {
  auto status = Mkdir(parent, name, out, options);
  if (status.ok()) BindDirectory(out.inode, child);
  return status;
}
Status Client::Rmdir(std::string_view path) const {
  internal::Leaf leaf;
  std::string storage;
  if (!impl_->paths.Normalize(path, storage) || !leaf.Split(path)) return Error(KYTESTORE_INVALID_ARGUMENT);
  return Rmdir(leaf.parent, leaf.name);
}
Status Client::Rmdir(DirectoryRef parent, std::string_view name) const {
  return impl_->At(parent, [&](Inode id) { return impl_->ops.Rmdir(id, name); });
}
Status Client::ListFiles(DirectoryRef directory, std::string_view cursor, uint32_t limit, Listing& out) const {
  return impl_->At(directory, [&](Inode id) { return impl_->ops.ListFiles(id, cursor, limit, out); });
}
Status Client::ListShard(DirectoryRef directory, uint16_t shard, std::string_view cursor, uint32_t limit,
                         Listing& out) const {
  return impl_->At(directory, [&](Inode id) { return impl_->ops.ListShard(id, shard, cursor, limit, out); });
}
Status Client::GetDirectoryShards(DirectoryRef directory, std::vector<uint16_t>& out) const {
  return impl_->At(directory, [&](Inode id) { return impl_->ops.GetDirectoryShards(id, out); });
}
Status Client::ShardFor(DirectoryRef parent, std::string_view name, uint16_t& shard) const {
  return impl_->At(parent, [&](Inode id) { return impl_->ops.ShardFor(id, name, shard); });
}
Status Client::Unlink(std::string_view path) const {
  internal::Leaf leaf;
  std::string storage;
  if (!impl_->paths.Normalize(path, storage) || !leaf.Split(path)) return Error(KYTESTORE_INVALID_ARGUMENT);
  return Unlink(leaf.parent, leaf.name);
}
Status Client::Unlink(DirectoryRef parent, std::string_view name) const {
  return impl_->At(parent, [&](Inode id) { return impl_->ops.Unlink(id, name); });
}
Status Client::Link(std::string_view existing_path, std::string_view new_path) const {
  internal::Leaf from, to;
  std::string left, right;
  const auto base = impl_->paths.Get();
  if (!impl_->paths.Normalize(existing_path, left, base) || !impl_->paths.Normalize(new_path, right, base) ||
      !from.Split(existing_path) || !to.Split(new_path))
    return Error(KYTESTORE_INVALID_ARGUMENT);
  return Link(from.parent, from.name, to.parent, to.name);
}
Status Client::Link(DirectoryRef parent, std::string_view name, DirectoryRef new_parent,
                    std::string_view new_name) const {
  return Link(parent, name, new_parent, new_name, 0);
}
Status Client::Link(DirectoryRef parent, std::string_view name, DirectoryRef new_parent, std::string_view new_name,
                    Inode expected) const {
  return impl_->Parents(parent, new_parent,
                        [&](Inode src, Inode dst) { return impl_->ops.Link(src, name, dst, new_name, expected); });
}
Status Client::Move(std::string_view path, std::string_view target) const {
  internal::Leaf from, to;
  std::string left, right;
  const auto base = impl_->paths.Get();
  if (!impl_->paths.Normalize(path, left, base) || !impl_->paths.Normalize(target, right, base) || !from.Split(path) ||
      (target != "/" && !to.Split(target)))
    return Error(KYTESTORE_INVALID_ARGUMENT);
  return impl_->Parents(from.parent, target == "/" ? "/" : to.parent, [&](Inode src, Inode dst) {
    Entry dest;
    if (target == "/") {
      dest.directory = true;
      dest.inode = kRoot;
    } else {
      auto s = impl_->ops.ResolveName(dst, to.name, dest);
      // A missing destination can be created only by the final no-replace edit.
      // In particular, a concurrent creator cannot lose its file.
      if (s.code == KYTESTORE_NOT_FOUND) return impl_->ops.Rename(src, from.name, dst, to.name);
      if (!s.ok()) return s;
      if (path == target) return dest.directory ? Error(KYTESTORE_INVALID_ARGUMENT) : Status{};
      if (!dest.directory) return Error(KYTESTORE_ALREADY_EXISTS);
    }
    if (target.size() + (target != "/") + from.name.size() > kMaxPathBytes) return Error(KYTESTORE_REQUEST_TOO_LARGE);
    // Use the observed directory identity. Do not re-resolve the path if another
    // client rebinds it between destination selection and the atomic edit.
    return impl_->ops.Rename(src, from.name, dest.inode, from.name);
  });
}
Status Client::Rename(std::string_view path, std::string_view target, RenameMode mode) const {
  internal::Leaf from, to;
  std::string left, right;
  const auto base = impl_->paths.Get();
  if (!impl_->paths.Normalize(path, left, base) || !impl_->paths.Normalize(target, right, base) || !from.Split(path) ||
      !to.Split(target))
    return Error(KYTESTORE_INVALID_ARGUMENT);
  return Rename(from.parent, from.name, to.parent, to.name, mode);
}
Status Client::Rename(DirectoryRef parent, std::string_view name, DirectoryRef new_parent, std::string_view new_name,
                      RenameMode mode) const {
  return impl_->Parents(parent, new_parent,
                        [&](Inode src, Inode dst) { return impl_->ops.Rename(src, name, dst, new_name, mode); });
}
Status Client::ListStatus(std::string_view path, const Visitor& visit) const {
  return Walk(path, false, false, visit, nullptr);
}
Status Client::ListFiles(std::string_view path, bool recursive, const Visitor& visit) const {
  return Walk(path, recursive, true, visit, nullptr);
}
Status Client::GetContentSummary(std::string_view path, ContentSummary& out) const {
  std::string absolute;
  auto s = ResolvePath(path, absolute);
  if (!s.ok()) return s;
  return internal::ReadSummary(
      out, [&](ContentSummary& counts) { return Walk(absolute, true, false, {}, &counts); },
      [](auto delay) { kytestore::BlobSdkEvent{}.WaitFor(delay); });
}

void StatusIterator::Push(Inode id) {
  DirectoryHandle dir;
  dir.cluster_ = cluster_;
  dir.filesystem_ = filesystem_;
  dir.directory_ = id;
  stack_.push_back({dir, path_.size(), {}});
}
Status Client::ListStatusIterator(std::string_view path, StatusIterator& out, uint32_t page_size, bool recursive,
                                  bool files_only) const {
  if (!page_size || page_size > kMaxList) return Error(KYTESTORE_INVALID_ARGUMENT);
  StatusIterator it;
  auto s = ResolvePath(path, it.path_);
  if (!s.ok()) return s;
  FileInfo start;
  s = Stat(it.path_, start);
  if (!s.ok()) return s;
  it.client_ = this;
  it.cluster_ = impl_->info.cluster_id;
  it.filesystem_ = impl_->info.filesystem_id;
  it.limit_ = page_size;
  it.recursive_ = recursive;
  it.files_only_ = files_only;
  if (start.directory)
    it.Push(start.inode);
  else
    it.single_ = std::move(start);
  out = std::move(it);
  return {};
}
Status StatusIterator::Next(std::string& absolute, std::optional<FileInfo>& entry) {
  if (!client_) return Error(KYTESTORE_CLOSED);
  if (single_) {
    absolute = path_;
    entry = std::move(single_);
    single_.reset();
    return {};
  }
  while (!stack_.empty()) {
    auto& frame = stack_.back();
    path_.resize(frame.prefix);
    if (frame.slot == frame.page.entries.size()) {
      if (frame.slot && frame.page.next.empty()) {
        stack_.pop_back();
        continue;
      }
      auto s = client_->ListFiles(frame.dir, frame.page.next, limit_, frame.page);
      if (!s.ok()) return s;
      frame.slot = 0;
      if (frame.page.entries.empty()) {
        stack_.pop_back();
        continue;
      }
    }
    auto& item = frame.page.entries[frame.slot];
    if (path_.size() != 1) path_ += '/';
    path_ += item.name;
    if (path_.size() > kMaxPathBytes) return Error(KYTESTORE_REQUEST_TOO_LARGE);
    ++frame.slot;
    const bool skip = files_only_ && item.directory;
    const auto child = recursive_ && item.directory ? item.inode : 0;
    if (!skip) {
      absolute = path_;
      entry = std::move(item);
    }
    if (child) Push(child);
    if (!skip) return {};
  }
  entry.reset();
  return {};
}
Status Client::Walk(std::string_view path, bool recursive, bool files_only, const Visitor& visit,
                    ContentSummary* counts) const {
  if (!visit && !counts) return Error(KYTESTORE_INVALID_ARGUMENT);
  StatusIterator it;
  auto s = ListStatusIterator(path, it, 64, recursive, files_only);
  if (!s.ok()) return s;
  if (counts && !it.single_) counts->directory_count = 1;
  std::string absolute;
  std::optional<FileInfo> row;
  while ((s = it.Next(absolute, row)).ok() && row) {
    if (!counts) {
      s = visit(absolute, *row);
      if (!s.ok()) return s;
      continue;
    }
    auto& number = row->directory ? counts->directory_count : counts->file_count;
    if (number == UINT64_MAX || row->size > UINT64_MAX - counts->length) return Error(KYTESTORE_LENGTH_OVERFLOW);
    ++number;
    counts->length += row->size;
  }
  return s;
}
}  // namespace neofs::sdk
