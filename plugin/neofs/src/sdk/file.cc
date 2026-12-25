#include "sdk/client_impl.h"

namespace neofs::sdk {
Status Client::FileLock(const FileHandle& h, const AdvisoryLock& lock, AdvisoryLock* conflict) const {
  auto s = impl_->Check(h);
  return s.ok() ? impl_->ops.FileLock(h.state_->file->key, lock, conflict) : s;
}
Status Client::GetAttributes(Inode id, InodeAttributes& out) const { return impl_->ops.GetAttributes(id, out); }
Status Client::SetAttributes(Inode id, const AttributeChange& change) const {
  return impl_->ops.SetAttributes(id, change);
}
Status Client::MakeNode(DirectoryRef parent, std::string_view name, SpecialNode node, CreationAttributes owner,
                        Entry& out) const {
  return impl_->At(parent, [&](Inode id) { return impl_->ops.MakeNode(id, name, node, owner, out); });
}
Status Client::Symlink(std::string_view target, std::string_view path, FileInfo& out) const {
  internal::Leaf leaf;
  std::string storage;
  if (!impl_->paths.Normalize(path, storage) || !leaf.Split(path)) return Error(KYTESTORE_INVALID_ARGUMENT);
  return Symlink(target, leaf.parent, leaf.name, out);
}
Status Client::Symlink(std::string_view target, DirectoryRef parent, std::string_view name, FileInfo& out,
                       CreationAttributes owner) const {
  return impl_->At(parent, [&](Inode id) { return impl_->ops.Symlink(id, name, target, out, owner); });
}
Status Client::ReadLink(std::string_view path, std::string& target) const {
  internal::Leaf leaf;
  std::string storage;
  if (!impl_->paths.Normalize(path, storage) || !leaf.Split(path)) return Error(KYTESTORE_INVALID_ARGUMENT);
  return ReadLink(leaf.parent, leaf.name, target);
}
Status Client::ReadLink(DirectoryRef parent, std::string_view name, std::string& target, Inode expected) const {
  return impl_->At(parent, [&](Inode id) { return impl_->ops.ReadLink(id, name, target, expected); });
}

Status Client::CreateFile(std::string_view path, Entry& out, std::string_view data) const {
  internal::Leaf leaf;
  std::string storage;
  if (!impl_->paths.Normalize(path, storage) || !leaf.Split(path)) return Error(KYTESTORE_INVALID_ARGUMENT);
  return CreateFile(leaf.parent, leaf.name, out, data);
}
Status Client::CreateFile(DirectoryRef parent, std::string_view name, Entry& out, std::string_view data) const {
  return impl_->At(parent, [&](Inode id) { return impl_->ops.CreateFile(id, name, out, data); });
}
Status Client::ReadFile(std::string_view path, std::string& data) const {
  internal::Leaf leaf;
  std::string storage;
  if (!impl_->paths.Normalize(path, storage) || !leaf.Split(path)) return Error(KYTESTORE_INVALID_ARGUMENT);
  return ReadFile(leaf.parent, leaf.name, data);
}
Status Client::ReadFile(DirectoryRef parent, std::string_view name, std::string& data) const {
  return impl_->Point(parent, name, 0, kMaxFileBytes, true, data);
}
std::future<ReadResult> Client::ReadFileAsync(std::string_view path) const {
  internal::Leaf leaf;
  std::string storage;
  if (!impl_->paths.Normalize(path, storage) || !leaf.Split(path))
    return internal::ReadQueue::Failure(KYTESTORE_INVALID_ARGUMENT);
  return ReadFileAsync(leaf.parent, leaf.name);
}
std::future<ReadResult> Client::ReadFileAsync(DirectoryRef parent, std::string_view name) const {
  std::string storage;
  if (!impl_->Normalize(parent, storage)) return internal::ReadQueue::Failure<ReadResult>(KYTESTORE_INVALID_ARGUMENT);
  return impl_->reads ? impl_->reads->Point(parent, name, 0, kMaxFileBytes, true)
                      : internal::ReadQueue::Failure(KYTESTORE_CLOSED);
}
Status Client::WriteFile(std::string_view path, std::string_view data) const {
  internal::Leaf leaf;
  std::string storage;
  if (!impl_->paths.Normalize(path, storage) || !leaf.Split(path)) return Error(KYTESTORE_INVALID_ARGUMENT);
  return WriteFile(leaf.parent, leaf.name, data);
}
Status Client::WriteFile(DirectoryRef parent, std::string_view name, std::string_view data) const {
  return impl_->At(parent, [&](Inode id) { return impl_->ops.WriteFile(id, name, data); });
}
Status Client::OpenFile(std::string_view path, FileHandle& out, OpenOptions options) const {
  internal::Leaf leaf;
  std::string storage;
  if (!impl_->paths.Normalize(path, storage) || !leaf.Split(path)) return Error(KYTESTORE_INVALID_ARGUMENT);
  return OpenFile(leaf.parent, leaf.name, out, options);
}
Status Client::OpenFile(DirectoryRef parent, std::string_view name, FileHandle& out, OpenOptions options) const {
  return OpenAt(parent, name, out, options, OpenMode::Standard);
}
// Walk the parent once. Keep the resolved identity only for this call, even
// if another SDK concurrently recreates the path. Never replay a file edit.
static Status WithParents(const auto& impl, std::string_view path, bool recursive, auto create) {
  if (!impl.info.filesystem_id) return Error(KYTESTORE_CLOSED);
  internal::Leaf leaf;
  std::string storage;
  if (!impl.paths.Normalize(path, storage) || !leaf.Split(path)) return Error(KYTESTORE_INVALID_ARGUMENT);
  if (!recursive || leaf.parent == "/") return create(leaf.parent, leaf.name);
  DirectoryHandle parent;
  auto s = impl.EnsureDirectory(leaf.parent, {}, &parent);
  return s.ok() ? create(parent, leaf.name) : s;
}
Status Client::CreateStream(std::string_view path, FileHandle& out, bool overwrite, bool create_parents) const {
  return WithParents(*impl_, path, create_parents, [&](DirectoryRef parent, std::string_view name) {
    return OpenAt(parent, name, out,
                  {.access = FileAccess::kWriteOnly,
                   .create = true,
                   .exclusive = !overwrite,
                   .writer_mode = WriterMode::kExclusive},
                  overwrite ? OpenMode::Replace : OpenMode::Standard);
  });
}
Status Client::CreateEmptyFile(std::string_view path, bool& created) const {
  return WithParents(*impl_, path, true, [&](DirectoryRef parent, std::string_view name) {
    Entry entry;
    auto s = CreateFile(parent, name, entry);
    if (s.ok() || s.code == KYTESTORE_ALREADY_EXISTS) {
      created = s.ok();
      return Status{};
    }
    return s;
  });
}
Status Client::CreateOrReplace(std::string_view path, FileHandle& out, WriterMode mode) const {
  internal::Leaf leaf;
  std::string storage;
  if (!impl_->paths.Normalize(path, storage) || !leaf.Split(path)) return Error(KYTESTORE_INVALID_ARGUMENT);
  return OpenAt(leaf.parent, leaf.name, out, {.access = FileAccess::kWriteOnly, .create = true, .writer_mode = mode},
                OpenMode::Replace);
}
Status Client::OpenAppend(std::string_view path, FileHandle& out, WriterMode mode) const {
  internal::Leaf leaf;
  std::string storage;
  if (!impl_->paths.Normalize(path, storage) || !leaf.Split(path)) return Error(KYTESTORE_INVALID_ARGUMENT);
  return OpenAt(leaf.parent, leaf.name, out, {.access = FileAccess::kWriteOnly, .append = true, .writer_mode = mode},
                OpenMode::Append);
}
Status Client::OpenRead(std::string_view path, FileHandle& out, FileInfo& info, InodeAttributes* fields) const {
  internal::Leaf leaf;
  std::string storage;
  if (!impl_->paths.Normalize(path, storage) || !leaf.Split(path)) return Error(KYTESTORE_INVALID_ARGUMENT);
  return OpenRead(leaf.parent, leaf.name, out, info, fields);
}
Status Client::OpenRead(DirectoryRef parent, std::string_view name, FileHandle& out, FileInfo& info,
                        InodeAttributes* fields) const {
  return OpenAt(parent, name, out, {.access = FileAccess::kReadOnly}, OpenMode::Standard, nullptr, &info, fields);
}
Status Client::OpenAt(DirectoryRef parent, std::string_view name, FileHandle& out, OpenOptions options, OpenMode mode,
                      ReaderProof* revision, FileInfo* info, InodeAttributes* fields) const {
  if (!ValidOpenOptions(options)) return Error(KYTESTORE_INVALID_ARGUMENT);
  return impl_->At(parent, [&](Inode id) {
    // Allocate the cursor before the mutation. Publish it to the caller
    // only after the owner has granted a valid token.
    auto state = std::make_shared<FileHandle::State>(impl_->info, options);
    const auto sent = std::chrono::steady_clock::now();
    const bool reader = (mode == OpenMode::Standard || mode == OpenMode::MountRead) &&
                        OpenFlags(options) == kOpenReader && options.attributes.Empty();
    auto s = reader ? impl_->ops.ResolveFile(id, name,
                                             {info, fields, &state->file->key, revision, &state->file->renewal,
                                              mode == OpenMode::MountRead})
                    : impl_->ops.OpenFile(id, name, state->file->key, options, mode == OpenMode::Replace,
                                          mode == OpenMode::Append ? &state->file->position : nullptr, revision,
                                          mode == OpenMode::WritePin);
    if (!s.ok()) return s;
    if (!reader) state->file->renewal = impl_->ops.Track(state->file->key, sent);
    out.inode = state->file->key.inode;
    out.token = state->file->key.token;
    out.state_ = std::move(state);
    return Status{};
  });
}
Status Client::AcquireWriter(const FileHandle& pin, WriterMode mode, FileHandle& out) const {
  auto s = impl_->Check(pin);
  if (!s.ok()) return s;
  if (out.inode) return Error(KYTESTORE_INVALID_ARGUMENT);
  auto state = std::make_shared<FileHandle::State>(impl_->info, OpenOptions{.writer_mode = mode});
  const auto sent = std::chrono::steady_clock::now();
  s = impl_->ops.AcquireWriter(pin.state_->file->key, mode, state->file->key);
  if (!s.ok()) return s;
  state->file->renewal = impl_->ops.Track(state->file->key, sent);
  out.inode = state->file->key.inode;
  out.token = state->file->key.token;
  out.state_ = std::move(state);
  return {};
}
Status Client::Dup(const FileHandle& source, FileHandle& out) const {
  auto s = impl_->Check(source);
  if (!s.ok()) return s;
  if (out.state_ && !out.state_->closed) return Error(KYTESTORE_INVALID_ARGUMENT);
  const auto& file = source.state_->file;
  std::lock_guard lock(file->mutex);
  if (source.state_->closed) return Error(KYTESTORE_CLOSED);
  out.state_ = std::make_shared<FileHandle::State>(file);
  out.inode = file->key.inode;
  out.token = file->key.token;
  return {};
}
Status Client::GetFileFlags(const FileHandle& h, FileFlags& out) const {
  auto s = impl_->Check(h);
  if (!s.ok()) return s;
  out = {h.state_->file->access, h.state_->file->append.load(), h.state_->file->writer_mode};
  return {};
}
Status Client::SetAppend(const FileHandle& h, bool enabled) const {
  auto s = impl_->Check(h, Impl::Use::Write);
  if (!s.ok()) return s;
  std::lock_guard lock(h.state_->file->mutex);
  if (h.state_->closed) return Error(KYTESTORE_CLOSED);
  h.state_->file->append = enabled;
  return {};
}
Status Client::RenewFile(const FileHandle& h) const {
  auto s = impl_->Check(h);
  return s.ok() ? impl_->ops.RenewFile(h.state_->file->key) : s;
}
Status Client::CloseFile(const FileHandle& h) const {
  auto s = impl_->Check(h, Impl::Use::Close);
  return s.ok() ? h.state_->Close(impl_->ops) : s;
}
Status Client::FStat(const FileHandle& h, FileInfo& out, InodeAttributes* fields) const {
  auto s = impl_->Check(h);
  return s.ok() ? impl_->ops.FStat(h.state_->file->key, out, fields) : s;
}
Status Client::SetModificationTime(const FileHandle& h, int64_t mtime_ms) const {
  if (mtime_ms < 0) return Error(KYTESTORE_INVALID_ARGUMENT);
  FileInfo file;
  auto status = FStat(h, file);
  return status.ok() ? impl_->ops.SetModificationTime(file.inode, mtime_ms) : status;
}
Status Client::FStatFS(const FileHandle& h, FilesystemUsage& out) const {
  FileInfo info;
  auto s = FStat(h, info);
  return s.ok() ? StatFS(out) : s;
}
Status Client::Flush(const FileHandle& h) const {
  auto s = impl_->Check(h, Impl::Use::Write);
  if (!s.ok()) return s;
  // Sequential writes hold this mutex through their last acknowledgement.
  std::lock_guard lock(h.state_->file->mutex);
  if (h.state_->closed) return Error(KYTESTORE_CLOSED);
  auto queued = h.state_->file->writes.Wait();
  s = impl_->ops.Flush(h.state_->file->key);
  return s.ok() ? queued : s;
}
Status Client::FSync(const FileHandle& h) const {
  // The handle lookup drains prior descriptor batches and then checks
  // the writer token against the committed owner state.
  // This does not resolve an earlier OUTCOME_UNKNOWN.
  auto s = impl_->Check(h);
  if (!s.ok()) return s;
  std::lock_guard lock(h.state_->file->mutex);
  if (h.state_->closed) return Error(KYTESTORE_CLOSED);
  auto queued = h.state_->file->writes.Wait();
  FileInfo info;
  s = FStat(h, info);
  return s.ok() ? queued : s;
}
Status Client::FDataSync(const FileHandle& h) const { return FSync(h); }
Status Client::FSync(const DirectoryHandle& directory) const {
  return impl_->At(directory, [&](Inode id) { return impl_->ops.SyncDir(id); });
}
Status Client::Read(const FileHandle& h, uint32_t length, std::string& out) const {
  if (length > kMaxRangeBytes) return Error(KYTESTORE_REQUEST_TOO_LARGE);
  return ReadStream(h, length, out);
}
Status Client::ReadStream(const FileHandle& h, uint32_t length, std::string& out, uint32_t buffer_bytes) const {
  auto s = impl_->Check(h, Impl::Use::Read);
  return s.ok() ? h.state_->Read(impl_->ops, length, out, buffer_bytes) : s;
}
Status Client::Write(const FileHandle& h, std::string_view data) const {
  if (data.size() > kMaxRangeBytes) return Error(KYTESTORE_REQUEST_TOO_LARGE);
  size_t confirmed;
  return Write(h, data, confirmed);
}
Status Client::Write(const FileHandle& h, std::string_view data, size_t& confirmed) const {
  confirmed = 0;
  auto s = impl_->Check(h, Impl::Use::Write);
  return s.ok() ? h.state_->Write(impl_->ops, data, confirmed) : s;
}
Status Client::Seek(const FileHandle& h, int64_t displacement, SeekWhence whence, uint64_t& position) const {
  auto s = impl_->Check(h);
  return s.ok() ? h.state_->Seek(impl_->ops, displacement, whence, position) : s;
}
Status Client::Tell(const FileHandle& h, uint64_t& position) const {
  return Seek(h, 0, SeekWhence::kCurrent, position);
}
Status Client::Available(const FileHandle& h, uint64_t& bytes) const {
  auto s = impl_->Check(h, Impl::Use::Read);
  return s.ok() ? h.state_->Remaining(impl_->ops, std::nullopt, bytes) : s;
}
Status Client::Skip(const FileHandle& h, int64_t count, uint64_t& skipped) const {
  auto s = impl_->Check(h, Impl::Use::Read);
  return s.ok() ? h.state_->Remaining(impl_->ops, count, skipped) : s;
}
Status Client::CopyFileRange(const FileHandle& source, uint64_t from, const FileHandle& target, uint64_t to,
                             uint64_t count, uint64_t& copied) const {
  copied = 0;
  auto s = impl_->Check(source, Impl::Use::Read);
  if (s.ok()) s = impl_->Check(target, Impl::Use::Write);
  if (!s.ok()) return s;
  if (target.state_->file->append || from > INT64_MAX || to > INT64_MAX || count > INT64_MAX - std::max(from, to) ||
      (source.inode == target.inode && count > std::max(from, to) - std::min(from, to)))
    return Error(KYTESTORE_INVALID_ARGUMENT);
  // Each successful destination write is visible independently. Never retry
  // or count a write whose acknowledgement was lost.
  std::string data;
  while (copied < count) {
    const auto n = std::min<uint64_t>(count - copied, kMaxRangeBytes);
    s = PRead(source, from + copied, n, data);
    if (!s.ok() || data.empty()) break;
    s = PWrite(target, to + copied, data);
    if (!s.ok()) break;
    copied += data.size();
    if (data.size() < n) break;
  }
  return s;
}

Status Client::PRead(std::string_view path, uint64_t offset, uint32_t length, std::string& out) const {
  internal::Leaf leaf;
  std::string storage;
  if (!impl_->paths.Normalize(path, storage) || !leaf.Split(path)) return Error(KYTESTORE_INVALID_ARGUMENT);
  return PRead(leaf.parent, leaf.name, offset, length, out);
}
Status Client::PRead(DirectoryRef parent, std::string_view name, uint64_t offset, uint32_t length,
                     std::string& out) const {
  return impl_->Point(parent, name, offset, length, false, out);
}
Status Client::PRead(const FileHandle& h, uint64_t offset, uint32_t length, std::string& out) const {
  auto s = impl_->Check(h, Impl::Use::Read);
  return s.ok() ? impl_->ReadAt(h.state_->file->key, offset, length, out) : s;
}
Status Client::PReadStream(const FileHandle& h, uint64_t offset, uint32_t length, std::string& out,
                           uint32_t buffer_bytes) const {
  auto s = impl_->Check(h, Impl::Use::Read);
  if (!s.ok()) return s;
  const auto key = h.state_->file->key;
  if (length <= std::min(buffer_bytes, kMaxRangeBytes) && buffer_bytes) return impl_->ReadAt(key, offset, length, out);
  return impl_->ops.ReadStream(key, offset, length, out, buffer_bytes);
}
std::future<ReadResult> Client::PReadAsync(std::string_view path, uint64_t offset, uint32_t length) const {
  internal::Leaf leaf;
  std::string storage;
  if (!impl_->paths.Normalize(path, storage) || !leaf.Split(path))
    return internal::ReadQueue::Failure(KYTESTORE_INVALID_ARGUMENT);
  return PReadAsync(leaf.parent, leaf.name, offset, length);
}
std::future<ReadResult> Client::PReadAsync(DirectoryRef parent, std::string_view name, uint64_t offset,
                                           uint32_t length) const {
  std::string storage;
  if (!impl_->Normalize(parent, storage)) return internal::ReadQueue::Failure<ReadResult>(KYTESTORE_INVALID_ARGUMENT);
  return impl_->reads ? impl_->reads->Point(parent, name, offset, length, false)
                      : internal::ReadQueue::Failure(KYTESTORE_CLOSED);
}
std::future<ReadResult> Client::PReadAsync(const FileHandle& h, uint64_t offset, uint32_t length) const {
  auto s = impl_->Check(h, Impl::Use::Read);
  return s.ok() ? impl_->reads->Handle(h.state_->file->key, offset, length) : internal::ReadQueue::Failure(s.code);
}
Status Client::PReadAsync(const FileHandle& h, uint64_t offset, uint32_t length, ReadCallback done) const {
  if (!done || offset > INT64_MAX) return Error(KYTESTORE_INVALID_ARGUMENT);
  if (length > kMaxRangeBytes) return Error(KYTESTORE_REQUEST_TOO_LARGE);
  auto s = impl_->Check(h, Impl::Use::Read);
  if (!s.ok()) return s;
  impl_->reads->Handle(h.state_->file->key, offset, length, std::move(done));
  return {};
}
Status Client::PWrite(std::string_view path, uint64_t offset, std::string_view data) const {
  internal::Leaf leaf;
  std::string storage;
  if (!impl_->paths.Normalize(path, storage) || !leaf.Split(path)) return Error(KYTESTORE_INVALID_ARGUMENT);
  return PWrite(leaf.parent, leaf.name, offset, data);
}
Status Client::PWrite(DirectoryRef parent, std::string_view name, uint64_t offset, std::string_view data) const {
  return impl_->At(parent, [&](Inode id) { return impl_->ops.PWrite(id, name, offset, data); });
}
Status Client::PWrite(const FileHandle& h, uint64_t offset, std::string_view data) const {
  auto s = impl_->Check(h, Impl::Use::Write);
  if (!s.ok()) return s;
  // A racing final Close must never retire the token between a successful
  // append and registration of its pending metadata.
  std::shared_lock lock(h.state_->file->mutex);
  if (h.state_->closed) return Error(KYTESTORE_CLOSED);
  return impl_->ops.PWrite(h.state_->file->key, offset, data);
}
std::future<Status> Client::PWriteAsync(const FileHandle& h, uint64_t offset, std::string_view data) const {
  auto s = impl_->Check(h, Impl::Use::Write);
  if (!s.ok()) return internal::WriteQueue::Failure(std::move(s));
  auto& file = h.state_->file;
  std::shared_lock lock(file->mutex, std::try_to_lock);
  if (!lock) return internal::WriteQueue::Failure(Error(KYTESTORE_BUSY));
  if (h.state_->closed) return internal::WriteQueue::Failure(Error(KYTESTORE_CLOSED));
  return impl_->writes->Submit(file->key, offset, data, {file, &file->writes}, file->renewal);
}
Status Client::MultiPWrite(const FileHandle& h, std::span<const WriteRange> ranges) const {
  auto s = impl_->Check(h, Impl::Use::Write);
  return s.ok() ? impl_->ops.MultiPWrite(h.state_->file->key, ranges) : s;
}
Status Client::Append(std::string_view path, std::string_view data, uint64_t& offset) const {
  internal::Leaf leaf;
  std::string storage;
  if (!impl_->paths.Normalize(path, storage) || !leaf.Split(path)) return Error(KYTESTORE_INVALID_ARGUMENT);
  return Append(leaf.parent, leaf.name, data, offset);
}
Status Client::Append(DirectoryRef parent, std::string_view name, std::string_view data, uint64_t& offset) const {
  return impl_->At(parent, [&](Inode id) { return impl_->ops.Append(id, name, data, offset); });
}
Status Client::Append(const FileHandle& h, std::string_view data, uint64_t& offset) const {
  auto s = impl_->Check(h, Impl::Use::Write);
  return s.ok() ? impl_->ops.Append(h.state_->file->key, data, offset) : s;
}
Status Client::Shrink(std::string_view path, uint64_t size) const {
  internal::Leaf leaf;
  std::string storage;
  if (size > INT64_MAX || !impl_->paths.Normalize(path, storage) || !leaf.Split(path))
    return Error(KYTESTORE_INVALID_ARGUMENT);
  return impl_->At(leaf.parent, [&](Inode parent) { return impl_->ops.Truncate(parent, leaf.name, size, true); });
}
Status Client::Truncate(std::string_view path, uint64_t size) const {
  internal::Leaf leaf;
  std::string storage;
  if (!impl_->paths.Normalize(path, storage) || !leaf.Split(path)) return Error(KYTESTORE_INVALID_ARGUMENT);
  return Truncate(leaf.parent, leaf.name, size);
}
Status Client::Truncate(DirectoryRef parent, std::string_view name, uint64_t size) const {
  return impl_->At(parent, [&](Inode id) { return impl_->ops.Truncate(id, name, size); });
}
Status Client::Truncate(const FileHandle& h, uint64_t size) const {
  auto s = impl_->Check(h, Impl::Use::Write);
  return s.ok() ? impl_->ops.Truncate(h.state_->file->key, size) : s;
}
Status Client::AllocateRange(const FileHandle& h, uint64_t offset, uint64_t length, RangeMode mode) const {
  auto s = impl_->Check(h, Impl::Use::Write);
  return s.ok() ? impl_->ops.AllocateRange(h.state_->file->key, offset, length, mode) : s;
}
Status Client::ReadRanges(const FileHandle& h, std::span<const ReadRange> ranges, std::vector<std::string>& out) const {
  auto s = impl_->Check(h, Impl::Use::Read);
  return s.ok() ? impl_->ops.ReadRanges(h.state_->file->key, ranges, out) : s;
}
Status Client::ReadFully(const FileHandle& h, uint64_t offset, size_t length, std::string& out) const {
  if (offset > INT64_MAX || length > INT64_MAX - offset) return Error(KYTESTORE_INVALID_ARGUMENT);
  std::string result;
  if (length > result.max_size()) return Error(KYTESTORE_REQUEST_TOO_LARGE);
  auto s = impl_->Check(h, Impl::Use::Read);
  if (!s.ok()) return s;
  const auto key = h.state_->file->key;
  s = length <= kMaxRangeBytes ? impl_->ReadAt(key, offset, length, result)
                               : impl_->ops.ReadStream(key, offset, length, result, kMaxRangeBytes);
  if (!s.ok()) return s;
  if (result.size() != length) return Error(KYTESTORE_READ_PAST_END);
  out.swap(result);
  return {};
}
}  // namespace neofs::sdk
