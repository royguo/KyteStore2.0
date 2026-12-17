#include "neofs/sdk.h"

#include "client/file_renewal.h"
#include "client/inode_client.h"
#include "client/open_file.h"
#include "client/path.h"
#include "client/paths.h"
#include "client/read_queue.h"

namespace neofs {
bool FileInfo::IsStriped() const { return directory && neofs::IsStriped(inode); }

class Sdk::Impl {
 public:
  client::InodeClient ops;  // Owns the peer, cached format and admission budget.
  FilesystemInfo info;      // Immutable identity, published only after a successful Open.

  client::Paths paths;                           // Local URI and working directory, isolated from other SDKs.
  std::unique_ptr<client::FileRenewal> renewal;  // Stops after the read queue and before the peer.
  std::atomic<unsigned> readers{0};              // Concurrent synchronous point readers on this instance.
  bool batch_handles = false;                    // Respect explicit single-item or single-slot read configurations.
  std::unique_ptr<client::ReadQueue> reads;      // Destroy and drain before releasing the peer or format.

  Status Open(const Options& options) {
    auto s = ops.Open(options);
    if (s.ok()) s = ops.GetFilesystemInfo(info);
    if (s.ok()) {
      paths.Open(info);
      if (options.auto_renew_files)
        renewal = std::make_unique<client::FileRenewal>(
            [this](auto keys, auto codes) { return ops.RenewFiles(keys, codes); });
      const auto limits = ops.GetClientStats();
      batch_handles = limits.settings.max_reads_per_rpc > 1 && limits.settings.async_read_depth > 1;
      reads = std::make_unique<client::ReadQueue>(ops, limits, info.shard_count,
                                                  [this](DirectoryRef ref, Inode& id) { return Resolve(ref, id); });
    }
    return s;
  }
  enum class Use { Metadata, Read, Write };
  Status Check(const FileHandle& h, Use use = Use::Metadata) const {
    if (!info.filesystem_id) return Error(KYTESTORE_CLOSED);
    const auto& state = h.state_;
    if (!state || state->file->cluster != info.cluster_id || state->file->filesystem != info.filesystem_id ||
        state->file->key.inode != h.inode || state->file->key.token != h.token)
      return {KYTESTORE_INVALID_ARGUMENT, "invalid file handle for this filesystem"};
    if (state->closed) return Error(KYTESTORE_CLOSED);
    if ((use == Use::Write && state->file->access == FileAccess::kReadOnly) ||
        (use == Use::Read && state->file->access == FileAccess::kWriteOnly))
      return {KYTESTORE_INVALID_ARGUMENT, "operation conflicts with file access mode"};
    return {};
  }
  auto LookupDirectory() const {
    return [this](Inode id, std::string_view name, Entry& out) { return ops.ResolveName(id, name, out); };
  }
  bool Normalize(DirectoryRef& ref, std::string& storage) const {
    auto* path = std::get_if<std::string_view>(&ref);
    return !path || paths.Normalize(*path, storage);
  }

  Status Resolve(DirectoryRef ref, Inode& id) const {
    if (!info.filesystem_id) return Error(KYTESTORE_CLOSED);
    std::string storage;
    if (!Normalize(ref, storage)) return Error(KYTESTORE_INVALID_ARGUMENT);
    if (auto* path = std::get_if<std::string_view>(&ref))
      return client::PathResolver::Resolve(*path, id, LookupDirectory());
    const auto& handle = std::get<DirectoryHandle>(ref);
    if (!handle.directory_ || handle.cluster_ != info.cluster_id || handle.filesystem_ != info.filesystem_id)
      return {KYTESTORE_INVALID_ARGUMENT, "invalid directory handle for this filesystem"};
    id = handle.directory_;
    return {};
  }

  Status At(DirectoryRef ref, auto apply) const {
    Inode id;
    auto s = Resolve(ref, id);
    return s.ok() ? apply(id) : s;
  }

  // The first caller goes straight to the owner. Overlapping reads can
  // reuse the existing async queue with no new timer or worker pool.
  Status Concurrent(std::string& out, auto direct, auto queued) {
    if (!reads) return Error(KYTESTORE_CLOSED);
    struct Release {
      std::atomic<unsigned>& count;  // Counts this reader until its result is returned.
      ~Release() { count.fetch_sub(1, std::memory_order_relaxed); }
    } release{readers};
    if (!readers.fetch_add(1, std::memory_order_relaxed)) return direct();
    auto result = queued();
    if (result.status.ok()) out = std::move(result.data);
    return std::move(result.status);
  }

  Status Point(DirectoryRef ref, std::string_view name, uint64_t offset, uint32_t length, bool whole,
               std::string& out) {
    std::string storage;
    if (!Normalize(ref, storage)) return Error(KYTESTORE_INVALID_ARGUMENT);
    return Concurrent(
        out,
        [&] {
          return At(ref, [&](Inode id) {
            return whole ? ops.ReadFile(id, name, out) : ops.PRead(id, name, offset, length, out);
          });
        },
        [&] { return reads->WaitPoint(ref, name, offset, length, whole); });
  }

  Status ReadAt(OpenToken key, uint64_t offset, uint32_t length, std::string& out) {
    auto direct = [&] { return ops.PRead(key, offset, length, out); };
    // Keep large reads off the shared queue. One buffered response may
    // otherwise fill an entire small-file window.
    if (!batch_handles || length > kMaxFileBytes) return direct();
    return Concurrent(out, direct, [&] { return reads->WaitHandle(key, offset, length); });
  }

  Status Parents(DirectoryRef from, DirectoryRef to, auto apply) const {
    if (!info.filesystem_id) return Error(KYTESTORE_CLOSED);
    Inode first, second;
    Status s;
    auto* a = std::get_if<std::string_view>(&from);
    auto* b = std::get_if<std::string_view>(&to);
    if (a && b) {
      std::string left, right;
      const auto base = a->starts_with('/') && b->starts_with('/') ? std::string{} : paths.Get();
      if (!paths.Normalize(*a, left, base) || !paths.Normalize(*b, right, base))
        return Error(KYTESTORE_INVALID_ARGUMENT);
      s = client::PathResolver::Pair(*a, *b, first, second, LookupDirectory());
    } else {
      s = Resolve(from, first);
      if (s.ok()) s = Resolve(to, second);
    }
    return s.ok() ? apply(first, second) : s;
  }
};

Sdk::Sdk() : impl_(std::make_unique<Impl>()) {}
Sdk::~Sdk() = default;
Status Sdk::Open(const Options& options) { return impl_->Open(options); }
Status Sdk::GetUri(std::string& out) const {
  if (!impl_->info.filesystem_id) return Error(KYTESTORE_CLOSED);
  out = impl_->paths.Uri();
  return {};
}
Status Sdk::GetWorkingDirectory(std::string& out) const {
  if (!impl_->info.filesystem_id) return Error(KYTESTORE_CLOSED);
  out = impl_->paths.Get();
  return {};
}
Status Sdk::SetWorkingDirectory(std::string_view path) {
  std::string absolute;
  auto s = ResolvePath(path, absolute);
  if (!s.ok()) return s;
  // Hadoop permits selecting a path before mkdir. Existence and type
  // belong to each subsequent operation, including after a rename.
  impl_->paths.Set(std::move(absolute));
  return {};
}
Status Sdk::ResolvePath(std::string_view path, std::string& out) const {
  if (!impl_->info.filesystem_id) return Error(KYTESTORE_CLOSED);
  std::string storage;
  if (!impl_->paths.Normalize(path, storage)) return Error(KYTESTORE_INVALID_ARGUMENT);
  out.assign(path);
  return {};
}
Status Sdk::MakeQualified(std::string_view path, std::string& out) const {
  std::string absolute;
  auto s = ResolvePath(path, absolute);
  if (s.ok()) out = impl_->paths.Qualified(absolute);
  return s;
}
Status Sdk::SetTimes(std::string_view path, int64_t mtime, int64_t atime) const {
  if (mtime < -1 || atime < -1) return Error(KYTESTORE_INVALID_ARGUMENT);
  if (atime != kTimeUnavailable) return Error(KYTESTORE_UNSUPPORTED);
  if (mtime == kTimeUnavailable) {
    FileInfo info;
    return Stat(path, info);
  }
  std::string storage;
  if (!impl_->paths.Normalize(path, storage)) return Error(KYTESTORE_INVALID_ARGUMENT);
  if (path == "/") return Error(KYTESTORE_UNSUPPORTED);
  client::Leaf leaf;
  if (!leaf.Split(path)) return Error(KYTESTORE_INVALID_ARGUMENT);
  return impl_->At(leaf.parent, [&](Inode parent) { return impl_->ops.SetTimes(parent, leaf.name, mtime); });
}
Status Sdk::GetFilesystemInfo(FilesystemInfo& out) const { return impl_->ops.GetFilesystemInfo(out); }
Status Sdk::OpenDir(std::string_view path, DirectoryHandle& out) const {
  Inode id;
  auto s = impl_->Resolve(path, id);
  if (!s.ok()) return s;
  out.cluster_ = impl_->info.cluster_id;
  out.filesystem_ = impl_->info.filesystem_id;
  out.directory_ = id;
  return {};
}

Status Sdk::StatFS(FilesystemUsage& out) const { return impl_->ops.StatFS(out); }
Status Sdk::OpenDir(std::string_view path, DirectoryStream& out, uint32_t page_size) const {
  if (!page_size || page_size > kMaxList) return Error(KYTESTORE_INVALID_ARGUMENT);
  DirectoryHandle handle;
  auto s = OpenDir(path, handle);
  return s.ok() ? OpenDir(handle, out, page_size) : s;
}
Status Sdk::OpenDir(const DirectoryHandle& directory, DirectoryStream& out, uint32_t page_size) const {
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
  out.end_ = false;
  return {};
}
Status Sdk::GetDirHandle(const DirectoryStream& stream, DirectoryHandle& out) const {
  if (!stream.limit_) return Error(KYTESTORE_CLOSED);
  return impl_->At(stream.directory_, [&](Inode) {
    out = stream.directory_;
    return Status{};
  });
}
Status Sdk::ReadDir(DirectoryStream& stream, std::optional<FileInfo>& entry) const {
  if (!stream.limit_) return Error(KYTESTORE_CLOSED);
  return impl_->At(stream.directory_, [&](Inode id) -> Status {
    if (stream.offset_ == stream.page_.entries.size() && !stream.end_) {
      // Walk publishes its page only after every contributing owner replies.
      // A failed fetch leaves even a cross-shard cursor retryable.
      auto s = impl_->ops.ListFiles(id, stream.page_.next, stream.limit_, stream.page_);
      if (!s.ok()) return s;
      stream.offset_ = 0;
      stream.end_ = stream.page_.next.empty();
    }
    if (stream.offset_ < stream.page_.entries.size()) {
      // Keep the last returned name available for an optional TellDir.
      entry = stream.page_.entries[stream.offset_];
      ++stream.offset_;
    } else {
      entry.reset();
    }
    return {};
  });
}
Status Sdk::TellDir(const DirectoryStream& stream, DirectoryPosition& out) const {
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
Status Sdk::SeekDir(DirectoryStream& stream, const DirectoryPosition& position) const {
  if (!stream.limit_) return Error(KYTESTORE_CLOSED);
  if (position.stream_ != stream.identity_) return Error(KYTESTORE_INVALID_ARGUMENT);
  return impl_->At(stream.directory_, [&](Inode) {
    stream.page_ = {{}, position.next_};
    stream.offset_ = 0;
    stream.end_ = position.end_;
    return Status{};
  });
}
Status Sdk::RewindDir(DirectoryStream& stream) const {
  if (!stream.limit_) return Error(KYTESTORE_CLOSED);
  return impl_->At(stream.directory_, [&](Inode) {
    stream.page_ = {};
    stream.offset_ = 0;
    stream.end_ = false;
    return Status{};
  });
}
Status Sdk::CloseDir(DirectoryStream& stream) const {
  auto s = RewindDir(stream);
  if (s.ok()) {
    stream.identity_ = 0;
    stream.limit_ = 0;
    stream.directory_ = {};
  }
  return s;
}
Status Sdk::Exists(std::string_view path, bool& found) const {
  FileInfo file;
  auto s = Stat(path, file);
  if (!s.ok() && s.code != KYTESTORE_NOT_FOUND) return s;
  found = s.ok();
  return {};
}
Status Sdk::MkdirAll(std::string_view path, DirectoryOptions options) const {
  if (!impl_->info.filesystem_id) return Error(KYTESTORE_CLOSED);
  std::string normalized;
  if (!impl_->paths.Normalize(path, normalized) || !options.Valid(impl_->info.shard_count))
    return Error(KYTESTORE_INVALID_ARGUMENT);
  Inode parent = kRoot;
  while (path.size() > 1) {
    auto name = client::NextName(path);
    FileInfo item;
    auto s = impl_->ops.ResolveName(parent, name, item);
    if (s.code == KYTESTORE_NOT_FOUND) {
      s = impl_->ops.Mkdir(parent, name, item, path.empty() ? options : DirectoryOptions{});
      // The winner may have created a file. Verify its type and use its actual inode.
      if (s.code == KYTESTORE_ALREADY_EXISTS) s = impl_->ops.ResolveName(parent, name, item);
    }
    if (!s.ok()) return s;
    if (!item.directory) return Error(KYTESTORE_ALREADY_EXISTS);
    parent = item.inode;
  }
  return {};
}
Status Sdk::Remove(std::string_view path) const {
  client::Leaf leaf;
  std::string storage;
  if (!impl_->paths.Normalize(path, storage) || !leaf.Split(path)) return Error(KYTESTORE_INVALID_ARGUMENT);
  return impl_->At(leaf.parent, [&](Inode parent) {
    // Optimize regular files. Only a definitive type rejection can fall
    // through to a second operation, which checks emptiness on the owner.
    auto s = impl_->ops.Unlink(parent, leaf.name);
    return s.code == KYTESTORE_INVALID_ARGUMENT ? impl_->ops.Rmdir(parent, leaf.name) : s;
  });
}

Status Sdk::Stat(std::string_view path, FileInfo& out) const {
  std::string root_storage;
  if (!impl_->paths.Normalize(path, root_storage)) return Error(KYTESTORE_INVALID_ARGUMENT);
  if (path == "/") {
    if (!impl_->info.filesystem_id) return Error(KYTESTORE_CLOSED);
    out = {"/", kRoot, true, 0};
    return {};
  }
  client::Leaf leaf;
  if (!leaf.Split(path)) return Error(KYTESTORE_INVALID_ARGUMENT);
  return Stat(leaf.parent, leaf.name, out);
}
Status Sdk::Stat(DirectoryRef parent, std::string_view name, FileInfo& out) const {
  return impl_->At(parent, [&](Inode id) { return impl_->ops.Lookup(id, name, out); });
}
Status Sdk::StatMany(DirectoryRef parent, const std::vector<std::string>& names, std::vector<StatResult>& out,
                     ReadOrder order) const {
  return impl_->At(parent, [&](Inode id) { return impl_->ops.LookupMany(id, names, out, order); });
}
Status Sdk::Mkdir(std::string_view path, Entry& out, DirectoryOptions options) const {
  client::Leaf leaf;
  std::string storage;
  if (!impl_->paths.Normalize(path, storage) || !leaf.Split(path)) return Error(KYTESTORE_INVALID_ARGUMENT);
  return Mkdir(leaf.parent, leaf.name, out, options);
}
Status Sdk::Mkdir(std::string_view path, Entry& out, DirectoryLayout layout) const {
  client::Leaf leaf;
  std::string storage;
  if (!impl_->paths.Normalize(path, storage) || !leaf.Split(path)) return Error(KYTESTORE_INVALID_ARGUMENT);
  return Mkdir(leaf.parent, leaf.name, out, layout);
}
Status Sdk::Mkdir(DirectoryRef parent, std::string_view name, Entry& out, DirectoryOptions options) const {
  return impl_->At(parent, [&](Inode id) { return impl_->ops.Mkdir(id, name, out, options); });
}
Status Sdk::Mkdir(DirectoryRef parent, std::string_view name, Entry& out, DirectoryLayout layout) const {
  return impl_->At(parent, [&](Inode id) { return impl_->ops.Mkdir(id, name, out, layout); });
}
Status Sdk::Rmdir(std::string_view path) const {
  client::Leaf leaf;
  std::string storage;
  if (!impl_->paths.Normalize(path, storage) || !leaf.Split(path)) return Error(KYTESTORE_INVALID_ARGUMENT);
  return Rmdir(leaf.parent, leaf.name);
}
Status Sdk::Rmdir(DirectoryRef parent, std::string_view name) const {
  return impl_->At(parent, [&](Inode id) { return impl_->ops.Rmdir(id, name); });
}
Status Sdk::ListFiles(DirectoryRef directory, std::string_view cursor, uint32_t limit, Listing& out) const {
  return impl_->At(directory, [&](Inode id) { return impl_->ops.ListFiles(id, cursor, limit, out); });
}
Status Sdk::ListShard(DirectoryRef directory, uint16_t shard, std::string_view cursor, uint32_t limit,
                      Listing& out) const {
  return impl_->At(directory, [&](Inode id) { return impl_->ops.ListShard(id, shard, cursor, limit, out); });
}
Status Sdk::GetDirectoryShards(DirectoryRef directory, std::vector<uint16_t>& out) const {
  return impl_->At(directory, [&](Inode id) { return impl_->ops.GetDirectoryShards(id, out); });
}
Status Sdk::ShardFor(DirectoryRef parent, std::string_view name, uint16_t& shard) const {
  return impl_->At(parent, [&](Inode id) { return impl_->ops.ShardFor(id, name, shard); });
}
Status Sdk::CreateFile(std::string_view path, Entry& out, std::string_view data) const {
  client::Leaf leaf;
  std::string storage;
  if (!impl_->paths.Normalize(path, storage) || !leaf.Split(path)) return Error(KYTESTORE_INVALID_ARGUMENT);
  return CreateFile(leaf.parent, leaf.name, out, data);
}
Status Sdk::CreateFile(DirectoryRef parent, std::string_view name, Entry& out, std::string_view data) const {
  return impl_->At(parent, [&](Inode id) { return impl_->ops.CreateFile(id, name, out, data); });
}
Status Sdk::ReadFile(std::string_view path, std::string& data) const {
  client::Leaf leaf;
  std::string storage;
  if (!impl_->paths.Normalize(path, storage) || !leaf.Split(path)) return Error(KYTESTORE_INVALID_ARGUMENT);
  return ReadFile(leaf.parent, leaf.name, data);
}
Status Sdk::ReadFile(DirectoryRef parent, std::string_view name, std::string& data) const {
  return impl_->Point(parent, name, 0, kMaxFileBytes, true, data);
}
std::future<ReadResult> Sdk::ReadFileAsync(std::string_view path) const {
  client::Leaf leaf;
  std::string storage;
  if (!impl_->paths.Normalize(path, storage) || !leaf.Split(path))
    return client::ReadQueue::Failure(KYTESTORE_INVALID_ARGUMENT);
  return ReadFileAsync(leaf.parent, leaf.name);
}
std::future<ReadResult> Sdk::ReadFileAsync(DirectoryRef parent, std::string_view name) const {
  std::string storage;
  if (!impl_->Normalize(parent, storage)) return client::ReadQueue::Failure<ReadResult>(KYTESTORE_INVALID_ARGUMENT);
  return impl_->reads ? impl_->reads->Point(parent, name, 0, kMaxFileBytes, true)
                      : client::ReadQueue::Failure(KYTESTORE_CLOSED);
}
Status Sdk::WriteFile(std::string_view path, std::string_view data) const {
  client::Leaf leaf;
  std::string storage;
  if (!impl_->paths.Normalize(path, storage) || !leaf.Split(path)) return Error(KYTESTORE_INVALID_ARGUMENT);
  return WriteFile(leaf.parent, leaf.name, data);
}
Status Sdk::WriteFile(DirectoryRef parent, std::string_view name, std::string_view data) const {
  return impl_->At(parent, [&](Inode id) { return impl_->ops.WriteFile(id, name, data); });
}
Status Sdk::Unlink(std::string_view path) const {
  client::Leaf leaf;
  std::string storage;
  if (!impl_->paths.Normalize(path, storage) || !leaf.Split(path)) return Error(KYTESTORE_INVALID_ARGUMENT);
  return Unlink(leaf.parent, leaf.name);
}
Status Sdk::Unlink(DirectoryRef parent, std::string_view name) const {
  return impl_->At(parent, [&](Inode id) { return impl_->ops.Unlink(id, name); });
}
Status Sdk::OpenFile(std::string_view path, FileHandle& out, OpenOptions options) const {
  client::Leaf leaf;
  std::string storage;
  if (!impl_->paths.Normalize(path, storage) || !leaf.Split(path)) return Error(KYTESTORE_INVALID_ARGUMENT);
  return OpenFile(leaf.parent, leaf.name, out, options);
}
Status Sdk::OpenFile(DirectoryRef parent, std::string_view name, FileHandle& out, OpenOptions options) const {
  if (!ValidOpenOptions(options)) return Error(KYTESTORE_INVALID_ARGUMENT);
  return impl_->At(parent, [&](Inode id) {
    // Allocate the cursor before the mutation. Publish it to the caller
    // only after the owner has durably granted a valid token.
    if (impl_->renewal) {
      auto s = impl_->renewal->Start();
      if (!s.ok()) return s;
    }
    auto state = std::make_shared<FileHandle::State>(impl_->info, options);
    auto s = impl_->ops.OpenFile(id, name, state->file->key, options);
    if (!s.ok()) return s;
    if (impl_->renewal) state->file->renewal = impl_->renewal->Track(state->file->key);
    out.inode = state->file->key.inode;
    out.token = state->file->key.token;
    out.state_ = std::move(state);
    return Status{};
  });
}
Status Sdk::Dup(const FileHandle& source, FileHandle& out) const {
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
Status Sdk::GetFileFlags(const FileHandle& h, FileFlags& out) const {
  auto s = impl_->Check(h);
  if (!s.ok()) return s;
  out = {h.state_->file->access, h.state_->file->append.load()};
  return {};
}
Status Sdk::SetAppend(const FileHandle& h, bool enabled) const {
  auto s = impl_->Check(h, Impl::Use::Write);
  if (!s.ok()) return s;
  std::lock_guard lock(h.state_->file->mutex);
  if (h.state_->closed) return Error(KYTESTORE_CLOSED);
  h.state_->file->append = enabled;
  return {};
}
Status Sdk::RenewFile(const FileHandle& h) const {
  auto s = impl_->Check(h);
  return s.ok() ? impl_->ops.RenewFile(h.state_->file->key) : s;
}
Status Sdk::CloseFile(const FileHandle& h) const {
  auto s = impl_->Check(h);
  return s.ok() ? h.state_->Close(impl_->ops) : s;
}
Status Sdk::FStat(const FileHandle& h, FileInfo& out) const {
  auto s = impl_->Check(h);
  return s.ok() ? impl_->ops.FStat(h.state_->file->key, out) : s;
}
Status Sdk::FStatFS(const FileHandle& h, FilesystemUsage& out) const {
  FileInfo info;
  auto s = FStat(h, info);
  return s.ok() ? StatFS(out) : s;
}
Status Sdk::FSync(const FileHandle& h) const {
  // The SDK buffers no dirty bytes. The owner's FIFO runs a handle
  // lookup after earlier commits have synced both Data and Meta Blobs.
  // This does not resolve an earlier OUTCOME_UNKNOWN.
  auto s = impl_->Check(h);
  if (!s.ok()) return s;
  std::lock_guard lock(h.state_->file->mutex);
  FileInfo info;
  return FStat(h, info);
}
Status Sdk::FDataSync(const FileHandle& h) const { return FSync(h); }
Status Sdk::FSync(const DirectoryHandle& directory) const {
  return impl_->At(directory, [&](Inode id) { return impl_->ops.SyncDir(id); });
}
Status Sdk::Read(const FileHandle& h, uint32_t length, std::string& out) const {
  auto s = impl_->Check(h, Impl::Use::Read);
  return s.ok() ? h.state_->Read(impl_->ops, length, out) : s;
}
Status Sdk::Write(const FileHandle& h, std::string_view data) const {
  auto s = impl_->Check(h, Impl::Use::Write);
  return s.ok() ? h.state_->Write(impl_->ops, data) : s;
}
Status Sdk::Seek(const FileHandle& h, int64_t displacement, SeekWhence whence, uint64_t& position) const {
  auto s = impl_->Check(h);
  return s.ok() ? h.state_->Seek(impl_->ops, displacement, whence, position) : s;
}
Status Sdk::Tell(const FileHandle& h, uint64_t& position) const { return Seek(h, 0, SeekWhence::kCurrent, position); }
Status Sdk::CopyFileRange(const FileHandle& source, uint64_t from, const FileHandle& target, uint64_t to,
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

Status Sdk::PRead(std::string_view path, uint64_t offset, uint32_t length, std::string& out) const {
  client::Leaf leaf;
  std::string storage;
  if (!impl_->paths.Normalize(path, storage) || !leaf.Split(path)) return Error(KYTESTORE_INVALID_ARGUMENT);
  return PRead(leaf.parent, leaf.name, offset, length, out);
}
Status Sdk::PRead(DirectoryRef parent, std::string_view name, uint64_t offset, uint32_t length,
                  std::string& out) const {
  return impl_->Point(parent, name, offset, length, false, out);
}
Status Sdk::PRead(const FileHandle& h, uint64_t offset, uint32_t length, std::string& out) const {
  auto s = impl_->Check(h, Impl::Use::Read);
  return s.ok() ? impl_->ReadAt(h.state_->file->key, offset, length, out) : s;
}
std::future<ReadResult> Sdk::PReadAsync(std::string_view path, uint64_t offset, uint32_t length) const {
  client::Leaf leaf;
  std::string storage;
  if (!impl_->paths.Normalize(path, storage) || !leaf.Split(path))
    return client::ReadQueue::Failure(KYTESTORE_INVALID_ARGUMENT);
  return PReadAsync(leaf.parent, leaf.name, offset, length);
}
std::future<ReadResult> Sdk::PReadAsync(DirectoryRef parent, std::string_view name, uint64_t offset,
                                        uint32_t length) const {
  std::string storage;
  if (!impl_->Normalize(parent, storage)) return client::ReadQueue::Failure<ReadResult>(KYTESTORE_INVALID_ARGUMENT);
  return impl_->reads ? impl_->reads->Point(parent, name, offset, length, false)
                      : client::ReadQueue::Failure(KYTESTORE_CLOSED);
}
std::future<ReadResult> Sdk::PReadAsync(const FileHandle& h, uint64_t offset, uint32_t length) const {
  auto s = impl_->Check(h, Impl::Use::Read);
  return s.ok() ? impl_->reads->Handle(h.state_->file->key, offset, length) : client::ReadQueue::Failure(s.code);
}
Status Sdk::PWrite(std::string_view path, uint64_t offset, std::string_view data) const {
  client::Leaf leaf;
  std::string storage;
  if (!impl_->paths.Normalize(path, storage) || !leaf.Split(path)) return Error(KYTESTORE_INVALID_ARGUMENT);
  return PWrite(leaf.parent, leaf.name, offset, data);
}
Status Sdk::PWrite(DirectoryRef parent, std::string_view name, uint64_t offset, std::string_view data) const {
  return impl_->At(parent, [&](Inode id) { return impl_->ops.PWrite(id, name, offset, data); });
}
Status Sdk::PWrite(const FileHandle& h, uint64_t offset, std::string_view data) const {
  auto s = impl_->Check(h, Impl::Use::Write);
  return s.ok() ? impl_->ops.PWrite(h.state_->file->key, offset, data) : s;
}
Status Sdk::MultiPWrite(const FileHandle& h, std::span<const WriteRange> ranges) const {
  auto s = impl_->Check(h, Impl::Use::Write);
  return s.ok() ? impl_->ops.MultiPWrite(h.state_->file->key, ranges) : s;
}
Status Sdk::Append(std::string_view path, std::string_view data, uint64_t& offset) const {
  client::Leaf leaf;
  std::string storage;
  if (!impl_->paths.Normalize(path, storage) || !leaf.Split(path)) return Error(KYTESTORE_INVALID_ARGUMENT);
  return Append(leaf.parent, leaf.name, data, offset);
}
Status Sdk::Append(DirectoryRef parent, std::string_view name, std::string_view data, uint64_t& offset) const {
  return impl_->At(parent, [&](Inode id) { return impl_->ops.Append(id, name, data, offset); });
}
Status Sdk::Append(const FileHandle& h, std::string_view data, uint64_t& offset) const {
  auto s = impl_->Check(h, Impl::Use::Write);
  return s.ok() ? impl_->ops.Append(h.state_->file->key, data, offset) : s;
}
Status Sdk::Truncate(std::string_view path, uint64_t size) const {
  client::Leaf leaf;
  std::string storage;
  if (!impl_->paths.Normalize(path, storage) || !leaf.Split(path)) return Error(KYTESTORE_INVALID_ARGUMENT);
  return Truncate(leaf.parent, leaf.name, size);
}
Status Sdk::Truncate(DirectoryRef parent, std::string_view name, uint64_t size) const {
  return impl_->At(parent, [&](Inode id) { return impl_->ops.Truncate(id, name, size); });
}
Status Sdk::Truncate(const FileHandle& h, uint64_t size) const {
  auto s = impl_->Check(h, Impl::Use::Write);
  return s.ok() ? impl_->ops.Truncate(h.state_->file->key, size) : s;
}
Status Sdk::Link(std::string_view existing_path, std::string_view new_path) const {
  client::Leaf from, to;
  std::string left, right;
  const auto base = impl_->paths.Get();
  if (!impl_->paths.Normalize(existing_path, left, base) || !impl_->paths.Normalize(new_path, right, base) ||
      !from.Split(existing_path) || !to.Split(new_path))
    return Error(KYTESTORE_INVALID_ARGUMENT);
  return Link(from.parent, from.name, to.parent, to.name);
}
Status Sdk::Link(DirectoryRef parent, std::string_view name, DirectoryRef new_parent, std::string_view new_name) const {
  return impl_->Parents(parent, new_parent,
                        [&](Inode src, Inode dst) { return impl_->ops.Link(src, name, dst, new_name); });
}
Status Sdk::Rename(std::string_view path, std::string_view target, RenameMode mode) const {
  client::Leaf from, to;
  std::string left, right;
  const auto base = impl_->paths.Get();
  if (!impl_->paths.Normalize(path, left, base) || !impl_->paths.Normalize(target, right, base) || !from.Split(path) ||
      !to.Split(target))
    return Error(KYTESTORE_INVALID_ARGUMENT);
  return Rename(from.parent, from.name, to.parent, to.name, mode);
}
Status Sdk::Rename(DirectoryRef parent, std::string_view name, DirectoryRef new_parent, std::string_view new_name,
                   RenameMode mode) const {
  return impl_->Parents(parent, new_parent,
                        [&](Inode src, Inode dst) { return impl_->ops.Rename(src, name, dst, new_name, mode); });
}
Status Sdk::PRead(DirectoryRef parent, const std::vector<std::string>& names, std::vector<BatchResult>& out,
                  ReadOrder order) const {
  return impl_->At(parent, [&](Inode id) { return impl_->ops.PRead(id, names, out, order); });
}
Status Sdk::MultiPRead(DirectoryRef parent, const std::vector<RangeInput>& ranges,
                       std::vector<BatchResult>& out) const {
  return impl_->At(parent, [&](Inode id) { return impl_->ops.MultiPRead(id, ranges, out); });
}
std::future<ReadBatchResult> Sdk::PReadAsync(DirectoryRef parent, const std::vector<std::string>& names,
                                             ReadOrder order) const {
  std::string storage;
  if (!impl_->Normalize(parent, storage))
    return client::ReadQueue::Failure<ReadBatchResult>(KYTESTORE_INVALID_ARGUMENT);
  return impl_->reads ? impl_->reads->Files(parent, names, order)
                      : client::ReadQueue::Failure<ReadBatchResult>(KYTESTORE_CLOSED);
}
std::future<ReadBatchResult> Sdk::MultiPReadAsync(DirectoryRef parent, const std::vector<RangeInput>& ranges) const {
  std::string storage;
  if (!impl_->Normalize(parent, storage))
    return client::ReadQueue::Failure<ReadBatchResult>(KYTESTORE_INVALID_ARGUMENT);
  return impl_->reads ? impl_->reads->Ranges(parent, ranges)
                      : client::ReadQueue::Failure<ReadBatchResult>(KYTESTORE_CLOSED);
}
Status Sdk::CreateFiles(DirectoryRef parent, const std::vector<FileInput>& files, std::vector<BatchResult>& out) const {
  return impl_->At(parent, [&](Inode id) { return impl_->ops.CreateFiles(id, files, out); });
}
Status Sdk::IngestFiles(DirectoryRef parent, const std::vector<std::string>& paths, std::vector<BatchResult>& out,
                        IngestOptions options) const {
  return impl_->At(parent, [&](Inode id) { return impl_->ops.IngestFiles(id, paths, out, options); });
}
Status Sdk::IngestFiles(DirectoryRef parent, const std::vector<FileSource>& files, std::vector<BatchResult>& out,
                        IngestOptions options) const {
  return impl_->At(parent, [&](Inode id) { return impl_->ops.IngestFiles(id, files, out, options); });
}
Status Sdk::WriteFiles(DirectoryRef parent, const std::vector<FileInput>& files, std::vector<BatchResult>& out) const {
  return impl_->At(parent, [&](Inode id) { return impl_->ops.WriteFiles(id, files, out); });
}
Status Sdk::UnlinkMany(DirectoryRef parent, const std::vector<std::string>& names,
                       std::vector<BatchResult>& out) const {
  return impl_->At(parent, [&](Inode id) { return impl_->ops.UnlinkMany(id, names, out); });
}
Status Sdk::RenameMany(DirectoryRef parent, DirectoryRef new_parent, const std::vector<RenameInput>& moves,
                       std::vector<BatchResult>& out, RenameMode mode) const {
  return impl_->Parents(parent, new_parent,
                        [&](Inode src, Inode dst) { return impl_->ops.RenameMany(src, dst, moves, out, mode); });
}
Status Sdk::GetStats(uint16_t shard, Stats& out) const { return impl_->ops.GetStats(shard, out); }
ClientStats Sdk::GetClientStats() const {
  auto stats = impl_->ops.GetClientStats();
  if (impl_->reads) impl_->reads->Statistics(stats);
  return stats;
}
}  // namespace neofs
