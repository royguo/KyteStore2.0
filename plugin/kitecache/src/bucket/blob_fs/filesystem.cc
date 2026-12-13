#include "bucket/blob_fs/filesystem.h"

#include <unistd.h>

#include "protection.h"

namespace kytestore::kitecache {
using engine::IODebugContext;
using engine::IOOptions;
using engine::IOStatus;

Status NewFileToken(uint64_t& token) {
  if (getentropy(&token, sizeof(token)) || !token) return {KYTESTORE_IO_ERROR, "cannot allocate cache file name"};
  return {};
}

// A lost reply before PublishLeaseHead cannot have changed the reachable directory.
Status Unpublished(Status s) {
  if (s.code != KYTESTORE_OUTCOME_UNKNOWN) return s;
  const auto code =
      s.cause_code == KYTESTORE_BUSY || s.cause_code == KYTESTORE_NO_SPACE ? s.cause_code : KYTESTORE_UNAVAILABLE;
  return {code, "cache file transfer incomplete before publication", s.cause_code};
}

IOStatus FileStatus(const Status& s) {
  if (s.ok()) return IOStatus::OK();
  // The reader handles confirmed input loss separately. An uncommitted output error or an
  // inconclusive read failure must never request destructive recovery of an existing database.
  if (s.code == KYTESTORE_NO_SPACE) return IOStatus::NoSpace(s.message);
  // An unpublished output can be rebuilt by DB::Resume with a fresh file number and Blob.
  auto io = s.code == KYTESTORE_BUSY                                                   ? IOStatus::Busy(s.message)
            : s.code == KYTESTORE_UNAVAILABLE || s.code == KYTESTORE_DEADLINE_EXCEEDED ? IOStatus::TimedOut(s.message)
                                                                                       : IOStatus::IOError(s.message);
  io.SetRetryable(true);
  return io;
}

NativeFile::~NativeFile() {
  if (!pins) return;
  std::lock_guard lock(pins->mutex);
  pins->names.erase(path);
  pins->retired = true;
}

BlobFileSystem::BlobFileSystem(const Sdk& sdk, BlobCreateOptions native, std::string prefix)
    : FileSystemWrapper(MemoryFiles()), sdk_(sdk), native_(native), prefix_(std::move(prefix)) {}

bool BlobFileSystem::Native(std::string_view path) { return path.ends_with(".sst") || path.ends_with(".blob"); }

std::string BlobFileSystem::NameOf(const std::string& path) { return path.substr(path.rfind('/') + 1); }

std::string BlobFileSystem::ObjectPath(std::string_view name, const FileDirectory::Entry& ref) const {
  const auto kind = ref.policy ? "sst/policy/" : name.ends_with(".blob") ? "blob/" : "sst/data/";
  return prefix_ + kind + std::to_string(ref.token);
}

BlobCreateOptions BlobFileSystem::Layout(bool policy) const {
  if (!policy) return native_;
  auto control = ControlOptions(native_.namespace_id);
  control.expected_blob_size_bytes = native_.expected_blob_size_bytes;
  return control;
}

uint64_t BlobFileSystem::StoredLength(uint64_t bytes, bool policy) const {
  if (policy || native_.replica_type != ReplicaType::EcAw) return bytes;
  const auto stripe = native_.ec.stripe_size_bytes;
  return ((bytes + stripe - 1) / stripe) * stripe;
}

Status BlobFileSystem::Reserve(const std::string& name, NativeFile& file) {
  file.path = ObjectPath(name, file.ref);
  std::lock_guard lock(pins_->mutex);
  if (!pins_->names.insert(file.path).second) return {KYTESTORE_ALREADY_EXISTS, "duplicate native object name"};
  file.pins = pins_;
  return {};
}

bool BlobFileSystem::Pinned(const std::string& path) const {
  std::lock_guard lock(pins_->mutex);
  return pins_->names.contains(path);
}

Status BlobFileSystem::OpenReader(NativeFile& file) {
  std::lock_guard lock(file.open_mutex);
  if (file.reader) return {};
  BlobHandle handle;
  auto s = sdk_.OpenBlob(file.ref.id, BlobOpenMode::ReadOnly, handle);
  if (s.ok()) file.reader.emplace(std::move(handle));
  return s;
}

Status BlobFileSystem::BindSecondary(const FileDirectory& directory) {
  // Build the replacement off-lock. Old iterators retain their NativeFile until their final read.
  decltype(files_) next;
  for (const auto& [name, ref] : directory.entries) {
    if (ref.policy) continue;
    auto file = Find(name);
    if (file && file->ref != ref) return {KYTESTORE_CONFLICT, "a RocksDB file number was reused"};
    if (!file) {
      file = std::make_shared<NativeFile>();
      file->ref = ref;
      auto s = Reserve(name, *file);
      if (!s.ok()) return s;
    }
    next.emplace(name, std::move(file));
  }
  std::lock_guard lock(mutex_);
  files_.swap(next);
  return {};
}

Status BlobFileSystem::Install(const std::string& name, const std::shared_ptr<NativeFile>& file) {
  auto s = OpenReader(*file);
  if (!s.ok()) return s;
  std::lock_guard lock(mutex_);
  if (!files_.emplace(name, file).second) return {KYTESTORE_CORRUPTION, "duplicate native file"};
  return {};
}

Status BlobFileSystem::Restore(const std::string& name, FileDirectory::Entry ref, const FailedRead& check) {
  auto file = std::make_shared<NativeFile>();
  file->ref = ref;
  auto s = Reserve(name, *file);
  BlobStat stat;
  if (s.ok()) s = sdk_.StatBlob(file->ref.id, stat);
  if (!s.ok()) return s;
  // Streaming creation reserves an upper bound. Only the published EOF includes aligned EC padding.
  if (stat.first_valid_offset || stat.used_size_bytes != StoredLength(ref.bytes, ref.policy))
    return {KYTESTORE_CORRUPTION, "invalid remote file length"};
  s = Install(name, file);
  if (!s.ok() || !check.length || check.id.high != file->ref.id.high || check.id.low != file->ref.id.low) return s;
  // Stat cannot detect a missing chunk behind a healthy binding. Re-read just the failing fragment
  // on a fresh handle. Publisher confirms permanent loss with a second independent restore.
  std::string scratch(check.length, '\0');
  size_t read = 0;
  s = file->reader->PRead(check.offset, scratch.data(), scratch.size(), read);
  if (s.ok() && read != check.length) return {KYTESTORE_CORRUPTION, "truncated published input"};
  return s;
}

std::shared_ptr<NativeFile> BlobFileSystem::Find(const std::string& name) {
  std::lock_guard lock(mutex_);
  auto it = files_.find(name);
  return it == files_.end() ? nullptr : it->second;
}

Status BlobFileSystem::Describe(const std::string& name, uint64_t bytes, FileDirectory::Entry& ref) {
  auto file = Find(name);
  if (!file || file->ref.bytes != bytes) return {KYTESTORE_CORRUPTION, "missing or incomplete native output"};
  ref = file->ref;
  return {};
}

IOStatus BlobFileSystem::GetChildren(const std::string& dir, const IOOptions& opts, std::vector<std::string>* out,
                                     IODebugContext* dbg) {
  auto s = target()->GetChildren(dir, opts, out, dbg);
  std::string_view path(dir);
  if (path.ends_with('/')) path.remove_suffix(1);
  if (s.ok() && (path == kBucketPath || path == kPolicyPath)) {
    std::lock_guard lock(mutex_);
    for (const auto& [name, file] : files_)
      if (file->ref.policy == (path == kPolicyPath)) out->push_back(name);
  }
  return s;
}

IOStatus BlobFileSystem::GetChildrenFileAttributes(const std::string& dir, const IOOptions& opts,
                                                   std::vector<engine::FileAttributes>* out, IODebugContext* dbg) {
  return engine::FileSystem::GetChildrenFileAttributes(dir, opts, out, dbg);
}

IOStatus BlobFileSystem::GetFileSize(const std::string& path, const IOOptions& opts, uint64_t* size,
                                     IODebugContext* dbg) {
  if (!Native(path)) return target()->GetFileSize(path, opts, size, dbg);
  auto file = Find(NameOf(path));
  if (!file) return IOStatus::PathNotFound(path);
  *size = file->ref.bytes;
  return IOStatus::OK();
}

IOStatus BlobFileSystem::FileExists(const std::string& path, const IOOptions& opts, IODebugContext* dbg) {
  if (!Native(path)) return target()->FileExists(path, opts, dbg);
  return Find(NameOf(path)) ? IOStatus::OK() : IOStatus::NotFound(path);
}

IOStatus BlobFileSystem::DeleteFile(const std::string& path, const IOOptions& opts, IODebugContext* dbg) {
  if (!Native(path)) return target()->DeleteFile(path, opts, dbg);
  // Retire only this engine's binding. Readers and the last published directory can still need this object.
  decltype(files_)::node_type retired;
  {
    std::lock_guard lock(mutex_);
    retired = files_.extract(NameOf(path));
  }
  return retired.empty() ? IOStatus::PathNotFound(path) : IOStatus::OK();
}

IOStatus BlobFileSystem::RenameFile(const std::string& src, const std::string& dst, const IOOptions& opts,
                                    IODebugContext* dbg) {
  if (Native(src) || Native(dst)) return IOStatus::NotSupported("immutable native file");
  return target()->RenameFile(src, dst, opts, dbg);
}
}  // namespace kytestore::kitecache
