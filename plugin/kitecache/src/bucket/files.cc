#include "bucket/files.h"

#include <algorithm>
#include <unordered_set>

#include "bucket/blob_fs/filesystem.h"
#include "protection.h"
#include "shard/ownership.h"

namespace kytestore::kitecache {
RemoteFiles::RemoteFiles(const Sdk& sdk, const KiteCacheOptions& options, std::string identity, uint32_t bucket)
    : sdk_(sdk),
      native_{.replica_type = options.replica_type,
              .ec = options.ec,
              .replica_count = options.replica_count,
              .expected_blob_size_bytes = options.sst_bytes,
              .namespace_id = ResolveNamespaceId(options.namespace_id)},
      identity_(std::move(identity)),
      bucket_(bucket),
      prefix_(RootPrefix(identity_)) {}

NamespaceUsage RemoteFiles::Usage() const {
  std::lock_guard lock(usage_mutex_);
  return usage_;
}

// Native lengths come from checked Sync receipts or Stat on recovery. Charge the aligned EC tail
// and the separately replicated directory itself. No per-file metadata calls on a usage query.
Status RemoteFiles::Measure(const FileDirectory& files, uint64_t directory_bytes, NamespaceUsage& usage) const {
  BlobStat stat;
  stat.used_size_bytes = directory_bytes;
  stat.replica_type = ReplicaType::Replica;
  stat.replica_count = kControlReplicas;
  auto s = Sdk::EstimateBlobUsage(stat, usage);
  if (!s.ok()) return s;
  for (const auto& [name, file] : files.entries) {
    const auto layout = fs_->Layout(file.policy);
    stat.replica_type = layout.replica_type;
    stat.replica_count = layout.replica_count;
    stat.ec = layout.ec;
    stat.used_size_bytes = fs_->StoredLength(file.bytes, file.policy);
    NamespaceUsage part;
    s = Sdk::EstimateBlobUsage(stat, part);
    if (!s.ok()) return s;
    if (part.logical_bytes > UINT64_MAX - usage.logical_bytes ||
        part.physical_bytes > UINT64_MAX - usage.physical_bytes)
      return {KYTESTORE_OUT_OF_RANGE};
    usage.logical_bytes += part.logical_bytes;
    usage.physical_bytes += part.physical_bytes;
  }
  return {};
}

void RemoteFiles::Install(FileDirectory& files, NamespaceUsage usage) {
  retained_.reset();
  entries_ = std::move(files.entries);
  manifest_ = std::move(files.current);
  manifest_size_ = files.manifest.size();
  std::lock_guard lock(usage_mutex_);
  usage_ = usage;
}

Status RemoteFiles::ReadDirectory(BlobId head, FileDirectory& files, uint64_t& directory_bytes) const {
  BlobStat stat;
  auto s = sdk_.StatBlob(head, stat);
  if (!s.ok()) return s;
  if (!stat.used_size_bytes || stat.first_valid_offset || stat.used_size_bytes != stat.capacity_bytes ||
      stat.used_size_bytes > FileDirectory::kMaxBytes)
    return {KYTESTORE_CORRUPTION, "incomplete or invalid cache directory"};
  BlobHandle reader;
  s = sdk_.OpenBlob(head, BlobOpenMode::ReadOnly, reader);
  if (!s.ok()) return s;
  directory_bytes = stat.used_size_bytes;
  std::string bytes(directory_bytes, 0);
  for (size_t offset = 0; s.ok() && offset < bytes.size();) {
    size_t n = std::min<size_t>(kFragmentBytes, bytes.size() - offset), read = 0;
    s = reader.PRead(offset, bytes.data() + offset, n, read);
    if (s.ok() && read != n) s = {KYTESTORE_CORRUPTION, "short remote directory read"};
    offset += n;
  }
  auto closed = reader.Close();
  if (s.ok()) s = closed;
  if (s.ok()) s = files.Decode(identity_, bytes);
  if (!s.ok()) return s;
  for (const auto& [name, ref] : files.entries) {
    if (ref.id.high != head.high || kytestore_blob_namespace_id(ref.id) != native_.namespace_id ||
        ref.id.low == head.low)
      return {KYTESTORE_CORRUPTION, "invalid published Blob identity"};
  }
  return {};
}

Status RemoteFiles::WriteDirectory(std::string_view bytes, BlobId& next) const {
  uint64_t token;
  auto s = NewFileToken(token);
  if (!s.ok()) return s;
  // Protect each published directory independently of its data layout.
  const auto name = prefix_ + "directory/" + std::to_string(token);
  auto control = ControlOptions(native_.namespace_id);
  control.blob_name = name;
  control.capacity_bytes = control.expected_blob_size_bytes = bytes.size();
  s = sdk_.CreateBlob(control, next);
  if (!s.ok()) return Unpublished(s);
  BlobHandle writer;
  s = sdk_.OpenBlob(next, BlobOpenMode::Append, writer);
  for (size_t offset = 0; s.ok() && offset < bytes.size();) {
    const auto part = bytes.substr(offset, kFragmentBytes);
    BlobAppendResult result{};
    s = writer.Append(part, result);
    if (s.ok() && (result.offset != offset || result.length != part.size()))
      s = {KYTESTORE_CORRUPTION, "invalid directory append receipt"};
    offset += part.size();
  }
  uint64_t end = 0;
  if (s.ok()) s = writer.SyncBlobMeta(end);
  if (s.ok() && end != bytes.size()) s = {KYTESTORE_CORRUPTION, "incomplete directory"};
  auto closed = writer.Close();
  if (s.ok()) s = closed;
  if (!s.ok()) sdk_.UnlinkBlob(next, name);
  return Unpublished(s);
}

FailedRead RemoteFiles::LastFailure() const { return fs_ ? fs_->LastFailure() : FailedRead{}; }

Status RemoteFiles::ReadPublished(BlobId head, FileDirectory& files) const {
  if (!head.high || !head.low || kytestore_blob_namespace_id(head) != native_.namespace_id)
    return {KYTESTORE_INVALID_ARGUMENT, "expected a published cache directory in this namespace"};
  uint64_t bytes = 0;
  auto s = ReadDirectory(head, files, bytes);
  // A concurrent cleaner may retire this directory or its files. This is never a KV miss.
  if (s.code == KYTESTORE_NOT_FOUND) return {KYTESTORE_IO_ERROR, std::move(s.message), KYTESTORE_NOT_FOUND};
  return s;
}

Status RemoteFiles::WriteControlFiles(BucketStore& store, const FileDirectory& files) {
  const auto base = store.Path() + "/";
  auto status = engine::WriteStringToFile(store.env_.get(), files.manifest, base + files.current);
  if (status.ok()) status = engine::WriteStringToFile(store.env_.get(), files.current + "\n", base + "CURRENT");
  return EngineStatus(status);
}

Status RemoteFiles::BindSecondary(BucketStore& store, const FileDirectory& files) {
  if (fs_) return fs_->BindSecondary(files);
  fs_ = std::make_shared<BlobFileSystem>(sdk_, native_, prefix_);
  auto s = store.Prepare(fs_);
  if (s.ok()) s = fs_->BindSecondary(files);
  return s.ok() ? WriteControlFiles(store, files) : s;
}

Status RemoteFiles::Prepare(BucketStore& store, BlobId head, const FailedRead& check) {
  fs_ = std::make_shared<BlobFileSystem>(sdk_, native_, prefix_);
  auto s = store.Prepare(fs_);
  if (!s.ok() || !head.low) return s;
  FileDirectory files;
  uint64_t directory_bytes = 0;
  s = ReadDirectory(head, files, directory_bytes);
  if (!s.ok()) return s;
  // A writer must verify both CFs before admitting mutations or retiring a published input.
  for (const auto& [name, table] : files.entries) {
    s = fs_->Restore(name, table, check);
    if (!s.ok()) return s;
  }
  s = WriteControlFiles(store, files);
  if (!s.ok()) return s;
  NamespaceUsage usage;
  s = Measure(files, directory_bytes, usage);
  if (s.ok()) Install(files, usage);
  return s;
}

Status RemoteFiles::Capture(BucketStore& store, FileDirectory& files) const {
  // An event describes sealed files. Never force another MemTable flush from that notification.
  engine::LiveFilesStorageInfoOptions options;
  options.wal_size_for_flush = UINT64_MAX;
  std::vector<engine::LiveFileStorageInfo> live;
  auto s = store.db_->GetLiveFilesStorageInfo(options, &live);
  if (!s.ok()) return EngineStatus(s);
  for (const auto& file : live) {
    const auto& name = file.relative_filename;
    if (file.file_type == engine::kDescriptorFile) {
      if (!file.size || file.size > FileDirectory::kMaxBytes)
        return {KYTESTORE_REQUEST_TOO_LARGE, "invalid MANIFEST size"};
      files.current = name;
      files.manifest.resize(file.size);
      // A concurrent compaction can append a later edit. Read exactly the committed prefix.
      std::unique_ptr<engine::RandomAccessFile> src;
      auto status = store.env_->NewRandomAccessFile(file.directory + "/" + name, &src, {});
      engine::Slice data;
      if (status.ok()) status = src->Read(0, file.size, &data, files.manifest.data());
      if (!status.ok()) return EngineStatus(status);
      if (data.size() != file.size) return {KYTESTORE_CORRUPTION, "truncated MANIFEST"};
      if (data.data() != files.manifest.data()) files.manifest.assign(data.data(), data.size());
    } else if (file.file_type == engine::kTableFile || file.file_type == engine::kBlobFile) {
      auto status = fs_->Describe(name, file.size, files.entries[name]);
      if (!status.ok()) return status;
    } else if (file.file_type != engine::kCurrentFile && file.file_type != engine::kOptionsFile &&
               file.file_type != engine::kWalFile) {
      return {KYTESTORE_UNSUPPORTED, "unexpected RocksDB file type"};
    }
  }
  return {};
}

Status RemoteFiles::Publish(BucketStore& store, Ownership& ownership, bool replace) {
  // Freeze native deletion only for the in-memory snapshot. GC and head publication are serialized
  // by the shard controller, so the captured remote inputs remain safe until the head switch.
  FileDirectory files;
  {
    auto pin = store.db_->DisableFileDeletions();
    if (!pin.ok()) return EngineStatus(pin);
    struct Guard {
      engine::DB& db;  // The calling bucket keeps this DB alive for the entire capture.
      ~Guard() { db.EnableFileDeletions().PermitUncheckedError(); }
    } guard{*store.db_};
    auto s = Capture(store, files);
    if (!s.ok()) return s;
  }
  // A freshly created engine can reuse the same MANIFEST name and size. A repair always needs its own fence check.
  if (!replace && files.current == manifest_ && files.manifest.size() == manifest_size_ && files.entries == entries_)
    return {};
  std::string bytes;
  auto s = files.Encode(identity_, bytes);
  if (!s.ok()) return s;
  NamespaceUsage usage;
  s = Measure(files, bytes.size(), usage);
  if (!s.ok()) return s;
  BlobId next{};
  s = WriteDirectory(bytes, next);
  if (!s.ok()) return s;
  // A lost reply leaves both sets of files intact until the next grant resolves the committed head.
  s = ownership.Publish(bucket_, next);
  if (!s.ok()) return s;
  Install(files, usage);
  return {};
}

bool RemoteFiles::Retired() const { return fs_ && fs_->Retired(); }

bool RemoteFiles::MayHaveFiles(const BlobListPage& initial) const {
  // The first ordered page can rule out all absent slots in a sparse descriptor with one List.
  // A prefix after the page's high key still requires a private listing if there are further pages.
  auto it = std::lower_bound(initial.entries.begin(), initial.entries.end(), prefix_,
                             [](const BlobBinding& entry, const auto& prefix) { return entry.name < prefix; });
  return it == initial.entries.end() ? initial.has_more : it->name.starts_with(prefix_);
}

Status RemoteFiles::ConfirmEmpty() const {
  BlobListPage page;
  auto s = sdk_.ListBlobs(prefix_, {}, 1, page, native_.namespace_id);
  if (!s.ok()) return s;
  return page.entries.empty() ? Status{} : Status{KYTESTORE_BUSY, "late file during bucket recovery"};
}

Status RemoteFiles::CollectPage(const Ownership& ownership, bool unopened, const UnlinkOptions& options,
                                UnlinkResult& result) {
  const auto head = ownership.Head(bucket_);
  if (unopened) {
    // Admission stays closed until this call returns. An empty head alone does not exclude a live MemTable or SST.
    if (head.low) return {KYTESTORE_CONFLICT, "cannot purge a published bucket"};
    return sdk_.UnlinkBlobsByPrefix(native_.namespace_id, prefix_, options, result);
  }
  if (!fs_) return {KYTESTORE_UNAVAILABLE};
  BlobListPage page;
  auto s = sdk_.ListBlobs(prefix_, options.after_name, options.page_size, page, native_.namespace_id);
  if (!s.ok() || page.entries.empty()) return s;
  if (!retained_) {
    std::unordered_set<std::string> keep;
    for (const auto& [name, table] : entries_) keep.insert(fs_->ObjectPath(name, table));
    retained_.emplace(std::move(keep));
  }
  // The controller excludes publication. A native background job can still create a new output.
  // Check the pins after listing and validate the grant before the first destructive operation.
  bool checked = false;
  for (const auto& entry : page.entries) {
    if ((entry.id.low == head.low && entry.id.high == head.high) || retained_->contains(entry.name) ||
        fs_->Pinned(entry.name))
      continue;
    if (!checked) {
      s = options.check_page();
      if (!s.ok()) return s;
      checked = true;
    }
    if (!ownership.Live(bucket_)) return {KYTESTORE_CONFLICT};
    s = sdk_.UnlinkBlob(entry.id, entry.name);
    if (s.ok())
      ++result.unlinked;
    else if (s.code != KYTESTORE_NOT_FOUND)
      return s;
  }
  result.has_more = page.has_more;
  if (page.has_more) result.next_after = std::move(page.entries.back().name);
  return {};
}
}  // namespace kytestore::kitecache
