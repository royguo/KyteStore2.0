#include <algorithm>
#include <chrono>
#include <thread>

#include "bucket/blob_fs/filesystem.h"

namespace kytestore::kitecache {
using engine::FileOptions;
using engine::IODebugContext;
using engine::IOOptions;
using engine::IOStatus;

// RocksDB builds SSTs and BlobDB files once, syncing after the footer. Keep at most one fragment
// across Append calls so even an aligned EC stream needs no local staging file or full-file buffer.
class BlobFileSystem::Writer final : public engine::FSWritableFile {
 public:
  Writer(BlobFileSystem& fs, std::string name, bool policy, const FileOptions& opts)
      : FSWritableFile(opts), fs_(fs), name_(std::move(name)), policy_(policy) {
    const auto layout = fs.Layout(policy);
    const auto stripe = layout.replica_type == ReplicaType::EcAw ? layout.ec.stripe_size_bytes : 1u;
    batch_ = std::max<size_t>(stripe, kFragmentBytes / stripe * stripe);
  }

  IOStatus Append(const engine::Slice& data, const IOOptions&, IODebugContext*) override {
    if (!error_.ok()) return error_;
    if (sealed_) return IOStatus::InvalidArgument("append to sealed file");
    auto remaining = data.ToStringView();
    while (!remaining.empty()) {
      auto part = remaining.substr(0, batch_ - pending_.size());
      pending_.append(part);
      remaining.remove_prefix(part.size());
      if (pending_.size() == batch_) {
        auto s = Send(false);
        if (!s.ok()) return Fail(s);
      }
    }
    return IOStatus::OK();
  }

  // No consumer can open a partial table. Full fragments have already been sent, and the tail stays
  // private until Sync can add EC padding exactly once.
  IOStatus Flush(const IOOptions&, IODebugContext*) override { return error_; }
  IOStatus Sync(const IOOptions&, IODebugContext*) override {
    if (sealed_ || !error_.ok()) return error_;
    if (!pending_.empty()) {
      auto s = Send(true);
      if (!s.ok()) return Fail(s);
    }
    if (!file_) return IOStatus::OK();
    uint64_t end = 0;
    auto s = writer_.SyncBlobMeta(end);
    if (s.ok() && end != fs_.StoredLength(sent_, policy_)) s = {KYTESTORE_CORRUPTION, "invalid remote output EOF"};
    auto closed = writer_.Close();
    writer_ = {};
    if (s.ok()) s = closed;
    if (!s.ok()) return Fail(s);
    file_->ref.bytes = sent_;
    s = fs_.Install(name_, file_);
    if (!s.ok()) return Fail(s);
    sealed_ = true;
    return IOStatus::OK();
  }

  IOStatus Close(const IOOptions& opts, IODebugContext* dbg) override { return Sync(opts, dbg); }
  uint64_t GetFileSize(const IOOptions&, IODebugContext*) override { return sent_ + pending_.size(); }
  IOStatus Truncate(uint64_t size, const IOOptions&, IODebugContext*) override {
    return size == sent_ + pending_.size() ? error_ : IOStatus::NotSupported("truncate immutable output");
  }

 private:
  Status Start(bool last) {
    file_ = std::make_shared<NativeFile>();
    file_->ref.policy = policy_;
    auto s = NewFileToken(file_->ref.token);
    if (s.ok()) s = fs_.Reserve(name_, *file_);
    if (!s.ok()) return s;
    auto options = fs_.Layout(policy_);
    options.blob_name = file_->path;
    // The final file size is unknown for a stream. Capacity is an upper bound, placement uses a hint.
    auto limit = BlobCreateOptions::kMaxCapacityBytes;
    if (options.replica_type == ReplicaType::EcAw) limit -= limit % options.ec.stripe_size_bytes;
    options.capacity_bytes = last ? pending_.size() : limit;
    if (last) options.expected_blob_size_bytes = pending_.size();
    s = fs_.sdk_.CreateBlob(options, file_->ref.id);
    if (!s.ok()) return s;
    return fs_.sdk_.OpenBlob(file_->ref.id, BlobOpenMode::Append, writer_);
  }

  void Abandon() {
    if (!file_) return;
    if (file_->ref.id.low) {
      writer_.Close();
      writer_ = {};
      fs_.sdk_.UnlinkBlob(file_->ref.id, file_->path);
    }
    file_.reset();
  }

  IOStatus Fail(const Status& s) {
    error_ = FileStatus(Unpublished(s));
    Abandon();
    return error_;
  }

  Status Send(bool last) {
    const size_t bytes = pending_.size();
    if (last) pending_.resize(fs_.StoredLength(bytes, policy_), 0);
    for (unsigned attempt = 0;; ++attempt) {
      Status s;
      if (!file_) s = Start(last);
      BlobAppendResult result{};
      if (s.ok()) s = writer_.Append(pending_, result);
      if (s.ok()) {
        if (result.offset != sent_ || result.length != pending_.size())
          return {KYTESTORE_CORRUPTION, "invalid remote append receipt"};
        break;
      }
      // Never replay an ambiguous append on the same Blob. Only the first fragment is still
      // entirely buffered. A later failure requires RocksDB to regenerate the whole output.
      if (attempt || sent_ || Unpublished(s).code != KYTESTORE_BUSY) return s;
      Abandon();
      std::this_thread::sleep_for(std::chrono::milliseconds(4));
    }
    sent_ += bytes;
    pending_.clear();
    return {};
  }

  BlobFileSystem& fs_;                // The DB owns the filesystem through destruction of its output handles.
  const std::string name_;            // Native basename allocated by RocksDB.
  const bool policy_;                 // Fixed from the CF directory before any buffered write.
  std::shared_ptr<NativeFile> file_;  // Unique output, pinned before sending the first fragment.
  BlobHandle writer_;                 // Exclusive append handle for the current attempt.
  std::string pending_;               // Last partial transfer, padded only at EOF for aligned EC.
  size_t batch_;                      // Transfer size in bytes, a whole number of EC stripes.
  uint64_t sent_ = 0;                 // Acknowledged native bytes, excluding padding.
  bool sealed_ = false;               // Sync and Close are idempotent after installing the binding.
  IOStatus error_;                    // First failure is sticky through subsequent Flush, Sync and Close calls.
};

IOStatus BlobFileSystem::NewWritableFile(const std::string& path, const FileOptions& opts,
                                         std::unique_ptr<engine::FSWritableFile>* out, IODebugContext* dbg) {
  if (!Native(path)) return target()->NewWritableFile(path, opts, out, dbg);
  auto name = NameOf(path);
  if (Find(name)) return IOStatus::Corruption("reused native file number");
  const auto dir = std::string_view(path).substr(0, path.rfind('/'));
  if (dir != kBucketPath && dir != kPolicyPath) return IOStatus::InvalidArgument("unknown native directory");
  *out = std::make_unique<Writer>(*this, std::move(name), dir == kPolicyPath, opts);
  return IOStatus::OK();
}

IOStatus BlobFileSystem::ReopenWritableFile(const std::string& path, const FileOptions& opts,
                                            std::unique_ptr<engine::FSWritableFile>* out, IODebugContext* dbg) {
  if (Native(path)) return IOStatus::NotSupported("reopen immutable file");
  return target()->ReopenWritableFile(path, opts, out, dbg);
}
}  // namespace kytestore::kitecache
