#include <algorithm>
#include <charconv>
#include <map>

#include "storage/blob_lease.h"
#include "storage/format.h"

namespace kytestore::tree {
void BlobOptions::Register(config::Registry& r) {
  r.Bind("tree-lease-ms", lease_ms, "tree-blob", "Lifetime of the exclusive tree lease.")
      .Unit("ms")
      .Range(300, KYTESTORE_LEASE_MAX_TTL_MS);
  r.Bind("tree-replicas", replicas, "tree-blob", "Copies of each new metadata Blob.").Range(1, 64);
}

namespace blob {
static Status Damaged() { return {KYTESTORE_CORRUPTION, "invalid KyteTree Blob layout"}; }

struct File {
  explicit File(BlobBinding ref) : binding(std::move(ref)) {}
  ~File() {
    if (opened) handle.Close();
  }
  Status Open(const Sdk& sdk, BlobOpenMode mode) {
    auto s = sdk.OpenBlob(binding.id, mode, handle);
    opened = s.ok();
    writable = opened && mode == BlobOpenMode::Append;
    return s;
  }
  Status Append(std::string_view v) {
    if (v.empty()) return {};
    BlobAppendResult result{};
    if (auto s = handle.Append(v, result); !s.ok()) return s;
    if (result.offset != end || result.length != v.size()) return {KYTESTORE_OFFSET_MISMATCH, "unexpected tree append"};
    end += v.size();
    return {};
  }
  Status Sync() {
    uint64_t published = 0;
    if (auto s = handle.SyncBlobMeta(published); !s.ok()) return s;
    if (published != end) return {KYTESTORE_OFFSET_MISMATCH, "unexpected tree EOF"};
    return {};
  }
  Status Read(uint64_t begin, uint64_t length, std::string& out) const {
    if (begin > end || length > end - begin) return Damaged();
    out.resize(length);
    if (!length) return {};
    size_t n = 0;
    if (auto s = handle.PRead(begin, out.data(), out.size(), n); !s.ok()) return s;
    return n == length ? Status{} : Damaged();
  }
  BlobBinding binding;    // Immutable name and ID, including for conditional unlink.
  BlobHandle handle;      // Append handle for a head or builder, shared read handle for frozen pages.
  uint64_t end = 0;       // Writer cursor in bytes. Unused for immutable readers.
  bool writable = false;  // Only fresh Blobs in this lease may receive appends.
  bool opened = false;    // Successful open needs one close.
};

class Store final : public Storage {
 public:
  Store(std::shared_ptr<const Sdk> sdk, uint16_t ns, std::string_view name, const BlobOptions& options)
      : lease_(std::move(sdk), ns, "kytetree." + std::string(name), options.lease_ms),
        prefix_(lease_.resource + "."),
        replicas_(options.replicas) {}
  Status Start() { return lease_.Start(); }
  bool OwnsStore() const noexcept override { return lease_.Live(); }

  // Load can also follow an uncertain publication on this same Storage object.
  // Resample the authoritative ID instead of guessing by name or sequence.
  Status Load(std::string& manifest, std::string& wal, std::vector<uint64_t>& ids) override {
    head_.reset();
    building_.reset();
    pages_.clear();
    ids.clear();
    manifest.clear();
    wal.clear();
    BlobId current{};
    if (auto s = lease_.Current(current); !s.ok()) return s;
    std::vector<BlobBinding> obsolete;
    std::string after;
    for (;;) {
      BlobListPage page;
      if (auto s = lease_.sdk->ListBlobs(prefix_, after, 128, page, lease_.ns); !s.ok()) return s;
      if (!lease_.Live()) return Lease::Lost();
      for (const auto& entry : page.entries) {
        std::string_view key(entry.name);
        if (!key.starts_with(prefix_) || key <= after) return Damaged();
        key.remove_prefix(prefix_.size());
        uint64_t id;
        if (key.starts_with("p.") && Number(key.substr(2), id)) {
          pages_.emplace(id, Page{entry, {}});
          ids.push_back(id);
        } else if (ValidHeadName(key)) {
          if (entry.id.high == current.high && entry.id.low == current.low)
            head_ = std::make_unique<File>(entry);
          else
            obsolete.push_back(entry);
        } else
          return Damaged();
      }
      if (!page.has_more) break;
      if (page.entries.empty()) return Damaged();
      after = page.entries.back().name;
    }
    if (current.low && !head_) return Damaged();
    if (head_) {
      // The expired tree lease and the old SDK's writer session have
      // independent lifetimes. Read exactly the MS-confirmed prefix. A new
      // owner never requests the previous owner's append handle.
      BlobStat state;
      if (auto s = lease_.sdk->StatBlob(current, state); !s.ok()) return s;
      if (state.first_valid_offset || !state.used_size_bytes) return Damaged();
      head_->end = state.used_size_bytes;
      if (auto s = head_->Open(*lease_.sdk, BlobOpenMode::ReadOnly); !s.ok()) return s;
      std::string bytes;
      if (auto s = head_->Read(0, head_->end, bytes); !s.ok()) return s;
      if (auto s = detail::SplitBlobHead(bytes, manifest, wal); !s.ok()) return s;
      start_ = bytes.size() - wal.size();
    }
    // Only orphan heads are safe to unlink here. The engine will retire
    // unreferenced page segments after checking the manifest and replay.
    for (const auto& entry : obsolete) Retire(entry);
    return lease_.Live() ? Status{} : Lease::Lost();
  }
  Status Commit(std::string_view frame) override {
    if (!head_ || !lease_.Live()) return Lease::Lost();
    // The first mutation after reopen forks the confirmed prefix under
    // our own fence. Late old-session writes cannot enter this new head.
    if (!head_->writable) return Fork(head_->end - start_, frame);
    if (auto s = head_->Append(frame); !s.ok()) return s;
    if (auto s = head_->Sync(); !s.ok()) return s;
    return lease_.Live() ? Status{} : Lease::Lost();
  }
  Status Append(uint64_t id, std::string_view bytes, bool last) override {
    if (!lease_.Live()) return Lease::Lost();
    if (!building_) {
      if (auto s = Create("p." + std::to_string(id), building_); !s.ok()) return s;
      build_id_ = id;
      std::lock_guard lock(mutex_);
      pages_.emplace(id, Page{building_->binding, {}});
    }
    if (build_id_ != id) return Damaged();
    if (auto s = building_->Append(bytes); !s.ok()) return s;
    if (last) {
      if (auto s = building_->Sync(); !s.ok()) return s;
      building_.reset();
    }
    return {};
  }
  Status Publish(std::string_view manifest, uint64_t discard) override {
    if (building_ || manifest.empty() || (!head_ && discard) || (head_ && discard > head_->end - start_))
      return Damaged();
    // The engine holds the writer permit here. Only copy WAL bytes newer
    // than the frozen page snapshot. No duplicate in-memory log is needed.
    auto next = detail::BlobHead(manifest);
    std::string suffix;
    if (head_) {
      auto offset = start_ + discard;
      if (auto s = head_->Read(offset, head_->end - offset, suffix); !s.ok()) return s;
    }
    return Install(next, suffix, next.size());
  }
  Status TrimTail(uint64_t valid) override {
    if (!head_ || valid > head_->end - start_) return Damaged();
    return Fork(valid, {});
  }
  Status Read(std::span<Range> ranges) override {
    std::map<uint64_t, std::vector<BlobReadRange>> groups;
    for (auto& r : ranges) {
      r.data.resize(r.length);
      groups[r.segment].push_back({r.offset, r.data.data(), r.length, 0, {}});
    }
    for (auto& [id, group] : groups) {
      std::shared_ptr<File> reader;
      if (auto s = Reader(id, reader); !s.ok()) return s;
      std::span<BlobReadRange> pending(group);
      while (!pending.empty()) {
        auto part = pending.first(std::min<size_t>(pending.size(), KYTESTORE_BLOB_MAX_READ_RANGES));
        if (auto s = reader->handle.MultiPRead(part.data(), part.size()); !s.ok()) return s;
        for (auto& r : part) {
          if (r.status.code) return {r.status.code, "KyteTree page read failed"};
          if (r.bytes_read != r.length) return Damaged();
        }
        pending = pending.subspan(part.size());
      }
    }
    return {};
  }
  Status Remove(uint64_t id) override {
    if (!lease_.Live()) return Lease::Lost();
    if (building_ && build_id_ == id) building_.reset();
    BlobBinding entry;
    std::shared_ptr<File> reader;
    {
      std::lock_guard lock(mutex_);
      auto it = pages_.find(id);
      if (it == pages_.end()) return {};
      entry = it->second.binding;
      reader = std::move(it->second.reader);
    }
    reader.reset();
    auto s = lease_.sdk->UnlinkBlob(entry.id, entry.name);
    if (!s.ok() && s.code != KYTESTORE_NOT_FOUND) return s;
    std::lock_guard lock(mutex_);
    pages_.erase(id);
    return {};
  }

 private:
  static bool Number(std::string_view v, uint64_t& value) {
    if (v.empty() || v.front() == '0') return false;
    auto [end, ec] = std::from_chars(v.data(), v.data() + v.size(), value);
    return ec == std::errc{} && end == v.data() + v.size();
  }
  bool ValidHeadName(std::string_view v) const {
    if (!v.starts_with("h.")) return false;
    auto dot = v.find('.', 2);
    uint64_t fence, ordinal;
    return dot != v.npos && Number(v.substr(2, dot - 2), fence) && fence <= lease_.Fence() &&
           Number(v.substr(dot + 1), ordinal);
  }
  Status Reader(uint64_t id, std::shared_ptr<File>& out) {
    BlobBinding entry;
    {
      std::lock_guard lock(mutex_);
      if (!pages_.contains(id)) return Damaged();
      auto& page = pages_.at(id);
      if ((out = page.reader)) return {};
      entry = page.binding;
    }
    // Views pin generations. A racing first open can only install an
    // equivalent immutable handle. Never suspend under the catalog lock.
    auto candidate = std::make_shared<File>(entry);
    if (auto s = candidate->Open(*lease_.sdk, BlobOpenMode::ReadOnly); !s.ok()) return s;
    std::lock_guard lock(mutex_);
    auto& page = pages_.at(id);
    if (!page.reader) page.reader = candidate;
    out = page.reader;
    return {};
  }
  Status Create(std::string suffix, std::unique_ptr<File>& out) {
    if (!lease_.Live()) return Lease::Lost();
    BlobBinding entry{prefix_ + suffix, {}};
    BlobCreateOptions opts;
    opts.namespace_id = lease_.ns;
    opts.blob_name = entry.name;
    opts.replica_count = replicas_;
    opts.capacity_bytes = BlobCreateOptions::kMaxCapacityBytes;
    if (auto s = lease_.sdk->CreateBlob(opts, entry.id); !s.ok()) return s;
    auto file = std::make_unique<File>(std::move(entry));
    if (auto s = file->Open(*lease_.sdk, BlobOpenMode::Append); !s.ok()) return s;
    out = std::move(file);
    return {};
  }
  void Retire(const BlobBinding& entry) {
    // Best effort. An interrupted unlink is retried on the next mount.
    if (lease_.Live()) lease_.sdk->UnlinkBlob(entry.id, entry.name);
  }
  Status Fork(uint64_t valid, std::string_view frame) {
    std::string prefix;
    if (auto s = head_->Read(0, start_ + valid, prefix); !s.ok()) return s;
    return Install(prefix, frame, start_);
  }
  Status Install(std::string_view first, std::string_view wal, uint64_t wal_start) {
    std::unique_ptr<File> next;
    if (auto s = Create("h." + std::to_string(lease_.Fence()) + "." + std::to_string(++serial_), next); !s.ok())
      return s;
    if (auto s = next->Append(first); !s.ok()) return s;
    if (auto s = next->Append(wal); !s.ok()) return s;
    if (auto s = next->Sync(); !s.ok()) return s;
    // A lost publish reply leaves BOTH heads intact for lease-based recovery.
    if (auto s = lease_.Publish(next->binding.id); !s.ok()) return s;
    auto old = std::exchange(head_, std::move(next));
    start_ = wal_start;
    if (old) {
      auto entry = old->binding;
      old.reset();
      Retire(entry);
    }
    return {};
  }
  struct Page {
    BlobBinding binding;           // Page generation's one immutable Blob.
    std::shared_ptr<File> reader;  // Lazily installed on the first cache miss.
  };
  Lease lease_;                            // Outlives all handles and their final closes.
  const std::string prefix_;               // Dedicated per-tree object name prefix.
  const uint16_t replicas_;                // Copy count on new Blobs.
  std::unique_ptr<File> head_, building_;  // Active WAL and independent checkpoint output.
  uint64_t start_ = 0;                     // Byte offset of the first WAL frame.
  uint64_t build_id_ = 0;                  // Segment under construction by the sole checkpoint worker.
  uint64_t serial_ = 0;                    // Head sequence within this MS fence.
  std::mutex mutex_;                       // Protects only the page catalog, never held across I/O.
  std::map<uint64_t, Page> pages_;         // Generation to immutable page source.
};
}  // namespace blob

Status OpenBlobStorage(std::shared_ptr<const Sdk> sdk, uint16_t ns, std::string_view name, const BlobOptions& options,
                       std::shared_ptr<Storage>& out) {
  constexpr std::string_view alphabet = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_-";
  if (!sdk || out || !ns || ns > 255 || name.empty() || name.size() > 96 ||
      name.find_first_not_of(alphabet) != name.npos)
    return {KYTESTORE_INVALID_ARGUMENT, "invalid tree identity or SDK"};
  config::Registry registry;
  BlobOptions checked;
  checked.Register(registry);
  checked = options;
  registry.MarkApiInputs();
  if (auto error = registry.Resolve(); !error.empty()) return {KYTESTORE_INVALID_ARGUMENT, error};
  auto store = std::make_shared<blob::Store>(std::move(sdk), ns, name, checked);
  if (auto s = store->Start(); !s.ok()) return s;
  out = std::move(store);
  return {};
}
}  // namespace kytestore::tree
