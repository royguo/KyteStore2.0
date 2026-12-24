#include "storage/blob.h"

#include <chrono>
#include <cstdio>
#include <optional>

#include "format/superblock.h"
#include "gc/sweep.h"
#include "protocol.h"
#include "storage/append.h"
#include "storage/publication.h"
#include "storage/renewal.h"
#include "storage/shard_names.h"

namespace neofs {
using format::kReplicas;
using kytestore::BlobHandle;
using kytestore::BlobId;
using kytestore::BlobOpenMode;

// Report the exact storage call without logging any client paths or payloads.
static Status Failure(const char* operation, BlobId id, Status status) {
  std::fprintf(stderr, "NeoFS storage failed op=%s blob=%lu status=%d cause=%d\n", operation, id.low, status.code,
               status.cause_code);
  return status;
}

class BlobSegment final : public Segment {
 public:
  BlobSegment(const kytestore::Sdk& sdk, BlobId id, uint64_t size) : sdk_(sdk), id_(id), size_(size) {}
  ~BlobSegment() override {
    if (pending_) FinishWrite();
    if (reading_) reader_.Close();
    if (writing_) writer_.Close();
  }
  SegmentId Id() const override { return {id_.high, id_.low}; }
  void Freeze() override {
    if (writing_) {
      // Every previous append was synced. An unconfirmed close can delay reclamation, but
      // the normal MS fence on unlink still protects the old writer's tail.
      auto s = writer_.Close();
      if (!s.ok())
        std::fprintf(stderr, "NeoFS old segment close unconfirmed blob=%lu status=%d cause=%d\n", id_.low, s.code,
                     s.cause_code);
      writing_ = false;
    }
  }
  uint64_t Size() const override { return size_; }
  // The append handle already knows the current tail and confirmed replica slots. A second
  // read-only handle would have to refresh its EOF as this same sequencer publishes each group.
  // No reads may observe a provisional checkpoint or an append with an unconfirmed Sync.
  Status Reader() {
    if (pending_) return Error(KYTESTORE_BUSY);
    if (writing_) return synced_ == size_ ? Status{} : Error(KYTESTORE_INTERNAL);
    if (!reading_) {
      auto s = sdk_.OpenBlob(id_, BlobOpenMode::ReadOnly, reader_);
      if (!s.ok()) return Failure("open_read", id_, std::move(s));
      reading_ = true;
    }
    return {};
  }
  BlobHandle& ReadHandle() { return writing_ ? writer_ : reader_; }
  Status GatherOnce(std::span<Extent> extents) override {
    if (extents.size() > KYTESTORE_BLOB_MAX_READ_RANGES) return Error(KYTESTORE_INVALID_ARGUMENT);
    auto s = Reader();
    if (!s.ok()) return s;
    std::vector<kytestore::BlobReadRange> ranges;
    ranges.reserve(extents.size());
    for (auto& part : extents) {
      part.out->resize(part.length);
      ranges.push_back({part.offset, part.out->data(), part.length, 0, {}});
    }
    s = ReadHandle().MultiPRead(ranges.data(), ranges.size());
    if (!s.ok()) return Failure("multi_pread", id_, std::move(s));
    for (const auto& r : ranges) {
      if (r.status.code) return Failure("pread_range", id_, Error(r.status.code));
      if (r.bytes_read != r.length) return Error(KYTESTORE_CORRUPTION);
    }
    return {};
  }
  Status ReadOnce(uint64_t offset, size_t n, std::string& bytes) override {
    auto ready = Reader();
    if (!ready.ok()) return ready;
    bytes.resize(n);
    size_t got = 0;
    auto s = ReadHandle().PRead(offset, bytes.data(), n, got);
    if (!s.ok()) return Failure("pread", id_, std::move(s));
    return got == n ? Status{} : Error(KYTESTORE_CORRUPTION);
  }
  Status StartWrite(std::string_view bytes, bool terminal) override {
    if (pending_) return Error(KYTESTORE_BUSY);
    // Check the offset and length before submitting the MS request. A rejected append must never
    // trigger publication. The empty case closes an already synced tail that cannot fit the next record.
    if (!bytes.empty()) {
      auto s = Append(bytes);
      if (!s.ok()) return s;
    } else if (!terminal || !writing_) {
      return Error(KYTESTORE_INTERNAL);
    }
    auto s = pending_.emplace(terminal).Start(writer_);
    if (!s.ok()) {
      pending_.reset();
      return Failure("submit_publication", id_, std::move(s));
    }
    return {};
  }
  Status FinishWrite() noexcept override {
    if (!pending_) return {KYTESTORE_INTERNAL, {}};
    auto s = pending_->Wait(size_);
    if (s.ok()) {
      synced_ = size_;
      if (pending_->Terminal()) writing_ = false;
    } else {
      std::fprintf(stderr, "NeoFS data publication failed blob=%lu expected=%lu terminal=%d status=%d cause=%d\n",
                   id_.low, size_, pending_->Terminal(), s.code, s.cause_code);
    }
    pending_.reset();
    return s;
  }
  Status Append(std::string_view data) override {
    if (pending_) return Error(KYTESTORE_BUSY);
    if (!writing_) {
      if (size_) return Error(KYTESTORE_CLOSED);
      auto s = sdk_.OpenBlob(id_, BlobOpenMode::Append, writer_);
      if (!s.ok()) return Failure("open_write", id_, std::move(s));
      writing_ = true;
    }
    auto s = AppendAt(size_, data.size(), [&](auto& result) { return writer_.Append(data, result); });
    if (!s.ok()) {
      std::fprintf(stderr, "NeoFS append failed blob=%lu offset=%lu bytes=%zu status=%d cause=%d\n", id_.low, size_,
                   data.size(), s.code, s.cause_code);
      return s;
    }
    size_ += data.size();
    return {};
  }
  Status Sync() override {
    if (pending_) return Error(KYTESTORE_BUSY);
    uint64_t end = 0;
    auto s = writer_.SyncBlobMeta(end);
    if (!s.ok()) {
      std::fprintf(stderr, "NeoFS sync failed blob=%lu expected=%lu status=%d cause=%d\n", id_.low, size_, s.code,
                   s.cause_code);
      return s;
    }
    if (end != size_) return Error(KYTESTORE_OFFSET_MISMATCH);
    synced_ = end;
    return {};
  }

 private:
  const kytestore::Sdk& sdk_;           // Shared with the lease and peer.
  BlobId id_;                           // Immutable segment identity.
  uint64_t size_;                       // Expected next append offset, checked against every acknowledgment.
  uint64_t synced_ = 0;                 // Writer tail that passed the group durability barrier.
  BlobHandle reader_;                   // Opened lazily for immutable extents after rotation or process restart.
  BlobHandle writer_;                   // Never reopened after losing append ownership.
  std::optional<Publication> pending_;  // Stable callback address until the sequencer drains the write.
  bool reading_ = false;                // A successful read-only open requires Close.
  bool writing_ = false;                // Previous heads never open an append handle.
};
static void LeaseDelay(uint64_t delay) { kytestore::BlobSdkEvent{}.WaitFor(std::chrono::milliseconds(delay)); }
BlobBackend::BlobBackend(const kytestore::Sdk& sdk, ShardLeases& leases, const Config& c)
    : sdk_(sdk), config_(c), resource_(ShardResource(c.shard)), prefix_(SegmentPrefix(c.shard)), leases_(leases) {}
BlobBackend::~BlobBackend() {
  Invalidate();
  if (grant_.owner) {
    auto s = RetryLeaseTransaction(grant_.owner, LeaseDelay,
                                   [&] { return sdk_.ReleaseLease(config_.options.namespace_id, resource_, grant_); });
    if (!s.ok())
      std::fprintf(stderr, "NeoFS lease release unconfirmed shard=%u status=%d cause=%d\n", config_.shard, s.code,
                   s.cause_code);
  }
}
bool BlobBackend::Live() const { return token_ && token_->Live() && !leases_.Failure(); }
Status BlobBackend::Acquire(uint64_t owner) {
  int64_t start = 0;
  auto s = RetryLeaseTransaction(owner, LeaseDelay, [&] {
    kytestore_lease_state_t candidate{};
    start = ShardLeases::Now();
    auto result = sdk_.AcquireLease(config_.options.namespace_id, resource_, owner, config_.lease_ms, candidate);
    if (result.ok() && (candidate.owner != owner || !candidate.fence)) return Error(KYTESTORE_PROTOCOL_ERROR);
    if (result.ok()) grant_ = candidate;
    return result;
  });
  if (!s.ok()) {
    std::fprintf(stderr, "NeoFS lease acquire failed shard=%u status=%d cause=%d\n", config_.shard, s.code,
                 s.cause_code);
    return s;
  }
  head_ = grant_.head;
  token_ = leases_.Watch(config_.shard, resource_, grant_, start + config_.lease_ms);
  return Live() ? Status{} : Error(KYTESTORE_UNAVAILABLE);
}
Status BlobBackend::Open(SegmentId id, std::unique_ptr<Segment>& out) {
  if (id.high != head_.high || (id.low >> KYTESTORE_BLOB_SEQUENCE_BITS) != config_.options.namespace_id)
    return Error(KYTESTORE_CONFLICT);
  BlobId blob{id.high, id.low};
  kytestore::BlobStat st;
  auto s = sdk_.StatBlob(blob, st);
  if (!s.ok()) return Failure("stat", blob, std::move(s));
  if (st.capacity_bytes != config_.capacity || st.replica_count != kReplicas || st.first_valid_offset)
    return Error(KYTESTORE_CONFLICT);
  out = std::make_unique<BlobSegment>(sdk_, blob, st.used_size_bytes);
  return {};
}
Status BlobBackend::DiscardData(SegmentId id, const std::vector<kytestore::BlobRange>& ranges) {
  if (!Live() || !HeadConfirmed()) return Error(KYTESTORE_UNAVAILABLE);
  if (id.high != head_.high || id.low == head_.low ||
      (id.low >> KYTESTORE_BLOB_SEQUENCE_BITS) != config_.options.namespace_id)
    return Error(KYTESTORE_CONFLICT);
  // MS owns the map version, the physical layout and the eventual trim.
  // In particular, never round a Data Blob offset out to a device boundary.
  auto s = sdk_.DiscardBlob({id.high, id.low}, ranges);
  if (!Live()) return Error(KYTESTORE_OUTCOME_UNKNOWN);
  return s;
}
Status BlobBackend::RecoverData(SegmentId id, std::unique_ptr<Segment>& out) {
  if (!Live()) return Error(KYTESTORE_UNAVAILABLE);
  if (id.high != head_.high || (id.low >> KYTESTORE_BLOB_SEQUENCE_BITS) != config_.options.namespace_id)
    return Error(KYTESTORE_CORRUPTION);
  BlobHandle fence;
  auto s = sdk_.OpenBlob({id.high, id.low}, BlobOpenMode::Append, fence);
  if (!s.ok()) return s;
  // MS issues a new append epoch only after completing the previous
  // session's fence. Closing this empty writer publishes the stable EOF.
  s = fence.Close();
  return s.ok() ? Open(id, out) : s;
}

uint64_t BlobBackend::PhysicalBytes(uint64_t length) const {
  // The public estimator is local arithmetic. Round each Blob separately,
  // just as the namespace catalog does, without any Stat or list RPC.
  kytestore::BlobStat layout;
  layout.capacity_bytes = config_.capacity;
  layout.used_size_bytes = length;
  layout.replica_type = kytestore::ReplicaType::Replica;
  layout.replica_count = kReplicas;
  kytestore::NamespaceUsage usage{};
  return kytestore::Sdk::EstimateBlobUsage(layout, usage).ok() ? usage.physical_bytes : 0;
}
Status BlobBackend::Allocate(bool data, std::unique_ptr<Segment>& out) {
  if (!Live()) return Error(KYTESTORE_UNAVAILABLE);
  auto name = prefix_ + std::to_string(grant_.fence) + "." + std::to_string(++serial_);
  kytestore::BlobCreateOptions o;
  o.namespace_id = config_.options.namespace_id;
  o.replica_count = kReplicas;
  if (data) name += ".data";
  o.blob_name = name;
  o.capacity_bytes = config_.capacity;
  BlobId id{};
  auto s = sdk_.CreateBlob(o, id);
  if (s.ok())
    out = std::make_unique<BlobSegment>(sdk_, id, 0);
  else
    std::fprintf(stderr, "NeoFS storage failed op=create_segment shard=%u fence=%lu serial=%lu status=%d cause=%d\n",
                 config_.shard, grant_.fence, serial_, s.code, s.cause_code);
  return s;
}
void BlobBackend::Sweep(const std::set<SegmentId>& retained) {
  // Only a confirmed publication can retire older fences. A timed-out publish may have become the live head.
  const gc::Sweep plan{prefix_, {head_.high, head_.low}, grant_.fence, serial_, retained};
  const auto previous = sweeps_.errors;
  auto* activity = GC();
  std::string after;
  while (Live()) {
    kytestore::BlobListPage page;
    if (activity) ++activity->sweep_lists;
    auto s = sdk_.ListBlobs(prefix_, after, 128, page, config_.options.namespace_id);
    if (!s.ok()) {
      ++sweeps_.errors;
      std::fprintf(stderr, "NeoFS gc_sweep namespace=%u shard=%u op=list status=%d\n", config_.options.namespace_id,
                   config_.shard, s.code);
      return;
    }
    if (activity) activity->sweep_entries += page.entries.size();
    for (const auto& entry : page.entries) {
      if (!Live() || !entry.name.starts_with(prefix_)) return;
      if (!plan.CanUnlink({entry.id.high, entry.id.low}, entry.name)) continue;
      auto removed = sdk_.UnlinkBlob(entry.id, entry.name);
      if (removed.ok()) {
        ++sweeps_.unlinks;
      } else {
        ++sweeps_.errors;
        // Bound failure reporting to the first unlink error per sweep.
        if (sweeps_.errors != previous + 1) continue;
        std::fprintf(stderr, "NeoFS gc_sweep namespace=%u shard=%u op=unlink blob=%lu status=%d\n",
                     config_.options.namespace_id, config_.shard, entry.id.low, removed.code);
      }
    }
    if (!page.has_more || page.entries.empty()) return;
    after = page.entries.back().name;
  }
}
Status BlobBackend::CommitHead(Segment& segment, const std::set<SegmentId>& retained) {
  if (!Live()) return Error(KYTESTORE_UNAVAILABLE);
  auto id = segment.Id();
  BlobId blob{id.high, id.low};
  auto s = sdk_.PublishLeaseHead(config_.options.namespace_id, resource_, grant_, blob);
  if (!s.ok()) return Failure("publish_head", blob, std::move(s));
  // The MS update may have committed even though we lost ownership while
  // waiting. Leave the verdict and the sweep to a new, fenced owner.
  if (!Live()) return Error(KYTESTORE_OUTCOME_UNKNOWN);
  head_ = blob;
  // Older checkpoint references can pin Blobs across many fences. Only sweep a confirmed, complete reachability set.
  // Measure the synchronous scan separately from publishing the head.
  // Include early exits on ownership loss and failed list operations.
  auto* activity = GC();
  if (activity) ++activity->sweep_active;
  const auto before = sweeps_;
  const auto start = std::chrono::steady_clock::now();
  Sweep(retained);
  if (activity) {
    --activity->sweep_active;
    ++activity->sweep_calls;
    activity->sweep_us += gc::MicrosSince(start);
    activity->sweep_unlinks += sweeps_.unlinks - before.unlinks;
    activity->sweep_errors += sweeps_.errors - before.errors;
  }
  // Listing may suspend over a deadline too. A new owner decides the
  // active head even if the old owner already completed part of a sweep.
  return Live() ? Status{} : Error(KYTESTORE_OUTCOME_UNKNOWN);
}
}  // namespace neofs
