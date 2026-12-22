// Local diagnostic binary only. Exercise the real NM, with the same data path,
// leases, journal encoding and index updates, but no metadata Blob I/O.
#include <algorithm>
#include <cstdio>
#include <deque>

#include "protocol.h"
#include "storage/blob.h"

namespace neofs {
class VolatileSegment final : public Segment {
 public:
  explicit VolatileSegment(SegmentId id) : id_(id) {}
  SegmentId Id() const override { return id_; }
  uint64_t Size() const override { return size_; }
  Status ReadOnce(uint64_t offset, size_t length, std::string& out) override {
    if (offset > synced_ || length > synced_ - offset) return Error(KYTESTORE_INVALID_ARGUMENT);
    out.clear();
    while (length) {
      const auto n = std::min(length, kBlock - offset % kBlock);
      out.append(blocks_[offset / kBlock], offset % kBlock, n);
      offset += n;
      length -= n;
    }
    return {};
  }
  Status Append(std::string_view bytes) override {
    if (frozen_ || bytes.size() > kLimit - size_) return Error(KYTESTORE_NO_SPACE);
    while (!bytes.empty()) {
      if (size_ % kBlock == 0) blocks_.emplace_back().reserve(kBlock);
      const auto n = std::min(bytes.size(), kBlock - size_ % kBlock);
      blocks_.back().append(bytes.data(), n);
      bytes.remove_prefix(n);
      size_ += n;
    }
    return {};
  }
  Status Sync() override {
    synced_ = size_;
    return {};
  }
  void Freeze() override { frozen_ = true; }

 private:
  static constexpr size_t kBlock = 1 << 20;    // Avoid reallocating the complete log on each growth.
  static constexpr size_t kLimit = 768 << 20;  // Abort the trial before exhausting host memory.
  SegmentId id_;                               // Real cluster ID for validating references to Data Blobs.
  std::deque<std::string> blocks_;             // Journal bytes for this process only.
  size_t size_ = 0;                            // Appended prefix.
  size_t synced_ = 0;                          // Prefix readable after Sync.
  bool frozen_ = false;                        // Prevent appending to a retired segment.
};

Status BlobBackend::Previous(std::unique_ptr<Segment>&) {
  const auto& seeds = config_.options.coordinator_endpoints;
  if (!seeds.starts_with("127.0.0.1:") || seeds.find(',') != std::string::npos || head_.low || grant_.fence != 1)
    return Error(KYTESTORE_CONFLICT);
  std::fprintf(stderr, "NeoFS local trial ONLY shard=%u VOLATILE metadata, no recovery or GC sweep\n", config_.shard);
  return {};
}
Status BlobBackend::Create(std::unique_ptr<Segment>& out) {
  // Reserve an empty Blob for a unique ID. Never append metadata or publish
  // the reserved ID through MS. The trial requires a fresh disposable cluster.
  std::unique_ptr<Segment> placeholder;
  auto s = Allocate(false, placeholder);
  if (s.ok()) out = std::make_unique<VolatileSegment>(placeholder->Id());
  return s;
}
Status BlobBackend::PublishHead(Segment& segment, const std::set<SegmentId>&) {
  if (!Live()) return Error(KYTESTORE_UNAVAILABLE);
  const auto id = segment.Id();
  head_ = {id.high, id.low};
  return {};
}
}  // namespace neofs
