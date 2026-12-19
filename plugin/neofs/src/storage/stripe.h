#pragma once

#include "codec.h"
#include "index/inode_usage.h"
#include "kytestore/c/blob.h"
#include "storage/segment.h"

namespace neofs {
// A location always refers directly to an immutable page image. Checkpoints never link to older checkpoints.
struct Location {
  // These widths apply only to the resident index. Durable values are validated at full width before
  // assignment. Keep the usual 48-byte Location on 64-bit targets even with the optional source list.
  static_assert(KYTESTORE_BLOB_MAX_CAPACITY_BYTES < (uint64_t{1} << 40));
  static_assert(kPageBytes < (1u << 15) && kMaxPagePayload < (1u << 24));
  Location() = default;
  Location(SegmentId id, uint64_t start, uint32_t length, bool dirs, uint16_t count)
      : segment(id), offset(start), bytes(length), entries(count), has_dirs(dirs) {}
  SegmentId segment;          // Blob containing the image. Zero until committed.
  uint64_t offset : 40 = 0;   // Absolute offset, currently bounded by the 128 GiB Blob capacity.
  uint64_t payload : 24 = 0;  // Live content bytes and item headers across all sources.
  uint16_t bytes = 0;         // Encoded page bytes excluding its envelope.
  uint16_t entries : 15 = 0;  // Entry count for bounded directory scan planning.
  uint16_t has_dirs : 1 = 0;  // Rebuild parent links without scanning file-only leaves.
  uint64_t filter = 0;        // Membership bits of the immutable base image. Ignore for staged and redo pages.
  using Sources = std::vector<std::pair<SegmentId, uint32_t>>;
  std::unique_ptr<Sources> remote{};  // Foreign Blob IDs and live byte counts, including headers. Null if local.
  const Sources& SourcesUsed() const {
    static const Sources empty;
    return remote ? *remote : empty;
  }
  void DescribeContents(const Page& page);
  uint32_t LocalBytes() const;
  size_t MovingBytes(const std::set<SegmentId>& keep) const;
  size_t Stored() const { return kItemHeader + bytes + payload; }
};
inline constexpr size_t kStripeBytes = 1u << 20;
inline constexpr size_t kHeader = 16;
// Frame kind, three placement IDs, allocator cursor, linked file count and 128-bit length sum.
inline constexpr size_t kFixed = kHeader + 1 + 6 + 8 + 8 + 16;
enum class Frame : uint8_t { Part = 1, Last, Commit };
enum class Item : uint8_t { Page = 1, Reference, Delta, Payload };

inline Status Corrupt() { return Error(KYTESTORE_CORRUPTION); }
inline constexpr size_t kSourceBytes = 8 + 4;
inline size_t RefBytes(const PageKey& key, size_t sources) {
  return 1 + 8 + 4 + key.low.name.size() + 16 + 8 + 4 + 1 + 2 + 4 + 8 + 1 + kSourceBytes * sources;
}
bool HasDirectories(const Page& page);

// One foreground transaction per Commit. Startup and GC may build a multi-frame checkpoint,
// which is publishable only after Last and a successful Sync.
class Stripe {
 public:
  Stripe(const Config& config, uint64_t next, const Segment& segment, InodeUsage totals = {});
  size_t Size() const { return frame_.bytes.size(); }
  // Reserve the known commit size once. Flush only fills the leading header.
  void Reserve(size_t bytes) { frame_.bytes.reserve(bytes); }
  // Borrow a payload emitted by this same stripe until the next mutation.
  std::string_view Contents(const Payload& ref) const {
    return std::string_view(frame_.bytes).substr(ref.offset - offset_, ref.length);
  }
  Payload AddPayload(std::string_view bytes);
  Location Add(std::string_view page, bool has_dirs, uint16_t entries, uint64_t filter);
  Location Add(const PageKey& key, const Page& page);
  void Delta(std::string_view bytes);
  void Reference(const PageKey& key, const Location& loc);
  Status Flush(Segment& segment, Frame kind);

 private:
  SegmentId id_;     // Destination for all generated locations.
  uint64_t offset_;  // Expected frame start, verified during sequential replay.
  Encoder frame_;    // Fixed header space followed by identity, sequence and tagged records.
};
bool DecodeReference(Decoder& data, PageKey& key, Location& ref);

// Sequential reader bounds memory independently of segment size. Truncated tails are legal only after Last.
class StripeReader {
 public:
  explicit StripeReader(Segment& source) : source_(source) {}
  Status Next(std::string_view& body, uint64_t& end);
  // Retain only metadata from the sequential scan. A view expires on Next or SavePage.
  void SavePage(uint64_t offset, std::string_view image);
  std::string_view Buffered(const Location& loc) const;

 private:
  Segment& source_;      // Previous published head, immutable through the prefix observed on acquisition.
  uint64_t offset_ = 0;  // Frame offset relative to the Blob.
  std::string buffer_;   // Readahead bytes, lifetime extends until the next call.
  std::map<uint64_t, std::string> pages_;  // Ordered by immutable offset in this head, oldest first.
  size_t saved_ = 0;                       // Encoded bytes retained across read windows.
  size_t pos_ = 0;                         // Position of the next frame in buffer_.
};
}  // namespace neofs
