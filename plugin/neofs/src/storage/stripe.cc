#include "storage/stripe.h"

#include <algorithm>
#include <chrono>
#include <thread>

#include "format/superblock.h"

namespace neofs {
Status Segment::Read(uint64_t offset, size_t length, std::string& bytes) {
  Extent extent{offset, length, &bytes};
  return Gather({&extent, 1});
}
Status Segment::GatherOnce(std::span<Extent> extents) {
  for (auto& part : extents) {
    auto s = ReadOnce(part.offset, part.length, *part.out);
    if (!s.ok()) return s;
  }
  return {};
}
Status Segment::Gather(std::span<Extent> extents) {
  if (extents.empty()) return {};
  for (auto& e : extents)
    if (!e.out || e.offset > Size() || e.length > Size() - e.offset) return Corrupt();
  // Pinned extents never change, including during recovery. A missing backing Blob is a storage error.
  for (unsigned attempt = 0;; ++attempt) {
    auto& first = extents.front();
    auto s = extents.size() == 1 ? ReadOnce(first.offset, first.length, *first.out) : GatherOnce(extents);
    if (s.ok()) {
      for (const auto& e : extents)
        if (e.out->size() != e.length) return Corrupt();
      return {};
    }
    if (s.code == KYTESTORE_NOT_FOUND || s.code == KYTESTORE_READ_PAST_END)
      return {KYTESTORE_CORRUPTION, "missing segment extent", s.code};
    if (attempt == 2 ||
        (s.code != KYTESTORE_IO_TIMEOUT && s.code != KYTESTORE_UNAVAILABLE && s.code != KYTESTORE_DEADLINE_EXCEEDED))
      return s;
    std::this_thread::sleep_for(std::chrono::milliseconds(1u << attempt));
  }
}
static constexpr uint32_t kMagic = 0x53464e | (uint32_t{format::kSegmentVersion} << 24);
bool HasDirectories(const Page& page) {
  return std::any_of(page.begin(), page.end(), [](const auto& entry) { return entry.second.directory; });
}
Stripe::Stripe(const Config& c, uint64_t next, const Segment& segment) : id_(segment.Id()), offset_(segment.Size()) {
  frame_.bytes.resize(kHeader);
  frame_.U8(0);
  frame_.U16(c.options.namespace_id);
  frame_.U16(c.shard);
  frame_.U16(c.options.shard_count);
  frame_.U64(next);
}
Payload Stripe::AddPayload(std::string_view bytes) {
  auto offset = offset_ + Size() + kItemHeader;
  frame_.U8(static_cast<uint8_t>(Item::Payload));
  frame_.String(bytes);
  return {id_, offset, static_cast<uint32_t>(bytes.size())};
}
void Location::DescribeContents(const Page& page) {
  payload = 0;
  remote.reset();
  for (const auto& [pos, record] : page) {
    if (auto ref = std::get_if<Payload>(&record.data)) {
      const auto size = kItemHeader + ref->length;
      payload += size;
      if (ref->segment == segment) continue;
      if (!remote) remote = std::make_unique<Sources>();
      // One sorted entry per foreign Blob, normally only one or two, always fewer than kMaxSegments.
      auto it = std::lower_bound(remote->begin(), remote->end(), ref->segment,
                                 [](const auto& entry, SegmentId id) { return entry.first < id; });
      if (it == remote->end() || it->first != ref->segment) it = remote->emplace(it, ref->segment, 0);
      it->second += size;
    }
  }
}
uint32_t Location::LocalBytes() const {
  auto bytes = payload;
  for (const auto& [id, size] : SourcesUsed()) bytes -= size;
  return bytes;
}
// A victim containing only file contents still requires rewriting the page that references it.
size_t Location::MovingBytes(const std::set<SegmentId>& keep) const {
  const bool moving = !keep.contains(segment);
  size_t copy = moving ? LocalBytes() : 0;
  for (const auto& [id, size] : SourcesUsed())
    if (!keep.contains(id)) copy += size;
  return moving || copy ? kItemHeader + bytes + copy : 0;
}
Location Stripe::Add(const PageKey& key, const Page& page) {
  auto loc = Add(EncodePage(key, page), HasDirectories(page), page.size(), NameFilter(page));
  loc.DescribeContents(page);
  return loc;
}
Location Stripe::Add(std::string_view page, bool has_dirs, uint16_t entries, uint64_t filter) {
  auto offset = offset_ + Size() + kItemHeader;
  frame_.U8(static_cast<uint8_t>(Item::Page));
  frame_.String(page);
  Location loc{id_, offset, static_cast<uint32_t>(page.size()), has_dirs, entries};
  loc.filter = filter;
  return loc;
}
void Stripe::Delta(std::string_view bytes) {
  frame_.U8(static_cast<uint8_t>(Item::Delta));
  frame_.String(bytes);
}
void Stripe::Reference(const PageKey& key, const Location& loc) {
  frame_.U8(static_cast<uint8_t>(Item::Reference));
  frame_.U64(key.directory);
  frame_.String(key.low.name);
  frame_.U64(loc.segment.high);
  frame_.U64(loc.segment.low);
  frame_.U64(loc.offset);
  frame_.U32(loc.bytes);
  frame_.U8(loc.has_dirs);
  frame_.U16(loc.entries);
  frame_.U32(loc.payload);
  frame_.U64(loc.filter);
  frame_.U8(loc.SourcesUsed().size());
  for (const auto& [id, size] : loc.SourcesUsed()) {
    frame_.U64(id.low);
    frame_.U32(size);
  }
}
bool DecodeReference(Decoder& d, PageKey& key, Location& ref) {
  key.directory = d.U64();
  auto low = d.String(kNameLimit);
  if (!DecodeBoundary(low, key)) return false;
  const SegmentId segment{d.U64(), d.U64()};
  const auto offset = d.U64();
  const auto length = d.U32();
  const auto dirs = d.U8();
  const auto entries = d.U16();
  const auto payload = d.U32();
  const auto filter = d.U64();
  const auto count = d.U8();
  if (!filter || !segment.low || offset < kFixed + kItemHeader || offset > KYTESTORE_BLOB_MAX_CAPACITY_BYTES ||
      !length || length > kPageBytes || length > KYTESTORE_BLOB_MAX_CAPACITY_BYTES - offset || dirs > 1 || !entries ||
      entries > kMaxPageEntries || payload > kMaxPagePayload || count >= kMaxSegments || count > entries)
    return false;
  ref = Location(segment, offset, length, dirs, entries);
  ref.payload = payload;
  ref.filter = filter;
  if (count) {
    ref.remote = std::make_unique<Location::Sources>();
    ref.remote->reserve(count);
  }
  uint32_t left = ref.payload;
  for (unsigned i = 0; i < count; ++i) {
    SegmentId id{ref.segment.high, d.U64()};
    auto bytes = d.U32();
    if (!id.low || id == ref.segment || bytes > left || bytes <= kItemHeader ||
        (!ref.remote->empty() && ref.remote->back().first >= id))
      return false;
    ref.remote->emplace_back(id, bytes);
    left -= bytes;
  }
  return d.Left() || d.Done();
}
Status Stripe::Flush(Segment& segment, Frame kind) {
  if (Size() > kStripeBytes || segment.Id() != id_ || segment.Size() != offset_) return Error(KYTESTORE_INTERNAL);
  frame_.bytes[kHeader] = static_cast<char>(kind);
  Encoder h;
  h.U32(kMagic);
  h.U32(Size());
  h.U64(offset_);
  if (h.bytes.size() != kHeader) return Error(KYTESTORE_INTERNAL);
  std::copy(h.bytes.begin(), h.bytes.end(), frame_.bytes.begin());
  return segment.Append(frame_.bytes);
}

void StripeReader::SavePage(uint64_t offset, std::string_view image) {
  // The scan has already verified this frame. Keep no payloads or decoded trees. Bound node
  // overhead separately, since even a tiny image requires an allocation and a map entry.
  while (!pages_.empty() && (saved_ + image.size() > 2 * kStripeBytes || pages_.size() >= 4096)) {
    saved_ -= pages_.begin()->second.size();
    pages_.erase(pages_.begin());
  }
  saved_ += image.size();
  pages_.emplace_hint(pages_.end(), offset, image);
}
std::string_view StripeReader::Buffered(const Location& loc) const {
  if (loc.segment != source_.Id() || loc.offset > offset_ || loc.bytes > offset_ - loc.offset) return {};
  const auto base = offset_ - pos_;
  if (loc.offset >= base) return std::string_view(buffer_).substr(loc.offset - base, loc.bytes);
  auto it = pages_.find(loc.offset);
  return it != pages_.end() ? std::string_view(it->second) : std::string_view{};
}
Status StripeReader::Next(std::string_view& body, uint64_t& end) {
  body = {};
  const auto remain = source_.Size() - offset_;
  if (remain < kHeader) return {};
  if (buffer_.size() - pos_ < std::min<uint64_t>(remain, kStripeBytes)) {
    buffer_.erase(0, pos_);
    pos_ = 0;
    std::string more;
    auto size = std::min<uint64_t>(remain - buffer_.size(), kStripeBytes);
    auto s = source_.Read(offset_ + buffer_.size(), size, more);
    if (!s.ok()) return s;
    if (more.size() != size) return Corrupt();
    buffer_ += more;
  }
  auto frame = std::string_view(buffer_).substr(pos_);
  Decoder h(frame.substr(0, kHeader));
  if (h.U32() != kMagic) return Corrupt();
  auto length = h.U32();
  if (length < kFixed || length > kStripeBytes || h.U64() != offset_) return Corrupt();
  if (!h.Done()) return Corrupt();
  if (length > remain) return {};
  body = frame.substr(kHeader, length - kHeader);
  offset_ += length;
  pos_ += length;
  end = offset_;
  return {};
}
}  // namespace neofs
