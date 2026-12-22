#include "storage/format.h"

#include <bit>
#include <cstring>

#include "common/crc32c.h"

namespace kytestore::tree::detail {
using kyte::v2::local::Crc32c;
enum class Kind : uint32_t { Base = 1, Delta, Manifest, Batch, BlobHead };
static constexpr uint32_t kMagic = 0x0154424b;  // KBT, format version 1.
struct Encoder {
  // Leave room for the header and fill it after the body is complete.
  // The CRC covers the same bytes as the on-disk version 1 frames.
  explicit Encoder(size_t payload = 0) {
    bytes.reserve(kHeaderBytes + payload);
    bytes.resize(kHeaderBytes);
  }
  std::string bytes;  // Little-endian frame, including reserved header.
  static void Store(char* out, uint32_t value) {
    if constexpr (std::endian::native != std::endian::little) value = __builtin_bswap32(value);
    std::memcpy(out, &value, sizeof(value));
  }
  void U32(uint32_t v) {
    auto at = bytes.size();
    bytes.resize(at + 4);
    Store(bytes.data() + at, v);
  }
  void U64(uint64_t v) {
    U32(v);
    U32(v >> 32);
  }
  void String(std::string_view v) {
    U32(v.size());
    bytes.append(v);
  }
  std::string Finish(Kind kind) {
    std::string_view body = std::string_view(bytes).substr(kHeaderBytes);
    auto h = bytes.data();
    Store(h, kMagic);
    Store(h + 4, static_cast<uint32_t>(kind));
    Store(h + 8, body.size());
    Store(h + 12, uint64_t(body.size()) >> 32);
    Store(h + 16, Crc32c(std::string_view(h, 16)));
    Store(h + 20, Crc32c(body));
    return std::move(bytes);
  }
};
struct Decoder {
  std::string_view data;  // Unconsumed portion of this record.
  bool valid = true;      // Sticky after any out-of-range field.
  uint32_t U32() {
    if (data.size() < 4) {
      valid = false;
      return 0;
    }
    uint32_t v = 0;
    for (unsigned i = 0; i < 4; ++i) v |= uint32_t(static_cast<uint8_t>(data[i])) << (8 * i);
    data.remove_prefix(4);
    return v;
  }
  uint64_t U64() {
    uint64_t lo = U32();
    return lo | (uint64_t(U32()) << 32);
  }
  std::string_view Borrow(uint32_t n) {
    if (n > data.size()) {
      valid = false;
      return {};
    }
    auto s = data.substr(0, n);
    data.remove_prefix(n);
    return s;
  }
  bool Done() const { return valid && data.empty(); }
};

// A complete frame with a bad checksum is never a torn tail. Verify the
// length separately so a corrupt size cannot hide subsequent durable commits.
static bool Unframe(std::string_view& input, Kind kind, Decoder& body, bool& torn) {
  torn = input.size() < kHeaderBytes;
  if (torn) return false;
  Decoder d{input};
  if (d.U32() != kMagic || d.U32() != static_cast<uint32_t>(kind)) return false;
  const auto n = d.U64();
  if (d.U32() != Crc32c(input.substr(0, 16)) || (kind == Kind::Batch && n > kMaxFrame)) return false;
  const auto crc = d.U32();
  if (n > d.data.size()) {
    torn = true;
    return false;
  }
  body.data = d.data.substr(0, n);
  if (Crc32c(body.data) != crc) return false;
  input.remove_prefix(kHeaderBytes + n);
  return true;
}
std::string BlobHead(std::string_view manifest) {
  Encoder e(manifest.size());
  e.bytes.append(manifest);
  return e.Finish(Kind::BlobHead);
}
Status SplitBlobHead(std::string_view bytes, std::string& manifest, std::string& wal) {
  Decoder d{};
  bool torn;
  if (!Unframe(bytes, Kind::BlobHead, d, torn) || d.data.empty()) return Corrupt();
  manifest.assign(d.data);
  wal.assign(bytes);
  return {};
}
static std::string Encode(Kind kind, uint64_t id, const Rows& rows) {
  size_t size = kRowPrefixBytes;
  for (auto& r : rows) size += Wire(r);
  Encoder e(size);
  e.U64(id);
  e.U32(rows.size());
  e.bytes.resize(kHeaderBytes + size);
  auto dst = e.bytes.data() + kPageOverhead;
  for (auto& r : rows) {
    Encoder::Store(dst, r.key.size());
    if (!r.key.empty()) std::memcpy(dst + 4, r.key.data(), r.key.size());
    dst += 4 + r.key.size();
    Encoder::Store(dst, r.erased ? UINT32_MAX : r.value.size());
    dst += 4;
    if (!r.value.empty()) {
      std::memcpy(dst, r.value.data(), r.value.size());
      dst += r.value.size();
    }
  }
  return e.Finish(kind);
}
static bool Decode(Decoder& d, Rows& rows, bool allow_delete) {
  auto count = d.U32();
  if (count > d.data.size() / 8) return false;
  rows.clear();
  rows.reserve(count);
  for (uint32_t i = 0; i < count; ++i) {
    auto key = d.Borrow(d.U32());
    auto n = d.U32();
    const bool erased = n == UINT32_MAX;
    if (!d.valid || (erased && !allow_delete) || (i && key <= rows.back().key)) return false;
    rows.push_back({key, erased ? std::string_view{} : d.Borrow(n), erased});
    if (!d.valid) return false;
  }
  return d.Done();
}
std::string PageFrame(const Image& page, uint64_t id, bool delta) {
  Encoder e(kRowPrefixBytes + page.Payload().size());
  e.U64(id);
  e.U32(page.Count());
  e.bytes.append(page.Payload());
  return e.Finish(delta ? Kind::Delta : Kind::Base);
}
Status DecodePage(std::string_view bytes, uint64_t id, bool delta, Pin& out) {
  Decoder d{};
  Rows rows;
  bool torn;
  if (!Unframe(bytes, delta ? Kind::Delta : Kind::Base, d, torn) || !bytes.empty() || d.U64() != id ||
      d.data.size() < sizeof(uint32_t))
    return Corrupt();
  auto payload = d.data.substr(sizeof(uint32_t));
  if (!Decode(d, rows, delta)) return Corrupt();
  out = std::make_shared<Image>(payload, rows);
  return {};
}
std::string WalFrame(uint64_t lsn, const Rows& edits) { return Encode(Kind::Batch, lsn, edits); }
Status NextBatch(std::string_view& input, uint64_t& lsn, Rows& edits, bool& torn) {
  Decoder d{};
  if (!Unframe(input, Kind::Batch, d, torn)) return torn ? Status{} : Corrupt();
  lsn = d.U64();
  return lsn && Decode(d, edits, true) && !edits.empty() ? Status{} : Corrupt();
}
std::string Manifest(const Root& root, uint32_t page_size) {
  Encoder e;
  e.U32(page_size);
  e.U64(root.lsn);
  e.U64(root.next);
  e.U64(root.pages.size());
  for (auto& p : root.pages) {
    e.U64(p->id);
    e.String(p->low);
    e.U32(p->parts.size());
    for (auto& f : p->parts) {
      e.U64(*f.segment);
      e.U64(f.offset);
      e.U32(f.length);
    }
  }
  return e.Finish(Kind::Manifest);
}
Status DecodeManifest(std::string_view bytes, uint32_t page_size, Segments& segments, Root& root) {
  Decoder d{};
  bool torn;
  if (!Unframe(bytes, Kind::Manifest, d, torn) || !bytes.empty()) return Corrupt();
  if (d.U32() != page_size) return {KYTESTORE_CONFLICT, "page size differs from checkpoint"};
  root.lsn = d.U64();
  root.next = d.U64();
  auto count = d.U64();
  constexpr uint32_t kMinSlotBytes = 16 + 20;  // Leaf header plus at least one part reference.
  if (!count || count > d.data.size() / kMinSlotBytes) return Corrupt();
  std::unordered_map<uint64_t, bool> ids;
  for (uint64_t i = 0; i < count; ++i) {
    auto leaf = std::make_shared<Leaf>();
    leaf->id = d.U64();
    leaf->low = d.Borrow(d.U32());
    auto n = d.U32();
    if (!d.valid || !leaf->id || leaf->id >= root.next || !ids.emplace(leaf->id, true).second || !n ||
        n > 1 + kMaxDeltas || (i == 0 ? !leaf->low.empty() : root.pages.back()->low >= leaf->low))
      return Corrupt();
    for (uint32_t j = 0; j < n; ++j) {
      auto id = d.U64(), offset = d.U64();
      auto length = d.U32();
      auto it = segments.find(id);
      if (!d.valid || !id || it == segments.end() || length < kPageOverhead || length > page_size ||
          offset > static_cast<uint64_t>(INT64_MAX) - length)
        return Corrupt();
      auto gen = it->second.lock();
      if (!gen) {
        gen = std::make_shared<const uint64_t>(id);
        it->second = gen;
      }
      leaf->parts.push_back({{}, gen, offset, length});
    }
    root.pages.push_back(std::move(leaf));
  }
  return d.Done() ? Status{} : Corrupt();
}
}  // namespace kytestore::tree::detail
