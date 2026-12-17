#pragma once

#include <bit>
#include <cstdint>
#include <string>
#include <string_view>

namespace neofs {
// No padding or native structs cross the peer or Blob boundary. All integers are little-endian.
class Encoder {
 public:
  void U8(uint8_t v) { bytes.push_back(static_cast<char>(v)); }
  void U16(uint16_t v) {
    U8(v);
    U8(v >> 8);
  }
  void U32(uint32_t v) {
    U16(v);
    U16(v >> 16);
  }
  void U64(uint64_t v) {
    U32(v);
    U32(v >> 32);
  }
  static size_t VarBytes(uint64_t v) { return v ? (std::bit_width(v) + 6) / 7 : 1; }
  void VarUInt(uint64_t v) {
    while (v >= 128) {
      U8((v & 127) | 128);
      v >>= 7;
    }
    U8(v);
  }
  void String(std::string_view v) {
    U32(v.size());
    bytes.append(v);
  }
  std::string bytes;  // Accumulated wire bytes owned by the encoder.
};
class Decoder {
 public:
  explicit Decoder(std::string_view bytes) : rest_(bytes) {}
  uint8_t U8() {
    if (rest_.empty()) {
      ok_ = false;
      return 0;
    }
    auto c = static_cast<uint8_t>(rest_.front());
    rest_.remove_prefix(1);
    return c;
  }
  uint16_t U16() {
    auto lo = U8();
    return lo | (uint16_t{U8()} << 8);
  }
  uint32_t U32() {
    auto lo = U16();
    return lo | (uint32_t{U16()} << 16);
  }
  uint64_t U64() {
    auto lo = U32();
    return lo | (uint64_t{U32()} << 32);
  }
  // Reject redundant continuation bytes and overflow. An invalid zero cannot be a valid deletion.
  uint64_t VarUInt() {
    uint64_t v = 0;
    for (unsigned shift = 0; shift <= 63; shift += 7) {
      const auto next = U8();
      if ((shift && !next) || (shift == 63 && next > 1)) break;
      v |= uint64_t(next & 127) << shift;
      if (!(next & 128)) return v;
    }
    ok_ = false;
    return 0;
  }
  std::string_view Take(size_t n) {
    if (!ok_ || n > rest_.size()) {
      ok_ = false;
      return {};
    }
    auto bytes = rest_.substr(0, n);
    rest_.remove_prefix(n);
    return bytes;
  }
  std::string_view String(uint32_t max) {
    auto n = U32();
    if (n > max) {
      ok_ = false;
      return {};
    }
    return Take(n);
  }
  size_t Left() const { return rest_.size(); }
  bool Done() const { return ok_ && rest_.empty(); }

 private:
  std::string_view rest_;  // Unconsumed suffix of the caller's buffer.
  bool ok_ = true;         // Sticky failure on truncation or excessive length.
};
}  // namespace neofs
