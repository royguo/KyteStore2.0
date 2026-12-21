#pragma once

#include "protocol/multi_read_chunk.h"
#include "protocol/rtc_route.h"

namespace kytestore::wire {
// BindCapabilities advertises this exact descriptor layout. Unextended servers return zero.
// The ordinary header names the first item for routing. All items, including the first,
// are repeated in the CRC-protected table. Replies share MultiReadChunk's status/payload format.
struct BatchReadFrame {
  static constexpr uint64_t kCapability = 1;
  static constexpr size_t kMaxItems = 16;
  static constexpr size_t kMaxItemBytes = 16U << 10;
  static constexpr size_t kMaxBytes = kMaxItems * kMaxItemBytes;
  using Request = std::array<unsigned char, FrameCodec::BodyBytes(Operation::BatchRead, 0, kMaxItems)>;
  struct Key {
    uint64_t id;   // Disk-local physical Chunk.
    uint64_t uid;  // Required incarnation of this Chunk.
  };
  struct Item {
    Key chunk;        // Independent identity for this item.
    uint64_t offset;  // Byte position in the logical payload.
    uint64_t length;  // Requested byte count.
  };
  static constexpr bool ValidHeader(uint64_t uid, uint64_t count, uint64_t total) {
    return uid && count >= 2 && count <= kMaxItems && total >= count && total <= count * kMaxItemBytes;
  }
  static constexpr bool Valid(const Item& item) {
    return item.chunk.uid && item.length && item.length <= kMaxItemBytes && item.offset <= INT64_MAX - item.length;
  }
  static void Encode(Request& out, size_t i, const Item& item) {
    FrameCodec::Encode(out, 4 * i, item.chunk.id);
    FrameCodec::Encode(out, 4 * i + 1, item.chunk.uid);
    FrameCodec::Encode(out, 4 * i + 2, item.offset);
    FrameCodec::Encode(out, 4 * i + 3, item.length);
  }
  static client::Result Decode(const Request& in, std::span<Item> items, Key first, size_t bytes,
                               const RtcRoute& route) {
    if (!ValidHeader(first.uid, items.size(), bytes)) return {client::Code::kInvalidArgument};
    size_t total = 0;
    for (size_t i = 0; i < items.size(); ++i) {
      auto& item = items[i];
      item = {{FrameCodec::Decode(in, 4 * i), FrameCodec::Decode(in, 4 * i + 1)},
              FrameCodec::Decode(in, 4 * i + 2),
              FrameCodec::Decode(in, 4 * i + 3)};
      if (!Valid(item) || (!i && (first.id != item.chunk.id || first.uid != item.chunk.uid)))
        return {client::Code::kInvalidArgument, "invalid batch read descriptor"};
      if (route.Owner(Operation::Read, item.chunk.id) != route.index)
        return {client::Code::kConflict, "read batch crosses RTCs"};
      total += item.length;
    }
    if (bytes != total) return {client::Code::kInvalidArgument, "batch read byte mismatch"};
    return {};
  }
};
}  // namespace kytestore::wire
