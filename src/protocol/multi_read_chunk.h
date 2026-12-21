#pragma once

#include <sys/uio.h>

#include "client/result.h"
#include "protocol/chunk_rpc.h"

namespace kytestore::wire {
// MultiReadChunk uses the versioned Chunk frame. Offset counts pairs of big-endian (offset, length) words
// in the request. Length is the exact sum, excluding gaps. A successful reply begins with one status word
// per pair and concatenates only successful payloads in request order. The frame CRC covers both sections.
struct MultiReadFrame {
  static constexpr size_t kMaxRanges = 64;
  static constexpr size_t kMaxBytes = 1U << 20;
  using Request = std::array<unsigned char, FrameCodec::BodyBytes(Operation::MultiReadChunk, 0, kMaxRanges)>;
  using Results = std::array<unsigned char, kMaxRanges * sizeof(uint64_t)>;
  struct Range {
    uint64_t offset;  // Logical byte offset within the bound physical Chunk.
    size_t length;    // Nonzero payload bytes, excluding page headers.
  };
  static constexpr size_t RequestBytes(size_t n) { return FrameCodec::BodyBytes(Operation::MultiReadChunk, 0, n); }
  static constexpr size_t ResultBytes(size_t n) { return n * sizeof(uint64_t); }
  static constexpr bool ValidCount(uint64_t count) { return count >= 2 && count <= kMaxRanges; }
  static constexpr bool ValidHeader(uint64_t uid, uint64_t count, uint64_t bytes) {
    return uid && ValidCount(count) && bytes >= count && bytes <= kMaxBytes;
  }
  static bool Accept(uint64_t offset, uint64_t length, uint64_t& end, size_t& total) {
    if (!length || offset < end || length > kMaxBytes - total || offset > INT64_MAX - length) return false;
    end = offset + length;
    total += length;
    return true;
  }
  static client::Result Validate(uint64_t uid, std::span<const kytestore_chunk_read_range_t> items, size_t& bytes) {
    bytes = 0;
    if (!uid || !ValidCount(items.size())) return {client::Code::kInvalidArgument, "unbound or invalid sparse read"};
    uint64_t end = 0;
    for (const auto& item : items)
      if (!Accept(item.offset, item.length, end, bytes))
        return {client::Code::kInvalidArgument, "invalid sparse range"};
    return ValidateDestinations(items);
  }
  static client::Result ValidateDestinations(std::span<const kytestore_chunk_read_range_t> items) {
    size_t vectors = 0;
    for (const auto& item : items) {
      if (!item.buffers || !item.count || item.count > kMaxRanges - vectors)
        return {client::Code::kInvalidArgument, "invalid sparse read range"};
      vectors += item.count;
      size_t left = item.length;
      for (const auto& v : std::span(item.buffers, item.count)) {
        if (!v.iov_base || !v.iov_len || v.iov_len > left)
          return {client::Code::kInvalidArgument, "invalid destination"};
        left -= v.iov_len;
      }
      if (left) return {client::Code::kInvalidArgument, "short destination"};
    }
    return {};
  }
  static void Encode(Request& body, std::span<const kytestore_chunk_read_range_t> items) {
    size_t at = 0;
    for (const auto& item : items) {
      FrameCodec::Encode(body, at++, item.offset);
      FrameCodec::Encode(body, at++, item.length);
    }
  }
  static bool Decode(const Request& body, std::span<Range> ranges, size_t bytes) {
    if (!ValidCount(ranges.size())) return false;
    uint64_t end = 0;
    size_t at = 0, total = 0;
    for (auto& range : ranges) {
      const auto offset = FrameCodec::Decode(body, at++);
      const auto length = FrameCodec::Decode(body, at++);
      if (!Accept(offset, length, end, total)) return false;
      range = {offset, size_t(length)};
    }
    return total == bytes;
  }
};
}  // namespace kytestore::wire
