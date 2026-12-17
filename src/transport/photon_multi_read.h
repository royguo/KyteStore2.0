#pragma once

#include <photon/thread/thread.h>

#include <array>

#include "chunkserver/local_chunk.h"
#include "common/photon_memory.h"
#include "protocol/multi_read_chunk.h"
#include "transport/photon_request_context.h"
#include "transport/photon_wire.h"

namespace kyte::v2::local {
// The connection owns the request, page pins and reply until every helper has joined and the send completes.
// All helpers run on the storage owner's Photon scheduler. They only interleave at cooperative waits.
class PhotonMultiRead {
  using Frame = kytestore::wire::MultiReadFrame;
  using Codec = kytestore::wire::FrameCodec;
  using Wire = kytestore::wire::PhotonWireIO;
  using Slot = kytestore::wire::HeaderSlot;

 public:
  static uint64_t Reservation(size_t count, size_t bytes) {
    // Each independently aligned range can straddle two extra physical pages. The Photon allocator
    // separately charges helper stacks to the process budget.
    return kytestore::client::PayloadReservation(bytes) + sizeof(PhotonMultiRead) + 2 * count * kPageBytes;
  }

  bool Receive(kytestore::wire::ChunkStream stream, size_t count, uint32_t& crc, const Wire::Deadline& end,
               IoTrace* trace) {
    count_ = count;
    return Wire::Receive(stream, request_.data(), Frame::RequestBytes(count), end, &crc, trace);
  }

  Result Run(LocalChunkStore& store, uint64_t id, uint64_t uid, size_t bytes, const Wire::Deadline& end, IoTrace* trace,
             kytestore::tracing::Context& context, size_t& helpers) {
    if (!Frame::Decode(request_, std::span(ranges_).first(count_), bytes))
      return {Code::kInvalidArgument, "invalid sparse ranges or byte total"};
    // Check the entire descriptor table before any IO. Store::Read enforces UID, EOF, tail snapshot
    // and storage CRC independently for every range, including reads overlapping an append or repair.
    auto ready = PreparePages(store, trace);
    if (!ready.ok()) return ready;
    size_t next = 0;
    auto run = [&] {
      while (next < count_) {
        const auto i = next++;
        const auto range = ranges_[i];
        Code code;
        try {
          code = store.Read(id, range.offset, range.length, pages_[i], trace, end, uid, loans_[i]).code;
        } catch (const std::bad_alloc&) {
          code = Code::kOutOfMemory;
        } catch (...) {
          code = Code::kInternal;
        }
        Codec::Encode(states_, i, uint64_t(code));
        if (code == Code::kOk)
          payload_ += range.length;
        else {
          ++failed_;
          if (error_ == Code::kOk || kytestore::client::IsServiceError(code)) error_ = code;
        }
      }
    };
    // The connection itself always drives progress. Additional streams provide their own parallelism.
    constexpr size_t kPerRequest = 4, kPerOwner = 16;
    std::array<photon::join_handle*, kPerRequest - 1> joins;
    size_t started = 0;
    while (started + 1 < std::min(kPerRequest, count_) && helpers < kPerOwner) {
      auto* fiber = PhotonMemory::Create(
          [&] {
            try {
              kytestore::tracing::PhotonContextScope scope(context);
              run();
            } catch (const std::bad_alloc&) {
              // No work was acquired if installing the context failed. The connection drains the remaining work.
            }
          },
          RuntimeDefaults::MaintenanceFiberStack(PhotonMemory::StackBytes()));
      if (!fiber) break;
      joins[started++] = photon::thread_enable_join(fiber);
      ++helpers;
    }
    run();
    for (size_t i = 0; i < started; ++i) photon::thread_join(joins[i]);
    helpers -= started;
    return {};
  }

  bool Send(kytestore::wire::ChunkStream stream, const kytestore::wire::Header& request, const Wire::Deadline& end,
            IoTrace* trace) const {
    auto response = Codec::ResponseHeader(request);
    Codec::Encode(response, Slot::Length, Frame::ResultBytes(count_) + payload_);
    // The range table is CRC-protected together with exactly the successful payloads. Borrow page slices
    // directly rather than flattening them into a second payload buffer.
    constexpr size_t capacity = 1 + Frame::kMaxBytes / kPayloadBytes + 2 * Frame::kMaxRanges;
    std::array<std::string_view, capacity> parts;
    size_t used = 0;
    parts[used++] = {reinterpret_cast<const char*>(states_.data()), Frame::ResultBytes(count_)};
    for (size_t i = 0; i < count_; ++i) {
      if (Codec::Decode(states_, i)) continue;
      for (size_t j = 0; j < pages_[i].page_count; ++j) parts[used++] = pages_[i].Payload(j);
    }
    if (!Wire::Checksum(response, {parts.data(), used}, end, trace)) return false;
    std::array<iovec, 65> batch;
    batch[0] = {response.data(), response.size()};
    size_t n = 1;
    for (size_t i = 0; i < used; ++i) {
      batch[n++] = {const_cast<char*>(parts[i].data()), parts[i].size()};
      if (n == batch.size() || i + 1 == used) {
        if (!Wire::SendV(stream, batch.data(), n, end, trace, nullptr, "ok")) return false;
        n = 0;
      }
    }
    return true;
  }
  size_t Payload() const { return payload_; }
  size_t Failed() const { return failed_; }
  Code Error() const { return error_; }

 private:
  // Pack short reads into disjoint slices of fixed-size DMA blocks. Without this, 64 one-page reads
  // would each pin a full block until the last byte of the reply is sent. Larger reads keep the
  // normal multi-block path. Variable-size allocators already allocate the exact number of pages.
  Result PreparePages(LocalChunkStore& store, IoTrace* trace) {
    const size_t cap = store.RequestBlockPages();
    if (cap == SIZE_MAX || cap <= 1) return {};
    std::array<size_t, Frame::kMaxRanges> starts;
    size_t total = 0;
    for (size_t i = 0; i < count_; ++i) {
      const size_t n = ChunkBuffer::Pages(ranges_[i].offset, ranges_[i].length);
      if (n > cap) {
        starts[i] = SIZE_MAX;
        continue;
      }
      const size_t remaining = cap - total % cap;
      if (n > remaining) total += remaining;
      starts[i] = total;
      total += n;
    }
    if (!total) return {};
    auto result = store.PrepareBuffer(0, total * kPayloadBytes, arena_, trace);
    if (!result.ok()) return result;
    if (arena_.block_pages != cap || arena_.page_count != total) return {Code::kInternal, "unexpected DMA layout"};
    for (size_t i = 0; i < count_; ++i) {
      if (starts[i] == SIZE_MAX) continue;
      const size_t skip = starts[i] % cap;
      const size_t n = ChunkBuffer::Pages(ranges_[i].offset, ranges_[i].length);
      loans_[i] = {arena_.blocks[starts[i] / cap].pages().first(skip + n), skip};
    }
    return {};
  }

  size_t count_ = 0;        // Number of range records in this request and status words in the reply.
  size_t payload_ = 0;      // Sum of successfully read payload bytes.
  size_t failed_ = 0;       // Number of failed ranges, including admission failures in storage.
  Code error_ = Code::kOk;  // Representative failure for admission and metrics only. Each range keeps its own code.
  Frame::Request request_;  // Encoded range table retained through request CRC validation.
  Frame::Results states_;   // Encoded per-range status codes in caller order.
  std::array<Frame::Range, Frame::kMaxRanges> ranges_;  // Validated physical intervals, sorted by Chunk offset.
  ChunkBuffer arena_;  // Owns packed DMA blocks until every borrowed range has been destroyed.
  std::array<LocalChunkStore::ReadPagesLoan, Frame::kMaxRanges> loans_{};  // Empty when using normal reads.
  std::array<ChunkBuffer, Frame::kMaxRanges> pages_;  // One owned or pinned set of pages per submitted interval.
};
}  // namespace kyte::v2::local
