#pragma once

#include <photon/thread/thread.h>

#include <array>

#include "chunkserver/io/batch_reader.h"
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
  static uint64_t Reservation(size_t count, size_t bytes, const ReadMergeOptions& options) {
    // Each independently aligned range can straddle two extra physical pages. The Photon allocator
    // separately charges helper stacks to the process budget.
    return kytestore::client::PayloadReservation(bytes) + sizeof(PhotonMultiRead) + 2 * count * kPageBytes +
           BatchReader::Workspace(count, bytes, options);
  }

  bool Receive(kytestore::wire::ChunkStream stream, size_t count, uint32_t& crc, const Wire::Deadline& end,
               IoTrace* trace) {
    count_ = count;
    return Wire::Receive(stream, request_.data(), Frame::RequestBytes(count), end, &crc, trace);
  }

  Result Run(LocalChunkStore& store, uint64_t id, uint64_t uid, size_t bytes, const Wire::Deadline& end, IoTrace* trace,
             kytestore::tracing::Context& context, size_t& helpers, const ReadMergeOptions& options) {
    if (!Frame::Decode(request_, std::span(ranges_).first(count_), bytes))
      return {Code::kInvalidArgument, "invalid sparse ranges or byte total"};
    auto ready = reader_.Prepare(store, id, uid, std::span(ranges_).first(count_), options, trace, end);
    if (!ready.ok()) return ready;
    const size_t jobs = reader_.Jobs();
    size_t next = 0;
    auto run = [&] {
      while (next < jobs) reader_.Execute(next++);
    };
    // The connection itself always drives progress. Additional streams provide their own parallelism.
    constexpr size_t kPerRequest = 4, kPerOwner = 16;
    std::array<photon::join_handle*, kPerRequest - 1> joins;
    size_t started = 0;
    while (started + 1 < std::min(kPerRequest, jobs) && helpers < kPerOwner) {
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
    reader_.Finish();
    for (size_t i = 0; i < count_; ++i) {
      const Code code = reader_.Status(i);
      Codec::Encode(states_, i, uint64_t(code));
      if (code == Code::kOk) {
        payload_ += ranges_[i].length;
        IoTrace::Size(trace, IoSize::MultiReadRange, ranges_[i].length);
      } else {
        ++failed_;
        if (error_ == Code::kOk || kytestore::client::IsServiceError(code)) error_ = code;
      }
    }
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
      for (size_t j = 0; j < reader_.Pages(i); ++j) parts[used++] = reader_.Payload(i, j);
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

  const BatchReader::Stats& Counters() const { return reader_.Counters(); }

 private:
  size_t count_ = 0;        // Number of range records in this request and status words in the reply.
  size_t payload_ = 0;      // Sum of successfully read payload bytes.
  size_t failed_ = 0;       // Number of failed ranges, including admission failures in storage.
  Code error_ = Code::kOk;  // Representative failure for admission and metrics only. Each range keeps its own code.
  Frame::Request request_;  // Encoded range table retained through request CRC validation.
  Frame::Results states_;   // Encoded per-range status codes in caller order.
  std::array<Frame::Range, Frame::kMaxRanges> ranges_;  // Validated physical intervals, sorted by Chunk offset.
  BatchReader reader_;                                  // Pinned reply pages and logical range results for this frame.
};
}  // namespace kyte::v2::local
