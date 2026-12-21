#pragma once

#include "protocol/batch_read.h"
#include "transport/photon_multi_read.h"

namespace kyte::v2::local {
// Each request owns the page loans of all successful children through the last response byte.
// No worker can borrow storage or send work to a different RTC.
class PhotonBatchRead {
  using Frame = kytestore::wire::BatchReadFrame;
  using Wire = kytestore::wire::PhotonWireIO;

 public:
  static size_t Reservation(size_t count, size_t bytes) {
    return sizeof(PhotonBatchRead) + count * kytestore::client::PayloadReservation(0) + 2 * bytes;
  }
  bool Receive(kytestore::wire::ChunkStream stream, size_t count, uint32_t& crc, const Wire::Deadline& end,
               IoTrace* trace) {
    count_ = count;
    return Wire::Receive(stream, input_.data(),
                         kytestore::wire::FrameCodec::BodyBytes(kytestore::wire::Operation::BatchRead, 0, count), end,
                         &crc, trace);
  }
  template <class Resolve>
  Result Run(const kytestore::wire::RtcRoute& route, Resolve resolve, Frame::Key first, size_t bytes,
             const Wire::Deadline& end, IoTrace* trace, kytestore::tracing::Context& context, RtcReadHelpers& helpers) {
    auto result = Frame::Decode(input_, std::span(items_).first(count_), first, bytes, route);
    if (!result.ok()) return result;
    // Validate the entire assignment before submitting even the first read. Routing changes
    // are handled by the client on a fresh binding, never by forwarding between RTCs.
    for (size_t i = 0; i < count_; ++i) {
      stores_[i] = resolve(items_[i].chunk.id);
      if (!stores_[i]) return {Code::kConflict, "nonlocal batch target"};
    }
    helpers.Run(count_, context, [&](size_t i) noexcept {
      const auto& item = items_[i];
      try {
        auto child = context;
        child.chunk_id = item.chunk.id;
        child.unique_id = item.chunk.uid;
        kytestore::tracing::PhotonContextScope scope(child);
        codes_[i] =
            stores_[i]->Read(item.chunk.id, item.offset, item.length, output_[i], trace, end, item.chunk.uid).code;
      } catch (const std::bad_alloc&) {
        codes_[i] = Code::kOutOfMemory;
      } catch (...) {
        codes_[i] = Code::kInternal;
      }
    });
    for (size_t i = 0; i < count_; ++i) reply.Record(codes_[i], items_[i].length, trace);
    return {};
  }
  size_t Pages(size_t i) const { return output_[i].page_count; }
  std::string_view Payload(size_t i, size_t page) const { return output_[i].Payload(page); }
  bool Send(kytestore::wire::ChunkStream stream, const kytestore::wire::Header& request, const Wire::Deadline& end,
            IoTrace* trace) const {
    return reply.Send(*this, stream, request, end, trace);
  }
  PhotonReadReply reply;  // Complete only after all helpers have joined.

 private:
  size_t count_ = 0;                                       // Number of validated descriptors.
  Frame::Request input_;                                   // Bounded wire table, protected by the request CRC.
  std::array<Frame::Item, Frame::kMaxItems> items_;        // Descriptors in client order.
  std::array<LocalChunkStore*, Frame::kMaxItems> stores_;  // Owner-local stores from the preflight.
  std::array<ChunkBuffer, Frame::kMaxItems> output_;       // Payload loans by request index.
  std::array<Code, Frame::kMaxItems> codes_;               // Independent storage results.
};
}  // namespace kyte::v2::local
