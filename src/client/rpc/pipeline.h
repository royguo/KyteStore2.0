#pragma once

#include <sys/uio.h>

#include <array>
#include <span>

#include "client/rpc/dispatch.h"

namespace kytestore::rpc {
// Temporary writev view of already admitted frames on a single connection. Each frame retains
// its own cursor until the matching response or terminal failure. Never replay a short send.
template <size_t Depth, class Resource>
class PipelineWrite {
 public:
  explicit PipelineWrite(Resource route) : dispatch_(route, {Mode::Pipeline, Depth, SIZE_MAX, 2 * Depth}, Depth) {}
  bool Offer(const Resource& route, std::span<const char> header, std::span<const char> body, size_t& sent) {
    if (body.size() > SIZE_MAX - header.size() || sent > header.size() + body.size()) return false;
    if (sent == header.size() + body.size()) return dispatch_.Matches(route);
    if (sent < header.size()) {
      header = header.subspan(sent);
    } else {
      body = body.subspan(sent - header.size());
      header = {};
    }
    const size_t bytes = header.size() + body.size();
    if (!dispatch_.Offer(route, {bytes, size_t(!header.empty()) + !body.empty()})) return false;
    for (auto part : {header, body})
      if (!part.empty()) vectors_[used_++] = {const_cast<char*>(part.data()), part.size()};
    frames_[dispatch_.Count() - 1] = {&sent, bytes};
    bytes_ += bytes;
    return true;
  }
  std::span<iovec> Vectors() { return std::span(vectors_).first(used_); }
  size_t Bytes() const { return bytes_; }
  // Consume one send result. Rebuild the borrowed view before the next send.
  void Advance(size_t written) const {
    for (size_t i = 0; i < dispatch_.Count() && written; ++i) {
      auto step = std::min(written, frames_[i].bytes);
      *frames_[i].cursor += step;
      written -= step;
    }
  }

 private:
  struct Frame {
    size_t* cursor;  // Bytes already sent, including the frame header.
    size_t bytes;    // Remaining bytes included in this send.
  };
  Dispatch<Resource> dispatch_;           // Budget for this connection.
  std::array<iovec, Depth * 2> vectors_;  // Header and payload views in stream order.
  std::array<Frame, Depth> frames_;       // Cursors in the same order, excluding fully sent frames.
  size_t used_ = 0;                       // Number of populated vectors.
  size_t bytes_ = 0;                      // Total bytes described by the vectors.
};
}  // namespace kytestore::rpc
