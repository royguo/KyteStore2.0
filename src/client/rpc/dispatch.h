#pragma once

#include <algorithm>
#include <cstddef>
#include <cstdint>

namespace kytestore::rpc {
enum class Mode { Batch, Pipeline };

// The connection owner gives the scheduler only requests ready NOW, after obtaining a send permit.
// Batch consumes one exchange credit for the envelope. Pipeline consumes one for each independent
// frame. Neither mode holds an idle connection to wait for a fuller dispatch.
struct Limits {
  Mode mode;        // One response envelope or one response per request.
  size_t requests;  // Per dispatch, including the first request.
  size_t bytes;     // Payload or reply reservation, as determined by the protocol.
  size_t vectors;   // Maximum borrowed scatter/gather entries in one operation.
};
struct Cost {
  size_t bytes;        // Bytes reserved by this request in the direction being scheduled.
  size_t vectors = 1;  // Segments charged to the transport.
};

template <class Resource>
class Dispatch {
 public:
  Dispatch(Resource target, Limits limits, size_t credits) : target_(target), remaining_(limits) {
    if (limits.mode == Mode::Pipeline) remaining_.requests = std::min(credits, limits.requests);
    if (!credits) remaining_.requests = 0;
  }
  // Resource equality is scoped by the caller's pool. A rejection consumes no capacity.
  bool Matches(const Resource& target) const { return target == target_; }
  bool Offer(const Resource& target, Cost cost) {
    if (Full() || target != target_ || cost.bytes > remaining_.bytes || cost.vectors > remaining_.vectors) return false;
    --remaining_.requests;
    remaining_.bytes -= cost.bytes;
    remaining_.vectors -= cost.vectors;
    ++count_;
    return true;
  }
  bool Full() const { return !remaining_.requests || !remaining_.vectors || !remaining_.bytes; }
  size_t Count() const { return count_; }

 private:
  Resource target_;   // Immutable resource selected by the oldest eligible request.
  Limits remaining_;  // Residual budget of this dispatch only.
  size_t count_ = 0;  // Number selected so far.
};
}  // namespace kytestore::rpc
