#pragma once

#include <array>
#include <utility>

#include "storage/segment.h"

namespace neofs {
// One shard sequencer owns both the group and its buffers. Bound in-flight SDK work even if a large
// request spans many small segments. The second slot lets a replacement start while the old tail closes.
class WriteGroup {
 public:
  WriteGroup() = default;
  WriteGroup(const WriteGroup&) = delete;
  WriteGroup& operator=(const WriteGroup&) = delete;
  ~WriteGroup() { Wait(); }

  Status Start(Segment& segment, std::string_view bytes, bool terminal) {
    if (count_ == pending_.size()) {
      auto s = FinishFirst();
      if (!s.ok()) return s;
    }
    auto s = segment.StartWrite(bytes, terminal);
    if (s.ok()) pending_[count_++] = &segment;
    return s;
  }
  // Drain every accepted operation, even after a failed receipt or an exception in index encoding.
  Status Wait() noexcept {
    Status first;
    while (count_) {
      auto s = FinishFirst();
      if (first.ok()) first = std::move(s);
    }
    return first;
  }

 private:
  Status FinishFirst() noexcept {
    auto s = pending_[0]->FinishWrite();
    pending_[0] = std::exchange(pending_[1], nullptr);
    --count_;
    return s;
  }
  std::array<Segment*, 2> pending_{};  // Borrowed segments in submission order.
  size_t count_ = 0;                   // Number of starts still owed a completion.
};
}  // namespace neofs
