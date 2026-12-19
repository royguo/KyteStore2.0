#pragma once

#include <chrono>
#include <cstddef>
#include <vector>

namespace neofs::components {
// An indexed min-heap for stable, non-owning references. The owner keeps
// one position per item, initially kAbsent. Remove the item before freeing
// its storage. References and position access must be non-throwing.
template <class Ref, class Position>
class DeadlineQueue {
 public:
  using Time = std::chrono::steady_clock::time_point;
  static constexpr size_t kAbsent = static_cast<size_t>(-1);

  DeadlineQueue() = default;
  DeadlineQueue(const DeadlineQueue&) = delete;
  bool Empty() const { return heap_.empty(); }
  size_t Size() const { return heap_.size(); }
  Time Next() const { return Empty() ? Time::max() : heap_.front().deadline; }
  Ref First() const { return heap_.front().ref; }

  void Schedule(Ref ref, Time deadline) {
    auto& slot = Position{}(ref);
    if (slot == kAbsent) {
      heap_.push_back({deadline, ref});
      slot = heap_.size() - 1;
    } else {
      heap_[slot].deadline = deadline;
    }
    Repair(slot);
  }
  void Cancel(Ref ref) {
    auto& slot = Position{}(ref);
    if (slot == kAbsent) return;
    const auto i = slot;
    slot = kAbsent;
    if (i != heap_.size() - 1) Place(i, heap_.back());
    heap_.pop_back();
    if (i < heap_.size()) Repair(i);
  }
  // Keep capacity through a wave of simultaneous deadlines. The owner
  // knows when there are no outstanding requests to reinsert.
  void ReleaseIfEmpty() {
    if (Empty()) std::vector<Node>().swap(heap_);
  }

 private:
  struct Node {
    Time deadline;  // Monotonic time at which the item becomes eligible.
    Ref ref;        // Points into the owner's stable registration table.
  };
  void Place(size_t i, Node node) {
    heap_[i] = node;
    Position{}(node.ref) = i;
  }
  // A new deadline or the last element moved over an erased slot can
  // violate the heap order in either direction. Update every moved index.
  void Repair(size_t i) {
    const Node node = heap_[i];
    if (i && node.deadline < heap_[(i - 1) / 2].deadline) {
      do {
        const auto parent = (i - 1) / 2;
        Place(i, heap_[parent]);
        i = parent;
      } while (i && node.deadline < heap_[(i - 1) / 2].deadline);
    } else {
      while (i < heap_.size() / 2) {
        auto child = 2 * i + 1;
        if (child + 1 < heap_.size() && heap_[child + 1].deadline < heap_[child].deadline) ++child;
        if (heap_[child].deadline >= node.deadline) break;
        Place(i, heap_[child]);
        i = child;
      }
    }
    Place(i, node);
  }
  std::vector<Node> heap_;  // One deadline and one reference per queued item.
};
}  // namespace neofs::components
