#pragma once

#include <algorithm>
#include <vector>

#include "format/advisory_lock.h"
#include "neofs/sdk/types.h"

namespace neofs::locks {
struct Grant {
  uint64_t peer;       // SDK membership ID from the transport RPC envelope.
  uint64_t token;      // Pinned open description, also the BSD owner and deadline source.
  AdvisoryLock range;  // POSIX owner and inclusive interval, or the entire file.
  bool SameOwner(const Grant& b) const {
    if (range.whole_file != b.range.whole_file) return false;
    return range.whole_file ? token == b.token : peer == b.peer && range.owner == b.range.owner;
  }
  bool Overlaps(const Grant& b) const {
    return range.whole_file == b.range.whole_file && range.first <= b.range.last && b.range.first <= range.last;
  }
  bool operator==(const Grant&) const = default;
};

// One bounded image in the inode owner's ordinary WAL. Empty images are
// deleted. Lock-free inodes have no extra row, including after the last close.
class Grants {
 public:
  static constexpr size_t kLimit = kMaxGrants;
  const auto& Rows() const { return items_; }
  const Grant* Conflict(const Grant& request) const {
    if (request.range.type == LockType::kUnlock) return nullptr;
    for (auto& other : items_) {
      if (other.Overlaps(request) && !other.SameOwner(request) &&
          (other.range.type == LockType::kWrite || request.range.type == LockType::kWrite))
        return &other;
    }
    return nullptr;
  }
  // Only a successful conflict check may replace the caller's previous
  // intervals. Splitting and merging work on a private image.
  bool Apply(Grant next) {
    std::vector<Grant> updated;
    updated.reserve(items_.size() + 2);
    for (auto prior : items_) {
      if (!prior.SameOwner(next) || !prior.Overlaps(next)) {
        updated.push_back(prior);
        continue;
      }
      if (prior.range.first < next.range.first) {
        auto left = prior;
        left.range.last = next.range.first - 1;
        updated.push_back(left);
      }
      if (prior.range.last > next.range.last) {
        prior.range.first = next.range.last + 1;
        updated.push_back(prior);
      }
    }
    if (next.range.type != LockType::kUnlock) {
      // Coalesce even when other processes have overlapping shared locks.
      std::erase_if(updated, [&](const Grant& g) {
        if (!g.SameOwner(next) || g.range.type != next.range.type ||
            (g.range.last + 1 != next.range.first && next.range.last + 1 != g.range.first))
          return false;
        next.range.first = std::min(g.range.first, next.range.first);
        next.range.last = std::max(g.range.last, next.range.last);
        return true;
      });
      updated.push_back(next);
    }
    if (updated.size() > kLimit) return false;
    std::sort(updated.begin(), updated.end(),
              [](const Grant& a, const Grant& b) { return a.range.first < b.range.first; });
    items_ = std::move(updated);
    return true;
  }
  template <typename Predicate>
  void Remove(Predicate match) {
    std::erase_if(items_, match);
  }
  std::string Encode() const {
    Encoder e;
    e.U8(1);
    e.U16(items_.size());
    for (auto& g : items_) {
      e.U64(g.peer);
      e.U64(g.token);
      Write(e, g.range);
    }
    return std::move(e.bytes);
  }
  bool Restore(std::string_view bytes) {
    Decoder d(bytes);
    if (d.U8() != 1) return false;
    auto count = d.U16();
    if (!count || count > kLimit) return false;
    Grants decoded;
    decoded.items_.reserve(count);
    for (unsigned i = 0; i < count; ++i) {
      Grant g{d.U64(), d.U64(), {}};
      if (!g.peer || !g.token || !Read(d, g.range) || g.range.type == LockType::kUnlock ||
          (!decoded.items_.empty() && decoded.items_.back().range.first > g.range.first))
        return false;
      for (const auto& previous : decoded.items_)
        if (previous.Overlaps(g) &&
            (previous.SameOwner(g) || previous.range.type == LockType::kWrite || g.range.type == LockType::kWrite))
          return false;
      decoded.items_.push_back(g);
    }
    if (!d.Done()) return false;
    items_ = std::move(decoded.items_);
    return true;
  }

 private:
  std::vector<Grant> items_;  // Sorted by first byte for F_GETLK.
};
}  // namespace neofs::locks
