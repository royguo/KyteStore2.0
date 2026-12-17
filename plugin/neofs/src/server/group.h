#pragma once

#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <deque>

#include "index/directory.h"

namespace neofs {
struct Job {
  Request request;                                  // Peer worker owns the descriptor until group completion.
  Reply reply;                                      // Private response withheld until publication succeeds.
  kytestore_status_t code = KYTESTORE_UNAVAILABLE;  // Application result independent of delivery status.
  std::condition_variable wake;                     // Only the leader and completed followers are signaled.
  bool done = false;                                // Protected by the shard queue mutex.
};

// Sharing a listing requires the exact same exclusive cursor as well as the requested result count.
inline bool SameList(const Request& a, const Request& b) {
  return a.op == Op::List && b.op == Op::List && a.parent == b.parent && a.name == b.name && a.limit == b.limit;
}

// Called under the shard queue mutex. Only a previous group with overlapping writers can arm the next
// wait. A solo transaction disarms the timer after one miss. A queued read always ends a write group.
class GroupPolicy {
 public:
  explicit GroupPolicy(uint32_t wait_us, uint32_t commit_items = kMaxBatch, uint32_t commit_bytes = kMaxIngestRpcBytes,
                       uint32_t read_group_items = kDefaultReadGroupItems)
      : wait_(wait_us), commit_bytes_(commit_bytes), commit_items_(commit_items), read_group_items_(read_group_items) {}
  std::chrono::microseconds Wait(const std::deque<Job*>& queue) const {
    if (queue.size() >= writers_) return {};
    for (auto* job : queue)
      if (!SingleWrite(*job)) return {};
    return wait_;
  }
  static constexpr size_t kMaxJobs = 16;
  // Gather already queued range reads only. Never wait for this budget to fill.
  static bool JoinRange(const Request& first, const Request& next, size_t& bytes) {
    if (next.op != first.op || next.direct != first.direct) return false;
    if ((!next.direct || first.op == Op::ReadRanges) && first.parent != next.parent) return false;
    if (first.op == Op::PRead) {
      bytes += next.limit;
      return bytes <= kRangeReplyBytes;
    }
    // The queue contains validated frames. Count requested lengths, not
    // encoded descriptor sizes or the number of files that happen to exist.
    if (next.batch.empty() || next.batch.size() > BatchLimit(next.op)) return false;
    for (const auto& item : next.batch) {
      uint64_t offset;
      uint32_t length;
      if (!DecodeRangeSpec(item.data, offset, length) || (bytes += length) > kRangeReplyBytes) return false;
    }
    return true;
  }
  size_t Count(const std::deque<Job*>& queue) const {
    size_t items = 0, count = 0, requested = 0, payload = 0;
    const auto& first = queue.front()->request;
    const bool reads = first.op == Op::Read || first.op == Op::Lookup;
    // Only queued batch creates on the same parent can use the larger publication window.
    // Each RPC is still validated and staged separately above the ordinary batch limit.
    bool creates = first.op == Op::Create && !first.batch.empty();
    bool homogeneous = first.op == Op::Create || first.op == Op::Write || first.op == Op::Unlink || IsRename(first.op);
    for (auto* job : queue) {
      if (count == kMaxJobs) break;
      const auto& next = job->request;
      if (first.op >= Op::Maintain || next.op >= Op::Maintain) return std::max<size_t>(1, count);
      homogeneous &= next.op == first.op && next.parent == first.parent && next.destination == first.destination;
      creates &= !next.batch.empty();
      // Never wait for readers or cross a different operation, a parent change or a writer.
      if (first.op == Op::List) {
        if (!SameList(first, next)) break;
      } else if (first.op == Op::PRead || first.op == Op::ReadRanges) {
        if (!JoinRange(first, next, requested)) break;
      } else if (reads) {
        if (job->request.op != first.op || job->request.parent != first.parent) break;
      } else if (!Mutates(job->request.op))
        break;
      // Bound queued payload coalescing. The first RPC is indivisible and
      // can exceed a lower operator-selected group target.
      if (Mutates(next.op)) {
        payload += next.Bytes().size();
        for (auto& item : next.batch) payload += item.Bytes().size();
        if (payload > commit_bytes_) break;
      }
      items += std::max<size_t>(1, job->request.batch.size());
      size_t limit = kMaxBatch;
      if (reads || first.op == Op::ReadRanges)
        limit = Directory::GroupLimit(first.op, read_group_items_);
      else if (homogeneous)
        limit = creates ? commit_items_ : std::min<uint32_t>(commit_items_, 2 * kMaxBatch);
      if (items > limit) break;
      ++count;
    }
    return std::max<size_t>(1, count);
  }
  // The queue still includes the completed prefix. Only count consecutive
  // writers that actually overlapped, never extrapolate from a busy reader
  // or a large batch. One solo completion resets the target to one.
  void Completed(const std::deque<Job*>& queue) {
    writers_ = 0;
    for (auto* job : queue) {
      if (writers_ == kMaxJobs || !SingleWrite(*job)) break;
      ++writers_;
    }
  }

 private:
  static bool SingleWrite(const Job& job) {
    const auto& r = job.request;
    return Mutates(r.op) && r.op < Op::Ingest && r.batch.empty();
  }
  std::chrono::microseconds wait_;  // Maximum total gather time per leader.
  uint32_t commit_bytes_;           // Limit for coalescing already queued requests.
  uint32_t commit_items_;           // Upper bound on a homogeneous write group, independent of the RPC limit.
  uint32_t read_group_items_;       // Target number of whole files across consecutive queued reads.
  size_t writers_ = 0;              // Last observed overlapping single writers, capped at kMaxJobs.
};
}  // namespace neofs
