#pragma once

#include <algorithm>
#include <array>
#include <chrono>
#include <deque>

#include "format/aligned_batch.h"
#include "index/directory.h"
#include "kytestore/cpp/runtime.h"

namespace neofs {
namespace inspection {
struct Page;
}
struct Job {
  inspection::Page* inspect = nullptr;               // Local, read-only job. Owned by the caller until Submit returns.
  std::chrono::steady_clock::time_point enqueued{};  // Local timestamp, never encoded on the wire.
  Request request;                                   // Peer worker owns the descriptor until group completion.
  Reply reply;                                       // Private response withheld until publication succeeds.
  kytestore_status_t code = KYTESTORE_UNAVAILABLE;   // Application result independent of delivery status.
  kytestore::BlobSdkCondition wake;                  // Only the leader and completed followers are signaled.
  bool revoked = false;  // Parent confirmation invalidated before the FIFO executed this job.
  bool done = false;     // Protected by the shard queue mutex.
};

// Sharing a listing requires the exact same exclusive cursor as well as the requested result count.
inline bool SameList(const Request& a, const Request& b) {
  return a.op == Op::List && b.op == Op::List && a.parent == b.parent && a.name == b.name && a.limit == b.limit;
}

// The shard leader snapshots only the compatible FIFO prefix already
// present at dispatch. Reads, edits and release barriers keep their order.
class GroupPolicy {
 public:
  explicit GroupPolicy(uint32_t commit_items = kMaxBatch, uint32_t commit_bytes = kMaxIngestRpcBytes,
                       uint32_t read_group_items = kDefaultReadGroupItems, uint32_t publish_items = 0)
      : commit_bytes_(commit_bytes),
        commit_items_(commit_items),
        read_group_items_(read_group_items),
        publish_items_(publish_items ? publish_items : commit_items) {}
  static constexpr size_t kMaxJobs = 16;
  // Gather already queued range reads only. Never wait for this budget to fill.
  static bool JoinRange(const Request& first, const Request& next, size_t& bytes) {
    if (next.op != first.op || next.direct != first.direct || next.locate != first.locate) return false;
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
    if (first.op == Op::PublishData && first.limit == kDeferred) return PublicationPrefix(queue);
    // An Open projection is sampled before commit and stamped afterwards.
    // No other edit may replace that view while its reply is pending.
    const auto projected = [](const Request& r) { return r.op == Op::OpenFile && (r.limit & kOpenInfo); };
    const bool reads = first.op == Op::Read || first.op == Op::Lookup;
    // Batch creates and full-block MultiPWrite calls can share a larger
    // publication window. Each write still stages separately in FIFO order.
    bool aligned_writes = first.WriteBatch();
    bool creates = first.op == Op::Create && !first.batch.empty();
    bool homogeneous = first.op == Op::Create || first.op == Op::Write || first.op == Op::Unlink || IsRename(first.op);
    for (auto* job : queue) {
      if (count == kMaxJobs || job->revoked) break;
      const auto& next = job->request;
      if (projected(first) != projected(next)) break;
      if (first.op >= Op::Maintain || next.op >= Op::Maintain) return std::max<size_t>(1, count);
      homogeneous &= next.op == first.op && next.parent == first.parent && next.destination == first.destination;
      creates &= !next.batch.empty();
      // Never wait for readers or cross a different operation, a parent change or a writer.
      if (first.op == Op::List) {
        if (!SameList(first, next)) break;
      } else if (first.op == Op::PRead || first.op == Op::ReadRanges) {
        if (!JoinRange(first, next, requested)) break;
      } else if (reads) {
        if (next.op != first.op || next.parent != first.parent || next.locate != first.locate) break;
      } else if (!Mutates(job->request.op))
        break;
      // Bound queued payload coalescing. The first RPC is indivisible and
      // can exceed a lower resource-derived group target.
      if (Mutates(next.op)) {
        payload += next.Bytes().size();
        aligned_writes &= next.WriteBatch();
        for (const auto& item : next.batch) {
          payload += item.Bytes().size();
          // Partial updates can require reading and rewriting two full
          // blocks even for a two-byte payload. Keep their original cap.
          if (aligned_writes && (item.Bytes().size() % kMaxFileBytes || item.name.size() != sizeof(uint64_t) ||
                                 WriteOffset(item) % kMaxFileBytes))
            aligned_writes = false;
        }
        if (payload > commit_bytes_) break;
      }
      items += std::max<size_t>(1, job->request.batch.size());
      size_t limit = kMaxBatch;
      if (reads || first.op == Op::ReadRanges)
        limit = Directory::GroupLimit(first.op, read_group_items_);
      else if (aligned_writes)
        limit = commit_items_;
      else if (homogeneous)
        limit = creates ? commit_items_ : std::min<uint32_t>(commit_items_, 2 * kMaxBatch);
      if (items > limit) break;
      ++count;
    }
    return std::max<size_t>(1, count);
  }

  // Separate SDK streams can share a journal sync. Never combine two
  // receipts on the same stream in a commit. A lost reply must still be
  // retriable against that stream's last confirmed descriptor sequence.
  size_t PublicationPrefix(const std::deque<Job*>& queue, size_t start = 0) const {
    std::array<SegmentId, kMaxJobs> seen;
    size_t count = 0, blocks = 0, bytes = 0;
    for (size_t i = start; i < queue.size(); ++i) {
      auto* job = queue[i];
      const auto& r = job->request;
      if (count == kMaxJobs || job->revoked || r.op != Op::PublishData || r.limit != kDeferred) break;
      size_t n;
      SegmentId id;
      if (!direct::AlignedBatch::Inspect(r.Bytes(), id, n) || (blocks += n) > publish_items_ ||
          (bytes += r.Bytes().size()) > commit_bytes_ ||
          std::find(seen.begin(), seen.begin() + count, id) != seen.begin() + count)
        break;
      seen[count++] = id;
    }
    return std::max<size_t>(1, count);
  }

 private:
  uint32_t commit_bytes_;      // Limit for coalescing already queued requests.
  uint32_t commit_items_;      // Upper bound on a homogeneous write group, independent of the RPC limit.
  uint32_t read_group_items_;  // Target number of whole files across consecutive queued reads.
  uint32_t publish_items_;     // Already synced data descriptors, independent of ordinary mutations.
};
}  // namespace neofs
