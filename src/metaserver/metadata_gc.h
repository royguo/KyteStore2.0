#pragma once

#include <atomic>
#include <chrono>

#include "metaserver/store.h"
#include "protocol/openmetrics_counters.h"

namespace kyte::meta {
struct GcRound {
  bool busy = false;       // More work may be ready on the next short slice.
  uint32_t examined = 0;   // Due candidates considered, including blocked objects.
  uint32_t collected = 0;  // Candidates completely retired in committed transactions.
  uint32_t deferred = 0;   // Candidates moved to a later check or another page of the same group.
  uint32_t contended = 0;  // Candidates skipped after encountering a foreground lock.
};

// A cluster-local collector. Foreground transitions schedule work in their owning metadata transaction.
class MetadataGc {
 public:
  explicit MetadataGc(MetadataStore& store) : store_(store) {}
  static constexpr unsigned kDefaultIntervalSeconds = 10;
  static constexpr unsigned kMaxIntervalSeconds = 86400;
  static constexpr size_t kCandidatePage = 32, kTaskPage = 8;
  static constexpr size_t kSessionBatch = 256;  // Maximum due entries inspected by one indexed batch.
  static constexpr uint64_t kLeaseUs = 5'000'000, kDeferredUs = 60'000'000;
  static constexpr size_t kBodyBudget = 256 * 1024;  // Finish an indivisible record, then yield the transaction.
  static constexpr auto kSliceBudget = std::chrono::milliseconds(20);
  // Active slices yield most database time to foreground work. Transient contention gets a short retry.
  static std::chrono::milliseconds NextDelay(const Status&, const GcRound&, std::chrono::microseconds elapsed,
                                             std::chrono::seconds idle, bool foreground_busy);
  static void Schedule(Transaction&, Table object, uint64_t id, uint64_t earliest = 0);
  static StoreKey DueKey(Table object, uint64_t id, uint64_t due_us);
  static void Member(Transaction&, uint64_t blob, uint64_t group, uint64_t task);
  // Use the same owner key when inserting work and its secondary indexes in one batch.
  static StoreKey MemberKey(uint64_t blob, uint64_t group, uint64_t task);
  // Each slice elects one worker and revalidates due candidates under its lease before erasing them.
  Status Run(const Call&, std::string_view worker, GcRound&);
  void Metrics(protocol::OpenMetricsCounters&) const;

 private:
  enum class Result { Done, ParentDue, Blocked, More };
  static bool Authorized(const GcStateRecord&, const GcStateRecord&, uint64_t now);
  static Result Sweep(Transaction&, Table, uint64_t id, uint64_t& cursor);
  static Result SweepGroup(Transaction&, uint64_t id, uint64_t& cursor);
  MetadataStore& store_;
  std::atomic<uint64_t> collected_{0}, deferred_{0}, contended_{0}, failed_{0}, elapsed_us_{0};
  std::atomic<uint64_t> parents_due_{0};  // Last retired Group committed a fresh Blob eligibility check.
  std::atomic<uint64_t> oldest_due_age_us_{0};
};
}  // namespace kyte::meta
