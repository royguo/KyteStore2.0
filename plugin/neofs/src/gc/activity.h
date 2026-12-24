#pragma once

#include <atomic>
#include <chrono>
#include <cstdint>

namespace neofs::gc {
// Owned by one NM, shared by its shards. Only background GC and head
// publication write these counters. No labels depend on a shard or Blob ID.
struct Activity {
  using Count = std::atomic<uint64_t>;
  Count grant_skips{0};     // Catalog observations of garbage protected by an SDK grant, including repeat scans.
  Count discard_calls{0};   // Completed Discard attempts, including retries.
  Count discard_ranges{0};  // Intervals submitted, including previously confirmed holes.
  Count discard_requested_bytes{0};  // Sum of submitted range lengths, including replay.
  Count discard_committed_bytes{0};  // New logical gaps acknowledged in successful local WAL commits.
  Count retired_bytes{0};            // Logical Data Blob bytes released at confirmed checkpoint publication.
  Count discard_errors{0};           // Attempts without a trusted success, including lost ownership.
  Count discard_wait_ms{0};          // Plan selection through the submitting turn, including the checkpoint.
  Count discard_us{0};               // Time in DiscardData, summed over all attempts.
  Count discard_active{0};           // Calls awaiting a backend result now.
  Count sweep_calls{0};              // Finished head sweeps, including interrupted passes.
  Count sweep_lists{0};              // List requests, including failed pages and empty results.
  Count sweep_entries{0};            // Names returned by successful pages.
  Count sweep_unlinks{0};            // Acknowledged removals, independent of device cleanup.
  Count sweep_errors{0};             // Failed list and unlink calls.
  Count sweep_us{0};                 // Elapsed sweep time summed across shards, in microseconds.
  Count sweep_active{0};             // Passes currently executing.
};

inline uint64_t MicrosSince(std::chrono::steady_clock::time_point start) {
  return std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::steady_clock::now() - start).count();
}
}  // namespace neofs::gc
