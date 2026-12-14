#pragma once
#include <cstdint>
namespace kyte::metastore::fdb {
// Optional thread-local instrumentation. The caller owns and scopes both observation sinks.
struct IoCounters {
  uint64_t transactions = 0;       // Native foreground FDB transactions opened by this stage.
  uint64_t conflicts = 0;          // Definite FDB not_committed conflict responses.
  uint64_t gets = 0;               // Native FDB point reads issued, including misses.
  uint64_t read_group_hints = 0;   // Speculative active Group reads started before resolving the Blob.
  uint64_t ranges = 0;             // Native FDB range requests, including short pages.
  uint64_t commits = 0;            // Native FDB commits submitted, including aborted attempts.
  uint64_t mutations = 0;          // FDB key writes and clears sent to a transaction.
  uint64_t read_bytes = 0;         // Returned value bytes for point reads and key plus value bytes for range reads.
  uint64_t write_bytes = 0;        // Physical key and value bytes submitted, including index writes.
  uint64_t point_ns = 0;           // Nanoseconds blocked on point futures, including implicit read-version acquisition.
  uint64_t range_ns = 0;           // Nanoseconds blocked on range futures.
  uint64_t commit_ns = 0;          // Nanoseconds blocked on commit futures, including definite conflicts.
  uint64_t issuer_creates = 0;     // Create attempts using an issuer boundary to fence an absent receipt.
  uint64_t issuer_boundaries = 0;  // Key-only selectors for issuer receipt bounds.
  uint64_t decision_probes = 0;    // Exact-key conditional insert probes started alongside catalog reads.
  uint64_t receipt_gets = 0;       // Native point reads of individual receipt roots, including checked replay.
  uint64_t certified_creates = 0;  // Attempts fencing both Create keys at a cached absence snapshot.
  uint64_t snapshot_refreshes = 0;  // Foreground attempts to refresh the namespace's Create snapshot.
  uint64_t snapshot_capped = 0;     // Refreshes exceeding the key-count or transfer budget.
};
inline thread_local IoCounters* current_stage = nullptr;
inline thread_local int64_t* native_transaction_size = nullptr;
}  // namespace kyte::metastore::fdb
