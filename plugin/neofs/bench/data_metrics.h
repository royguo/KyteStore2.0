#pragma once
#include <string>

#include "neofs/sdk.h"

namespace neofs::sdk::bench {
// Keep metadata and payload IO separate. Counters are phase differences,
// while gauges describe the reachable set at the end of the phase.
inline void AddData(Stats& total, const Stats& s) {
  total.storage_bytes += s.storage_bytes;
  total.meta_physical_bytes += s.meta_physical_bytes;
  total.data_physical_bytes += s.data_physical_bytes;
  total.data_gc_pending_bytes += s.data_gc_pending_bytes;
  total.data_gc_retired_bytes += s.data_gc_retired_bytes;
  total.data_gc_steps += s.data_gc_steps;
  total.data_gc_errors += s.data_gc_errors;
  total.data_gc_us += s.data_gc_us;
  total.gc_sweep_unlinks += s.gc_sweep_unlinks;
  total.gc_sweep_errors += s.gc_sweep_errors;
  total.pending_unlinks += s.pending_unlinks;
  total.data_gc_read_bytes += s.data_gc_read_bytes;
  total.data_gc_skipped += s.data_gc_skipped;
  total.data_gc_pending += s.data_gc_pending;
  total.data_gc_catalog_scans += s.data_gc_catalog_scans;
  total.data_segments += s.data_segments;
  total.data_storage_bytes += s.data_storage_bytes;
  total.data_live_bytes += s.data_live_bytes;
  total.data_bytes += s.data_bytes;
  total.data_appends += s.data_appends;
  total.data_syncs += s.data_syncs;
  total.data_gc_bytes += s.data_gc_bytes;
  total.data_gc_scanned += s.data_gc_scanned;
  total.data_gc_retired += s.data_gc_retired;
}
inline std::string DataFields(const Stats& after, const Stats& before) {
  std::string out;
  auto field = [&](const char* name, uint64_t value) {
    out += ",\"";
    out += name;
    out += "\":";
    out += std::to_string(value);
  };
  field("meta_physical_bytes", after.meta_physical_bytes);
  field("data_physical_bytes", after.data_physical_bytes);
  field("data_gc_pending_bytes", after.data_gc_pending_bytes);
  field("data_gc_retired_bytes", after.data_gc_retired_bytes - before.data_gc_retired_bytes);
  field("data_gc_steps", after.data_gc_steps - before.data_gc_steps);
  field("data_gc_errors", after.data_gc_errors - before.data_gc_errors);
  field("data_gc_us", after.data_gc_us - before.data_gc_us);
  field("gc_sweep_unlinks", after.gc_sweep_unlinks - before.gc_sweep_unlinks);
  field("gc_sweep_errors", after.gc_sweep_errors - before.gc_sweep_errors);
  field("data_obsolete_bytes", after.ObsoleteDataBytes());
  field("reachable_logical_bytes", after.ReachableUsage().logical_bytes);
  field("reachable_physical_bytes", after.ReachableUsage().physical_bytes);
  field("data_segments", after.data_segments);
  field("data_storage_bytes", after.data_storage_bytes);
  field("data_live_bytes", after.data_live_bytes);
  field("data_bytes", after.data_bytes - before.data_bytes);
  field("data_appends", after.data_appends - before.data_appends);
  field("data_syncs", after.data_syncs - before.data_syncs);
  field("data_gc_bytes", after.data_gc_bytes - before.data_gc_bytes);
  field("data_gc_scanned", after.data_gc_scanned - before.data_gc_scanned);
  field("data_gc_retired", after.data_gc_retired - before.data_gc_retired);
  field("pending_unlinks", after.pending_unlinks);
  field("data_gc_read_bytes", after.data_gc_read_bytes - before.data_gc_read_bytes);
  field("data_gc_skipped", after.data_gc_skipped - before.data_gc_skipped);
  field("data_gc_pending", after.data_gc_pending);
  field("data_gc_catalog_scans", after.data_gc_catalog_scans - before.data_gc_catalog_scans);
  return out;
}
}  // namespace neofs::sdk::bench
