#pragma once

#include <string>

#include "model.h"
#include "space/usage.h"

namespace neofs::gc {
// Keep the units and the scope of each gauge explicit. Neither checkpoint
// retirement nor an acknowledged unlink measures physical disk release.
inline std::string Report(uint16_t ns, uint16_t shard, const Stats& s) {
  const auto usage = s.ReachableUsage();
  std::string text = "NeoFS gc";
  auto field = [&](const char* key, uint64_t value) {
    text += ' ';
    text += key;
    text += '=';
    text += std::to_string(value);
  };
  field("namespace", ns);
  field("shard", shard);
  field("reachable_logical_bytes", usage.logical_bytes);
  field("estimated_physical_bytes", usage.physical_bytes);
  field("meta_blobs", s.segments);
  field("meta_bytes", s.storage_bytes);
  field("meta_live_bytes", s.live_bytes);
  field("meta_physical_bytes", s.meta_physical_bytes);
  field("data_blobs", s.data_segments);
  field("data_ready", s.data_ready);
  field("data_unpublished", s.data_unpublished);
  field("data_writing", s.data_writing);
  field("data_bytes", s.data_storage_bytes);
  field("data_live_bytes", s.data_live_bytes);
  field("data_physical_bytes", s.data_physical_bytes);
  field("data_obsolete_bytes", s.ObsoleteDataBytes());
  field("pending_unlinks", s.pending_unlinks);
  field("pending_blobs", s.data_gc_pending);
  field("pending_bytes", s.data_gc_pending_bytes);
  field("backlog_bytes", space::Add(s.ObsoleteDataBytes(), s.data_gc_pending_bytes));
  field("meta_collections_total", s.collections);
  field("meta_reclaimed_bytes_total", s.reclaimed_bytes);
  field("data_steps_total", s.data_gc_steps);
  field("data_errors_total", s.data_gc_errors);
  field("data_stage_us_total", s.data_gc_us);
  field("data_catalog_scans_total", s.data_gc_catalog_scans);
  field("data_scanned_bytes_total", s.data_gc_scanned);
  field("data_read_bytes_total", s.data_gc_read_bytes);
  field("data_skipped_bytes_total", s.data_gc_skipped);
  field("data_copied_bytes_total", s.data_gc_bytes);
  field("data_retired_blobs_total", s.data_gc_retired);
  field("data_retired_bytes_total", s.data_gc_retired_bytes);
  field("sweep_unlinks_total", s.gc_sweep_unlinks);
  field("sweep_errors_total", s.gc_sweep_errors);
  return text;
}
}  // namespace neofs::gc
