#pragma once

#include <algorithm>
#include <span>
#include <vector>

#include "codec.h"
#include "model.h"

namespace neofs::space {
using sdk::SpaceUsage;

// The same Peer transport and membership serve ordinary RPCs. Accounting
// frames have a separate signature and never enter the mutation FIFO.
inline constexpr std::string_view kQuery = "NSQ1";
inline constexpr std::string_view kReport = "NSR1";
inline constexpr std::string_view kAnswer = "NSA1";
inline constexpr size_t kBatch = 256;
struct Sample {
  uint16_t shard = 0;     // Logical owner slot for this absolute sample.
  uint64_t fence = 0;     // MS grant, increasing across handoff and restart.
  uint64_t sequence = 0;  // Strictly increasing within one grant.
  SpaceUsage usage;       // Just the per-shard gauges are sent.

  static Sample From(uint16_t id, uint64_t fence, uint64_t sequence, const Stats& s) {
    return {id,
            fence,
            sequence,
            {.user_bytes = s.user_bytes,
             .file_count = s.file_count,
             .directory_count = s.directory_count,
             .meta_bytes = s.storage_bytes,
             .data_bytes = s.data_storage_bytes,
             .meta_physical_bytes = s.meta_physical_bytes,
             .data_physical_bytes = s.data_physical_bytes,
             .obsolete_data_bytes = s.ObsoleteDataBytes(),
             .pending_gc_bytes = s.data_gc_pending_bytes}};
  }
};

inline uint64_t Add(uint64_t a, uint64_t b) { return a + std::min(UINT64_MAX - a, b); }
inline constexpr uint64_t SpaceUsage::*kFields[] = {
    &SpaceUsage::user_bytes,          &SpaceUsage::file_count,          &SpaceUsage::directory_count,
    &SpaceUsage::meta_bytes,          &SpaceUsage::data_bytes,          &SpaceUsage::meta_physical_bytes,
    &SpaceUsage::data_physical_bytes, &SpaceUsage::obsolete_data_bytes, &SpaceUsage::pending_gc_bytes};

inline std::string Query(uint64_t sequence) {
  Encoder e;
  e.bytes = kQuery;
  e.U64(sequence);
  return std::move(e.bytes);
}
inline std::string Report(std::span<const Sample> updates) {
  Encoder e;
  e.bytes = kReport;
  e.U16(updates.size());
  for (const auto& u : updates) {
    e.U16(u.shard);
    e.U64(u.fence);
    e.U64(u.sequence);
    for (auto field : kFields) e.U64(u.usage.*field);
  }
  return std::move(e.bytes);
}
inline bool ReadReport(std::string_view bytes, uint16_t count, std::vector<Sample>& samples) {
  Decoder d(bytes);
  if (d.Take(4) != kReport) return false;
  const auto n = d.U16();
  if (!n || n > kBatch || n > count) return false;
  samples.resize(n);
  for (size_t i = 0; i < n; ++i) {
    auto& s = samples[i];
    s.shard = d.U16();
    s.fence = d.U64();
    s.sequence = d.U64();
    for (auto field : kFields) s.usage.*field = d.U64();
    if (s.shard >= count || !s.fence || !s.sequence || (i && samples[i - 1].shard >= s.shard) ||
        s.usage.obsolete_data_bytes > s.usage.data_bytes)
      return false;
  }
  return d.Done();
}
inline std::string Answer(const SpaceUsage& usage) {
  Encoder e;
  e.bytes = kAnswer;
  for (auto field : kFields) e.U64(usage.*field);
  e.U64(usage.capacity_bytes);
  e.U64(usage.oldest_report_ms);
  e.U32(usage.stale_after_ms);
  e.U16(usage.total_shards);
  e.U16(usage.reported_shards);
  e.U16(usage.stale_shards);
  return std::move(e.bytes);
}
inline bool ReadAnswer(std::string_view bytes, const FilesystemInfo& fs, SpaceUsage& out) {
  Decoder d(bytes);
  if (d.Take(4) != kAnswer) return false;
  SpaceUsage u;
  for (auto field : kFields) u.*field = d.U64();
  u.capacity_bytes = d.U64();
  u.oldest_report_ms = d.U64();
  u.stale_after_ms = d.U32();
  u.total_shards = d.U16();
  u.reported_shards = d.U16();
  u.stale_shards = d.U16();
  if (!d.Done() || u.total_shards != fs.shard_count || u.capacity_bytes != fs.capacity_bytes ||
      u.reported_shards > u.total_shards || u.stale_shards > u.reported_shards || !u.stale_after_ms ||
      u.obsolete_data_bytes > u.data_bytes || (u.oldest_report_ms >= u.stale_after_ms) != (u.stale_shards != 0))
    return false;
  out = u;
  return true;
}
}  // namespace neofs::space
