#include "blob_io.h"
#ifdef KYTE_BLOB_DATA_CLIENT

namespace kytestore::blob {
using kyte::meta::ReadMapInfo;
using kyte::meta::ReadSlice;
using kyte::protocol::ReadSources;
constinit const BlobReadPlanner::Policy BlobReadPlanner::kDefaults{};

const char* BlobIo::VerifiedRead::Row(EcLayout ec, size_t row, uint64_t unit_offset, size_t bytes) const {
  if (!fragments.empty()) {
    for (const auto& part : fragments) {
      if (!part.verified || part.group != group || part.slot != row || part.tail || unit_offset < part.offset) continue;
      const auto skip = unit_offset - part.offset;
      if (skip <= part.length && bytes <= part.length - skip)
        return static_cast<const char*>(ranges[part.range].buffer) + part.output + skip;
    }
    return nullptr;
  }
  if (!(columns & ReadSources::Bit(row))) return nullptr;
  const size_t packet = ec.stripe_size_bytes / ec.data_units;
  const auto local = unit_offset / packet * ec.stripe_size_bytes + row * packet + unit_offset % packet;
  if (bytes > packet - unit_offset % packet || local < start || local - start > length ||
      bytes > length - (local - start))
    return nullptr;
  return data + (local - start);
}

Status BlobIo::ReadColumns(ReadAttempt& parent, const ReadSlice& group, const BlobReadPlanner::Window& window,
                           ReplicaType type, EcLayout ec, size_t slots, char* out) {
  // Each column has one writer and disjoint destinations. Workers pull the next column as soon as a direct read
  // completes. Join them all before interpreting CRC results, decoding into those buffers or refreshing the map.
  std::array<ReadAttempt, ReadMapInfo::kMaxSlots> attempts;
  std::array<kytestore_status_t, ReadMapInfo::kMaxSlots> errors{};
  for (size_t i = 0; i < window.workers; ++i) attempts[i].Fork(parent);
  std::atomic<size_t> next{window.workers};
  auto result = BlobExecutor::Parallel(runtime_, window.workers, [&](size_t worker) -> Status {
    auto& attempt = attempts[worker];
    for (size_t job = worker; job < window.columns; job = next.fetch_add(1, std::memory_order_relaxed)) {
      if (BlobDeadline::Current().Expired()) return {KYTESTORE_DEADLINE_EXCEEDED, {}};
      std::array<iovec, BlobReadPlanner::kMaxSegments> buffers;
      size_t count = 0, bytes = 0;
      ReadSlice slice = group;
      window.Segments(job, [&](size_t at, size_t n) {
        if (!count) slice.slot = slice.Position(ec, window.start + at, n);
        buffers[count++] = {out + at, n};
        bytes += n;
      });
      slice.length = bytes;
      if (!(attempt.Eligible(slice, slots, ec) & ReadSources::Bit(slice.slot))) {
        errors[slice.slot] = KYTESTORE_UNAVAILABLE;
        continue;
      }
      const auto source = slice.Source(slice.slot);
      bool cooling = false;
      const auto deadline = BlobDeadline::Current();
      BlobDeadline direct(deadline.Capped(deadline.Remaining() / 2));
      auto s = disks_.Read(id_, source, slice.offset, {buffers.data(), count}, bytes, false, cooling,
                           attempt.slots.get(), false, CacheRevision(attempt.view, slice, slice.offset, bytes));
      if (s.ok()) {
        runtime_->metrics.Served(BlobMetrics::Direct);
      } else {
        if (!ReadSources::SourceFailure(s.code) || s.cause_code == KYTESTORE_BUSY) return s;
        errors[slice.slot] = s.code;
        attempt.Observe(source, slice.offset, bytes, s, cooling);
      }
    }
    return {};
  });
  for (size_t i = 0; i < window.workers; ++i) parent.Merge(attempts[i]);
  if (!result.ok()) return result;

  // No failed RPC contributes even a partial byte. Keep successful columns in place and route only the holes
  // through the existing replica/EC/UAW recovery rules. A short first/last packet contributes only its overlap.
  VerifiedRead verified{out, window.start, window.length, 0};
  uint64_t missing = 0;
  for (size_t i = 0; i < window.columns; ++i) {
    const size_t slot = (window.start / window.packet + i) % ec.data_units;
    if (errors[slot])
      missing |= ReadSources::Bit(i);
    else
      verified.columns |= ReadSources::Bit(slot);
  }
  while (missing) {
    const size_t job = std::countr_zero(missing);
    missing &= missing - 1;
    ReadSlice slice = group;
    window.Segments(job, [&](size_t at, size_t n) {
      if (!result.ok()) return;
      const uint64_t local = window.start + at;
      slice.slot = slice.Position(ec, local, n);
      result = ReadExtent(parent, slice, type, ec, slots, local, out + at, &verified);
    });
    if (!result.ok()) {
      if (ReadSources::Stale(errors[slice.slot])) parent.refresh_reason = BlobMetrics::StaleSource;
      if (result.code == KYTESTORE_UNAVAILABLE && errors[slice.slot] != KYTESTORE_UNAVAILABLE) {
        result.cause_code = errors[slice.slot];
      }
      return result;
    }
    verified.columns |= ReadSources::Bit(slice.slot);
  }
  return {};
}
}  // namespace kytestore::blob
#endif
