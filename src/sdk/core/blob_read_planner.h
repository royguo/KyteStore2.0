#pragma once

#include <algorithm>
#include <array>
#include <bit>
#include <cstddef>
#include <span>
#include <tuple>

#include "common/splitmix64.h"
#include "kytestore/c/blob.h"
#include "kytestore/c/io_limits.h"
#include "kytestore/replica_type.h"
#include "protocol/read_sources.h"

namespace kytestore::blob {
// Pure range arithmetic over one adopted group. A column is one contiguous on-wire unit range, even when its
// destination is scattered across stripes in the caller's buffer.
class BlobReadPlanner {
 public:
  // Validate every borrowed interval before queue admission or touching any output. Only destinations must be
  // disjoint. Sorting their addresses leaves the descriptors and the caller's error ordering intact.
  static kytestore_blob_status_t ValidateRanges(const kytestore_blob_read_range_t* ranges, size_t count,
                                                size_t& bytes) {
    bytes = 0;
    if (count > KYTESTORE_BLOB_MAX_READ_RANGES) return {KYTESTORE_REQUEST_TOO_LARGE, 0};
    if (!count) return {};
    const auto descriptors = reinterpret_cast<uintptr_t>(ranges);
    if (!ranges || count * sizeof(*ranges) > UINTPTR_MAX - descriptors) return {KYTESTORE_INVALID_ARGUMENT, 0};
    const auto end = descriptors + count * sizeof(*ranges);
    std::array<std::pair<uintptr_t, uintptr_t>, KYTESTORE_BLOB_MAX_READ_RANGES> destinations;
    size_t used = 0;
    for (const auto& range : std::span(ranges, count)) {
      if (range.length > KYTESTORE_IO_HARD_LIMIT - bytes) return {KYTESTORE_REQUEST_TOO_LARGE, 0};
      if (range.length > UINT64_MAX - range.offset) return {KYTESTORE_OFFSET_OVERFLOW, 0};
      if (!range.length) continue;
      const auto at = reinterpret_cast<uintptr_t>(range.buffer);
      if (!at || range.length > UINTPTR_MAX - at) return {KYTESTORE_INVALID_ARGUMENT, 0};
      const auto limit = at + range.length;
      if (at < end && descriptors < limit) return {KYTESTORE_INVALID_ARGUMENT, 0};
      destinations[used++] = {at, limit};
      bytes += range.length;
    }
    if (used > 1) {
      std::sort(destinations.begin(), destinations.begin() + used);
      for (size_t i = 1; i < used; ++i)
        if (destinations[i].first < destinations[i - 1].second) return {KYTESTORE_INVALID_ARGUMENT, 0};
    }
    return {};
  }

  // A single warm connection otherwise wins every large read in a
  // replicated scan. Vary its first choice by immutable physical range,
  // with no cursor shared by the workers. Small IO retains disk affinity.
  static constexpr bool SpreadReplica(size_t groups, size_t bytes) { return groups > 1 || bytes >= (64u << 10); }
  static constexpr unsigned BulkReplica(uint64_t eligible, uint64_t affinity, uint64_t group, uint64_t offset) {
    return kyte::protocol::ReadSources::Select(eligible, SplitMix64::Mix(affinity ^ group ^ offset));
  }

  // Reserve time for another source. On the last source only a pending map refresh needs a reserve.
  static constexpr uint64_t SourceBudget(uint64_t remaining, bool alternatives, bool refreshed) noexcept {
    return alternatives ? remaining / 2 : remaining - (refreshed ? 0 : remaining / 4);
  }

  static constexpr size_t kMaxSegments = 64;
  struct Policy {
    size_t unit_bytes = 256U << 10;      // Target bytes per EC unit RPC. A single larger packet stays intact.
    size_t parallelism = 4;              // Maximum concurrent physical reads across the entire PRead.
    size_t parallel_bytes = 512U << 10;  // Target concurrent direct payload bytes; one intact packet always fits.
  };
  static const Policy kDefaults;
  // A nonempty window with no eligible direct units still needs one worker to route the missing bytes to recovery.
  static size_t Workers(size_t independent, size_t largest, const Policy& policy) noexcept {
    return std::max<size_t>(1, std::min({independent, policy.parallelism, policy.parallel_bytes / largest}));
  }
  // An adopted group index binds the disk, Chunk UID, geometry and proof. Each fragment belongs to a single
  // packet and destination. Its logical position within that destination survives physical reordering.
  struct Fragment {
    size_t group;           // Index of the group in this planning window.
    size_t slot;            // Physical unit index within that group.
    uint64_t offset;        // First byte in that physical unit.
    size_t length;          // Exact requested physical bytes.
    size_t range;           // Original caller descriptor index.
    size_t output;          // Byte position within that descriptor's buffer.
    bool tail;              // True for the UAW region beyond the formal parity prefix.
    bool verified = false;  // This fragment completed a verified direct or reconstructed read.
  };
  static bool CanGather(const Fragment& previous, size_t bytes, const Fragment& next, size_t segments, size_t payload,
                        size_t max_segments, size_t max_bytes) noexcept {
    return previous.group == next.group && previous.slot == next.slot && previous.tail == next.tail &&
           next.offset > previous.offset && next.offset - previous.offset > bytes && segments <= max_segments &&
           payload <= max_bytes;
  }
  static void Order(std::span<Fragment> parts) {
    auto key = [](const Fragment& p) { return std::tie(p.group, p.tail, p.slot, p.offset, p.range, p.output); };
    std::sort(parts.begin(), parts.end(), [&](const Fragment& a, const Fragment& b) { return key(a) < key(b); });
  }
  // Return the contiguous source union within one unit and proof. A fully covered request costs no wire bytes,
  // including when the first packet is larger than the target. The caller has already sorted the fragments.
  static size_t Contiguous(std::span<const Fragment> parts, size_t target, size_t& bytes, bool& overlaps) {
    const auto& first = parts.front();
    bytes = first.length;
    overlaps = false;
    size_t count = 1;
    while (count < std::min(parts.size(), kMaxSegments)) {
      const auto& next = parts[count];
      if (next.group != first.group || next.slot != first.slot || next.tail != first.tail ||
          next.offset - first.offset > bytes)
        break;
      const size_t covered = std::min<size_t>(next.length, bytes - (next.offset - first.offset));
      const size_t extra = next.length - covered;
      if (extra && (bytes >= target || extra > target - bytes)) break;
      overlaps |= covered != 0;
      bytes += extra;
      ++count;
    }
    return count;
  }
  struct Window {
    uint64_t start;  // First requested group-relative logical byte.
    size_t length;   // Logical bytes covered before the next group, proof or resource boundary.
    size_t stripe;   // Logical bytes across all data columns; zero for replication.
    size_t packet;   // Bytes per data column in one stripe; zero for replication.
    size_t columns;  // Number of distinct requested data columns, in first-touch order.
    size_t workers;  // Concurrent direct reads within the caller's available slots.

    // Call visit(output offset, length) once for each ordered segment of the same physical unit.
    template <class Visit>
    void Segments(size_t column, Visit&& visit) const {
      if (!packet) {
        visit(0, length);
        return;
      }
      size_t skip = column ? 0 : start % packet;
      size_t at = column ? column * packet - start % packet : 0;
      while (at < length) {
        visit(at, std::min(length - at, packet - skip));
        at += stripe - skip;
        skip = 0;
      }
    }
  };

  // The caller supplies validated geometry and the bytes remaining inside this group. The UAW parity prefix
  // is group-relative; UINT64_MAX means there is no change of protection in this range. Bit i of eligible_slots
  // admits placement slot i. group_scans includes the caller and estimates other scans through the same CS lanes.
  static Window Next(ReplicaType type, EcLayout ec, uint64_t start, size_t available, uint64_t parity_prefix,
                     uint64_t eligible_slots, const Policy& policy, size_t group_scans = 1) noexcept {
    if (!available) return {start, 0, 0, 0, 0, 0};
    if (type == ReplicaType::Replica) return {start, std::min<size_t>(available, KYTESTORE_CHUNK_IO_LIMIT), 0, 0, 1, 1};
    const size_t stripe = ec.stripe_size_bytes, packet = stripe / ec.data_units;
    if (start < parity_prefix) available = std::min<uint64_t>(available, parity_prefix - start);
    // Other handles already supply independent I/O. Leave each lane available between natural packets so
    // a small request can pass a bulk scan. Re-evaluate after this completion in case the other scan finished.
    if (group_scans > 1) return {start, std::min(available, packet - start % packet), stripe, packet, 1, 1};
    const size_t target = std::min<size_t>(policy.unit_bytes, KYTESTORE_CHUNK_IO_LIMIT);
    const size_t stripes = std::clamp(target / packet, size_t{1}, kMaxSegments);
    const size_t length = std::min(available, stripes * stripe - start % stripe);
    const size_t columns = std::min<size_t>(ec.data_units, 1 + (start % packet + length - 1) / packet);
    // A tiny boundary crossing still needs two exact reads. Avoid posting workers to handle only a few bytes.
    size_t direct = columns;
    const auto data_mask = kyte::protocol::ReadSources::Mask(ec.data_units);
    if ((eligible_slots & data_mask) != data_mask) {
      const size_t first = start % stripe / packet;
      const size_t before_wrap = std::min(columns, ec.data_units - first);
      const auto targets = (kyte::protocol::ReadSources::Mask(before_wrap) << first) |
                           kyte::protocol::ReadSources::Mask(columns - before_wrap);
      direct = std::popcount(targets & eligible_slots);
    }
    // One column receives a packet for each complete stripe and at most one packet's worth from the remainder.
    // Size the window by that upper bound so bulk reads leave service time for small reads on the same disks.
    const size_t largest = length / stripe * packet + std::min(length % stripe, packet);
    const size_t workers = length < std::min(packet, policy.unit_bytes) ? 1 : Workers(direct, largest, policy);
    return {start, length, stripe, packet, columns, workers};
  }
};
}  // namespace kytestore::blob
