#include "sdk/core/blob_read_planner.h"

#include <cassert>
#include <vector>

#include "sdk/core/blob_read_activity.h"

namespace kytestore::tests::blob_read_planner {
using blob::BlobReadPlanner;
static size_t Check(ReplicaType type, EcLayout ec, uint64_t start, size_t length, uint64_t prefix,
                    BlobReadPlanner::Policy policy) {
  size_t consumed = 0, calls = 0;
  while (consumed < length) {
    const uint64_t at = start + consumed;
    auto window = BlobReadPlanner::Next(type, ec, at, length - consumed, prefix, UINT64_MAX, policy);
    assert(window.length && window.length <= length - consumed && window.workers && window.workers <= window.columns);
    assert(window.workers <= policy.parallelism && (at >= prefix || at + window.length <= prefix));
    std::vector<char> covered(window.length);
    for (size_t col = 0; col < window.columns; ++col) {
      size_t segments = 0, bytes = 0, unit = 0;
      uint64_t end = 0;
      window.Segments(col, [&](size_t pos, size_t n) {
        assert(n && pos < window.length && n <= window.length - pos);
        if (window.packet) {
          const uint64_t local = at + pos;
          const size_t slot = local % window.stripe / window.packet;
          const uint64_t offset = local / window.stripe * window.packet + local % window.packet;
          assert(!segments || (slot == unit && offset == end));
          assert(n <= window.packet - local % window.packet);
          unit = slot;
          end = offset + n;
        }
        for (size_t i = pos; i < pos + n; ++i) assert(++covered[i] == 1);
        ++segments;
        bytes += n;
      });
      assert(segments && segments <= BlobReadPlanner::kMaxSegments && bytes <= KYTESTORE_IO_HARD_LIMIT);
      if (window.packet) assert(bytes <= std::max(window.packet, policy.unit_bytes));
    }
    assert(std::all_of(covered.begin(), covered.end(), [](char c) { return c == 1; }));
    calls += window.columns;
    consumed += window.length;
  }
  return calls;
}

static void CheckSparseWindows() {
  using Part = BlobReadPlanner::Fragment;
  const Part base{0, 1, 5, 8, 0, 0, false};
  Part next{0, 1, 14, 8, 1, 0, false};
  auto can = [&](size_t n, size_t bytes) { return BlobReadPlanner::CanGather(base, 8, next, n, bytes, 64, 1U << 20); };
  assert(can(64, 1U << 20) && !can(65, 16) && !can(2, (1U << 20) + 1));
  next.offset = 13;
  assert(!can(2, 16));
  next.offset = 4;
  assert(!can(2, 16));
  next.offset = 14;
  next.group = 1;
  assert(!can(2, 16));
  next.group = 0;
  next.slot = 2;
  assert(!can(2, 16));
  next.slot = 1;
  next.tail = true;
  assert(!can(2, 16));
  std::array<Part, 8> parts{{{1, 0, 0, 8, 0, 0, false},
                             {0, 1, 16, 8, 1, 0, false},
                             {0, 1, 8, 4, 2, 0, false},
                             {0, 1, 0, 8, 3, 0, false},
                             {0, 1, 24, 4, 4, 0, true},
                             {0, 1, 16, 8, 5, 0, false},
                             {0, 2, 24, 8, 6, 0, false},
                             {0, 1, 12, 2, 7, 0, false}}};
  BlobReadPlanner::Order(parts);
  size_t bytes = 0;
  bool overlaps = false;
  assert(BlobReadPlanner::Contiguous(parts, 64, bytes, overlaps) == 3 && bytes == 14 && parts[0].range == 3);
  assert(BlobReadPlanner::Contiguous(parts, 12, bytes, overlaps) == 2 && bytes == 12);
  assert(!overlaps);
  assert(BlobReadPlanner::Contiguous(std::span(parts).subspan(3), 4, bytes, overlaps) == 2 && bytes == 8 && overlaps);
  for (size_t i = 4; i < parts.size(); ++i)
    assert(BlobReadPlanner::Contiguous(std::span(parts).subspan(i), 64, bytes, overlaps) == 1);
  const std::array<Part, 5> nested{{{0, 0, 100, 8, 0, 0, false},
                                    {0, 0, 101, 2, 1, 0, false},
                                    {0, 0, 102, 7, 2, 0, false},
                                    {0, 0, 108, 3, 3, 0, false},
                                    {0, 0, 112, 2, 4, 0, false}}};
  assert(BlobReadPlanner::Contiguous(nested, 11, bytes, overlaps) == 4 && overlaps && bytes == 11);
  assert(BlobReadPlanner::Contiguous(nested, 8, bytes, overlaps) == 2 && overlaps && bytes == 8);
  std::array<Part, BlobReadPlanner::kMaxSegments + 1> many{};
  for (size_t i = 0; i < many.size(); ++i) {
    many[i].offset = i;
    many[i].length = 1;
  }
  assert(BlobReadPlanner::Contiguous(many, 1024, bytes, overlaps) == BlobReadPlanner::kMaxSegments &&
         bytes == BlobReadPlanner::kMaxSegments);
  // Adjacent offsets on opposite sides of the same UAW group's proof boundary require separate reads.
  many[1].tail = true;
  assert(BlobReadPlanner::Contiguous(many, 1024, bytes, overlaps) == 1 && bytes == 1);
}

// A scan may rotate its first source only within the committed mask.
static void BulkReplicas() {
  using kyte::protocol::ReadSources;
  static_assert(!BlobReadPlanner::SpreadReplica(1, 65535));
  static_assert(BlobReadPlanner::SpreadReplica(1, 65536));
  static_assert(BlobReadPlanner::SpreadReplica(2, 4096));
  const uint64_t mask = ReadSources::Bit(0) | ReadSources::Bit(7) | ReadSources::Bit(63);
  uint64_t seen = 0;
  for (uint64_t i = 0; i < 128; ++i) {
    const auto offset = i << 20;
    const auto slot = BlobReadPlanner::BulkReplica(mask, 37, 4, offset);
    assert(slot == BlobReadPlanner::BulkReplica(mask, 37, 4, offset));
    const auto chosen = ReadSources::Bit(slot);
    assert(mask & chosen);
    seen |= chosen;
    const auto remaining = mask & ~chosen;
    assert(remaining & ReadSources::Bit(BlobReadPlanner::BulkReplica(remaining, 37, 4, offset)));
  }
  assert(seen == mask);
  assert(BlobReadPlanner::BulkReplica(0, 37, 4, 0) == 64);
  assert(BlobReadPlanner::BulkReplica(ReadSources::Bit(63), UINT64_MAX, 0, 0) == 63);
}

int Entry(int, char**) {
  BulkReplicas();
  CheckSparseWindows();
  static_assert(BlobReadPlanner::SourceBudget(300, true, false) == 150);
  static_assert(BlobReadPlanner::SourceBudget(150, true, true) == 75);
  static_assert(BlobReadPlanner::SourceBudget(75, false, false) == 57);
  static_assert(BlobReadPlanner::SourceBudget(75, false, true) == 75);
  static_assert(BlobReadPlanner::SourceBudget(0, false, false) == 0);
  blob::BlobReadActivity activity, other_sdk;
  {
    blob::BlobReadActivity::Scan first(activity, 41, true), replica(activity, 41, false);
    {
      blob::BlobReadActivity::Scan second(activity, 41, true), independent(other_sdk, 41, true);
      assert(first.Count() == 2 && second.Count() == 2 && independent.Count() == 1 && replica.Count() == 1);
    }
    assert(first.Count() == 1);
  }
  constexpr size_t kib = 1024;
  // The cluster contract reads sixteen stripes through a single network slot.
  assert(Check(ReplicaType::EcAw, {4, 2, 16384}, 17, 256 * kib - 36, UINT64_MAX, {256 * kib, 1}) == 4);
  constexpr EcLayout ec{8, 3, 512 * kib};
  for (auto type : {ReplicaType::EcAw, ReplicaType::EcUaw}) {
    assert(Check(type, ec, 0, 4 * kib, UINT64_MAX, {}) == 1);
    assert(Check(type, ec, 0, 128 * kib, UINT64_MAX, {}) == 2);
    assert(Check(type, ec, 0, 1024 * kib, UINT64_MAX, {}) == 8);
    assert(Check(type, ec, 0, 2048 * kib, UINT64_MAX, {}) == 8);
    assert(Check(type, ec, 0, 4096 * kib, UINT64_MAX, {}) == 16);
    assert(Check(type, ec, 0, 1024 * kib, UINT64_MAX, {64 * kib, 1}) == 16);
    auto tiny = BlobReadPlanner::Next(type, ec, 64 * kib - 2, 4, UINT64_MAX, UINT64_MAX, {});
    assert(tiny.columns == 2 && tiny.workers == 1);
    const auto wrapped =
        BlobReadPlanner::Next(type, ec, 7 * 64 * kib, 3 * 64 * kib, UINT64_MAX, (1U << 7) | (1U << 1) | (1U << 8), {});
    assert(wrapped.columns == 3 && wrapped.workers == 2);
  }
  assert(Check(ReplicaType::Replica, {}, 17, 1024 * kib, UINT64_MAX, {}) == 1);
  assert(!BlobReadPlanner::Next(ReplicaType::Replica, {}, 0, 0, UINT64_MAX, UINT64_MAX, {}).columns);
  constexpr EcLayout wide{2, 1, 16U << 20};
  const auto packet = BlobReadPlanner::Next(ReplicaType::EcAw, wide, 0, 16U << 20, UINT64_MAX, 3, {});
  assert(packet.packet == (8U << 20) && packet.length == wide.stripe_size_bytes && packet.workers == 1);
  auto medium = BlobReadPlanner::Next(ReplicaType::EcAw, ec, 0, 1024 * kib, UINT64_MAX, UINT64_MAX, {});
  assert(medium.workers == 4);
  auto bulk = BlobReadPlanner::Next(ReplicaType::EcAw, ec, 0, 2048 * kib, UINT64_MAX, UINT64_MAX, {});
  assert(bulk.workers == 2);
  const auto shared = BlobReadPlanner::Next(ReplicaType::EcAw, ec, 17, 2048 * kib, UINT64_MAX, UINT64_MAX, {}, 3);
  assert(shared.workers == 1 && shared.columns == 1 && shared.length == 64 * kib - 17);
  const auto shared_tail = BlobReadPlanner::Next(ReplicaType::EcUaw, ec, 19, 2048 * kib, 37, UINT64_MAX, {}, 2);
  assert(shared_tail.length == 18 && shared_tail.workers == 1);
  auto count_only =
      BlobReadPlanner::Next(ReplicaType::EcAw, ec, 0, 2048 * kib, UINT64_MAX, UINT64_MAX, {256 * kib, 8, SIZE_MAX});
  assert(count_only.workers == 8);
  const auto hard = BlobReadPlanner::Next(ReplicaType::EcAw, wide, 0, 256U << 20, UINT64_MAX, 3, {SIZE_MAX, 4});
  size_t bytes = 0;
  hard.Segments(0, [&](size_t, size_t n) { bytes += n; });
  assert(bytes == KYTESTORE_CHUNK_IO_LIMIT);
  const auto high_slot =
      BlobReadPlanner::Next(ReplicaType::EcAw, {63, 1, 63}, 62, 3, UINT64_MAX, (UINT64_C(1) << 62) | 1, {});
  assert(high_slot.columns == 3 && high_slot.workers == 2);
  // Non-power-of-two packets, clipped first/last packets, UAW proof cuts and more stripes than fit in one iovec list.
  for (auto layout : {EcLayout{2, 1, 2}, EcLayout{5, 2, 85}, EcLayout{11, 3, 11 * 257}}) {
    const uint64_t base = (uint64_t{1} << 30) * layout.stripe_size_bytes;
    for (size_t offset = 0; offset < 37; ++offset)
      for (size_t n : {1, 7, 16, 39, 513, 5699})
        Check(ReplicaType::EcUaw, layout, base + offset, n, base + 2 * layout.stripe_size_bytes, {71, 3});
  }
  return 0;
}
}  // namespace kytestore::tests::blob_read_planner
