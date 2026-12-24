// Standalone deterministic policy tests. No SDK library, journal or service.
#include "check.h"
#include "gc/policy.h"
#include "gc/report.h"
#include "gc/sweep.h"
#include "gc/window.h"

namespace neofs::test {
static void DataSelection() {
  using namespace gc;
  constexpr SegmentId a{1, 1}, b{1, 2};
  DataWindow w;
  DataWindow sparse;
  Consider(sparse, {a, 100, 95, true}, {}, false, 0);
  CHECK(sparse.Victim() == a && sparse.candidate.discard);
  Consider(w, {a, 100, 76}, {}, false, 0);
  CHECK(!w.Victim().low && !w.More());
  Consider(w, {a, 100, 75}, {}, false, 0);
  CHECK(w.Victim() == a && !w.More());
  Consider(w, {b, 200, 100}, {}, false, 0);
  CHECK(w.Victim() == b && w.More());
  // Equal proportions preserve input order. Both products exceed 64 bits.
  DataWindow large;
  constexpr uint64_t cap = 128ull << 30;
  Consider(large, {a, cap, cap / 2}, {}, false, 0);
  Consider(large, {b, cap / 2, cap / 4}, {}, false, 0);
  CHECK(large.Victim() == a);
  Consider(large, {b, cap - 1, cap / 2 - 1}, {}, false, 0);
  CHECK(large.Victim() == b);
  for (unsigned i = 0; i < kMaxDead + 3; ++i) Consider(w, {{1, i + 3}, 4096, 0}, {}, false, 0);
  CHECK(w.Full() && w.More() && w.count == kMaxDead && !w.Victim().low && w.dead.back().id.low == kMaxDead + 2);
  DataWindow forced;
  Consider(forced, {a, 100, 100}, a, true, 0);
  CHECK(!forced.Victim().low);
  Consider(forced, {a, 100, 99}, a, true, 0);
  CHECK(forced.Victim() == a);
}

// Compare the streaming planner with exhaustive choices on two small
// segments. Include odd lengths, exact ties, fully live and fully dead
// records. The reference counts reclaimed bytes per byte copied.
static void SelectionModel() {
  using namespace gc;
  for (bool force : {false, true}) {
    for (unsigned a = 1; a <= 16; ++a)
      for (unsigned b = 1; b <= 16; ++b)
        for (unsigned i = 0; i <= a; ++i)
          for (unsigned j = 0; j <= b; ++j) {
            const std::array<DataSegment, 2> rows{{{{1, 1}, a, i}, {{1, 2}, b, j}}};
            DataWindow plan;
            for (auto row : rows) Consider(plan, row, {}, force, 0);
            size_t dead = 0, partial = 0;
            SegmentId best{};
            double benefit = 0;
            for (auto row : rows) {
              if (!row.live) {
                CHECK(dead < plan.count && plan.dead[dead].id == row.id);
                ++dead;
              } else if (row.live < row.end && (force || 4 * (row.end - row.live) >= row.end)) {
                ++partial;
                double ratio = double(row.end - row.live) / row.live;
                if (ratio > benefit) {
                  best = row.id;
                  benefit = ratio;
                }
              }
            }
            CHECK(plan.count == dead && plan.Victim() == (dead ? SegmentId{} : best));
            CHECK(plan.More() == (partial > (dead ? 0u : 1u)));
          }
  }
}

static void GrowingWriter() {
  constexpr SegmentId a{2, 1};
  gc::Observation observed;
  auto turn = [&](uint64_t end, uint64_t ms, bool force = false) {
    gc::DataWindow w;
    w.writer = observed;
    gc::Consider(w, {a, end, end / 2}, a, force, ms);
    observed = w.writer;
    CHECK(!w.More());
    CHECK(w.deferred != bool(w.Victim().low));
    return w.deferred;
  };
  CHECK(!turn(kMaxRangeBytes - 1, 100));
  CHECK(turn(kMaxRangeBytes, 100));
  CHECK(turn(kMaxRangeBytes, 3099));
  CHECK(turn(kMaxRangeBytes + 1, 3100));
  CHECK(!turn(kMaxRangeBytes + 1, 6100));
  CHECK(turn(kMaxRangeBytes + 2, 6200));
  CHECK(!turn(kMaxRangeBytes + 2, 6100));
  CHECK(!turn(kMaxRangeBytes + 3, 6200, true));
}

static void Metadata() {
  using namespace gc;
  CHECK(Rotate(64u << 20, kCopyBudget, kPageBudget));
  CHECK(!Rotate((64u << 20) - 1, 0, 0));
  CHECK(!Rotate(64u << 20, kCopyBudget + 1, 0));
  CHECK(!Rotate(64u << 20, 0, kPageBudget + 1));
  constexpr SegmentId a{1, 1}, b{1, 2}, c{1, 3};
  std::map<SegmentId, MetaSegment> sources{{a, {10, 800, 1, 100}}, {b, {50, 300, 1, 200}}, {c, {20, 500, 1, 100}}};
  auto fits = [](uint64_t n) { return n <= 1000; };
  auto plan = Retain(sources, 700, 3, false, fits);
  CHECK(plan.keep.size() == 2 && !plan.keep.contains(b) && !plan.sparse);
  CHECK(Retain(sources, 701, 3, false, fits).keep.empty());
  CHECK(Retain(sources, 701, 3, true, fits).keep.size() == 3);
  sources[a] = {kMinSavings, kCopyBudget, kPageBudget, 8 * kMinSavings};
  sources[b] = {1, 10, 1, kMinSavings + 1};
  sources[c] = {1, 12, kPageBudget + 1, 16 * kMinSavings};
  plan = Retain(sources, 1, 4, false, [](uint64_t) { return true; });
  CHECK(plan.sparse == 1 && !plan.keep.contains(a) && plan.keep.contains(b) && plan.keep.contains(c));
  plan = Retain(sources, 1, 4, false, fits);
  CHECK(plan.sparse == 1 && !plan.keep.contains(b) && plan.keep.contains(a));
}

static void Windows() {
  using namespace gc;
  Encoder e;
  RecordWindow window;
  auto append = [&](uint64_t file) {
    BackPointer{file << 16 | 3, 2, 4}.Append(e);
    e.bytes.append("test");
  };
  append(7);
  auto first = e.bytes.size();
  append(7);
  append(9);
  CHECK(ParseWindow(e.bytes, 3, window) && window.count == 3 && window.runs == 2);
  CHECK(!ParseWindow(e.bytes, 4, window));
  CHECK(!ParseWindow(std::string_view(e.bytes).substr(0, first - 1), 3, window));
  e.bytes.pop_back();
  CHECK(ParseWindow(e.bytes, 3, window) && window.count == 2 && window.runs == 1);
  e.bytes[first] ^= 1;
  CHECK(!ParseWindow(e.bytes, 3, window));
  e.bytes.clear();
  for (size_t i = 0; i < kMaxRecords + 1; ++i) append(i + 1);
  CHECK(ParseWindow(e.bytes, 3, window) && window.count == kMaxRecords && window.runs == kMaxRecords);
}
static void Ordering() {
  struct Key {
    Inode inode;      // Shard-local file identity.
    uint64_t index;   // Logical block number.
    uint64_t length;  // Bytes in the last block.
  };
  std::array<Key, 5> rows{{{3, 7, 1}, {2, 8, 1}, {1, 3, 1}, {2, 5, 1}, {2, 4, 1}}};
  gc::OrderRelocations(rows, Key{2, 3, kMaxFileBytes});
  CHECK(rows[0].index == 4 && rows[1].index == 5 && rows[2].inode == 1 && rows[3].index == 8 && rows[4].inode == 3);
  gc::OrderRelocations(rows, Key{2, 3, kMaxFileBytes - 1});
  CHECK(rows[0].inode == 1 && rows[1].index == 4);
}

static void PublicationAndSweep() {
  using namespace gc;
  CHECK(Publish(0, true, true) == Publication::Wait);
  CHECK(Publish(1, false, true) == Publication::Covered);
  CHECK(Publish(1, true, false) == Publication::Checkpoint);
  CHECK(Publish(15, false, false) == Publication::Wait);
  CHECK(Publish(16, false, false) == Publication::Checkpoint);
  const std::set<SegmentId> keep{{7, 2}};
  Sweep plan{"seg.", {7, 3}, 8, 5, keep};
  CHECK(!plan.CanUnlink({7, 3}, "seg.7.1"));
  CHECK(!plan.CanUnlink({7, 2}, "seg.7.1.data"));
  CHECK(!plan.CanUnlink({6, 1}, "seg.7.1"));
  CHECK(!plan.CanUnlink({7, (uint64_t{1} << KYTESTORE_BLOB_SEQUENCE_BITS) | 1}, "seg.7.1"));
  CHECK(plan.CanUnlink({7, 1}, "seg.7.999.data"));
  CHECK(plan.CanUnlink({7, 1}, "seg.8.4"));
  for (auto name : {"seg.9.1", "seg.8.5", "seg.8.6.data", "other.8.1", "seg.0.1", "seg.1.0", "seg.01.1", "seg.1.1.tmp",
                    "seg.1.2.data.data", "seg.8", "seg..1", "seg.18446744073709551616.2", "seg.1."})
    CHECK(!plan.CanUnlink({7, 1}, name));
}

static void Observability() {
  Stats stats;
  stats.storage_bytes = 100;
  stats.data_storage_bytes = 300;
  stats.data_live_bytes = 10;
  stats.meta_physical_bytes = 12288;
  stats.data_physical_bytes = 24576;
  stats.data_gc_pending_bytes = 200;
  stats.gc_sweep_errors = 1;
  const auto line = gc::Report(7, 3, stats);
  for (auto text : {"namespace=7 shard=3", "reachable_logical_bytes=400 ", "estimated_physical_bytes=36864 ",
                    "data_obsolete_bytes=290 ", "pending_bytes=200 ", "backlog_bytes=490 ", "sweep_errors_total=1"})
    CHECK(line.find(text) != line.npos);
}
}  // namespace neofs::test

int main() {
  using namespace neofs::test;
  DataSelection();
  SelectionModel();
  GrowingWriter();
  Metadata();
  Windows();
  Ordering();
  PublicationAndSweep();
  Observability();
}
