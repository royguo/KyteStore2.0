#include <algorithm>
#include <array>
#include <atomic>
#include <barrier>
#include <cstdio>
#include <cstdlib>
#include <map>
#include <random>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include "components/admission.h"
#include "components/batch_index.h"
#include "components/batch_plan.h"
#include "components/block_map.h"
#include "components/common_prefix.h"
#include "components/deadline_queue.h"
#include "components/fanout.h"
#include "components/file_position.h"
#include "components/flat_map.h"
#include "components/interval_index.h"
#include "components/overlap.h"
#include "components/restart_block.h"
#include "components/retired_ranges.h"
#include "components/segmented_cache.h"
#include "components/shard_range.h"
#include "components/write_plan.h"

namespace neofs::components::test {
static void Check(bool ok, int line) {
  if (!ok) {
    std::fprintf(stderr, "component check failed at line %d\n", line);
    std::abort();
  }
}
#define VERIFY(condition) Check((condition), __LINE__)

static void Deadlines() {
  struct Item {
    size_t slot;  // Index maintained by the queue, even on non-root removal.
  };
  struct Position {
    size_t& operator()(Item* item) const { return item->slot; }
  };
  using Queue = DeadlineQueue<Item*, Position>;
  Queue q;
  std::array<Item, 257> items;
  std::map<Item*, Queue::Time> expected;
  for (auto& item : items) item.slot = Queue::kAbsent;
  std::mt19937 rng(991);
  // Repeated earlier/later updates, ties, cancellation and reinsertion.
  for (unsigned i = 0; i < 20000; ++i) {
    auto* item = &items[rng() % items.size()];
    if (i % 7 == 0 && !q.Empty()) item = q.First();
    if (rng() % 3 == 0) {
      q.Cancel(item);
      q.Cancel(item);
      expected.erase(item);
      VERIFY(item->slot == Queue::kAbsent);
    } else {
      auto time = Queue::Time{} + std::chrono::milliseconds(rng() % 83);
      q.Schedule(item, time);
      expected[item] = time;
    }
    VERIFY(q.Size() == expected.size());
    auto first = Queue::Time::max();
    for (const auto& [ref, time] : expected) {
      VERIFY(ref->slot < q.Size());
      first = std::min(first, time);
    }
    VERIFY(first == q.Next() && (q.Empty() || expected.at(q.First()) == first));
  }
  while (!q.Empty()) {
    auto* first = q.First();
    auto time = q.Next();
    q.Cancel(first);
    VERIFY(first->slot == Queue::kAbsent && time <= q.Next());
  }
  q.ReleaseIfEmpty();
  q.Schedule(&items.front(), {});
  VERIFY(q.Size() == 1 && q.First() == &items.front());
  q.Cancel(&items.front());
}
static void ConcurrentGroups() {
  Overlap<2> groups;
  {
    const auto first = groups.Track(0);
    VERIFY(!first.Shared());
    VERIFY(!groups.Track(1).Shared());
    VERIFY(!groups.Track(2).Shared());  // Same slot, unrelated key.
    std::thread another([&] {
      const auto shared = groups.Track(0);
      VERIFY(shared.Shared());
      VERIFY(!groups.Track(2).Shared());
    });
    another.join();
    VERIFY(groups.Track(0).Shared());
  }
  // A zero count frees the slot for another group, even on early return.
  const auto reused = groups.Track(2);
  VERIFY(!reused.Shared());
  VERIFY(groups.Track(2).Shared());
  VERIFY(!groups.Track(0).Shared());
}

static void FilePositions() {
  uint64_t pos = 17;
  VERIFY(!ShiftPosition(0, -1, pos) && pos == 17);
  VERIFY(!ShiftPosition(INT64_MAX, INT64_MIN, pos) && pos == 17);
  VERIFY(!ShiftPosition(INT64_MAX, 1, pos) && pos == 17);
  VERIFY(!ShiftPosition(UINT64_MAX, -1, pos) && pos == 17);
  VERIFY(ShiftPosition(0, INT64_MAX, pos) && pos == INT64_MAX);
  VERIFY(ShiftPosition(pos, -INT64_MAX, pos) && pos == 0);
  VERIFY(ShiftPosition(10, -3, pos) && pos == 7);
}

static void WritePlans() {
  std::string a(4, 'a'), b(8, 'b');
  uint64_t offset = 99;
  WritePlan plan(0, 4);
  VERIFY(plan.Add(12, a, offset) && offset == 12);
  VERIFY(plan.Add(std::nullopt, b, offset) && offset == 16);
  VERIFY(plan.Add(0, b, offset) && offset == 0);
  VERIFY(plan.Add(8, a, offset) && offset == 8);
  VERIFY(plan.Order() && plan.End() == 24 && plan.Slices().front().offset == 0);
  VERIFY(plan.Slices().back().offset == 16 && plan.Slices().back().bytes.data() == b.data());
  VERIFY(plan.Add(4, b, offset) && !plan.Order());
  WritePlan repeated(0, 4);
  VERIFY(repeated.Add(4, a, offset) && repeated.Add(0, a, offset));
  VERIFY(repeated.Add(4, std::string_view(b).substr(0, 4), offset));
  VERIFY(repeated.Order() && repeated.Slices().size() == 2 && repeated.End() == 8);
  VERIFY(repeated.Slices().back().bytes.data() == b.data());
  WritePlan append(0, 4);
  VERIFY(append.Add(std::nullopt, a, offset) && append.Add(0, a, offset) && !append.Order());
  WritePlan invalid(3, 4);
  VERIFY(!invalid.Add(std::nullopt, a, offset) && !invalid.Add(0, "", offset));
  VERIFY(!invalid.Add(0, "a", offset) && !invalid.Add(1, a, offset));
  VERIFY(!invalid.Add(UINT64_MAX - 3, a, offset) && !invalid.Add(INT64_MAX - 3, a, offset));
  VERIFY(invalid.End() == 3 && invalid.Slices().empty());
  VERIFY(!WritePlan(0, 0).Add(0, a, offset));
}

static void CallerProgress() {
  Fanout pool;
  std::barrier active(3);
  std::promise<void> release;
  auto wait = release.get_future().share();
  std::thread first([&] {
    pool.Run(2, 2, [&](size_t) {
      active.arrive_and_wait();
      wait.wait();
    });
  });
  active.arrive_and_wait();
  auto caller = std::this_thread::get_id();
  unsigned local = 0;
  unsigned reservations = 0;
  pool.Run(
      7, 2,
      [&](size_t i) {
        VERIFY(std::this_thread::get_id() == caller && i == local);
        ++local;
      },
      [&] {
        ++reservations;
        return true;
      });
  VERIFY(local == 7 && !reservations);
  release.set_value();
  first.join();
  std::array<std::atomic<unsigned>, 64> counts{};
  std::vector<std::thread> callers;
  for (unsigned i = 0; i < 12; i++)
    callers.emplace_back([&] {
      for (unsigned j = 0; j < 40; ++j) pool.Run(counts.size(), 4, [&](size_t n) { ++counts.at(n); });
    });
  for (auto& c : callers) c.join();
  for (auto& count : counts) VERIFY(count == 480);
  bool caught = false;
  try {
    pool.Run(6, 3, [](size_t i) {
      if (i == 2) throw std::runtime_error("interrupted");
    });
  } catch (const std::runtime_error&) {
    caught = true;
  }
  VERIFY(caught);
  pool.Run(1, 1, [&](size_t) { ++local; });
  VERIFY(local == 8);
}

static void Limits() {
  Admission admission(2, 100);
  VERIFY(!admission.Try(UINT64_MAX));
  {
    auto one = admission.Try(94);
    VERIFY(bool(one) && !admission.Try(7));
    auto two = admission.Try(6);
    VERIFY(bool(two) && !admission.Try(0));
  }
  VERIFY(bool(admission.Try(100)));
  {
    auto ticket = admission.Try(60);
    VERIFY(!ticket.TryGrow(UINT64_MAX) && ticket.TryGrow(40) && !ticket.TryGrow(1));
    VERIFY(!admission.Try(1) && !admission.Try(1).TryGrow(0));
  }
  VERIFY(bool(admission.Try(100)));
  // Match a 64 MiB SDK with 32 MiB reserved for in-flight work. A full
  // read window consumes 21 MiB, a second one must fail before dispatch.
  Admission shared(16, 32);
  std::atomic<unsigned> granted{0};
  std::barrier hold(8);
  std::vector<std::thread> threads;
  for (unsigned i = 0; i < 8; ++i)
    threads.emplace_back([&] {
      auto ticket = shared.Try(21);
      if (ticket) ++granted;
      hold.arrive_and_wait();
    });
  for (auto& t : threads) t.join();
  VERIFY(granted == 1 && bool(shared.Try(32)));
  Admission none(0, UINT64_MAX);
  VERIFY(!none.Try(0));
}

static void Batches() {
  std::mt19937 rng(37224);
  for (unsigned count : {0u, 1u, 63u, 64u, 65u, 128u, 4096u}) {
    for (unsigned groups : {1u, 4u, 64u, 1024u}) {
      BatchPlan<unsigned> plan;
      std::map<unsigned, std::vector<size_t>> expected;
      for (unsigned i = 0; i < count; ++i) {
        unsigned k = rng() % groups;
        plan.Add(k, i);
        expected[k].push_back(i);
      }
      VERIFY(plan.Split(0).empty());
      for (unsigned limit : {1u, 13u, 64u}) {
        auto parts = plan.Split(limit);
        size_t seen = 0;
        std::map<unsigned, std::vector<size_t>> actual;
        size_t round = 0;
        for (const auto& part : parts) {
          auto& list = actual[part.key];
          VERIFY(!part.indices.empty() && part.indices.size() <= limit);
          VERIFY(list.size() % limit == 0 && list.size() / limit >= round);
          round = list.size() / limit;
          list.insert(list.end(), part.indices.begin(), part.indices.end());
          seen += part.indices.size();
        }
        VERIFY(seen == count && actual == expected);
      }
    }
  }
}

static void BatchPositions() {
  // Force the same hash and wrap the probe through slot zero. Unequal
  // keys must not alias. Repeated keys must still refer to their first row.
  std::array<int, 8> keys{42, 17, 99, 42, 5, 17, 17, 5};
  std::array<size_t, 8> expected{0, 1, 2, 0, 4, 1, 1, 4};
  BatchIndex table(keys.size());
  for (size_t i = 0; i < keys.size(); ++i)
    VERIFY(table.First(15, [&](size_t j) { return keys[j] == keys[i]; }) == expected[i]);
  auto reject = [](BatchIndex& index) {
    try {
      index.First(0, [](size_t) { return false; });
      VERIFY(false);
    } catch (const std::out_of_range&) {
    }
  };
  reject(table);
  BatchIndex empty(0);
  reject(empty);
  BatchIndex largest(UINT16_MAX);
  for (size_t i = 0; i < UINT16_MAX; ++i) VERIFY(largest.First(i, [](size_t) { return false; }) == i);
  reject(largest);
  try {
    BatchIndex too_large(1u + UINT16_MAX);
    VERIFY(false);
  } catch (const std::length_error&) {
  }
}

static void OrderSplitGroups() {
  BatchPlan<unsigned> plan;
  for (size_t i : {6, 4, 2, 0, 5, 3, 1}) plan.Add(i % 2, i);
  // The even partition crosses the boundary. The odd partition already fits a single request.
  plan.SortSplitGroups(3, [](size_t a, size_t b) { return a < b; });
  auto parts = plan.Split(3);
  VERIFY(parts.size() == 3);
  VERIFY(parts[0].key == 0 && parts[1].key == 1 && parts[2].key == 0);
  std::vector<size_t> indices;
  for (const auto& part : parts) indices.insert(indices.end(), part.indices.begin(), part.indices.end());
  VERIFY((indices == std::vector<size_t>{0, 2, 4, 5, 3, 1, 6}));
}

static void WeightedBatches() {
  BatchPlan<unsigned> plan;
  // Partition collisions are valid. Within a partition the secondary key
  // disambiguates ranks, even when several adjacent slices share one rank.
  std::vector<std::pair<unsigned, unsigned>> keys{{1, 2}, {1, 1}, {1, 0}, {0, 1}, {0, 2}, {1, 0}};
  std::vector<size_t> costs{3, 0, 4, 2, 3, 4};
  for (size_t i = 0; i < keys.size(); ++i) plan.Add(i % 2, i);
  auto less = [&](size_t a, size_t b) { return keys[a] < keys[b]; };
  VERIFY(plan.SortUnique(less));
  auto weight = [&](size_t i) { return costs[i]; };
  auto parts = plan.Split(3, 4, weight);
  VERIFY(parts.size() == 5);
  std::vector<size_t> order;
  for (auto& p : parts) {
    for (auto i : p.indices) VERIFY(i % 2 == p.key);
    order.insert(order.end(), p.indices.begin(), p.indices.end());
  }
  VERIFY((order == std::vector<size_t>{4, 3, 2, 5, 1, 0}));
  VERIFY(plan.Split(1, 4, weight).size() == keys.size());
  VERIFY(plan.Split(3, 3, weight).empty());  // No partial dispatch for a late oversized value.
  VERIFY(plan.Split(2, 0, [](size_t) { return 0u; }).size() == 4);
  VERIFY(plan.Split(3, SIZE_MAX, [](size_t) { return SIZE_MAX; }).size() == keys.size());
  plan.Add(0, 5);
  VERIFY(!plan.SortUnique(less));
}

static void Edits() {
  FlatMap<unsigned, std::string> actual;
  std::map<unsigned, std::string> reference;
  std::mt19937 rng(4571);
  for (int step = 0; step < 5000; ++step) {
    unsigned k = rng() % 256;
    std::string text(rng() % 100, char(k));
    switch (rng() % 3) {
      case 0:
        VERIFY(reference.emplace(k, text).second == actual.emplace(k, text).second);
        break;
      case 1:
        VERIFY(reference.erase(k) == actual.erase(k));
        break;
      default:
        reference[k] = actual[k] = text;
    }
    VERIFY(reference.size() == actual.size());
    auto row = actual.begin();
    for (const auto& [key, value] : reference) {
      VERIFY(row->first == key && row->second == value);
      ++row;
    }
    VERIFY(std::distance(reference.begin(), reference.upper_bound(k)) ==
           std::distance(std::as_const(actual).begin(), actual.upper_bound(k)));
  }
  for (size_t i = 0; i <= actual.size(); ++i) {
    auto left = actual;
    auto right = left.SplitOff(left.begin() + i);
    VERIFY(left.size() == i && right.size() + i == actual.size());
    VERIFY(std::equal(right.begin(), right.end(), actual.begin() + i));
  }
}

template <size_t Limit>
static void Ranges() {
  using Key = std::pair<unsigned, std::string>;
  BlockMap<Key, std::unique_ptr<unsigned>, Limit> blocks;
  std::map<Key, unsigned> reference;
  std::mt19937 rng(7819);
  auto key = [](unsigned i) { return Key{i / 16, std::string(64, 'x') + std::to_string(i)}; };
  auto add = [&](unsigned i) {
    auto k = key(i);
    auto [it, fresh] = blocks.try_emplace(k);
    VERIFY(fresh == reference.emplace(k, i).second);
    if (fresh) it->second = std::make_unique<unsigned>(i);
    VERIFY(*it->second == i && *blocks.at(k) == i);
  };
  auto check = [&]() {
    VERIFY(reference.size() == blocks.size());
    auto it = blocks.begin();
    for (auto& [k, n] : reference) {
      VERIFY(it != blocks.end() && it->first == k && *it->second == n);
      ++it;
    }
    VERIFY(it == blocks.end());
    for (auto r = reference.rbegin(); r != reference.rend(); ++r) VERIFY((--it)->first == r->first);
    VERIFY(it == blocks.begin());
  };
  for (unsigned i = 0; i < 1024; ++i) add(i);
  for (unsigned i = 2048; i-- > 1024;) add(i);
  check();
  for (unsigned i = 0; i < 20000; ++i) {
    unsigned n = rng() % 2700;
    auto k = key(n);
    if (rng() % 3 == 0)
      add(n);
    else
      VERIFY(blocks.erase(k) == reference.erase(k));
    VERIFY(blocks.contains(k) == reference.contains(k));
    auto same = [&](auto got, auto want) {
      VERIFY((got == blocks.cend()) == (want == reference.end()));
      if (want != reference.end()) VERIFY(got->first == want->first && *got->second == want->second);
    };
    same(blocks.lower_bound(k), reference.lower_bound(k));
    same(blocks.upper_bound(k), reference.upper_bound(k));
    if (i % 200 == 0) check();
  }
  while (!reference.empty()) {
    auto it = rng() % 2 ? reference.begin() : std::prev(reference.end());
    VERIFY(blocks.erase(it->first) == 1);
    reference.erase(it);
    if (reference.size() % 100 == 0) check();
  }
  VERIFY(blocks.empty() && blocks.upper_bound(key(5)) == blocks.cend());
  add(1);
  check();
}

static void PrefixLengths() {
  VERIFY(CommonPrefix({}, {}) == 0);
  std::string bytes(260, 0);
  for (size_t i = 0; i < bytes.size(); ++i) bytes[i] = static_cast<char>(i);
  for (size_t n : {0, 1, 7, 8, 9, 15, 16, 17, 31, 32, 63, 255}) {
    std::string_view left(bytes.data() + 1, n);
    auto other = "abc" + std::string(left);
    std::string_view right(other.data() + 3, n);
    VERIFY(CommonPrefix(left, right) == n);
    for (size_t i = 0; i < n; ++i) {
      VERIFY(CommonPrefix(left, right.substr(0, i)) == i);
      other[3 + i] ^= 0x80;
      VERIFY(CommonPrefix(right, left) == i);
      other[3 + i] ^= 0x80;
    }
  }
}

template <size_t N>
static void Blocks() {
  RestartBlock<N> block;
  std::string_view result;
  VERIFY(!block.Find(0, "", result));
  std::map<std::pair<uint64_t, std::string>, std::string> reference;
  std::mt19937 rng(914);
  for (unsigned i = 0; i < 512; ++i) {
    std::string key(250, char(i % 5));
    key += std::to_string(i);
    reference[{i % 7, key}] = std::string(rng() % 127, char(i));
  }
  reference[{0, ""}] = "";
  reference[{UINT64_MAX, std::string(255, 'x')}] = std::string(UINT16_MAX, 'y');
  typename RestartBlock<N>::Layout plan;
  for (const auto& [key, value] : reference) plan.Add(key.second, value.size());
  block = plan.Reserve();
  auto reserved = block.StorageBytes();
  for (const auto& [key, value] : reference) block.Append(key.first, key.second, value);
  VERIFY(block.StorageBytes() == reserved);
  block.Compact();
  VERIFY(block.size() == reference.size());
  auto it = reference.begin();
  block.Visit([&](auto prefix, auto suffix, auto bytes) {
    VERIFY(it != reference.end());
    auto& [key, value] = *it++;
    VERIFY(std::string(prefix) + std::string(suffix) == key.second && bytes == value);
    VERIFY(block.Find(key.first, key.second, result) && result == value);
    VERIFY(!block.Find(key.first, key.second + "z", result));
    size_t visited = 0;
    VERIFY(!block.VisitFrom(key.first, key.second, [&](auto head, auto tail, auto data) {
      ++visited;
      if (std::string(head) + std::string(tail) != key.second) return true;
      VERIFY(data == value);
      return false;
    }));
    VERIFY(visited > 0 && visited <= N);
  });
  VERIFY(it == reference.end());
  for (auto [ks, vs] : {std::pair{256, 0}, std::pair{0, 65536}}) {
    bool rejected = false;
    try {
      block.Append(0, std::string(ks, 'x'), std::string(vs, 'y'));
    } catch (const std::length_error&) {
      rejected = true;
    }
    VERIFY(rejected && block.size() == reference.size());
  }
}

struct Charge {
  size_t operator()(const std::string& key, const std::string& value) const {
    return StringBytes(key) + StringBytes(value);
  }
};
struct Span {
  uint64_t first;  // Inclusive coordinate.
  uint64_t limit;  // Exclusive coordinate.
  unsigned tag;    // Only intervals with the same tag may coalesce.
  uint64_t Begin() const { return first; }
  uint64_t End() const { return limit; }
  bool Merge(Span next) {
    if (tag != next.tag || limit < next.first || next.limit < first) return false;
    first = std::min(first, next.first);
    limit = std::max(limit, next.limit);
    return true;
  }
  bool operator==(const Span&) const = default;
};

static void Intervals() {
  IntervalIndex<Span> index({4, 6, 1});
  VERIFY(!index.StorageBytes() && index.Find(4) && !index.Find(6));
  VERIFY(index.Add({7, 9, 1}) && index.StorageBytes());
  VERIFY(index.Add({0, 3, 1}) && !index.Find(3) && !index.Find(6));
  VERIFY(index.Add({2, 8, 1}) && !index.StorageBytes() && index.End() == 9);
  VERIFY(index.Add({9, 10, 2}) && index.Add({11, 14, 3}));
  VERIFY(!index.Add({8, 11, 1}) && index.Find(9)->tag == 2 && !index.Find(10));
  VERIFY(index.Add({10, 11, 3}) && index.Find(10)->Begin() == 10 && index.Find(11)->End() == 14);
  VERIFY(!index.Add({1, 2, 3}) && index.Find(1)->tag == 1);

  // Adjacent but incompatible intervals straddle an exclusive leaf end.
  IntervalIndex<Span, 8> striped({0, 1, 1});
  for (unsigned i = 1; i < 128; ++i) VERIFY(striped.Add({i, i + 1, 1 + i % 2}));
  for (unsigned i = 0; i < 128; ++i) VERIFY(striped.Find(i) && striped.Find(i)->tag == 1 + i % 2);
  VERIFY(!striped.Find(128) && !striped.Find(UINT64_MAX));
  // A conflict in the final leaf leaves earlier leaves and their gaps untouched.
  IntervalIndex<Span, 8> gaps({0, 1, 1});
  for (unsigned i = 2; i < 128; i += 2) VERIFY(gaps.Add({i, i + 1, 1}));
  VERIFY(gaps.Add({128, 129, 2}));
  auto used = gaps.StorageBytes();
  VERIFY(!gaps.Add({0, 129, 1}) && gaps.StorageBytes() == used && !gaps.Find(1));
  VERIFY(gaps.Add({1, 128, 1}) && gaps.StorageBytes() < used);
  VERIFY(gaps.Find(0)->End() == 128 && gaps.Find(128)->tag == 2);
  IntervalIndex<Span, 8> collapse({0, 1, 1});
  for (unsigned i = 2; i < 128; i += 2) VERIFY(collapse.Add({i, i + 1, 1}));
  VERIFY(collapse.Add({1, 128, 1}) && !collapse.StorageBytes() && collapse.End() == 128);

  // Compare arbitrary insertion order, overlapping ranges and conflicts
  // against a dense reference. A rejected interval cannot partially fill gaps.
  std::mt19937 rng(601);
  for (unsigned round = 0; round < 24; ++round) {
    std::array<unsigned, 128> slots{};
    IntervalIndex<Span, 8> actual({0, 1, 1});
    slots[0] = 1;
    for (unsigned n = 0; n < 300; ++n) {
      auto begin = rng() % slots.size();
      auto end = std::min<size_t>(slots.size(), begin + 1 + rng() % 10);
      unsigned tag = 1 + rng() % 4;
      bool ok = true;
      for (size_t i = begin; i < end; ++i)
        if (slots[i] && slots[i] != tag) ok = false;
      VERIFY(actual.Add({begin, end, tag}) == ok);
      if (ok) std::fill(slots.begin() + begin, slots.begin() + end, tag);
      size_t last = 0;
      for (size_t i = 0; i < slots.size(); ++i) {
        auto* row = actual.Find(i);
        VERIFY((row ? row->tag : 0) == slots[i]);
        if (slots[i]) last = i + 1;
      }
      VERIFY(actual.End() == last && !actual.Find(slots.size()));
    }
  }
}

static void MutableBudget() {
  SegmentedCache<std::string, std::string, Charge> cache(4096);
  VERIFY(!cache.Update("a", [](auto&) { VERIFY(false); }));
  VERIFY(cache.Put("a", "first"));
  const auto base = cache.Bytes();
  VERIFY(!cache.GetIf("a", [](const auto&) { return false; }) && !cache.ProtectedBytes());
  VERIFY(cache.Get("a") && cache.ProtectedBytes() == base);
  VERIFY(cache.Update("a", [](auto& v) { v.resize(256); }));
  auto grown = cache.Bytes();
  VERIFY(grown == base + StringBytes(*cache.Peek("a")) && cache.ProtectedBytes() == grown);
  VERIFY(cache.Update("a", [](auto& v) { std::string("small").swap(v); }));
  VERIFY(cache.Bytes() == base && cache.ProtectedBytes() == base);
  cache.Resize(base * 4);
  for (auto key : {"b", "c", "d"}) VERIFY(cache.Put(key, "another"));
  VERIFY(cache.Update("a", [&](auto& v) { v.resize(base); }));
  VERIFY(cache.Bytes() <= 4 * base && cache.Peek("a") && !cache.Peek("b"));
  VERIFY(cache.Update("a", [&](auto& v) { v.resize(base * 8); }));
  VERIFY(!cache.Peek("a") && cache.Peek("d") && !cache.ProtectedBytes());
  try {
    cache.Update("d", [](auto& v) {
      v.resize(512);
      throw std::bad_alloc();
    });
    VERIFY(false);
  } catch (const std::bad_alloc&) {
    VERIFY(!cache.Peek("d") && cache.Bytes() <= base);
  }
  cache.Clear();
  for (auto key : {"a", "b", "c", "d"}) VERIFY(cache.Put(key, "value"));
  VERIFY(cache.Get("b") && cache.Get("d"));
  cache.EraseRange("b", "b");
  cache.EraseRange("d", "a");
  VERIFY(cache.Bytes() == base * 4 && cache.ProtectedBytes() == base * 2);
  cache.EraseRange("b", "d");
  VERIFY(cache.Bytes() == base * 2 && cache.ProtectedBytes() == base);
  VERIFY(cache.Peek("a") && !cache.Peek("b") && !cache.Peek("c") && cache.Peek("d"));
  cache.EraseRange("a", "z");
  VERIFY(!cache.Bytes() && !cache.ProtectedBytes());
}

static void Budget() {
  SegmentedCache<std::string, std::string, Charge> cache(4096);
  auto key = [](int id) { return std::string(128, char(id)); };
  auto put = [&](int id) { return cache.Put(key(id), std::string(50, 'x')); };
  VERIFY(put(1));
  auto n = cache.Bytes();
  VERIFY(n > 178);
  cache.Resize(n * 4);
  for (int i = 2; i <= 4; ++i) VERIFY(put(i));
  VERIFY(cache.Get(key(1), false) && !cache.ProtectedBytes());
  auto old = cache.Peek(key(1));
  VERIFY(put(5) && !cache.Peek(key(1)) && old == cache.Peek(key(5)));
  for (int i = 2; i <= 5; ++i) VERIFY(cache.Get(key(i)) != nullptr);
  VERIFY(cache.ProtectedBytes() == 3 * n);
  VERIFY(cache.Put(key(6), std::string(n, 'x')) && !cache.Peek(key(2)) && !cache.Peek(key(3)));
  VERIFY(!cache.Put(key(6), std::string(n * 5, 'x')) && !cache.Peek(key(6)));
  cache.Resize(n - 1);
  VERIFY(!cache.Bytes() && !put(1));
  cache.Resize(n);
  VERIFY(put(1) && cache.Bytes() == n);
  cache.TrimToEntries(0);
  VERIFY(!cache.Peek(key(1)) && !cache.Bytes());
  VERIFY(put(1));
  cache.Clear();
  VERIFY(!cache.Peek(key(1)) && !cache.Bytes());
  SegmentedCache<std::string, std::string, Charge> tiny(1);
  VERIFY(!tiny.Put("a", "") && !tiny.Bytes());
}

static void ShardRanges() {
  for (unsigned n = 1; n <= 25; ++n)
    for (unsigned first = 0; first < n; ++first)
      for (unsigned width = 1; width <= n; ++width) {
        ShardRange range(n, first, width);
        VERIFY(range.Size() == width && !range.Contains(n));
        for (unsigned slot = 0; slot < n; ++slot) {
          auto id = (first + slot) % n;
          VERIFY(range.Contains(id) == (slot < width));
          if (slot < width) {
            VERIFY(range.At(slot) == id && range.Slot(id) == slot);
            VERIFY(range.ForHash(slot + 1000 * width) == id);
          }
        }
      }
  ShardRange full(65535, 65534, 65535);
  VERIFY(full.At(65534) == 65533 && full.At(1) == 0 && full.ForHash(UINT64_MAX) == 65534);
  VERIFY(full.Slot(65533) == 65534 && !full.Contains(65535));
}
static void Gaps() {
  RetiredRanges<3> r;
  VERIFY(r.Add(40, 100) && r.Add(0, 20) && r.Add(20, 40));
  VERIFY(r.Entries().size() == 1 && r.Entries().front().end == 100);
  VERIFY(!r.Add(10, 11) && !r.Add(60, 110) && !r.Add(110, 110));
  VERIFY(r.Add(112, 150));
  auto w = r.Window(5, 200, 120, 32);
  VERIFY(w.start == 100 && w.end == 112);
  w = r.Window(0, 200, 32, 64);
  VERIFY(w.start == 100 && w.end == 132);
  VERIFY(r.Window(200, 200, 64, 0).Size() == 0);
  VERIFY(!r.Add(100, 113) && !r.Intersects(100, 112));
  VERIFY(r.Intersects(99, 100) && r.Intersects(111, 113));
  VERIFY(r.Add(100, 112) && r.Entries().size() == 1 && r.Entries().front().end == 150);
  RetiredRanges<2> ties;
  VERIFY(ties.Add(20, 30) && ties.Add(40, 50) && ties.Add(0, 10));
  VERIFY(ties.Entries().size() == 2 && ties.Intersects(0, 1) && !ties.Intersects(20, 21));
  VERIFY(ties.Add(35, 36) && !ties.Intersects(35, 36));
  // Random deletion orders must never jump over a live byte. Losing a hint
  // can only make the cursor visit more records.
  std::mt19937 random(80486);
  for (unsigned rep = 0; rep < 64; ++rep) {
    std::array<unsigned, 128> order{};
    for (unsigned i = 0; i < order.size(); ++i) order[i] = i;
    std::shuffle(order.begin(), order.end(), random);
    std::array<bool, 128> dead{};
    RetiredRanges<4> gaps;
    for (auto p : order) {
      VERIFY(gaps.Add(p, p + 1));
      dead[p] = true;
      auto cursor = random() % order.size();
      auto win = gaps.Window(cursor, order.size(), 7, 2);
      VERIFY(win.start >= cursor && win.end <= order.size() && win.Size() <= 7);
      for (; cursor < win.start; ++cursor) VERIFY(dead[cursor]);
      for (auto gap : gaps.Entries())
        for (auto x = gap.start; x < gap.end; ++x) VERIFY(dead[x]);
    }
  }
}
}  // namespace neofs::components::test

int main() {
  using namespace neofs::components::test;
  Gaps();
  Deadlines();
  ConcurrentGroups();
  ShardRanges();
  FilePositions();
  WritePlans();
  CallerProgress();
  Limits();
  Batches();
  BatchPositions();
  OrderSplitGroups();
  WeightedBatches();
  Edits();
  Ranges<8>();
  Ranges<64>();
  PrefixLengths();
  Blocks<1>();
  Blocks<8>();
  Blocks<32>();
  Intervals();
  MutableBudget();
  Budget();
  std::puts("component tests passed");
}
