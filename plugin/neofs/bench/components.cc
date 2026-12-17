#include <algorithm>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <map>
#include <memory_resource>
#include <numeric>
#include <random>
#include <string>
#include <vector>

#include "components/block_map.h"
#include "components/flat_map.h"
#include "components/restart_block.h"

namespace neofs::components::bench {
using Key = std::pair<uint64_t, std::string>;
using Row = std::pair<Key, std::string>;
using Clock = std::chrono::steady_clock;

template <size_t Stride>
static void Probe(const std::vector<Row>& rows, const std::vector<size_t>& probes) {
  std::vector<RestartBlock<Stride>> blocks;
  constexpr size_t kRows = 64;
  size_t bytes = 0;
  for (size_t i = 0; i < rows.size(); i += kRows) {
    auto& block = blocks.emplace_back(kRows);
    for (size_t j = i; j < i + kRows; ++j) {
      const auto& [key, value] = rows[j];
      block.Append(key.first, key.second, value);
    }
    block.Compact();
    bytes += block.StorageBytes() + sizeof(block);
  }
  auto start = Clock::now();
  for (auto i : probes) {
    const auto& [key, value] = rows[i];
    std::string_view found;
    if (!blocks[i / kRows].Find(key.first, key.second, found) || found != value) std::abort();
  }
  auto ns = std::chrono::duration<double, std::nano>(Clock::now() - start).count();
  std::printf("stride=%zu bytes/row=%.2f ns/hit=%.1f\n", Stride, double(bytes) / rows.size(), ns / probes.size());
}

template <class Create>
static void Edit(const char* name, size_t count, const std::vector<Row>& rows, Create create) {
  size_t check = 0;
  auto start = Clock::now();
  for (size_t base = 0; base < rows.size(); base += count) {
    auto page = create(count);
    for (size_t i = 0; i < count; ++i) {
      const auto& [k, v] = rows[base + (i * 37) % count];
      page.emplace(k, v);
    }
    for (size_t i = 0; i < count; i += 2) page.erase(rows[base + i].first);
    for (const auto& [k, v] : page) check += v.size();
  }
  auto ns = std::chrono::duration<double, std::nano>(Clock::now() - start).count();
  std::printf("edits=%zu map=%s ns/row=%.1f check=%zu\n", count, name, ns / rows.size(), check);
}
// Floor queries exercise the operation that chooses a range. Sample points
// between consecutive keys as well as exact hits. The expected rank is known.
template <class Map>
static void Route(const char* name, const std::vector<size_t>& order, const std::vector<size_t>& probes) {
  Map index;
  auto start = Clock::now();
  for (auto i : order) index.try_emplace(2 * i).first->second = i;
  auto built = Clock::now();
  for (size_t j = 0; j < probes.size(); ++j) {
    auto it = index.upper_bound(2 * probes[j] + j % 2);
    if (it == index.begin() || std::prev(it)->second != probes[j]) std::abort();
  }
  auto end = Clock::now();
  std::printf("index=%s ns/insert=%.1f ns/floor=%.1f\n", name,
              std::chrono::duration<double, std::nano>(built - start).count() / order.size(),
              std::chrono::duration<double, std::nano>(end - built).count() / probes.size());
}
}  // namespace neofs::components::bench

int main() {
  using namespace neofs::components;
  using namespace neofs::components::bench;
  std::mt19937_64 gen(90210);
  constexpr size_t kCount = 1 << 17;
  std::vector<Row> rows;
  for (size_t i = 0; i < kCount; ++i)
    rows.emplace_back(Key{gen(), "sample-" + std::to_string(i)}, std::string(16, char(i)));
  std::sort(rows.begin(), rows.end());
  std::vector<size_t> probes(1 << 20);
  for (auto& p : probes) p = gen() % rows.size();
  Probe<1>(rows, probes);
  Probe<4>(rows, probes);
  Probe<8>(rows, probes);
  Probe<16>(rows, probes);
  Probe<32>(rows, probes);
  std::byte storage[65536];
  std::pmr::monotonic_buffer_resource arena(storage, sizeof(storage));
  for (size_t n : {8, 16, 32, 64, 128, 512}) {
    Edit("tree", n, rows, [](size_t) { return std::map<Key, std::string>{}; });
    Edit("flat", n, rows, [](size_t count) {
      FlatMap<Key, std::string> m;
      m.reserve(count);
      return m;
    });
    Edit("arena", n, rows, [&](size_t count) {
      arena.release();
      FlatMap<Key, std::string, std::pmr::polymorphic_allocator<Row>> m(&arena);
      m.reserve(count);
      return m;
    });
  }
  std::vector<size_t> order(rows.size());
  std::iota(order.begin(), order.end(), 0);
  std::shuffle(order.begin(), order.end(), gen);
  Route<std::map<size_t, size_t>>("tree", order, probes);
  Route<BlockMap<size_t, size_t, 16>>("block16", order, probes);
  Route<BlockMap<size_t, size_t, 32>>("block32", order, probes);
  Route<BlockMap<size_t, size_t, 64>>("block64", order, probes);
  Route<BlockMap<size_t, size_t, 128>>("block128", order, probes);
}
