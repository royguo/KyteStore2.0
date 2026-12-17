#include "chunkserver/io/read_merge_planner.h"

#include <array>
#include <cassert>
#include <iostream>
#include <utility>

namespace kytestore::tests::read_merge_planner {
using kyte::v2::local::ReadMergePlanner;
using Score = std::pair<size_t, size_t>;

// Enumerate every partition of the requested pages independently of the planner's recurrence.
static Score Best(std::span<const uint64_t> pages, size_t cap, unsigned percent, unsigned cost) {
  Score best{SIZE_MAX, SIZE_MAX};
  for (unsigned mask = 0; mask < (1U << (pages.size() - 1)); ++mask) {
    size_t begin = 0, holes = 0, ios = 0;
    for (size_t end = 1; end <= pages.size(); ++end) {
      if (end != pages.size() && !(mask & (1U << (end - 1)))) continue;
      const size_t span = pages[end - 1] - pages[begin] + 1;
      const size_t gap = span - (end - begin);
      if (span > cap || gap * 100 > span * percent) break;
      holes += gap;
      ++ios;
      begin = end;
    }
    if (begin == pages.size()) best = std::min(best, Score{ios * cost + holes, holes});
  }
  return best;
}

int Entry(int, char**) {
  std::array<ReadMergePlanner::Run, 128> runs;
  std::array<uint64_t, 128> pages;
  assert(!ReadMergePlanner::Plan({}, 64, 20, 2, runs));
  for (unsigned bits = 1; bits < 512; ++bits) {
    size_t n = 0;
    for (unsigned i = 0; i < 9; ++i)
      if (bits & (1U << i)) pages[n++] = UINT64_MAX - 8 + i;
    const auto input = std::span(pages).first(n);
    for (auto cap : {1U, 4U, 5U, 9U}) {
      for (auto percent : {0U, 20U, 50U}) {
        for (auto cost : {0U, 1U, 2U, 5U}) {
          const auto count = ReadMergePlanner::Plan(input, cap, percent, cost, runs);
          size_t start = 0, holes = 0;
          for (const auto& run : std::span(runs).first(count)) {
            assert(run.begin == start && run.end > start && run.end <= n);
            assert(run.span == input[run.end - 1] - input[run.begin] + 1 && run.span <= cap);
            const size_t gap = run.span - (run.end - run.begin);
            assert(gap * 100 <= percent * run.span);
            holes += gap;
            start = run.end;
          }
          assert(start == n && Score(count * cost + holes, holes) == Best(input, cap, percent, cost));
        }
      }
    }
  }
  for (size_t i = 0; i < pages.size(); ++i) pages[i] = i;
  assert(ReadMergePlanner::Plan(pages, 64, 20, 2, runs) == 2);
  assert(ReadMergePlanner::Plan(pages, 128, 20, 2, runs) == 1);
  assert(!ReadMergePlanner::Plan(pages, 0, 20, 2, runs));
  assert(!ReadMergePlanner::Plan(pages, 2, 20, 2, {}));
  // A costly hole may meet the ratio threshold but save too little work. Ties favor less overread.
  const uint64_t almost_dense[] = {0, 1, 2, 3, 6, 7, 8, 9};
  assert(ReadMergePlanner::Plan(almost_dense, 64, 20, 2, runs) == 2);
  assert(ReadMergePlanner::Plan(almost_dense, 64, 20, 3, runs) == 1);
  const uint64_t sparse[] = {0, 1, UINT64_MAX - 1, UINT64_MAX};
  assert(ReadMergePlanner::Plan(sparse, 64, 20, 2, runs) == 2);
  std::cout << "PASS exhaustive physical read partitions and amplification bounds\n";
  return 0;
}
}  // namespace kytestore::tests::read_merge_planner
