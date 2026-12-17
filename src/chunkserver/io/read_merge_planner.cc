#include "chunkserver/io/read_merge_planner.h"

#include <algorithm>
#include <tuple>
#include <vector>

namespace kyte::v2::local {
size_t ReadMergePlanner::Plan(std::span<const uint64_t> pages, size_t limit, unsigned max_hole_percent,
                              unsigned io_cost_pages, std::span<Run> output) {
  if (pages.empty() || !limit || output.size() < pages.size()) return 0;
  // Dense runs (including all shared-page reads) and configurations forbidding holes need no cost table.
  if (!io_cost_pages || !max_hole_percent || limit == 1 || pages.back() - pages.front() == pages.size() - 1) {
    size_t count = 0;
    for (size_t begin = 0; begin < pages.size();) {
      size_t end = begin + 1;
      while (end < pages.size() && end - begin < limit && pages[end] - pages[begin] == end - begin) ++end;
      output[count++] = {begin, end, end - begin};
      begin = end;
    }
    return count;
  }
  struct Prefix {
    size_t cost;   // Total submission cost plus holes. Requested bytes are constant across all partitions.
    size_t holes;  // Total extra physical pages, used to prefer less IO at equal cost.
    size_t begin;  // First input index in the last command for this prefix.
  };
  std::vector<Prefix> best(pages.size() + 1);
  for (size_t end = 1; end <= pages.size(); ++end) {
    auto& winner = best[end];
    winner = {SIZE_MAX, SIZE_MAX, 0};
    for (size_t i = end; i-- > 0;) {
      const auto distance = pages[end - 1] - pages[i];
      if (distance >= limit) break;
      const size_t span = distance + 1, holes = span - (end - i);
      // Extending to the left may dilute a hole. Only the absolute gap budget is monotone.
      if (holes * 100 > limit * max_hole_percent) break;
      if (holes * 100 > span * max_hole_percent) continue;
      const Prefix candidate{best[i].cost + io_cost_pages + holes, best[i].holes + holes, i};
      if (std::tie(candidate.cost, candidate.holes) < std::tie(winner.cost, winner.holes)) winner = candidate;
    }
  }
  size_t count = 0;
  for (size_t end = pages.size(); end;) {
    const size_t begin = best[end].begin;
    output[count++] = {begin, end, size_t(pages[end - 1] - pages[begin] + 1)};
    end = begin;
  }
  std::reverse(output.begin(), output.begin() + count);
  return count;
}
}  // namespace kyte::v2::local
