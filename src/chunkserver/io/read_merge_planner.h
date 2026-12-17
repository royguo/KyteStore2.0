#pragma once

#include <cstddef>
#include <cstdint>
#include <span>

namespace kyte::v2::local {
struct ReadMergeOptions {
  uint64_t max_bytes =
      256ULL << 10;                // Physical bytes per merged command, capped by the backend. Zero disables merging.
  uint64_t max_hole_percent = 20;  // Maximum percentage of unrequested pages in each physical command.
  uint64_t io_cost_pages = 2;      // Fixed submission cost measured in pages. Zero only merges gapless reads.
};

class ReadMergePlanner {
 public:
  struct Run {
    size_t begin;  // First requested page by position in the sorted, unique input.
    size_t end;    // Exclusive end in that input. Only pages in [begin, end) may be validated or returned.
    size_t span;   // Physical pages to read starting at pages[begin], including any gaps.
  };
  // Input page numbers are strictly increasing. The caller supplies at least pages.size() output slots.
  // A zero limit disables the planner. All costs use physical pages, independent of payload alignment.
  static size_t Plan(std::span<const uint64_t> pages, size_t limit, unsigned max_hole_percent, unsigned io_cost_pages,
                     std::span<Run> output);
};
}  // namespace kyte::v2::local
