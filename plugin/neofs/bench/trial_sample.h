#pragma once
#include <algorithm>
#include <array>
#include <bit>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>

#include "neofs/sdk.h"

namespace neofs::sdk::bench {
using Clock = std::chrono::steady_clock;
using namespace std::chrono_literals;
static constexpr unsigned stamp = 4096;
static constexpr unsigned large = 1 << 20;
[[maybe_unused]] static constexpr unsigned small = 16 << 10;
static uint64_t Us(Clock::time_point from) {
  return std::chrono::duration_cast<std::chrono::microseconds>(Clock::now() - from).count();
}
static void Require(bool ok, const char* stage, int code = 0) {
  if (!ok) {
    std::fprintf(stderr, "trial failed stage=%s code=%d\n", stage, code);
    std::exit(1);
  }
}
[[maybe_unused]] static void Check(const Status& s, const char* stage) { Require(s.ok(), stage, s.code); }

struct Sample {
  uint64_t ops = 0, bytes = 0, total_us = 0, calls = 0, max_us = 0;  // Logical completions, bytes and caller latency.
  std::array<uint64_t, 512> hist{};  // Lower 16 bins are exact microseconds, then 16 per power of two.
  void Add(Clock::time_point start, uint64_t n, uint64_t count = 1) {
    auto us = Us(start);
    auto shift = std::max<int>(std::bit_width(us), 5) - 5;
    auto i = std::min<uint64_t>(hist.size() - 1, (us >> shift) + shift * 16);
    ++hist[i];
    max_us = std::max(max_us, us);
    total_us += us;
    ops += count;
    bytes += n;
    ++calls;
  }
  void Merge(const Sample& row) {
    for (size_t i = 0; i < hist.size(); i++) hist[i] += row.hist[i];
    ops += row.ops;
    bytes += row.bytes;
    total_us += row.total_us;
    calls += row.calls;
    max_us = std::max(max_us, row.max_us);
  }
};
// Deterministic nonzero data with an address stamp in every block.
// Fixed traces can also identify which overwrite of a repeated offset won.
inline void FillBlock(char* dst, uint64_t file, uint64_t offset, uint32_t size, uint64_t generation) {
  std::memset(dst, 31 + (file + generation) % 193, size);
  uint64_t tag[] = {file, offset, generation};
  std::memcpy(dst, tag, std::min<size_t>(sizeof(tag), size));
}
inline void Fill(std::string& bytes, uint64_t file, uint64_t offset, uint32_t size, uint64_t generation) {
  bytes.resize(size);
  for (uint32_t i = 0; i < size; i += stamp)
    FillBlock(bytes.data() + i, file, offset + i, std::min(stamp, size - i), generation);
}
}  // namespace neofs::sdk::bench
