#pragma once

#include <cstdio>
#include <cstdlib>

namespace neofs::sdk::bench {
// The optional fixture counter sampler reads MS and CS process totals between timed phases.
// Its pipe handshake keeps the next operation outside the previous sample.
inline void Boundary(bool start) {
  if (!std::getenv("NEOFS_BENCH_COUNTERS")) return;
  if (start) std::puts("sample");
  std::fflush(stdout);
  if (std::getchar() != '\n') std::exit(2);
}
}  // namespace neofs::sdk::bench
