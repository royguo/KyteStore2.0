#pragma once

#include <charconv>
#include <cstdlib>
#include <string_view>

#include "neofs/sdk/options.h"

namespace neofs::sdk::bench {
// The cluster launcher provides budgets per client, including reopen stages.
// Missing or malformed values fail the same SDK validation as production.
inline ResourceLimits ClientBudget() {
  auto number = [](const char* name) -> uint32_t {
    const char* raw = std::getenv(name);
    if (!raw) return 0;
    const auto* end = raw + std::string_view(raw).size();
    uint32_t value = 0;
    auto [last, error] = std::from_chars(raw, end, value);
    return error == std::errc{} && last == end ? value : 0;
  };
  return {number("NEOFS_BENCH_SDK_CPUS"), uint64_t{number("NEOFS_BENCH_SDK_MEMORY_MIB")} << 20};
}
}  // namespace neofs::sdk::bench
