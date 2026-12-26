#pragma once

#include <arpa/inet.h>

#include <charconv>
#include <cstdio>
#include <cstdlib>
#include <string_view>

#include "neofs/sdk/options.h"

namespace neofs::sdk::bench {
// Synchronous benchmark workers share one native client. A larger
// load can deliberately exercise BUSY, so never clamp it or add retries.
inline void WarnSdkConcurrency(const char* flag, uint32_t callers, uint32_t limit) {
  if (callers > limit) {
    std::fprintf(stderr,
                 "NeoFS benchmark warning: --%s=%u exceeds SDK max_calls=%u. "
                 "Concurrent calls may return BUSY. Lower --%s or adjust the SDK CPU budget.\n",
                 flag, callers, limit, flag);
  }
}

inline uint32_t EnvironmentNumber(const char* name, uint32_t fallback) {
  const char* raw = std::getenv(name);
  if (!raw) return fallback;
  const auto* end = raw + std::string_view(raw).size();
  uint32_t value = 0;
  auto [last, error] = std::from_chars(raw, end, value);
  return error == std::errc{} && last == end ? value : 0;
}
// The cluster launcher provides budgets per client, including reopen stages.
// Missing or malformed values fail the same SDK validation as production.
inline ResourceLimits ClientBudget() {
  return {EnvironmentNumber("NEOFS_BENCH_SDK_CPUS", 0),
          uint64_t{EnvironmentNumber("NEOFS_BENCH_SDK_MEMORY_MIB", 0)} << 20};
}
// A distributed client must advertise its own address. Preserve loopback
// for the single-host harness and fail SDK validation on an invalid override.
inline void ConfigureClient(Options& options) {
  options.resources = ClientBudget();
  options.cache_extents = EnvironmentNumber("NEOFS_BENCH_EXTENT_CACHE", 1) != 0;
  options.extent_cache_capacity_bytes = uint64_t{EnvironmentNumber("NEOFS_BENCH_EXTENT_CACHE_MIB", 0)} << 20;
  // A bad override must never silently direct a write into the default filesystem.
  const auto ns = EnvironmentNumber("NEOFS_BENCH_NAMESPACE_ID", options.namespace_id);
  if (!ns || ns > UINT16_MAX) std::exit(2);
  options.namespace_id = ns;
  if (const auto* address = std::getenv("NEOFS_BENCH_SDK_IP")) {
    in_addr ip{};
    options.ipv4 = inet_pton(AF_INET, address, &ip) == 1 ? ntohl(ip.s_addr) : 0;
  }
}
}  // namespace neofs::sdk::bench
