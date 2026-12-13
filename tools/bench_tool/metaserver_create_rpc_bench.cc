#include <algorithm>
#include <barrier>
#include <charconv>
#include <chrono>
#include <cstdio>
#include <numeric>
#include <random>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

#include "kytestore/cpp/sdk.h"

namespace kytestore::bench {
using Clock = std::chrono::steady_clock;

static bool Parse(std::string_view text, unsigned& value) {
  const auto end = text.data() + text.size();
  auto [pos, ec] = std::from_chars(text.data(), end, value);
  return ec == std::errc{} && pos == end;
}

static double Percentile(std::vector<double>& values, size_t pct) {
  if (values.empty()) return 0;
  auto pos = values.begin() + (values.size() * pct + 99) / 100 - 1;
  std::nth_element(values.begin(), pos, values.end());
  return *pos;
}

// Return only the interval in which callers execute their assigned operations, after every thread is ready.
template <class Operation>
static double Concurrent(unsigned threads, size_t calls, Operation operation) {
  Clock::time_point begin;
  std::barrier start(threads + 1, [&]() noexcept { begin = Clock::now(); });
  std::vector<std::thread> workers;
  for (unsigned t = 0; t < threads; ++t) {
    workers.emplace_back([&, t] {
      start.arrive_and_wait();
      for (size_t i = t; i < calls; i += threads) operation(i);
    });
  }
  start.arrive_and_wait();
  for (auto& worker : workers) worker.join();
  return std::chrono::duration<double>(Clock::now() - begin).count();
}

static int Run(Sdk& sdk, std::string prefix, unsigned threads, size_t calls, unsigned occupied_pct,
               std::string_view pattern) {
  const auto create = [&](std::string_view name, BlobId& id) {
    return sdk.CreateBlob({65536, ReplicaType::Replica, name, {}, 1}, id);
  };
  const auto occupied = prefix + "-occupied";
  BlobId existing{};
  const auto setup = create(occupied, existing);
  if (!setup.ok()) {
    std::fprintf(stderr, "Cannot create occupied name: %s (%s)\n", kytestore_status_label(setup.code),
                 setup.message.c_str());
    return 1;
  }
  std::vector<std::string> names(calls);
  std::vector<BlobId> ids(calls);
  std::vector<Status> status(calls);
  std::vector<double> us(calls);
  std::vector<unsigned> order(calls);
  std::iota(order.begin(), order.end(), 0U);
  if (pattern == "scattered") std::shuffle(order.begin(), order.end(), std::mt19937_64{7237});
  for (size_t i = 0; i < calls; ++i) {
    const auto digits = std::to_string(order[i]);
    names[i] = pattern.empty() ? prefix + "-" + digits : prefix + "/" + std::string(7 - digits.size(), '0') + digits;
  }
  if (pattern == "scattered") {
    // Pre-existing neighbors force requests into distinct occupied intervals in one namespace.
    Concurrent(threads, calls, [&](size_t i) {
      BlobId anchor;
      status[i] = create(names[i] + "/z", anchor);
    });
    for (const auto& result : status)
      if (!result.ok()) {
        std::fprintf(stderr, "Cannot create name anchor: %s (%s)\n", kytestore_status_label(result.code),
                     result.message.c_str());
        return 1;
      }
  }
  for (size_t i = 0; i < calls; ++i) {
    if ((i + 1) * occupied_pct / 100 != i * occupied_pct / 100) names[i] = occupied;
  }
  const double seconds = Concurrent(threads, calls, [&](size_t i) {
    const auto begin = Clock::now();
    status[i] = create(names[i], ids[i]);
    us[i] = std::chrono::duration<double, std::micro>(Clock::now() - begin).count();
  });

  // Verify every binding against its original owner and check that distinct creations received distinct IDs.
  std::vector<BlobId> found(calls);
  std::vector<Status> lookups(calls);
  const auto readback = [&](size_t i) { lookups[i] = sdk.LookupBlobId(names[i], found[i]); };
  Concurrent(std::min(threads, 16U), calls, readback);
  std::vector<size_t> transient;
  auto unavailable = [&](size_t i) {
    const auto code = lookups[i].code;
    return code == KYTESTORE_UNAVAILABLE || code == KYTESTORE_BUSY || code == KYTESTORE_DEADLINE_EXCEEDED ||
           code == KYTESTORE_IO_TIMEOUT;
  };
  for (size_t i = 0; i < calls; ++i)
    if (unavailable(i)) transient.push_back(i);
  const auto interrupted = transient.size();
  // Count initially unavailable lookups separately. A missing or rebound name immediately fails verification.
  // Timed Create calls are never repeated by the benchmark.
  for (unsigned pass = 0; pass < 3 && !transient.empty(); ++pass) {
    std::this_thread::sleep_for(std::chrono::seconds(1U << pass));
    Concurrent(std::min(threads, 16U), transient.size(), [&](size_t i) { readback(transient[i]); });
    std::erase_if(transient, [&](size_t i) { return !unavailable(i); });
  }
  std::vector<double> refusals;
  std::vector<std::pair<uint64_t, uint64_t>> unique;
  size_t failures = 0;
  size_t unknown = 0;
  for (size_t i = 0; i < calls; ++i) {
    const bool collision = names[i] == occupied;
    const auto expected = collision ? existing : ids[i];
    if (status[i].code == KYTESTORE_OUTCOME_UNKNOWN) ++unknown;
    if (status[i].code != (collision ? KYTESTORE_ALREADY_EXISTS : KYTESTORE_OK) ||
        (collision && (ids[i].high || ids[i].low)) || !expected.high || !expected.low || !lookups[i].ok() ||
        found[i].high != expected.high || found[i].low != expected.low) {
      if (++failures == 1)
        std::fprintf(stderr,
                     "Unexpected binding %s create=%s (%s) lookup=%s (%s) returned_id=%llu/%llu found_id=%llu/%llu\n",
                     names[i].c_str(), kytestore_status_label(status[i].code), status[i].message.c_str(),
                     kytestore_status_label(lookups[i].code), lookups[i].message.c_str(),
                     static_cast<unsigned long long>(ids[i].high), static_cast<unsigned long long>(ids[i].low),
                     static_cast<unsigned long long>(found[i].high), static_cast<unsigned long long>(found[i].low));
      continue;
    }
    if (collision)
      refusals.push_back(us[i]);
    else
      unique.emplace_back(expected.high, expected.low);
  }
  if (failures) {
    std::fprintf(stderr,
                 "attempts=%zu verified_creates=%zu verified_conflicts=%zu failed_checks=%zu "
                 "create_outcome_unknown=%zu initially_unavailable_lookups=%zu\n",
                 calls, unique.size(), refusals.size(), failures, unknown, interrupted);
    return 1;
  }
  std::sort(unique.begin(), unique.end());
  if (std::adjacent_find(unique.begin(), unique.end()) != unique.end()) {
    std::fprintf(stderr, "Two created names received the same Blob ID\n");
    return 1;
  }
  std::printf("%zu,%zu,%.2f,%.2f,%.2f,%.2f,%.2f,%zu\n", unique.size(), refusals.size(), calls / seconds,
              Percentile(us, 50), Percentile(us, 99), Percentile(refusals, 99), unique.size() / seconds, interrupted);
  return 0;
}
}  // namespace kytestore::bench

int main(int argc, char** argv) {
  unsigned threads = 0, calls = 0, occupied_pct = 0;
  using kytestore::bench::Parse;
  const std::string_view pattern = argc == 7 ? argv[6] : "";
  if ((argc != 6 && argc != 7) || (argc == 7 && pattern != "ordered" && pattern != "scattered") ||
      !Parse(argv[3], threads) || !Parse(argv[4], calls) || !Parse(argv[5], occupied_pct) || !threads ||
      threads > 512 || calls < threads || calls > 1000000 || occupied_pct > 100) {
    std::fprintf(stderr,
                 "Usage: metaserver_create_rpc_bench COORDINATOR_HOST:PORT FRESH_PREFIX THREADS CALLS OCCUPIED_PCT "
                 "[ordered|scattered]\n");
    return 2;
  }
  kytestore::Sdk sdk;
  if (!sdk.Initialize({argv[1]}).ok()) return 1;
  return kytestore::bench::Run(sdk, argv[2], threads, calls, occupied_pct, pattern);
}
