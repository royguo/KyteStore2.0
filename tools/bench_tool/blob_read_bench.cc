#include <algorithm>
#include <array>
#include <atomic>
#include <barrier>
#include <charconv>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <ctime>
#include <string>
#include <thread>
#include <vector>

#include "kytestore/cpp/sdk.h"

namespace kytestore::bench {
static void Check(const Status& status) {
  if (status.ok()) return;
  std::fprintf(stderr, "%s (%s): %s\n", kytestore_status_label(status.code), kytestore_status_label(status.cause_code),
               status.message.c_str());
  std::exit(1);
}

static uint64_t DirectExtents(Sdk& sdk) {
  constexpr std::string_view metric = "kytestore_sdk_blob_read_extents_total{route=\"direct\"} ";
  std::string text;
  Check(sdk.GetMetricsText(text));
  const auto pos = text.find(metric);
  uint64_t value;
  if (pos == std::string::npos ||
      std::from_chars(text.data() + pos + metric.size(), text.data() + text.size(), value).ec != std::errc{}) {
    std::fprintf(stderr, "Missing direct read extent counter\n");
    std::exit(1);
  }
  return value;
}

static std::string Payload(size_t bytes) {
  std::string input(bytes, 0);
  uint32_t state = 0x12345678;
  for (char& c : input) {
    state = state * 1664525 + 1013904223;
    c = static_cast<char>(state >> 24);
  }
  return input;
}
using Clock = std::chrono::steady_clock;
static double Read(BlobHandle& reader, const std::string& input, std::string& output, size_t offset, size_t bytes) {
  size_t got = 0;
  const auto start = Clock::now();
  auto status = reader.PRead(offset, output.data(), bytes, got);
  const auto elapsed = std::chrono::duration<double, std::micro>(Clock::now() - start).count();
  Check(status);
  if (got != bytes || std::memcmp(input.data() + offset, output.data(), got)) std::exit(1);
  return elapsed;
}

static int Run(std::string_view seeds, std::string_view prefix, std::string_view only = {}) {
  constexpr size_t mib = 1U << 20, stripe = mib / 2;
  constexpr std::array names{"replica3", "aw8+3", "uaw8+3"};
  constexpr std::array types{ReplicaType::Replica, ReplicaType::EcAw, ReplicaType::EcUaw};
  if (!only.empty() && std::find(names.begin(), names.end(), only) == names.end()) return 2;
  std::array<Sdk, names.size()> sdks;
  std::array<BlobHandle, names.size()> readers;
  std::array<BlobId, names.size()> ids{};
  const auto input = Payload(4 * mib);
  std::string output(mib, 0);
  // Give each layout a fresh SDK, write the same bytes, then warm its read handle and connections.
  for (size_t i = 0; i < names.size(); ++i) {
    if (!only.empty() && names[i] != only) continue;
    Check(sdks[i].Initialize({seeds}));
    const auto name = std::string(prefix) + "-" + names[i];
    BlobCreateOptions options{input.size(), types[i], name};
    if (types[i] == ReplicaType::Replica) {
      options.replica_count = 3;
    } else {
      options.ec = {8, 3, stripe};
    }
    auto lookup = only.empty() ? Status{KYTESTORE_NOT_FOUND, {}} : sdks[i].LookupBlobId(name, ids[i]);
    if (lookup.code == KYTESTORE_NOT_FOUND) {
      Check(sdks[i].CreateBlob(options, ids[i]));
      BlobHandle writer;
      Check(sdks[i].OpenBlob(ids[i], BlobOpenMode::Append, writer));
      BlobAppendResult range{};
      Check(writer.Append(input, range));
      if (range.offset != 0 || range.length != input.size()) return 1;
      Check(writer.Close());
    } else {
      Check(lookup);
    }
    Check(sdks[i].OpenBlob(ids[i], BlobOpenMode::ReadOnly, readers[i]));
    for (int warm = 0; warm < (only.empty() ? 6 : 48); ++warm) {
      size_t got = 0;
      Check(readers[i].PRead(0, output.data(), mib, got));
      if (got != mib || std::memcmp(input.data(), output.data(), got)) return 1;
    }
  }

  std::puts("round,layout,bytes,operations,direct_extents,p50_us,p95_us,p99_us");
  for (size_t round = 0; round < 5; ++round) {
    for (size_t layout = 0; layout < names.size(); ++layout) {
      const auto i = (round + layout) % names.size();
      if (!only.empty() && names[i] != only) continue;
      for (const size_t bytes : {size_t{4096}, mib}) {
        const uint64_t before = DirectExtents(sdks[i]);
        std::vector<double> samples(only.empty() ? 32 : bytes == 4096 ? 256 : 64);
        for (size_t j = 0; j < samples.size(); ++j) {
          const size_t offset = j % 4 * mib;
          samples[j] = Read(readers[i], input, output, offset, bytes);
        }
        const auto extents = DirectExtents(sdks[i]) - before;
        std::sort(samples.begin(), samples.end());
        std::printf("%zu,%s,%zu,%zu,%llu,%.3f,%.3f,%.3f\n", round, names[i], bytes, samples.size(),
                    static_cast<unsigned long long>(extents),
                    (samples[samples.size() / 2 - 1] + samples[samples.size() / 2]) / 2,
                    samples[samples.size() - 1 - samples.size() / 20],
                    samples[samples.size() - 1 - samples.size() / 100]);
      }
    }
  }
  for (size_t i = 0; i < names.size(); ++i) {
    if (!only.empty() && names[i] != only) continue;
    Check(readers[i].Close());
    if (only.empty()) Check(sdks[i].DeleteBlob(ids[i]));
  }
  return 0;
}

// Drive identical, verified requests through candidate SDK builds. Setup, warm-up and Blob deletion are untimed.
static int Sweep(std::string_view seeds, std::string_view name, EcLayout ec, bool mixed_only = false) {
  constexpr size_t mib = 1U << 20;
  const auto input = Payload(16 * mib);
  Sdk sdk;
  Check(sdk.Initialize({seeds, 15000}));
  BlobId id;
  if (!ec.stripe_size_bytes || input.size() % ec.stripe_size_bytes) return 2;
  auto lookup = mixed_only ? sdk.LookupBlobId(name, id) : Status{KYTESTORE_NOT_FOUND, {}};
  if (lookup.code == KYTESTORE_NOT_FOUND) {
    Check(sdk.CreateBlob({input.size(), ReplicaType::EcAw, name, ec}, id));
    BlobHandle writer;
    Check(sdk.OpenBlob(id, BlobOpenMode::Append, writer));
    BlobAppendResult range{};
    Check(writer.Append(input, range));
    if (range.offset || range.length != input.size()) return 1;
    Check(writer.Close());
  } else {
    Check(lookup);
  }
  std::array<BlobHandle, 4> readers;
  for (auto& reader : readers) Check(sdk.OpenBlob(id, BlobOpenMode::ReadOnly, reader));
  std::string output(input.size(), 0);
  for (size_t i = 0; i < 4; ++i) Read(readers[0], input, output, i * mib, mib);
  std::puts("workload,bytes,calls,direct_rpcs,p50_us,p99_us,total_mib_s,process_cpu_ms_per_mib");
  auto report = [&](const char* label, size_t bytes, std::vector<double>& samples, uint64_t rpcs, size_t total,
                    Clock::time_point start, std::clock_t cpu) {
    const double seconds = std::chrono::duration<double>(Clock::now() - start).count();
    const double cpu_ms = 1000.0 * (std::clock() - cpu) / CLOCKS_PER_SEC;
    std::sort(samples.begin(), samples.end());
    std::printf("%s,%zu,%zu,%llu,%.1f,%.1f,%.2f,%.3f\n", label, bytes, samples.size(),
                static_cast<unsigned long long>(DirectExtents(sdk) - rpcs), samples[(samples.size() - 1) / 2],
                samples[samples.size() - 1 - samples.size() / 100], total / double(mib) / seconds,
                cpu_ms / (total / double(mib)));
  };
  for (size_t bytes : {size_t{4096}, mib, 4 * mib, 16 * mib}) {
    if (mixed_only) break;
    std::vector<double> latencies(bytes == 4096 ? 512 : (bytes == 16 * mib ? 12 : 32));
    const auto rpcs = DirectExtents(sdk), positions = input.size() / bytes;
    const auto start = Clock::now();
    const auto cpu = std::clock();
    for (size_t i = 0; i < latencies.size(); ++i)
      latencies[i] = Read(readers[0], input, output, (i * 131 % positions) * bytes, bytes);
    report("qd1", bytes, latencies, rpcs, bytes * latencies.size(), start, cpu);
  }
  // Record small-read tail latency while three other handles continuously read 4 MiB on the same SDK.
  constexpr size_t large = 4 * mib, small = 4096;
  std::barrier ready(4);
  std::atomic<bool> done{};
  std::atomic<bool> measuring{!mixed_only};
  std::atomic<size_t> total{};
  std::vector<std::thread> workers;
  for (size_t i = 1; i < readers.size(); ++i)
    workers.emplace_back([&, i] {
      std::string buffer(large, 0);
      ready.arrive_and_wait();
      size_t count = 0, measured = 0;
      while (!done.load(std::memory_order_relaxed)) {
        const bool account = measuring.load(std::memory_order_relaxed);
        Read(readers[i], input, buffer, ((i + count) % 4) * large, large);
        ++count;
        if (account) ++measured;
      }
      total.fetch_add(measured * large, std::memory_order_relaxed);
    });
  std::vector<double> latencies(mixed_only ? 8192 : 1024);
  if (mixed_only) {
    ready.arrive_and_wait();
    const auto warm_until = Clock::now() + std::chrono::seconds(3);
    for (size_t i = 0; Clock::now() < warm_until; ++i)
      Read(readers[0], input, output, (i * 131 % (input.size() / small)) * small, small);
  }
  const auto rpcs = DirectExtents(sdk);
  const auto start = Clock::now();
  const auto cpu = std::clock();
  if (!mixed_only) ready.arrive_and_wait();
  measuring.store(true, std::memory_order_relaxed);
  for (size_t i = 0; i < latencies.size(); ++i)
    latencies[i] = Read(readers[0], input, output, (i * 131 % (input.size() / small)) * small, small);
  done.store(true, std::memory_order_relaxed);
  for (auto& thread : workers) thread.join();
  report("mixed-small", small, latencies, rpcs, total.load() + small * latencies.size(), start, cpu);
  for (auto& reader : readers) Check(reader.Close());
  if (!mixed_only) Check(sdk.DeleteBlob(id));
  return 0;
}
}  // namespace kytestore::bench

int main(int argc, char** argv) {
  if (argc == 3) return kytestore::bench::Run(argv[1], argv[2]);
  if (argc == 4 && std::string_view(argv[3]) == "--mixed")
    return kytestore::bench::Sweep(argv[1], argv[2], {8, 3, 512U << 10}, true);
  if ((argc == 4 || argc == 7) && std::string_view(argv[3]) == "--sweep") {
    kytestore::EcLayout ec{8, 3, 512U << 10};
    if (argc == 7) {
      auto parse = [](std::string_view text, auto& value) {
        auto [end, ec] = std::from_chars(text.data(), text.data() + text.size(), value);
        return ec == std::errc{} && end == text.data() + text.size();
      };
      uint32_t kib;
      if (!parse(argv[4], ec.data_units) || !parse(argv[5], ec.parity_units) || !parse(argv[6], kib) || !kib ||
          kib > (16U << 10))
        return 2;
      ec.stripe_size_bytes = kib << 10;
    }
    return kytestore::bench::Sweep(argv[1], argv[2], ec);
  }
  if (argc == 5 && std::string_view(argv[3]) == "--compare") return kytestore::bench::Run(argv[1], argv[2], argv[4]);
  std::fprintf(stderr,
               "Usage: blob_read_bench COORDINATOR_HOST:PORT BLOB_NAME_PREFIX "
               "[--sweep [D P STRIPE_KIB] | --mixed | --compare replica3|aw8+3|uaw8+3]\n");
  return 2;
}
