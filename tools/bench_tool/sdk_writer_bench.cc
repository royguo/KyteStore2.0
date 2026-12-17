#include <algorithm>
#include <barrier>
#include <charconv>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <ctime>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

#include "kytestore/cpp/sdk.h"

namespace kytestore::benchmarks {
using Clock = std::chrono::steady_clock;
static void Check(const Status& s, const char* operation) {
  if (!s.ok())
    throw std::runtime_error(std::string(operation) + " " + kytestore_status_label(s.code) + " " + s.message);
}
struct Sample {
  BlobId id{};                    // Blob independently owned by this writer.
  Clock::time_point first{};      // First foreground Append invocation.
  Clock::time_point last{};       // Last validated Append receipt.
  unsigned busy_retries = 0;      // Explicit application retries of definitively rejected metadata calls.
  double sync_ms = 0;             // Optional explicit Sync latency in milliseconds; zero when disabled.
  double close_ms = 0;            // Foreground Close latency in milliseconds.
  std::vector<double> append_ms;  // Individual Append latencies in milliseconds.
  std::string error;              // Nonempty invalidates the entire sample.
};
static double Ms(Clock::duration d) { return std::chrono::duration<double, std::milli>(d).count(); }
static double P99(std::vector<double>& values) {
  std::sort(values.begin(), values.end());
  return values[values.size() - 1 - values.size() / 100];
}

// Read unlabeled integer gauges after the timed phase so metrics collection cannot delay dispatch.
static uint32_t Gauge(std::string_view metrics, std::string_view name) {
  const auto pos = metrics.find(name);
  if (pos == metrics.npos) throw std::runtime_error("missing SDK gauge " + std::string(name));
  auto value = metrics.substr(pos + name.size());
  value = value.substr(0, value.find('\n'));
  uint32_t out = 0;
  auto [end, ec] = std::from_chars(value.data(), value.data() + value.size(), out);
  if (ec != std::errc{} || end != value.data() + value.size()) throw std::runtime_error("invalid SDK gauge");
  return out;
}

static int Run(int argc, char** argv) {
  if (argc != 8) throw std::runtime_error("Coordinator WRITERS BLOBS BLOB_MIB APPEND_KIB IO_THREADS LANES");
  const unsigned writers = std::stoul(argv[2]), count = std::stoul(argv[3]), threads = std::stoul(argv[6]);
  const uint64_t size = std::stoull(argv[4]) << 20, block = std::stoull(argv[5]) << 10;
  if (!writers || writers > count || count % writers || block < 4096 || !count || !block || size % block ||
      block > (64U << 20) || !size)
    throw std::runtime_error("invalid concurrency or sizes");
  const bool sync_before_close = std::getenv("KYTE_BENCH_SYNC_BEFORE_CLOSE");
  const char* verify = std::getenv("KYTE_BENCH_VERIFY_DATA");
  const bool full_read = verify && std::string_view(verify) == "all";
  if (verify && !full_read && std::string_view(verify) != "ends")
    throw std::runtime_error("KYTE_BENCH_VERIFY_DATA must be ends or all");
  SdkOptions options{argv[1]};
  options.io_threads = threads;
  options.connections_per_disk = std::stoul(argv[7]);
  const char* permits = std::getenv("KYTE_BENCH_MAX_INFLIGHT_RPCS");
  if (permits) options.max_inflight_rpcs = std::stoul(permits);
  options.max_memory_bytes = UINT64_C(4) << 30;
  options.request_timeout_ms = 30000;
  options.read_timeout_ms = options.write_timeout_ms = 5000;
  Sdk sdk;
  Check(sdk.Initialize(options), "initialize");
  std::vector<Sample> samples(count);
  // Positional input distinguishes a replayed or reordered stripe from the one that was acknowledged.
  std::vector<std::string> data(writers, std::string(verify ? size : block, 0));
  for (unsigned i = 0; i < writers; ++i) {
    uint32_t seed = i + 1;
    for (auto& byte : data[i]) {
      seed = seed * 1664525U + 1013904223U;
      byte = char(seed >> 24);
    }
  }
  Clock::time_point begin;
  std::clock_t cpu_start{};
  std::barrier gate(writers, [&]() noexcept {
    cpu_start = std::clock();
    begin = Clock::now();
  });
  std::barrier phase(writers);
  std::vector<std::thread> callers;
  const auto prefix = "sdk-writers-" + std::to_string(Clock::now().time_since_epoch().count()) + "-";
  for (unsigned i = 0; i < writers; ++i)
    callers.emplace_back([&, i] {
      gate.arrive_and_wait();
      for (unsigned n = i; n < count; n += writers) {
        auto& sample = samples[n];
        try {
          auto control = [&](const char* operation, auto&& call) {
            const auto until = Clock::now() + std::chrono::seconds(30);
            for (;;) {
              auto status = call();
              if (status.code != KYTESTORE_BUSY || Clock::now() >= until) {
                Check(status, operation);
                return;
              }
              ++sample.busy_retries;
              std::this_thread::sleep_for(std::chrono::milliseconds(10));
            }
          };
          auto name = prefix + std::to_string(n);
          control("create", [&] {
            return sdk.CreateBlob({size, ReplicaType::EcUaw, name, {4, 2, 512U << 10}, 0, size}, sample.id);
          });
          BlobHandle handle;
          control("open", [&] { return sdk.OpenBlob(sample.id, BlobOpenMode::Append, handle); });
          sample.append_ms.reserve(size / block);
          phase.arrive_and_wait();
          sample.first = Clock::now();
          for (uint64_t at = 0; at < size; at += block) {
            BlobAppendResult result;
            auto start = Clock::now();
            Check(handle.Append(std::string_view(data[i]).substr(verify ? at : 0, block), result), "append");
            sample.last = Clock::now();
            if (result.offset != at || result.length != block) throw std::runtime_error("incorrect Append range");
            sample.append_ms.push_back(Ms(sample.last - start));
          }
          phase.arrive_and_wait();
          if (sync_before_close) {
            uint64_t synced_end = 0;
            const auto sync = Clock::now();
            control("sync", [&] { return handle.SyncBlobMeta(synced_end); });
            sample.sync_ms = Ms(Clock::now() - sync);
            if (synced_end != size) throw std::runtime_error("incorrect Sync EOF");
          }
          const auto close = Clock::now();
          control("close", [&] { return handle.Close(); });
          sample.close_ms = Ms(Clock::now() - close);
        } catch (const std::exception& ex) {
          sample.error = ex.what();
          phase.arrive_and_drop();
          return;
        }
      }
    });
  for (auto& thread : callers) thread.join();
  const auto end = Clock::now();
  const double cpu_cores = (std::clock() - cpu_start) * 1000.0 / CLOCKS_PER_SEC / Ms(end - begin);
  double append_window_ms = 0;
  for (unsigned base = 0; base < count; base += writers) {
    auto first = end, last = begin;
    for (unsigned i = base; i < base + writers; ++i) {
      first = std::min(first, samples[i].first);
      last = std::max(last, samples[i].last);
    }
    append_window_ms += Ms(last - first);
  }
  std::string metrics;
  Check(sdk.GetMetricsText(metrics), "metrics");
  const auto depth = Gauge(metrics, "\nkytestore_sdk_blob_inflight_rpcs_limit ");
  const auto peak = Gauge(metrics, "\nkytestore_sdk_blob_inflight_rpcs_peak ");
  unsigned retries = 0, verification_retries = 0;
  const char* recheck = std::getenv("KYTE_BENCH_VERIFY_READ_RETRY_MS");
  const auto retry_window = std::chrono::milliseconds(recheck ? std::stoul(recheck) : 0);
  std::vector<double> closes, syncs, appends;
  // Validate published bytes after closing, outside the measured Append window.
  for (unsigned i = 0; i < count; ++i) {
    auto& s = samples[i];
    if (!s.error.empty() || s.append_ms.empty())
      throw std::runtime_error("writer " + std::to_string(i) + ": " + s.error);
    retries += s.busy_retries;
    closes.push_back(s.close_ms);
    syncs.push_back(s.sync_ms);
    appends.insert(appends.end(), s.append_ms.begin(), s.append_ms.end());
    BlobHandle reader;
    Check(sdk.OpenBlob(s.id, BlobOpenMode::ReadOnly, reader), "reopen");
    const auto expected = std::string_view(data[i % writers]);
    std::string bytes(full_read ? block : 4096, 0);
    auto verify_range = [&](uint64_t at) {
      size_t got = 0;
      // The default verifies the first reply. An optional recovery window counts explicit application retries
      // outside the timed workload. Even a transient error must expose zero valid bytes.
      const auto until = Clock::now() + retry_window;
      for (;;) {
        const auto status = reader.PRead(at, bytes.data(), bytes.size(), got);
        if (status.ok()) break;
        if (got != 0) throw std::runtime_error("failed verification read exposed partial bytes");
        const bool transient = status.code == KYTESTORE_UNAVAILABLE || status.code == KYTESTORE_IO_TIMEOUT ||
                               status.code == KYTESTORE_DEADLINE_EXCEEDED;
        if (!transient || Clock::now() >= until) Check(status, "read");
        ++verification_retries;
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
      }
      if (got != bytes.size() || std::string_view(bytes) != expected.substr(at % expected.size(), got))
        throw std::runtime_error("incorrect published bytes");
    };
    if (full_read) {
      for (uint64_t at = 0; at < size; at += block) verify_range(at);
    } else {
      verify_range(0);
      verify_range(size - bytes.size());
    }
    Check(reader.Close(), "close reader");
  }
  const double mib = double(size) * count / (1U << 20);
  std::printf(
      "writers,blobs,blob_mib,append_kib,io_threads,lanes,logical_mib,append_window_ms,foreground_ms,append_mib_s,blob_"
      "mib_s,append_p99_ms,close_p99_ms,control_busy_retries,sdk_cpu_cores,sync_p99_ms,verification_read_retries,depth,"
      "rpc_peak\n");
  std::printf("%u,%u,%llu,%llu,%u,%u,%.0f,%.3f,%.3f,%.2f,%.2f,%.3f,%.3f,%u,%.2f,%.3f,%u,%u,%u\n", writers, count,
              (unsigned long long)(size >> 20), (unsigned long long)(block >> 10), threads,
              options.connections_per_disk, mib, append_window_ms, Ms(end - begin), mib * 1000 / append_window_ms,
              mib * 1000 / Ms(end - begin), P99(appends), P99(closes), retries, cpu_cores, P99(syncs),
              verification_retries, depth, peak);
  std::fflush(stdout);
  return 0;
}
}  // namespace kytestore::benchmarks
int main(int argc, char** argv) {
  try {
    return kytestore::benchmarks::Run(argc, argv);
  } catch (const std::exception& ex) {
    std::fprintf(stderr, "%s\n", ex.what());
    return 1;
  }
}
