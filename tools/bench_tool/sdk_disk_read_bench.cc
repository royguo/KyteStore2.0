// Concurrent handles on the same physical Chunk exercise the disk scheduler independently of replica selection.
#include <algorithm>
#include <array>
#include <barrier>
#include <charconv>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <latch>
#include <span>
#include <string>
#include <thread>
#include <vector>

#include "kytestore/cpp/sdk.h"
#include "protocol/chunk_pages.h"

namespace kytestore::bench {
using Clock = std::chrono::steady_clock;
static void Check(Status s) {
  if (!s.ok()) {
    std::fprintf(stderr, "SDK failure %s (%s)\n", kytestore_status_label(s.code), kytestore_status_label(s.cause_code));
    std::exit(1);
  }
}
static void CheckRead(BlobHandle& handle, const std::string& data, size_t at, std::span<char> buffer) {
  size_t got = 0;
  Check(handle.PRead(at, buffer.data(), buffer.size(), got));
  if (got != buffer.size() || std::memcmp(data.data() + at, buffer.data(), got)) std::abort();
}
// The same benchmark source can be compiled against the previous public header for paired measurements.
template <class Options>
static void Configure(Options& options, unsigned lanes) {
  if constexpr (requires { options.connections_per_disk; })
    options.connections_per_disk = lanes;
  else if (lanes != 1)
    std::exit(2);
}
static void Measure(std::span<BlobHandle> handles, const std::string& data, bool adjacent) {
  constexpr size_t ops = 256, bytes = 4096;
  const size_t depth = handles.size();
  std::vector<double> samples(depth * ops);
  std::barrier ready(static_cast<std::ptrdiff_t>(depth + 1));
  std::vector<std::thread> workers;
  for (size_t q = 0; q < depth; ++q)
    workers.emplace_back([&, q] {
      std::array<char, bytes> buffer;
      CheckRead(handles[q], data, q * bytes, buffer);
      ready.arrive_and_wait();
      for (size_t i = 0; i < ops; ++i) {
        const auto pos = (adjacent ? i * depth + q : i * 131 + q * 31) % (data.size() / bytes) * bytes;
        const auto start = Clock::now();
        CheckRead(handles[q], data, pos, buffer);
        samples[q * ops + i] = std::chrono::duration<double, std::micro>(Clock::now() - start).count();
      }
    });
  ready.arrive_and_wait();
  const auto start = Clock::now();
  for (auto& worker : workers) worker.join();
  const double seconds = std::chrono::duration<double>(Clock::now() - start).count();
  std::sort(samples.begin(), samples.end());
  std::printf("%zu,%s,%zu,%.2f,%.2f,%.2f\n", depth, adjacent ? "neighboring" : "random", samples.size(),
              samples[samples.size() / 2], samples[samples.size() - 1 - samples.size() / 100],
              samples.size() * bytes / (1048576. * seconds));
}
// Publish a page-aligned prefix so Sync can leave its physical Chunk writable. Independent readers keep that
// prefix open while one writer appends eight asynchronous requests at a time to the same Chunk.
static int Mixed(Sdk& sdk, const char* name) {
  constexpr size_t block = 4096, prefix = protocol::kPayloadBytes * 256, readers = 4, ops = 256, depth = 8;
  std::string expected(prefix + ops * block, 0);
  uint32_t value = 17;
  for (auto& byte : expected) {
    value = value * 1664525 + 1013904223;
    byte = char(value >> 24);
  }
  BlobId id;
  BlobHandle writer;
  Check(sdk.CreateBlob({expected.size(), ReplicaType::Replica, name, {}, 1}, id));
  Check(sdk.OpenBlob(id, BlobOpenMode::Append, writer));
  BlobAppendResult result;
  Check(writer.Append(std::string_view(expected).substr(0, prefix), result));
  uint64_t synced = 0;
  Check(writer.SyncBlobMeta(synced));
  if (synced != prefix) return 1;

  class Ack final : public BlobCompletion {
   public:
    Clock::time_point sent;         // Time just before public submission.
    double* latency = nullptr;      // One caller-owned sample in microseconds.
    std::latch* arrived = nullptr;  // Signals the end of this callback's buffer access.
    void Done(Status status) noexcept override {
      Check(std::move(status));
      *latency = std::chrono::duration<double, std::micro>(Clock::now() - sent).count();
      arrived->count_down();
    }
  };
  std::array<BlobHandle, readers> handles;
  for (auto& h : handles) Check(sdk.OpenBlob(id, BlobOpenMode::ReadOnly, h));
  std::array<double, readers * ops> read_us;
  std::array<double, ops> write_us;
  std::array<std::thread, readers> workers;
  std::barrier start(readers + 1);
  for (size_t q = 0; q < readers; ++q)
    workers[q] = std::thread([&, q] {
      std::array<char, block> output;
      CheckRead(handles[q], expected, q * block, output);
      start.arrive_and_wait();
      for (size_t i = 0; i < ops; ++i) {
        const auto begin = Clock::now();
        CheckRead(handles[q], expected, (i * readers + q) % (prefix / block) * block, output);
        read_us[q * ops + i] = std::chrono::duration<double, std::micro>(Clock::now() - begin).count();
      }
    });
  start.arrive_and_wait();
  const auto begin = Clock::now();
  for (size_t i = 0; i < ops; i += depth) {
    std::latch completed(depth);
    std::array<Ack, depth> callbacks;
    std::array<BlobAppendResult, depth> ranges;
    for (size_t j = 0; j < depth; ++j) {
      auto& ack = callbacks[j];
      ack.arrived = &completed;
      ack.latency = &write_us[i + j];
      const auto offset = prefix + (i + j) * block;
      ack.sent = Clock::now();
      Check(writer.AppendAsync(std::string_view(expected).substr(offset, block), ranges[j], ack));
    }
    completed.wait();
    for (size_t j = 0; j < depth; ++j)
      if (ranges[j].offset != prefix + (i + j) * block || ranges[j].length != block) std::abort();
  }
  for (auto& worker : workers) worker.join();
  const double seconds = std::chrono::duration<double>(Clock::now() - begin).count();
  const auto report = [&](const char* op, size_t qd, std::span<double> samples) {
    std::sort(samples.begin(), samples.end());
    std::printf("%zu,%s,%zu,%.2f,%.2f,%.2f\n", qd, op, samples.size(), samples[samples.size() / 2],
                samples[samples.size() - 1 - samples.size() / 100], samples.size() * block / (1048576. * seconds));
  };
  Check(writer.Close());
  for (auto& h : handles) Check(h.Close());
  BlobHandle verify;
  Check(sdk.OpenBlob(id, BlobOpenMode::ReadOnly, verify));
  std::string bytes(expected.size(), 0);
  CheckRead(verify, expected, 0, bytes);
  Check(verify.Close());
  std::puts("depth,workload,requests,p50_us,p99_us,mib_s");
  report("mixed_read", readers, read_us);
  report("mixed_append", depth, write_us);
  return 0;
}
static int Run(const char* seeds, const char* name, unsigned lanes, bool mixed) {
  Sdk sdk;
  SdkOptions options{seeds};
  Configure(options, lanes);
  Check(sdk.Initialize(options));
  if (mixed) return Mixed(sdk, name);
  BlobId id;
  std::string data(4U << 20, 0);
  uint32_t value = 1;
  for (char& c : data) {
    value = value * 1664525 + 1013904223;
    c = char(value >> 24);
  }
  auto s = sdk.LookupBlobId(name, id);
  if (s.code == KYTESTORE_NOT_FOUND) {
    Check(sdk.CreateBlob({data.size(), ReplicaType::Replica, name, {}, 1}, id));
    BlobHandle writer;
    Check(sdk.OpenBlob(id, BlobOpenMode::Append, writer));
    BlobAppendResult result;
    Check(writer.Append(data, result));
    if (result.offset || result.length != data.size()) return 1;
    Check(writer.Close());
  } else
    Check(s);
  std::array<BlobHandle, 16> readers;
  for (auto& r : readers) Check(sdk.OpenBlob(id, BlobOpenMode::ReadOnly, r));
  std::puts("depth,workload,requests,p50_us,p99_us,mib_s");
  for (size_t q : {1, 16})
    for (bool adjacent : {false, true}) Measure(std::span(readers).first(q), data, adjacent);
  for (auto& r : readers) Check(r.Close());
  return 0;
}
}  // namespace kytestore::bench
int main(int argc, char** argv) {
  if ((argc != 4 && argc != 5) || (argc == 5 && std::string_view(argv[4]) != "--mixed")) return 2;
  const std::string_view text(argv[3]);
  uint32_t streams = 0;
  auto [end, error] = std::from_chars(text.begin(), text.end(), streams);
  if (error != std::errc{} || end != text.end()) return 2;
  return kytestore::bench::Run(argv[1], argv[2], streams, argc == 5);
}
