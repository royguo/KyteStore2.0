// Shared-clock Cloud benchmark. Every process uses only the installed public Blob API.
#include <algorithm>
#include <array>
#include <bit>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <iostream>
#include <memory>
#include <span>
#include <string>
#include <thread>
#include <vector>

#include "kytestore/cpp/sdk.h"

namespace kytestore::bench {
using Clock = std::chrono::steady_clock;
using Wall = std::chrono::system_clock;
constexpr size_t kAppendBytes = 512 << 10;
constexpr uint64_t kCapacity = 4ULL << 30;
constexpr size_t kPage = 4096;

struct Counts {
  uint64_t ok = 0;                // Successful, fully validated operations completed inside the timed window.
  uint64_t published_blocks = 0;  // Sum of all published 512 KiB blocks seen by this reader across its writer lane.
  uint64_t late = 0;              // Valid replies that arrived after the end of the window.
  uint64_t errors = 0;            // Failed data or metadata calls, including local validation errors.
  int first_error = 0;            // First SDK status, or -1 for an incorrect payload, EOF, or returned range.
  std::array<uint64_t, 32> latency{};    // Bin i counts successful calls completed in at most 2^i microseconds.
  std::array<uint64_t, 30> intervals{};  // Number of timed completions per equal-duration observation interval.

  void Fail(int code) {
    if (!errors || code == -1) first_error = code;
    ++errors;
  }
  bool Check(const Status& status) {
    if (!status.ok()) Fail(status.code);
    return status.ok();
  }
  void Record(Clock::time_point start, Clock::time_point now, Clock::time_point begin, Clock::time_point end) {
    if (now >= end) {
      ++late;
      return;
    }
    const auto us = std::chrono::duration_cast<std::chrono::microseconds>(now - start).count();
    ++latency[std::min<uint64_t>(latency.size() - 1,
                                 std::bit_width(static_cast<uint64_t>(std::max<int64_t>(1, us) - 1)))];
    ++intervals[static_cast<size_t>((now - begin).count() * intervals.size() / (end - begin).count())];
    ++ok;
  }
};

uint64_t Mix(uint64_t x) {
  x ^= x >> 30;
  x *= 0xbf58476d1ce4e5b9ULL;
  x ^= x >> 27;
  x *= 0x94d049bb133111ebULL;
  return x ^ (x >> 31);
}

uint64_t NameSeed(std::string_view name) {
  uint64_t value = 14695981039346656037ULL;
  for (unsigned char c : name) value = (value ^ c) * 1099511628211ULL;
  return value;
}

// Most bytes are independent of offset and can be reused. A stamp on every 4 KiB page binds that data to its Blob
// and logical address. Readers reconstruct the entire payload and compare every byte.
void Base(std::string& buffer, uint64_t seed) {
  for (size_t j = 0; j < buffer.size(); j += sizeof(uint64_t)) {
    const uint64_t word = Mix(seed + j);
    std::memcpy(buffer.data() + j, &word, sizeof(word));
  }
}
void Stamp(std::span<char> buffer, uint64_t seed, uint64_t offset) {
  for (size_t j = 0; j < buffer.size(); j += kPage) {
    const uint64_t word = Mix(seed ^ (offset + j));
    std::memcpy(buffer.data() + j, &word, sizeof(word));
  }
}

struct Window {
  Clock::time_point begin;  // Monotonic instant corresponding to the agreed UTC start across all clients.
  Clock::time_point end;    // Exclusive completion cutoff for throughput accounting.
};

void Write(Sdk& sdk, const std::string& prefix, Window window, BlobCreateOptions options, uint64_t append_limit,
           Counts& out) {
  std::string data(kAppendBytes, '\0');
  for (unsigned seq = 0; Clock::now() < window.end; ++seq) {
    const std::string name = prefix + std::to_string(seq);
    const uint64_t seed = NameSeed(name);
    Base(data, seed);
    BlobId id{};
    BlobHandle handle;
    options.blob_name = name;
    if (!out.Check(sdk.CreateBlob(options, id)) || !out.Check(sdk.OpenBlob(id, BlobOpenMode::Append, handle))) return;
    for (uint64_t offset = 0; offset < kCapacity && Clock::now() < window.end; offset += kAppendBytes) {
      Stamp(data, seed, offset);
      BlobAppendResult result{};
      auto start = Clock::now();
      if (!out.Check(handle.Append(data, result))) break;
      if (result.offset != offset || result.length != kAppendBytes) {
        out.Fail(-1);
        break;
      }
      out.Record(start, Clock::now(), window.begin, window.end);
      if (append_limit && out.ok + out.late >= append_limit) break;
    }
    if (!out.Check(handle.Close()) || out.errors || (append_limit && out.ok + out.late >= append_limit)) return;
  }
}

struct Reader {
  BlobHandle handle;  // Open read-only handle owned by this worker.
  uint64_t blocks;    // Published 512 KiB blocks in the writer's closed Blob.
  uint64_t seed;      // Content seed derived from the original writer's full Blob name.
};

void Read(Sdk& sdk, const std::string& prefix, Window window, size_t io_bytes, Counts& out) {
  std::vector<Reader> readers;
  BlobListPage page;
  std::string cursor;
  do {
    if (!out.Check(sdk.ListBlobs(prefix, cursor, KYTESTORE_BLOB_NAME_PAGE_MAX, page))) return;
    for (const auto& entry : page.entries) {
      BlobStat stat{};
      if (!out.Check(sdk.StatBlob(entry.id, stat))) return;
      if (stat.used_size_bytes % kAppendBytes != 0) {
        out.Fail(-1);
        return;
      }
      // A writer may open its last Blob just before the window ends and close it empty.
      if (stat.used_size_bytes == 0) continue;
      out.published_blocks += stat.used_size_bytes / kAppendBytes;
      Reader reader{{}, stat.used_size_bytes / kAppendBytes, NameSeed(entry.name)};
      if (!out.Check(sdk.OpenBlob(entry.id, BlobOpenMode::ReadOnly, reader.handle))) return;
      readers.emplace_back(std::move(reader));
    }
    if (!page.entries.empty()) cursor = page.entries.back().name;
  } while (page.has_more);
  if (readers.empty()) {
    out.Fail(-1);
    return;
  }
  std::string data(io_bytes, '\0'), expected(kAppendBytes, '\0');
  uint64_t random = NameSeed(prefix);
  size_t last = readers.size();
  for (uint64_t i = 0; Clock::now() < window.end; ++i) {
    // Switch Blobs every 32 random reads so verification reuses the initialized pattern.
    size_t index = (i / 32) % readers.size();
    auto& reader = readers[index];
    if (index != last) Base(expected, reader.seed);
    last = index;
    random = Mix(random + 1);
    const uint64_t slots = reader.blocks * (kAppendBytes / io_bytes);
    const uint64_t offset = (random % slots) * io_bytes;
    // Writes reuse the 512 KiB pattern. Compare the slice at its original position, including each absolute page stamp.
    auto slice = std::span<char>(expected).subspan(offset % kAppendBytes, io_bytes);
    Stamp(slice, reader.seed, offset);
    size_t got = 0;
    auto start = Clock::now();
    if (!out.Check(reader.handle.PRead(offset, data.data(), io_bytes, got))) return;
    auto completed = Clock::now();
    if (got != io_bytes || std::memcmp(data.data(), slice.data(), io_bytes) != 0) {
      out.Fail(-1);
      return;
    }
    out.Record(start, completed, window.begin, window.end);
  }
}

template <size_t N>
void PrintArray(const std::array<uint64_t, N>& items) {
  std::cout << '[';
  for (size_t i = 0; i < N; ++i) std::cout << (i ? "," : "") << items[i];
  std::cout << ']';
}

int Run(int argc, char** argv) {
  if (argc < 10 || argc > 16) {
    std::cerr
        << "usage: mini_cluster_bench append|pread Coordinator WRITER_PREFIX START_EPOCH SECONDS LANES SDK_COUNT "
           "IO_BYTES "
           "replica1|replica3|ec-uaw-4-2 [MAX_APPENDS_PER_LANE [SDK_IO_THREADS [CONNECTIONS_PER_DISK [SDK_RPC_DEPTH "
           "[SDK_MEMORY_MIB [tcp|rdma]]]]]]\n";
    return 2;
  }
  const std::string operation = argv[1], prefix = argv[3];
  const int seconds = std::stoi(argv[5]), lanes = std::stoi(argv[6]), clients = std::stoi(argv[7]);
  const size_t io_bytes = std::stoul(argv[8]);
  const std::string_view protection(argv[9]);
  // Timed campaigns use zero. A bounded append count keeps small UT disk images independent of host speed.
  const uint64_t append_limit = argc >= 11 ? std::stoull(argv[10]) : 0;
  // Campaign receipts pin transport and memory settings so a later SDK default cannot alter a replay.
  const int io_threads = argc >= 12 ? std::stoi(argv[11]) : KYTESTORE_BLOB_DEFAULT_IO_THREADS;
  const int connections = argc >= 13 ? std::stoi(argv[12]) : KYTESTORE_BLOB_DEFAULT_CONNECTIONS_PER_DISK;
  const int rpc_depth = argc >= 14 ? std::stoi(argv[13]) : KYTESTORE_BLOB_DEFAULT_INFLIGHT_RPCS;
  const auto memory_mib = argc >= 15 ? std::stoll(argv[14]) : int64_t(KYTESTORE_BLOB_DEFAULT_MEMORY_BYTES >> 20);
  const std::string_view transport = argc >= 16 ? argv[15] : "tcp";
  if (transport != "tcp" && transport != "rdma") return 2;
  if (rpc_depth < 1 || rpc_depth > KYTESTORE_BLOB_MAX_INFLIGHT_RPCS || memory_mib < 1 || memory_mib > (1 << 20))
    return 2;
  if (connections < 0 || connections > KYTESTORE_BLOB_MAX_CONNECTIONS_PER_DISK) return 2;
  if (io_threads < 1 || io_threads > KYTESTORE_BLOB_MAX_IO_THREADS) return 2;
  if ((operation == "append" && io_bytes != kAppendBytes) ||
      (operation == "pread" && io_bytes != kPage && io_bytes != (32 << 10) && io_bytes != kAppendBytes) ||
      (protection != "replica1" && protection != "replica3" && protection != "ec-uaw-4-2"))
    return 2;
  const uint16_t copies = protection == "replica3" ? 3 : 1;
  const BlobCreateOptions creation =
      protection == "ec-uaw-4-2"
          ? BlobCreateOptions{kCapacity, ReplicaType::EcUaw, {}, {4, 2, kAppendBytes}, 0, kCapacity}
          : BlobCreateOptions{kCapacity, ReplicaType::Replica, {}, {}, copies, kCapacity};
  if ((operation != "append" && operation != "pread") || seconds < 1 || seconds > 900 || clients < 1 ||
      clients > lanes || lanes > 128 || prefix.empty())
    return 2;
  const auto wall_begin = Wall::from_time_t(std::stoll(argv[4]));
  const auto begin = Clock::now() + (wall_begin - Wall::now());
  const Window window{begin, begin + std::chrono::seconds(seconds)};
  if (Clock::now() > window.begin + std::chrono::seconds(2)) {
    std::cerr << "missed the common start time\n";
    return 1;
  }
  std::vector<std::unique_ptr<Sdk>> pool;
  for (int i = 0; i < clients; ++i) {
    auto sdk = std::make_unique<Sdk>();
    SdkOptions options{argv[2]};
    options.transport_protocol = transport == "rdma" ? TransportProtocol::kRDMA : TransportProtocol::kTCP;
    options.io_threads = io_threads;
    options.connections_per_disk = connections;
    options.max_inflight_rpcs = rpc_depth;
    options.max_memory_bytes = uint64_t(memory_mib) << 20;
    options.read_timeout_ms = options.write_timeout_ms = 3000;
    if (!sdk->Initialize(options).ok()) return 1;
    pool.emplace_back(std::move(sdk));
  }
  std::vector<Counts> workers(lanes);
  std::vector<std::thread> threads;
  for (int i = 0; i < lanes; ++i) {
    threads.emplace_back([&, i] {
      std::this_thread::sleep_until(window.begin);
      const std::string lane_prefix = prefix + "-" + std::to_string(i) + "-";
      if (operation == "append") {
        Write(*pool[i % clients], lane_prefix, window, creation, append_limit, workers[i]);
      } else {
        Read(*pool[i % clients], lane_prefix, window, io_bytes, workers[i]);
      }
    });
  }
  for (auto& thread : threads) thread.join();
  Counts total;
  for (const auto& w : workers) {
    total.ok += w.ok;
    total.late += w.late;
    total.published_blocks += w.published_blocks;
    if ((!total.errors && w.errors) || w.first_error == -1) total.first_error = w.first_error;
    total.errors += w.errors;
    for (size_t i = 0; i < w.latency.size(); ++i) total.latency[i] += w.latency[i];
    for (size_t i = 0; i < w.intervals.size(); ++i) total.intervals[i] += w.intervals[i];
  }
  std::cout << "{\"phase\":\"" << operation << "\",\"ops\":" << total.ok << ",\"late\":" << total.late
            << ",\"errors\":" << total.errors << ",\"published_blocks\":" << total.published_blocks
            << ",\"io_bytes\":" << io_bytes << ",\"first_error\":" << total.first_error << ",\"seconds\":" << seconds
            << ",\"epoch\":" << argv[4] << ",\"bins_us\":";
  PrintArray(total.latency);
  std::cout << ",\"interval_ops\":";
  PrintArray(total.intervals);
  std::cout << "}\n";
  return total.errors || !total.ok;
}
}  // namespace kytestore::bench

int main(int argc, char** argv) {
  try {
    return kytestore::bench::Run(argc, argv);
  } catch (const std::exception& e) {
    std::cerr << e.what() << '\n';
    return 2;
  }
}
