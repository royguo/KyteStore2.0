// Fixed-width names and an independent ID list allow a full check after replacing all owners.
#include <algorithm>
#include <atomic>
#include <charconv>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <fstream>
#include <numeric>
#include <random>
#include <thread>

#include "boundary.h"
#include "budget.h"
#include "data_metrics.h"
#include "neofs/sdk.h"

namespace neofs::sdk::scale {
using Clock = std::chrono::steady_clock;
static void Require(bool condition, const char* op, int code = 0) {
  if (condition) return;
  std::fprintf(stderr, "scale check failed op=%s code=%d\n", op, code);
  std::abort();
}
static void Check(const Status& s, const char* op) { Require(s.ok(), op, s.code); }
static std::string Name(unsigned i) {
  char buf[32];
  std::snprintf(buf, sizeof(buf), "sample-%010u", i);
  return buf;
}
class Test {
 public:
  Test(std::string endpoint, uint16_t shards, unsigned count, unsigned bytes)
      : shards_(shards), bytes_(bytes), ids_(count) {
    Options options;
    options.resources = neofs::sdk::bench::ClientBudget();
    options.shard_count = shards;
    if (auto* limit = std::getenv("NEOFS_BENCH_READ_RPC_ITEMS")) {
      std::string_view value(limit);
      auto end = limit + value.size();
      auto parsed = std::from_chars(limit, end, options.max_reads_per_rpc.emplace());
      Require(parsed.ec == std::errc{} && parsed.ptr == end, "read RPC limit");
    }
    options.coordinator_endpoints = std::move(endpoint);
    Check(client_.Open(options), "open");
  }
  void Create(unsigned threads, unsigned batch, std::string_view mode, const std::string& file, uint16_t width) {
    Entry dir;
    Check(client_.Mkdir("/", "corpus", dir, {.stripe_count = width}), "mkdir");
    Check(client_.OpenDir("/corpus", dir_), "open corpus");
    auto before = Snapshot();
    bench::Boundary(true);
    auto start = Clock::now();
    std::vector<unsigned> order(ids_.size());
    std::iota(order.begin(), order.end(), 0);
    if (mode == "hash") {
      std::vector<uint64_t> hashes(ids_.size());
      for (unsigned i : order) hashes[i] = DirectoryHash(Name(i));
      std::sort(order.begin(), order.end(), [&](unsigned l, unsigned r) {
        // Keep each shard contiguous and exploit hash-order locality inside a shard.
        if (hashes[l] % width != hashes[r] % width) return hashes[l] % width < hashes[r] % width;
        return hashes[l] < hashes[r];
      });
    }
    // Allocate contiguous regions to callers, so independent workers can hit distinct owners.
    std::vector<std::thread> jobs;
    for (unsigned n = 0; n < threads; ++n)
      jobs.emplace_back([&, n] {
        auto begin = ids_.size() * n / threads;
        auto end = ids_.size() * (n + 1) / threads;
        for (size_t pos = begin; pos < end; pos += batch) {
          auto size = std::min<size_t>(batch, end - pos);
          std::vector<BatchResult> results;
          if (mode == "ingest") {
            std::vector<FileSource> sources;
            sources.reserve(size);
            for (size_t i = 0; i < size; ++i) {
              auto id = order[pos + i];
              sources.push_back({Name(id), bytes_, [this, id](uint64_t offset, uint32_t count, std::string& out) {
                                   out.assign(Contents(id), offset, count);
                                   return Status{};
                                 }});
            }
            Check(client_.IngestFiles(dir_, sources, results), "ingest");
          } else {
            std::vector<FileInput> items;
            items.reserve(size);
            for (size_t i = 0; i < size; ++i) items.push_back({Name(order[pos + i]), Contents(order[pos + i])});
            Check(client_.CreateFiles(dir_, items, results), "create");
          }
          Require(results.size() == size, "batch size");
          for (size_t i = 0; i < size; ++i) {
            Check(results[i].status, "create item");
            const auto& e = results[i].entry;
            Require(e.name == Name(order[pos + i]) && !e.directory && e.size == bytes_ && e.inode != 0, "attributes");
            ids_[order[pos + i]] = e.inode;
          }
        }
      });
    for (auto& job : jobs) job.join();
    Report(mode == "ingest" ? "create-ingest"
           : mode == "hash" ? "create-hash"
                            : "create-input",
           ids_.size(), before, start);
    auto sorted_ids = ids_;
    std::sort(sorted_ids.begin(), sorted_ids.end());
    Require(std::adjacent_find(sorted_ids.begin(), sorted_ids.end()) == sorted_ids.end(), "duplicate inode");
    std::ofstream out(file);
    out << dir.inode << '\n';
    for (auto id : ids_) out << id << '\n';
    out.close();
    Require(out.good(), "oracle write");
  }
  void Recover(const std::string& file) {
    std::ifstream in(file);
    Inode expected;
    in >> expected;
    for (auto& id : ids_) in >> id;
    Require(in.good(), "oracle read");
    Entry e;
    Check(client_.Stat("/", "corpus", e), "root lookup");
    Require(e.inode == expected, "directory changed");
    Check(client_.OpenDir("/corpus", dir_), "reopen corpus");
  }
  void CheckPlacement(uint16_t width) {
    // Check every actual inode, before and after recovery, outside the throughput timing.
    bench::Boundary(true);
    Check(client_.GetDirectoryShards(dir_, owners_), "directory owners");
    Require(owners_.size() == width, "directory width");
    std::vector<size_t> counts(shards_);
    for (size_t i = 0; i < ids_.size(); ++i) {
      const auto actual = static_cast<uint16_t>(ids_[i]);
      Require(actual < shards_ && actual == owners_[DirectoryHash(Name(i)) % width], "directory placement");
      ++counts[actual];
    }
    std::printf("{\"phase\":\"stripe-placement\",\"width\":%u,\"files_per_shard\":[", width);
    for (size_t i = 0; i < counts.size(); ++i) std::printf("%s%zu", i ? "," : "", counts[i]);
    std::puts("]}");
    std::fflush(stdout);
    bench::Boundary(false);
  }
  void CheckContents(ReadOrder order) {
    if (!bytes_) return;
    auto before = Snapshot();
    bench::Boundary(true);
    auto start = Clock::now();
    for (size_t first = 0; first < ids_.size(); first += kMaxReadBatch) {
      std::vector<std::string> names;
      for (size_t i = first; i < std::min(first + kMaxReadBatch, ids_.size()); ++i) names.push_back(Name(i));
      std::vector<BatchResult> results;
      Check(client_.PRead(dir_, names, results, order), "verify data");
      Require(results.size() == names.size(), "data count");
      for (size_t i = 0; i < names.size(); ++i) {
        const auto& r = results[i];
        Check(r.status, "data item");
        Require(r.entry.name == names[i] && r.entry.inode == ids_[first + i] && r.data == Contents(first + i),
                "payload");
      }
    }
    Report(order == ReadOrder::kDirectoryHash ? "verify-content-hash" : "verify-content", ids_.size(), before, start);
  }
  void Walk(bool parallel) {
    auto before = Snapshot();
    bench::Boundary(true);
    auto start = Clock::now();
    auto jobs = parallel ? owners_.size() : 1;
    std::vector<std::vector<unsigned>> checked(jobs);
    std::vector<std::thread> readers;
    for (size_t t = 0; t < jobs; ++t)
      readers.emplace_back([&, t] {
        Listing page;
        do {
          auto s = parallel ? client_.ListShard(dir_, owners_[t], page.next, kMaxList, page)
                            : client_.ListFiles(dir_, page.next, kMaxList, page);
          Check(s, "list");
          for (const auto& e : page.entries) {
            Require(e.name.starts_with("sample-") && e.name.size() == 17, "name");
            unsigned i = 0;
            auto [p, ec] = std::from_chars(e.name.data() + 7, e.name.data() + e.name.size(), i);
            Require(ec == std::errc{} && p == e.name.data() + e.name.size() && i < ids_.size(), "suffix");
            Require(ids_[i] == e.inode && e.size == bytes_ && !e.directory, "identity");
            if (parallel) Require(static_cast<uint16_t>(e.inode) == owners_[t], "shard");
            checked[t].push_back(i);
          }
        } while (!page.next.empty());
      });
    for (auto& t : readers) t.join();
    std::vector<bool> seen(ids_.size());
    for (auto& part : checked)
      for (auto i : part) {
        Require(!seen[i], "duplicate name");
        seen[i] = true;
      }
    Require(std::find(seen.begin(), seen.end(), false) == seen.end(), "missing name");
    Report(parallel ? "list-shards" : "list", ids_.size(), before, start);
  }
  void Sample() {
    auto before = Snapshot();
    bench::Boundary(true);
    auto start = Clock::now();
    std::mt19937 gen(2189);
    constexpr size_t count = 4096;
    for (size_t n = 0; n < count; n += kMaxBatch) {
      std::vector<std::string> names;
      std::vector<Inode> expected;
      for (size_t i = 0; i < kMaxBatch; ++i) {
        unsigned idx = gen() % ids_.size();
        names.push_back(i % 4 == 0 ? "absent-" + Name(idx) : Name(idx));
        expected.push_back(i % 4 == 0 ? 0 : ids_[idx]);
      }
      std::vector<BatchResult> results;
      Check(client_.StatMany(dir_, names, results), "point samples");
      Require(results.size() == names.size(), "sample count");
      for (size_t i = 0; i < names.size(); ++i) {
        if (expected[i])
          Require(results[i].status.ok() && results[i].entry.inode == expected[i], "point result");
        else
          Require(results[i].status.code == KYTESTORE_NOT_FOUND, "negative lookup");
      }
    }
    Report("sample", count, before, start);
  }

 private:
  // Each full-size record contains its index and binary data. No per-file random generator in the timed path.
  std::string Contents(unsigned i) const {
    std::string value(bytes_, static_cast<char>(i));
    for (unsigned b = 0; b < std::min(bytes_, 4u); ++b) value[b] = static_cast<char>(i >> (b * 8));
    return value;
  }
  Stats Snapshot() {
    client_stats_ = client_.GetClientStats();
    Stats total;
    for (unsigned i = 0; i < shards_; ++i) {
      Stats s;
      Check(client_.GetStats(i, s), "stats");
      total.read_ranges += s.read_ranges;
      total.gap_bytes += s.gap_bytes;
      total.read_calls += s.read_calls;
      total.page_reads += s.page_reads;
      total.page_hits += s.page_hits;
      total.pages += s.pages;
      total.segments += s.segments;
      total.live_bytes += s.live_bytes;
      bench::AddData(total, s);
      total.syncs += s.syncs;
      total.append_us += s.append_us;
      total.sync_us += s.sync_us;
      total.appended_bytes += s.appended_bytes;
      total.relocation_read_bytes += s.relocation_read_bytes;
      total.copied_bytes += s.copied_bytes;
      total.relocated_bytes += s.relocated_bytes;
      total.recovery_us += s.recovery_us;
      total.replay_bytes += s.replay_bytes;
      total.recovery_page_bytes += s.recovery_page_bytes;
      total.checkpoint_bytes += s.checkpoint_bytes;
      total.collections += s.collections;
      total.delta_records += s.delta_records;
    }
    return total;
  }
  void Report(const char* phase, size_t count, const Stats& before, Clock::time_point start) {
    auto elapsed = std::chrono::duration<double>(Clock::now() - start).count();
    const auto previous = client_stats_;
    auto b = Snapshot();
    std::printf(
        "{\"phase\":\"%s\",\"seconds\":%.6f,\"operations\":%zu,\"entries_s\":%.1f,\"ranges\":%lu,\"gap_bytes\":%lu,"
        "\"read_calls\":%lu,\"read_rpcs\":%lu,"
        "\"page_reads\":%lu,\"page_hits\":%lu,\"syncs\":%lu,\"pages\":%lu,\"segments\":%lu,\"live\":%lu,\"storage\":%"
        "lu,"
        "\"recovery_us\":%lu,\"collections\":%lu,\"appended\":%lu,\"gc_bytes\":%lu,\"relocated\":%lu,\"replay\":%lu,"
        "\"recovery_page_bytes\":%lu,\"relocation_read_bytes\":%lu,"
        "\"checkpoint\":%lu,\"deltas\":%lu,\"create_rpcs\":%lu,\"file_bytes\":%u,\"append_us\":%lu,\"sync_us\":%lu%s}"
        "\n",
        phase, elapsed, count, count / elapsed, b.read_ranges - before.read_ranges, b.gap_bytes - before.gap_bytes,
        b.read_calls - before.read_calls, client_stats_.read_rpcs - previous.read_rpcs,
        b.page_reads - before.page_reads, b.page_hits - before.page_hits, b.syncs - before.syncs, b.pages, b.segments,
        b.live_bytes, b.storage_bytes, b.recovery_us, b.collections, b.appended_bytes - before.appended_bytes,
        b.copied_bytes - before.copied_bytes, b.relocated_bytes, b.replay_bytes, b.recovery_page_bytes,
        b.relocation_read_bytes, b.checkpoint_bytes, b.delta_records - before.delta_records,
        client_stats_.create_rpcs - previous.create_rpcs, bytes_, b.append_us - before.append_us,
        b.sync_us - before.sync_us, bench::DataFields(b, before).c_str());
    std::fflush(stdout);
    bench::Boundary(false);
  }
  Client client_;                 // Native SDK using the public package, shared across concurrent callers.
  uint16_t shards_;               // Number of distinct owners.
  unsigned bytes_;                // Payload bytes per file, independent of the name order.
  ClientStats client_stats_;      // Cumulative SDK sends at the last phase boundary.
  DirectoryHandle dir_;           // Ordinary or explicitly striped test directory.
  std::vector<Inode> ids_;        // Index by numeric filename suffix, populated independently of enumeration.
  std::vector<uint16_t> owners_;  // Actual participants for this directory, in cursor order.
};
}  // namespace neofs::sdk::scale

int main(int argc, char** argv) {
  if (argc != 12) return 2;
  unsigned width = 0;
  std::string_view stripes(argv[10]);
  auto [end, ec] = std::from_chars(stripes.begin(), stripes.end(), width);
  if (ec != std::errc{} || end != stripes.end()) return 2;
  const bool hash = std::string_view(argv[11]) == "hash";
  if (!hash && std::string_view(argv[11]) != "input") return 2;
  auto shards = std::stoul(argv[2]);
  auto count = std::stoul(argv[3]);
  auto threads = std::stoul(argv[4]);
  auto batch = std::stoul(argv[5]);
  std::string_view mode = argv[6];
  auto bytes = std::stoul(argv[9]);
  if (!count || count > 10000000 || !shards || shards > 16 || !width || width > shards || !threads || threads > 16 ||
      !batch || bytes > neofs::sdk::kMaxFileBytes ||
      batch > (mode == "ingest" || mode == "verify" ? neofs::sdk::kMaxIngestBatch : neofs::sdk::kMaxBatch))
    return 2;
  neofs::sdk::scale::Test test(argv[1], shards, count, bytes);
  if (mode == "verify")
    test.Recover(argv[7]);
  else if (mode == "input" || mode == "hash" || mode == "ingest")
    test.Create(threads, batch, mode, argv[7], width);
  else
    return 2;
  test.CheckPlacement(width);
  for (unsigned n = 0; n < std::stoul(argv[8]); n++) {
    test.Walk(false);
    if (width > 1) test.Walk(true);
    test.Sample();
  }
  if (mode == "verify")
    test.CheckContents(hash ? neofs::sdk::ReadOrder::kDirectoryHash : neofs::sdk::ReadOrder::kInput);
}
