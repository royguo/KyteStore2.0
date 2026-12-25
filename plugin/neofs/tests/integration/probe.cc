#include <unistd.h>

#include <array>
#include <atomic>
#include <filesystem>
#include <fstream>
#include <set>
#include <thread>

#include "../check.h"
#include "kytestore/cpp/sdk.h"
#include "sdk/rpc/inode_client.h"

namespace neofs::test {
static void Observe(const Options& options, const sdk::internal::InodeClient& sdk) {
  kytestore::Sdk inspect;
  kytestore::SdkOptions connection;
  connection.coordinator_endpoints = options.coordinator_endpoints;
  OK(inspect.Initialize(connection));
  for (uint16_t i = 0; i < options.shard_count; ++i) {
    Stats stats;
    kytestore::BlobStat stat{};
    const std::string name = "neofs.shard." + std::to_string(i);
    auto sample = [&](Stats& result) { OK(sdk.GetStats(i, result)); };
    auto inventory = [&]() {
      kytestore_lease_state_t grant{};
      OK(inspect.InspectLease(options.namespace_id, name, grant));
      kytestore::BlobListPage page;
      OK(inspect.ListBlobs(name + ".segment.", "", 128, page, options.namespace_id));
      const auto reserved = stats.data_ready + stats.data_unpublished;
      if (page.has_more || page.entries.size() != stats.segments + stats.data_segments + reserved) return false;
      uint64_t empty = 0;
      bool present = false;
      uint64_t used = 0, meta_physical = 0, data_physical = 0;
      for (const auto& item : page.entries) {
        kytestore::BlobStat part;
        const auto status = inspect.StatBlob(item.id, part);
        if (status.code == KYTESTORE_NOT_FOUND) return false;
        OK(status);
        CHECK(part.replica_count == 3);
        if (item.name.ends_with(".data") && !part.used_size_bytes) ++empty;
        used += part.used_size_bytes;
        kytestore::NamespaceUsage usage{};
        OK(kytestore::Sdk::EstimateBlobUsage(part, usage));
        (item.name.ends_with(".data") ? data_physical : meta_physical) += usage.physical_bytes;
        if (item.id.low == grant.head.low && item.id.high == grant.head.high) {
          stat = part;
          present = true;
        }
      }
      return empty == reserved && present && stat.used_size_bytes == stats.tail_bytes &&
             used == stats.ReachableUsage().logical_bytes && stats.meta_physical_bytes == meta_physical &&
             stats.data_physical_bytes == data_physical &&
             stats.ReachableUsage().physical_bytes == meta_physical + data_physical &&
             stats.data_live_bytes <= stats.data_storage_bytes;
    };
    CHECK(CheckStableStorage(stats, sample, inventory));
    std::printf(
        "shard=%u replicas=%u capacity=%lu pages=%lu live=%lu tail=%lu misses=%lu hits=%lu "
        "mutations=%lu appends=%lu syncs=%lu gc=%lu copied=%lu replay=%lu segments=%lu storage=%lu checkpoint=%lu "
        "data_gc_bytes=%lu recovery_read=%lu\n",
        i, stat.replica_count, stat.capacity_bytes, stats.pages, stats.live_bytes, stats.tail_bytes, stats.page_reads,
        stats.page_hits, stats.mutations, stats.appends, stats.syncs, stats.collections, stats.copied_bytes,
        stats.replay_bytes, stats.segments, stats.storage_bytes, stats.checkpoint_bytes, stats.data_gc_bytes,
        stats.recovery_page_bytes);
  }
}
static std::string Name(int n) { return "sample-" + std::to_string(n); }
static std::string Contents(int n) { return std::string(256, static_cast<char>(n)); }
static std::set<std::string> Walk(const sdk::internal::InodeClient& sdk, Inode parent, uint32_t limit) {
  Listing page;
  std::set<std::string> result;
  do {
    OK(sdk.ListFiles(parent, page.next, limit, page));
    CHECK(page.entries.size() <= limit);
    for (auto& e : page.entries) CHECK(result.insert(e.name).second);
  } while (!page.next.empty());
  return result;
}
static void Populate(sdk::internal::InodeClient& a, sdk::internal::InodeClient& b, Inode dir) {
  constexpr int kThreads = 8;
  std::atomic<int> winner = 0;
  std::vector<std::thread> threads;
  for (int worker = 0; worker < kThreads; ++worker) {
    threads.emplace_back([&, worker] {
      sdk::internal::InodeClient& writer = (worker & 1) ? a : b;
      Entry e;
      auto s = writer.CreateFile(dir, "contended", e);
      CHECK(s.ok() || s.code == KYTESTORE_ALREADY_EXISTS);
      if (s.ok()) ++winner;
      for (int i = worker; i < 96; i += kThreads) {
        OK(writer.CreateFile(dir, Name(i), e, Contents(i)));
        std::string read;
        OK(((worker & 1) ? b : a).ReadFile(dir, Name(i), read));
        CHECK(read == Contents(i));
      }
    });
  }
  for (auto& thread : threads) thread.join();
  CHECK(winner == 1);
  OK(a.Unlink(dir, "contended"));
  OK(b.Rename(dir, Name(7), dir, "renamed"));
  OK(a.Unlink(dir, Name(10)));
  for (int i = 0; i < 46; ++i) OK(a.WriteFile(dir, Name(0), std::string(1300, 'A' + i % 26)));
  OK(b.WriteFile(dir, Name(0), Contents(0)));
}
static void Verify(sdk::internal::InodeClient& sdk, Inode dir) {
  auto names = Walk(sdk, dir, 7);
  CHECK(names.size() == 95);
  for (int i = 0; i < 96; i++) {
    auto name = i == 7 ? "renamed" : Name(i);
    std::string data;
    if (i == 10) {
      CHECK(sdk.ReadFile(dir, name, data).code == KYTESTORE_NOT_FOUND);
      continue;
    }
    CHECK(names.contains(name));
    OK(sdk.ReadFile(dir, name, data));
    CHECK(data == Contents(i));
  }
  Entry e;
  CHECK(sdk.ResolveFile(dir, Name(7), {&e}).code == KYTESTORE_NOT_FOUND);
  CHECK(sdk.Rmdir(kRoot, "train").code == KYTESTORE_BUSY);
}
static void Batch(sdk::internal::InodeClient& sdk, Inode dir) {
  std::vector<FileInput> create;
  std::vector<std::string> names;
  for (unsigned i = 0; i < kMaxBatch; i++) {
    names.push_back("bulk-" + Name(i));
    create.push_back({names.back(), Contents(i)});
  }
  std::vector<BatchResult> results;
  CHECK(sdk.CreateFiles(dir, {}, results).code == KYTESTORE_INVALID_ARGUMENT);
  CHECK(sdk.LookupMany(dir, std::vector<std::string>(kMaxReadBatch + 1, "ok"), results).code ==
        KYTESTORE_INVALID_ARGUMENT);
  CHECK(sdk.CreateFiles(dir, {{"partial", "x"}, {"bad/name", "no"}}, results).code == KYTESTORE_INVALID_ARGUMENT);
  CHECK(sdk.CreateFiles(dir, {{"partial", "x"}, {"large", std::string(kMaxFileBytes + 1, 'x')}}, results).code ==
        KYTESTORE_REQUEST_TOO_LARGE);
  Entry e;
  CHECK(sdk.ResolveFile(dir, "partial", {&e}).code == KYTESTORE_NOT_FOUND);
  OK(sdk.CreateFiles(dir, create, results));
  CHECK(results.size() == names.size());
  for (size_t i = 0; i < results.size(); ++i) {
    OK(results[i].status);
    CHECK(results[i].entry.name == names[i] && results[i].entry.size == Contents(i).size());
  }
  auto entries = results;
  OK(sdk.LookupMany(dir, names, results));
  for (size_t i = 0; i < results.size(); ++i) {
    OK(results[i].status);
    CHECK(results[i].entry.name == names[i] && results[i].entry.inode == entries[i].entry.inode);
  }
  OK(sdk.PRead(dir, names, results));
  for (size_t i = 0; i < names.size(); ++i) {
    OK(results[i].status);
    CHECK(results[i].entry.inode == entries[i].entry.inode && results[i].entry.name == names[i] &&
          results[i].data == Contents(i));
  }
  OK(sdk.CreateFiles(dir, {{"duplicate", "first"}, {"duplicate", "second"}}, results));
  CHECK(results[0].status.ok() && results[1].status.code == KYTESTORE_ALREADY_EXISTS);
  OK(sdk.LookupMany(dir, {"duplicate", "absent", "duplicate"}, results));
  CHECK(results[0].entry.inode == results[2].entry.inode && results[1].status.code == KYTESTORE_NOT_FOUND);
  std::string data;
  OK(sdk.ReadFile(dir, "duplicate", data));
  CHECK(data == "first");
  OK(sdk.WriteFiles(dir, {{"duplicate", "first-update"}, {"absent", "lost"}, {"duplicate", "last-update"}}, results));
  CHECK(results[0].status.ok() && results[1].status.code == KYTESTORE_NOT_FOUND && results[2].status.ok());
  OK(sdk.ReadFile(dir, "duplicate", data));
  CHECK(data == "last-update");
  OK(sdk.PRead(dir, {"absent", "duplicate", "duplicate"}, results));
  CHECK(results[0].status.code == KYTESTORE_NOT_FOUND && results[1].data == data && results[2].data == data);
  std::string maximum(kMaxFileBytes, '\0');
  maximum.back() = 'z';
  // Hold this entire regression within a single publication domain.
  uint16_t home;
  OK(sdk.ShardFor(dir, "duplicate", home));
  std::vector<std::string> local;
  for (const auto& name : names) {
    uint16_t shard;
    OK(sdk.ShardFor(dir, name, shard));
    if (shard == home) local.push_back(name);
  }
  CHECK(local.size() >= 2);
  const auto before = sdk.GetClientStats();
  OK(sdk.WriteFiles(
      dir, {{"duplicate", "ignored"}, {"absent", "lost"}, {local[0], ""}, {"duplicate", maximum}, {local[1], maximum}},
      results));
  CHECK(results.size() == 5 && results[1].status.code == KYTESTORE_NOT_FOUND);
  for (int i : {0, 2, 3, 4}) OK(results[i].status);
  CHECK(sdk.GetClientStats().direct_publishes == before.direct_publishes + 1);
  OK(sdk.ReadFile(dir, local[0], data));
  CHECK(data.empty());
  OK(sdk.ReadFile(dir, local[1], data));
  CHECK(data == maximum);
  OK(sdk.WriteFile(dir, "duplicate", maximum));
  OK(sdk.PRead(dir, std::vector<std::string>(kMaxBatch, "duplicate"), results));
  CHECK(results.size() == kMaxBatch);
  for (const auto& item : results) CHECK(item.status.ok() && item.data == maximum);
  OK(sdk.UnlinkMany(dir, {"duplicate", "duplicate"}, results));
  CHECK(results[0].status.ok() && results[1].status.code == KYTESTORE_NOT_FOUND);
  OK(sdk.UnlinkMany(dir, names, results));
  for (const auto& r : results) OK(r.status);
}

static void ParallelWalk(const sdk::internal::InodeClient& sdk, Inode parent, const std::set<std::string>& expected) {
  std::array<std::set<std::string>, 2> shards;
  std::array<std::thread, 2> jobs;
  for (unsigned i = 0; i < jobs.size(); ++i)
    jobs[i] = std::thread([&, i] {
      Listing page;
      OK(sdk.ListShard(parent, i, "", 1, page));
      CHECK(page.entries.size() == 1 && !page.next.empty());
      auto saved = page.next;
      CHECK(sdk.ListShard(parent, 1 - i, saved, 1, page).code == KYTESTORE_INVALID_ARGUMENT);
      CHECK(sdk.ListFiles(parent, saved, 1, page).code == KYTESTORE_INVALID_ARGUMENT);
      for (size_t b = 0; b < saved.size(); ++b) {
        auto broken = saved;
        broken[b] ^= 1;
        CHECK(sdk.ListShard(parent, i, broken, 1, page).code == KYTESTORE_INVALID_ARGUMENT);
      }
      CHECK(page.next == saved);
      page = {};
      do {
        OK(sdk.ListShard(parent, i, page.next, 5, page));
        for (const auto& e : page.entries)
          CHECK(static_cast<uint16_t>(e.inode) == i && shards[i].insert(e.name).second);
      } while (!page.next.empty());
    });
  for (auto& job : jobs) job.join();
  shards[0].merge(shards[1]);
  CHECK(shards[0] == expected && shards[1].empty());
}
static void ConcurrentIngest(sdk::internal::InodeClient& a, sdk::internal::InodeClient& b) {
  Entry dir;
  OK(a.Mkdir(kRoot, "ingest", dir, DirectoryLayout::kStriped));
  std::vector<FileInput> files;
  std::vector<std::string> names;
  for (unsigned i = 0; i < kMaxIngestBatch; ++i) {
    names.push_back("bulk-" + Name(i));
    files.push_back({names.back(), std::string(i % 4 == 0 ? kMaxFileBytes : i % 256, static_cast<char>(i))});
  }
  std::vector<BatchResult> results(1);
  results[0].data = "unchanged";
  auto before = a.GetClientStats().create_rpcs;
  CHECK(sdk::internal::InodeClient{}.IngestFiles(dir.inode, Sources(files), results).code == KYTESTORE_CLOSED);
  CHECK(a.IngestFiles(dir.inode, std::vector<std::string>{}, results).code == KYTESTORE_INVALID_ARGUMENT);
  CHECK(a.IngestFiles(0, Sources(files), results).code == KYTESTORE_INVALID_ARGUMENT);
  CHECK(a.CreateFiles(dir.inode, files, results).code == KYTESTORE_INVALID_ARGUMENT);
  files.push_back({"extra"});
  CHECK(a.IngestFiles(dir.inode, Sources(files), results).code == KYTESTORE_INVALID_ARGUMENT);
  files.pop_back();
  files.back().name = "bad/name";
  CHECK(a.IngestFiles(dir.inode, Sources(files), results).code == KYTESTORE_INVALID_ARGUMENT);
  files.back().name = files.front().name;
  CHECK(a.IngestFiles(dir.inode, Sources(files), results).code == KYTESTORE_INVALID_ARGUMENT);
  files.back().name = names.back();
  CHECK(a.IngestFiles(dir.inode, std::vector<FileSource>{{"invalid", 100, {}}}, results).code ==
        KYTESTORE_INVALID_ARGUMENT);
  CHECK(a.GetClientStats().create_rpcs == before && results.size() == 1 && results[0].data == "unchanged");

  // Race two independent SDKs. Each name must have exactly one winner, even
  // when their payload sizes force different cuts and their workers finish out of order.
  std::vector<FileInput> other;
  for (auto it = names.rbegin(); it != names.rend(); ++it) other.push_back({*it, "other"});
  std::vector<BatchResult> rival;
  std::thread competing([&] { OK(b.IngestFiles(dir.inode, Sources(other), rival)); });
  OK(a.IngestFiles(dir.inode, Sources(files), results));
  competing.join();
  CHECK(results.size() == names.size() && rival.size() == names.size());
  std::vector<BatchResult> read;
  CHECK(b.PRead(dir.inode, names, read, static_cast<ReadOrder>(99)).code == KYTESTORE_INVALID_ARGUMENT);
  CHECK(read.empty());
  OK(b.PRead(dir.inode, names, read, ReadOrder::kDirectoryHash));
  CHECK(read.size() == names.size());
  for (size_t i = 0; i < names.size(); ++i) {
    const auto& x = results[i];
    const auto& y = rival[names.size() - 1 - i];
    const auto& winner = x.status.ok() ? x : y;
    CHECK(winner.status.ok() && (x.status.ok() ? y : x).status.code == KYTESTORE_ALREADY_EXISTS);
    OK(read[i].status);
    CHECK(winner.entry.name == names[i] && winner.entry.inode == read[i].entry.inode);
    CHECK(read[i].data == (x.status.ok() ? files[i].data : "other"));
  }
}
static void PartialIngest(sdk::internal::InodeClient& sdk, bool recovered) {
  std::vector<FileInput> files;
  std::vector<std::string> names;
  std::array<size_t, 2> counts{};
  for (unsigned i = 0; i < 300; ++i) {
    names.push_back("partial-" + Name(i));
    files.push_back({names.back(), Contents(i)});
    ++counts[DirectoryHash(names.back()) % 2];
  }
  CHECK(counts[0] && counts[1]);
  std::vector<BatchResult> results;
  if (!recovered)
    CHECK(!sdk.IngestFiles(kRoot, Sources(files), results).ok());
  else
    OK(sdk.PRead(kRoot, names, results));
  CHECK(results.size() == files.size());
  for (size_t i = 0; i < files.size(); ++i) {
    auto& r = results[i];
    if (DirectoryHash(names[i]) % 2 == 0) {
      OK(r.status);
      CHECK(r.entry.name == names[i]);
      if (recovered) CHECK(r.data == files[i].data);
    } else {
      CHECK(!r.status.ok() && !r.entry.inode);
      if (recovered) CHECK(r.status.code == KYTESTORE_NOT_FOUND);
    }
  }
  // An unavailable owner must not turn into a per-name miss or invalidate a healthy owner's slots.
  std::vector<BatchResult> found;
  auto status = sdk.LookupMany(kRoot, names, found, ReadOrder::kDirectoryHash);
  CHECK(status.ok() == recovered && found.size() == names.size());
  for (size_t i = 0; i < found.size(); ++i) {
    CHECK(found[i].data.empty());
    if (results[i].status.ok()) {
      OK(found[i].status);
      CHECK(found[i].entry.name == names[i] && found[i].entry.inode == results[i].entry.inode);
    } else {
      CHECK(!found[i].status.ok() && !found[i].entry.inode);
      CHECK((found[i].status.code == KYTESTORE_NOT_FOUND) == recovered);
    }
  }
  if (!recovered) return;
  // Only fill confirmed gaps. A successful dispatch can still have per-file conflicts.
  std::vector<FileInput> missing;
  for (size_t i = 0; i < files.size(); ++i)
    if (results[i].status.code == KYTESTORE_NOT_FOUND) missing.push_back(files[i]);
  CHECK(missing.size() == counts[1]);
  OK(sdk.IngestFiles(kRoot, Sources(missing), results));
  CHECK(results.size() == missing.size());
  for (const auto& item : results) OK(item.status);
  OK(sdk.PRead(kRoot, names, results));
  CHECK(results.size() == files.size());
  for (size_t i = 0; i < files.size(); ++i) {
    OK(results[i].status);
    CHECK(results[i].data == files[i].data);
  }
  std::printf("ingest preserved=%zu retried=%zu verified=%zu\n", counts[0], counts[1], files.size());
}

// Stage immutable files under a local directory and publish the verified tree in one rename.
// Reopen it by the new name after both owners restart and check every child.
static void PublishDirectory(sdk::internal::InodeClient& sdk, bool recovered) {
  Entry parent, dst, tree;
  std::vector<std::string> names;
  for (unsigned i = 0; i < kMaxIngestBatch; ++i) names.push_back(Name(i));
  std::vector<BatchResult> results;
  if (!recovered) {
    OK(sdk.Mkdir(kRoot, "dataset", parent, DirectoryLayout::kLocal));
    OK(sdk.Mkdir(parent.inode, "ready", dst, DirectoryLayout::kLocal));
    OK(sdk.Mkdir(parent.inode, "loading", tree, DirectoryLayout::kLocal));
    std::vector<FileInput> files;
    for (const auto& name : names) files.push_back({name, "bytes-" + name});
    OK(sdk.IngestFiles(tree.inode, Sources(files), results));
    CHECK(results.size() == files.size());
    for (const auto& r : results) OK(r.status);
    const auto shard = static_cast<uint16_t>(tree.inode);
    std::string other;
    for (const auto& name : names) {
      if (DirectoryHash("relocated-" + name) % 2 != shard) {
        other = "relocated-" + name;
        break;
      }
    }
    CHECK(!other.empty());
    OK(sdk.Rename(parent.inode, "loading", kRoot, other));
    Entry moved;
    OK(sdk.ResolveFile(kRoot, other, {&moved}));
    CHECK(moved.inode == tree.inode);
    CHECK(sdk.Rename(kRoot, other, tree.inode, "cycle").code == KYTESTORE_INVALID_ARGUMENT);
    Stats before, after;
    OK(sdk.GetStats(shard, before));
    OK(sdk.Rename(kRoot, other, dst.inode, "training"));
    OK(sdk.GetStats(shard, after));
    CHECK(after.syncs > before.syncs && after.syncs <= before.syncs + 6);
    CHECK(after.data_appends == before.data_appends && after.data_bytes == before.data_bytes);
    std::printf("rename children=%zu page_reads=%lu appends=%lu syncs=%lu bytes=%lu\n", files.size(),
                after.page_reads - before.page_reads, after.appends - before.appends, after.syncs - before.syncs,
                after.appended_bytes - before.appended_bytes);
  } else {
    OK(sdk.ResolveFile(kRoot, "dataset", {&parent}));
    OK(sdk.ResolveFile(parent.inode, "ready", {&dst}));
  }
  Entry current;
  CHECK(sdk.ResolveFile(parent.inode, "loading", {&current}).code == KYTESTORE_NOT_FOUND);
  OK(sdk.ResolveFile(dst.inode, "training", {&current}));
  CHECK(current.directory && (recovered || current.inode == tree.inode));
  OK(sdk.PRead(current.inode, names, results));
  CHECK(results.size() == names.size());
  for (size_t i = 0; i < names.size(); ++i) {
    OK(results[i].status);
    CHECK(results[i].data == "bytes-" + names[i]);
  }
}

static void LocalIngest(sdk::internal::InodeClient& sdk, bool recovered) {
  FilesystemInfo info;
  OK(sdk.GetFilesystemInfo(info));
  CHECK(info.rpc_merge_filesize_upper_limit == 131072);
  Entry dir;
  std::vector<FileInput> rows{{"empty", {}},
                              {"binary", std::string("a\0b", 3)},
                              {"above", std::string(131073, 'y')},
                              {"large", std::string(2 * (1u << 20) + 5, 'q')}};
  for (unsigned i = 0; i < 32; ++i)
    rows.push_back({"packed-" + Name(i), std::string(info.rpc_merge_filesize_upper_limit, char(i))});
  if (!recovered) {
    OK(sdk.Mkdir(kRoot, "local-ingest", dir, DirectoryLayout::kLocal));
    char tmp[] = "/tmp/neofs-probe-XXXXXX";
    CHECK(mkdtemp(tmp));
    std::string root(tmp);
    std::vector<std::string> paths;
    for (const auto& row : rows) {
      paths.push_back(root + "/" + row.name);
      std::ofstream f(paths.back(), std::ios::binary);
      f.write(row.data.data(), row.data.size());
      f.close();
      CHECK(f.good());
    }
    std::vector<BatchResult> results(1);
    results[0].data = "kept";
    auto before = sdk.GetClientStats().create_rpcs;
    CHECK(symlink(paths[0].c_str(), (root + "/link").c_str()) == 0);
    for (const auto& invalid : std::vector<std::vector<std::string>>{{paths[0], root + "/./empty"},
                                                                     {paths[0], root + "/absent"},
                                                                     {root},
                                                                     {root + "/link"},
                                                                     {root + "/"},
                                                                     {paths[1] + std::string("\0ignored", 8)}}) {
      CHECK(!sdk.IngestFiles(dir.inode, invalid, results).ok());
    }
    CHECK(sdk.IngestFiles(dir.inode, paths, results, {0}).code == KYTESTORE_INVALID_ARGUMENT);
    CHECK(results.size() == 1 && results[0].data == "kept" && sdk.GetClientStats().create_rpcs == before);
    OK(sdk.IngestFiles(dir.inode, paths, results, {kMaxIngestRpcBytes}));
    CHECK(results.size() == rows.size());
    for (size_t i = 0; i < rows.size(); ++i) {
      OK(results[i].status);
      CHECK(results[i].entry.name == rows[i].name && results[i].entry.size == rows[i].data.size());
    }
    // Two create frames, then one upload each for the 128 KiB + 1 and
    // 2 MiB + 5 files. A legacy 1 MiB upload limit would need six RPCs.
    CHECK(sdk.GetClientStats().create_rpcs - before == 4);
    OK(sdk.IngestFiles(dir.inode, paths, results));
    for (auto& r : results) CHECK(r.status.code == KYTESTORE_ALREADY_EXISTS);
    std::filesystem::remove_all(root);
  } else
    OK(sdk.ResolveFile(kRoot, "local-ingest", {&dir}));
  for (const auto& f : rows) {
    std::string bytes;
    for (size_t offset = 0; offset <= f.data.size(); offset += kMaxRangeBytes) {
      OK(sdk.PRead(dir.inode, f.name, offset, kMaxRangeBytes, bytes));
      CHECK(bytes == f.data.substr(offset, kMaxRangeBytes));
    }
  }
  std::printf("local ingest verified files=%zu recovered=%d\n", rows.size(), recovered);
}

static std::string NameOnOwner(const sdk::internal::InodeClient& sdk, Inode parent, std::string prefix,
                               uint16_t owner) {
  for (unsigned i = 0;; ++i) {
    auto key = prefix + "-" + std::to_string(i);
    uint16_t shard;
    OK(sdk.ShardFor(parent, key, shard));
    if (shard == owner) return key;
  }
}

static void PartialMove(const sdk::internal::InodeClient& sdk, bool recovered) {
  // The local source directory and all but one destination belong to
  // owner zero. Only owner one is offline during the first call.
  constexpr size_t gap = kMaxBatch / 2;
  auto name = NameOnOwner(sdk, kRoot, "partial-move", 0);
  Entry src;
  std::vector<FileInput> files;
  std::vector<RenameInput> moves;
  std::vector<std::string> targets;
  std::vector<BatchResult> out;
  for (size_t i = 0; i < kMaxBatch; ++i) {
    auto key = std::to_string(i);
    targets.push_back(NameOnOwner(sdk, kRoot, "moved-file-" + key, i == gap ? 1 : 0));
    files.push_back({key, "value-" + key});
    moves.push_back({key, targets.back()});
  }
  if (!recovered) {
    OK(sdk.Mkdir(kRoot, name, src, DirectoryLayout::kLocal));
    OK(sdk.CreateFiles(src.inode, files, out));
    for (const auto& r : out) OK(r.status);
    OK(sdk.RenameMany(src.inode, kRoot, moves, out));
    CHECK(out.size() == moves.size());
    for (size_t i = 0; i < out.size(); ++i) CHECK(out[i].status.ok() == (i != gap));
    return;
  }
  OK(sdk.ResolveFile(kRoot, name, {&src}));
  OK(sdk.PRead(kRoot, targets, out));
  CHECK(out.size() == moves.size() && out[gap].status.code == KYTESTORE_NOT_FOUND);
  for (size_t i = 0; i < out.size(); ++i)
    if (i != gap) CHECK(out[i].status.ok() && out[i].data == files[i].data);
  // Reconcile both directories before retrying just the uncommitted pair.
  Listing remaining;
  OK(sdk.ListFiles(src.inode, "", kMaxList, remaining));
  CHECK(remaining.next.empty() && remaining.entries.size() == 1 && remaining.entries[0].name == moves[gap].name);
  OK(sdk.RenameMany(src.inode, kRoot, {moves[gap]}, out));
  OK(out.at(0).status);
  std::string bytes;
  OK(sdk.ReadFile(kRoot, targets[gap], bytes));
  CHECK(bytes == files[gap].data);
  OK(sdk.Rmdir(kRoot, name));
  OK(sdk.UnlinkMany(kRoot, targets, out));
  for (const auto& r : out) OK(r.status);
  std::printf("cross-directory move preserved=%zu retried=1 verified=%zu\n", moves.size() - 1, moves.size());
}

static void MoveAcrossParents(const sdk::internal::InodeClient& sdk, Inode dir) {
  // A directory needs coordination even when both names route locally.
  // A later file targeting the same name must wait for that decision.
  std::vector<RenameInput> moves;
  for (unsigned i = 0; i < 5; ++i) {
    auto suffix = std::to_string(i);
    moves.push_back(
        {NameOnOwner(sdk, dir, "from-" + suffix, 0), NameOnOwner(sdk, kRoot, "to-" + suffix, i == 4 ? 1 : 0)});
  }
  moves[2].target = moves[1].target;
  Entry sub, file;
  OK(sdk.Mkdir(dir, moves[1].name, sub));
  OK(sdk.CreateFile(sub.inode, "child", file, "nested"));
  for (unsigned i : {0, 2, 3, 4}) OK(sdk.CreateFile(dir, moves[i].name, file, std::to_string(i)));
  std::vector<BatchResult> out;
  OK(sdk.RenameMany(dir, kRoot, moves, out));
  CHECK(out.size() == moves.size() && out[2].status.code == KYTESTORE_ALREADY_EXISTS);
  for (unsigned i : {0, 1, 3, 4}) {
    OK(out[i].status);
    CHECK(sdk.ResolveFile(dir, moves[i].name, {&file}).code == KYTESTORE_NOT_FOUND);
  }
  OK(sdk.ResolveFile(kRoot, moves[1].target, {&file}));
  CHECK(file.directory && file.inode == sub.inode);
  std::string bytes;
  OK(sdk.ReadFile(sub.inode, "child", bytes));
  CHECK(bytes == "nested");
  OK(sdk.Unlink(sub.inode, "child"));
  OK(sdk.Rmdir(kRoot, moves[1].target));
  for (unsigned i : {0, 2, 3, 4}) {
    auto parent = i == 2 ? dir : kRoot;
    const auto& key = i == 2 ? moves[i].name : moves[i].target;
    OK(sdk.ReadFile(parent, key, bytes));
    CHECK(bytes == std::to_string(i));
    OK(sdk.Unlink(parent, key));
  }
}

static void RenameChain(const sdk::internal::InodeClient& sdk, Inode dir) {
  // Move one inode across owners, then repeatedly rename the preceding
  // result on its new owner. The dependencies span two wire boundaries.
  std::vector<std::string> names;
  for (unsigned i = 0; names.size() < 2 * kMaxBatch + 3; ++i) {
    auto name = "rename-chain-" + std::to_string(i);
    uint16_t shard;
    OK(sdk.ShardFor(dir, name, shard));
    if (shard == (names.empty() ? 0 : 1)) names.push_back(name);
  }
  Entry original;
  OK(sdk.CreateFile(dir, names.front(), original, "chain"));
  std::vector<RenameInput> pairs;
  for (size_t i = 1; i < names.size(); ++i) pairs.push_back({names[i - 1], names[i]});
  std::vector<BatchResult> results;
  auto run = [&] {
    OK(sdk.RenameMany(dir, dir, pairs, results));
    CHECK(results.size() == pairs.size());
    for (const auto& r : results) OK(r.status);
    Entry e;
    CHECK(sdk.ResolveFile(dir, pairs.front().name, {&e}).code == KYTESTORE_NOT_FOUND);
    OK(sdk.ResolveFile(dir, pairs.back().target, {&e}));
    CHECK(e.inode == original.inode);
    std::string bytes;
    OK(sdk.ReadFile(dir, pairs.back().target, bytes));
    CHECK(bytes == "chain");
  };
  run();
  pairs.clear();
  for (size_t i = names.size() - 1; i > 1; --i) pairs.push_back({names[i], names[i - 1]});
  run();
  OK(sdk.Rename(dir, names[1], dir, names.front()));
  OK(sdk.Unlink(dir, names.front()));
}

static void Striped(sdk::internal::InodeClient& a, const Options& options, std::string_view mode) {
  Entry root, e;
  if (mode == "stripe-write") {
    sdk::internal::InodeClient b;
    OK(b.Open(options));
    LocalIngest(a, false);
    ConcurrentIngest(a, b);
    PublishDirectory(a, false);
    OK(a.Mkdir(kRoot, "shared", root, DirectoryLayout::kStriped));
    RenameChain(a, root.inode);
    MoveAcrossParents(a, root.inode);
    CHECK(IsStriped(root.inode));
    std::printf("verified_parent=%llu\n", static_cast<unsigned long long>(root.inode));
    CHECK(b.Mkdir(kRoot, "shared", e).code == KYTESTORE_ALREADY_EXISTS);
    // Check a nonempty stripe before publishing the main workload.
    OK(a.CreateFile(root.inode, "held", e, "data"));
    CHECK(a.Rmdir(kRoot, "shared").code == KYTESTORE_BUSY);
    OK(a.Unlink(root.inode, "held"));
    CHECK(b.Mkdir(root.inode, "invalid", e, {.stripe_count = 3}).code == KYTESTORE_INVALID_ARGUMENT);
    std::atomic<int> winner = 0;
    std::vector<std::thread> callers;
    for (int t = 0; t < 12; t++)
      callers.emplace_back([&, t] {
        auto& sdk = (t & 1) ? a : b;
        Entry x;
        auto code = sdk.CreateFile(root.inode, "race", x).code;
        CHECK(code == KYTESTORE_OK || code == KYTESTORE_ALREADY_EXISTS);
        if (!code) ++winner;
        for (int i = t; i < 256; i += 12) {
          OK(sdk.CreateFile(root.inode, Name(i), x, Contents(i)));
          uint16_t shard = 99;
          OK(sdk.ShardFor(root.inode, Name(i), shard));
          CHECK(static_cast<uint16_t>(x.inode) == shard);
        }
      });
    for (auto& t : callers) t.join();
    CHECK(winner == 1);
    Batch(b, root.inode);
    // One logical window, mixed owners, duplicate keys, misses and an incomplete tail.
    std::vector<std::string> wide;
    std::array<size_t, 2> counts{};
    for (unsigned i = 0; i < kMaxReadBatch; ++i) {
      unsigned item = i % 257;
      wide.push_back(item == 256 ? "never-present" : Name(item));
      if (i < 257) ++counts[DirectoryHash(wide.back()) % 2];
    }
    auto expected = [&](size_t limit) { return (counts[0] + limit - 1) / limit + (counts[1] + limit - 1) / limit; };
    auto initial = b.GetClientStats();
    std::vector<BatchResult> window;
    OK(b.PRead(root.inode, wide, window, ReadOrder::kDirectoryHash));
    auto after = b.GetClientStats();
    CHECK(after.read_rpcs - initial.read_rpcs == expected(after.settings.max_reads_per_rpc) &&
          after.duplicates - initial.duplicates == wide.size() - 257);
    CHECK(window.size() == wide.size());
    for (unsigned i = 0; i < wide.size(); ++i) {
      if (i % 257 == 256)
        CHECK(window[i].status.code == KYTESTORE_NOT_FOUND);
      else
        CHECK(window[i].status.ok() && window[i].entry.name == wide[i] && window[i].data == Contents(i % 257));
    }
    std::vector<BatchResult> metadata;
    OK(b.LookupMany(root.inode, wide, metadata));
    CHECK(metadata.size() == window.size());
    for (size_t i = 0; i < window.size(); ++i) {
      const auto& value = window[i];
      const auto& info = metadata[i];
      CHECK(info.status.code == value.status.code && info.entry.inode == value.entry.inode);
      CHECK(info.entry.size == value.data.size() && info.entry.name == value.entry.name && info.data.empty());
    }
    auto lookups = b.GetClientStats();
    CHECK(lookups.read_rpcs - after.read_rpcs == expected(lookups.settings.max_lookups_per_rpc));
    CHECK(lookups.duplicates - after.duplicates == wide.size() - 257);
    const auto last = metadata.back().entry.inode;
    CHECK(b.LookupMany(root.inode, wide, metadata, static_cast<ReadOrder>(99)).code == KYTESTORE_INVALID_ARGUMENT);
    wide.back() = "bad/name";
    CHECK(b.LookupMany(root.inode, wide, metadata, ReadOrder::kDirectoryHash).code == KYTESTORE_INVALID_ARGUMENT);
    CHECK(metadata.size() == wide.size() && metadata.back().entry.inode == last && last);
    CHECK(b.PRead(root.inode, wide, window).code == KYTESTORE_INVALID_ARGUMENT);
    CHECK(b.GetClientStats().read_rpcs == lookups.read_rpcs);
    CHECK(b.UnlinkMany(root.inode, wide, window).code == KYTESTORE_INVALID_ARGUMENT);
    OK(b.Unlink(root.inode, "race"));
    std::string keys[2];
    for (int i = 0; i < 256 && (keys[0].empty() || keys[1].empty()); i++) {
      uint16_t shard = 0;
      OK(a.ShardFor(root.inode, Name(i), shard));
      keys[shard] = Name(i);
    }
    CHECK(!keys[0].empty() && !keys[1].empty());
    CHECK(a.Rename(root.inode, keys[0], root.inode, keys[1]).code == KYTESTORE_ALREADY_EXISTS);
    std::vector<BatchResult> moved;
    std::vector<RenameInput> pairs;
    for (int id = 0; id < 2; ++id) {
      for (int i = 0;; ++i) {
        auto target = "moved-" + std::to_string(i);
        uint16_t shard = 0;
        OK(a.ShardFor(root.inode, target, shard));
        if (shard != id) continue;
        pairs.push_back({keys[id], target});
        break;
      }
    }
    Entry original;
    OK(a.ResolveFile(root.inode, keys[0], {&original}));
    std::string baseline_data;
    OK(a.ReadFile(root.inode, keys[0], baseline_data));
    OK(a.RenameMany(root.inode, root.inode, {{keys[0], pairs[1].target}}, moved));
    OK(moved.at(0).status);
    std::string bytes;
    OK(b.ReadFile(root.inode, pairs[1].target, bytes));
    CHECK(bytes == baseline_data);
    OK(b.PRead(root.inode, {pairs[1].target, keys[1]}, moved));
    CHECK(moved.at(0).data == baseline_data);
    OpenToken handle;
    OK(b.OpenFile(root.inode, pairs[1].target, handle));
    CHECK(handle.inode == original.inode);
    OK(b.PWrite(handle, 8192, "new"));
    OK(b.RenewFile(handle));
    OK(a.PRead(root.inode, pairs[1].target, 8190, 5, bytes));
    CHECK(bytes == std::string(2, 0) + "new");
    auto counters = a.GetClientStats();
    std::vector<BatchResult> spans;
    OK(a.MultiPRead(root.inode,
                    {{pairs[1].target, 8190, 5},
                     {keys[1], 0, 128},
                     {pairs[1].target, 8192, 8},
                     {keys[0], 0, 128},
                     {pairs[1].target, 8190, 5}},
                    spans));
    CHECK(spans.size() == 5 && spans[0].data == bytes && spans[4].data == bytes);
    CHECK(spans[2].data == "new" && spans[2].entry.inode == original.inode && spans[2].entry.size == 8195);
    CHECK(spans[3].status.code == KYTESTORE_NOT_FOUND);
    OK(spans[1].status);
    CHECK(a.GetClientStats().duplicates == counters.duplicates + 1);
    auto issued = a.GetClientStats().read_rpcs;
    CHECK(a.MultiPRead(root.inode, {{pairs[1].target, 0, 1}, {"bad/name", 0, 1}}, spans).code ==
          KYTESTORE_INVALID_ARGUMENT);
    CHECK(a.GetClientStats().read_rpcs == issued && spans.size() == 5 && spans[0].data == bytes);
    OK(b.LookupMany(root.inode, {pairs[1].target, keys[0], keys[1], pairs[1].target}, moved,
                    ReadOrder::kDirectoryHash));
    CHECK(moved.size() == 4 && moved[1].status.code == KYTESTORE_NOT_FOUND);
    CHECK(moved[2].status.ok() && moved[2].entry.name == keys[1]);
    for (auto i : {0, 3}) {
      OK(moved[i].status);
      CHECK(moved[i].entry.inode == original.inode && moved[i].entry.size == 8195);
      CHECK(moved[i].entry.name == pairs[1].target && moved[i].data.empty());
    }
    OK(b.Truncate(root.inode, pairs[1].target, baseline_data.size()));
    OK(b.ResolveFile(root.inode, pairs[1].target, {&e}));
    CHECK(e.inode == original.inode && e.size == baseline_data.size());
    OK(a.Rename(root.inode, pairs[1].target, root.inode, keys[0]));
    OK(b.PRead(handle, 0, kMaxRangeBytes, bytes));
    CHECK(bytes == baseline_data);
    OK(b.CloseFile(handle));
    CHECK(b.PRead(handle, 0, 4, bytes).code == KYTESTORE_CLOSED);
    CHECK(a.RenameMany(root.inode, root.inode, {pairs[0], {keys[1], "bad/name"}}, moved).code ==
          KYTESTORE_INVALID_ARGUMENT);
    for (auto& pair : pairs) OK(b.ResolveFile(root.inode, pair.name, {&e}));
    OK(a.RenameMany(root.inode, root.inode, pairs, moved));
    CHECK(moved.size() == 2);
    for (auto& item : moved) OK(item.status);
    for (auto& pair : pairs) {
      OK(b.ResolveFile(root.inode, pair.target, {&e}));
      std::swap(pair.name, pair.target);
    }
    OK(b.RenameMany(root.inode, root.inode, pairs, moved, RenameMode::kReplace));
    for (auto& item : moved) OK(item.status);
    auto fake = root.inode + (Inode{10000} << 16);
    for (const auto& key : keys) CHECK(b.CreateFile(fake, key, e).code == KYTESTORE_NOT_FOUND);
    OK(a.Mkdir(root.inode, "child", e));
    auto child = e.inode;
    OK(b.CreateFile(child, "leaf", e, "old"));
    OK(b.CreateFile(child, "tmp", e, "nested"));
    auto source = e.inode;
    OK(a.Rename(child, "tmp", child, "leaf", RenameMode::kReplace));
    OK(b.ResolveFile(child, "leaf", {&e}));
    CHECK(e.inode == source);
  } else if (mode.starts_with("stripe-recovered-")) {
    // Only the non-home shard has restarted. A live confirmation RPC cannot succeed.
    Inode parent = std::stoull(std::string(mode.substr(std::string_view("stripe-recovered-").size())));
    uint16_t home = static_cast<uint16_t>(parent);
    CHECK(IsStriped(parent) && home < 2);
    for (unsigned i = 0; i < 256; ++i) {
      uint16_t shard = 99;
      OK(a.ShardFor(parent, Name(i), shard));
      if (shard == home) continue;
      std::string data;
      OK(a.ReadFile(parent, Name(i), data));
      CHECK(data == Contents(i));
      CHECK(!a.ReadFile(parent + (Inode{10000} << 16), Name(i), data).ok());
      std::puts("recovered populated remote parent with its home shard offline");
      return;
    }
    CHECK(false);
  } else if (mode == "stripe-partial") {
    PartialIngest(a, false);
    PartialMove(a, false);
    // A later shard is down. A partial walk must not advance the cursor or leak partial results.
    Listing page;
    page.next = "preserved";
    page.entries.push_back({"unchanged", 99, false, 0});
    auto s = a.ListFiles(kRoot, "", 512, page);
    CHECK(!s.ok() && page.next == "preserved" && page.entries.size() == 1 && page.entries[0].inode == 99);
    return;
  } else {
    LocalIngest(a, true);
    PartialIngest(a, true);
    PartialMove(a, true);
    PublishDirectory(a, true);
    OK(a.ResolveFile(kRoot, "shared", {&root}));
    CHECK(IsStriped(root.inode));
  }
  auto names = Walk(a, root.inode, 7);
  CHECK(names.size() == 257 && names.contains("child"));
  ParallelWalk(a, root.inode, names);
  for (int i = 0; i < 256; i++) {
    CHECK(names.contains(Name(i)));
    std::string data;
    OK(a.ReadFile(root.inode, Name(i), data));
    CHECK(data == Contents(i));
  }
  OK(a.ResolveFile(root.inode, "child", {&e}));
  CHECK(IsStriped(e.inode) && Placement(e.inode, options.shard_count).Size() == 2);
  std::string data;
  OK(a.ReadFile(e.inode, "leaf", data));
  CHECK(data == "nested");
  Observe(options, a);
}
// Exercise a partial-width directory using public SDK calls only. The caller
// can keep using the inode with an unrelated owner down, including across replay.
static void FixedWidth(const Options& options, sdk::internal::InodeClient& a, std::string_view mode) {
  const bool create = mode == "fixed-write";
  sdk::internal::InodeClient b;
  auto tuned = options;
  tuned.max_lookups_per_rpc = 127;  // Odd length exercises owner-local tails independently of PRead.
  tuned.max_reads_per_rpc = 191;
  OK(b.Open(tuned));
  Entry parent, dir;
  constexpr uint32_t kCount = 4096;
  constexpr uint16_t kWidth = 3;
  CHECK(options.shard_count == 4);
  if (create) {
    OK(a.Mkdir(kRoot, "dataset", parent, DirectoryLayout::kLocal));
    std::vector<uint16_t> home;
    OK(b.GetDirectoryShards(parent.inode, home));
    CHECK(home == std::vector<uint16_t>{static_cast<uint16_t>(parent.inode)});
    for (unsigned invalid : {0, 5, 65536}) {
      CHECK(b.Mkdir(parent.inode, "corpus", dir, {.stripe_count = invalid}).code == KYTESTORE_INVALID_ARGUMENT);
      CHECK(a.ResolveFile(parent.inode, "corpus", {&dir}).code == KYTESTORE_NOT_FOUND);
    }
    OK(a.Mkdir(parent.inode, "corpus", dir, {.stripe_count = kWidth}));
    Entry duplicate;
    CHECK(b.Mkdir(parent.inode, "corpus", duplicate, {.stripe_count = 2}).code == KYTESTORE_ALREADY_EXISTS);
    OK(b.ResolveFile(parent.inode, "corpus", {&duplicate}));
    CHECK(duplicate.inode == dir.inode);
    // The directory home may own none of the child names. Warm both remote
    // confirmations, then delete and reuse the binding from the other SDK.
    bool outside = false;
    for (int attempt = 0; !outside && attempt < 32; ++attempt) {
      Entry test;
      OK(a.Mkdir(parent.inode, "removable", test, {.stripe_count = 2}));
      std::vector<uint16_t> stripes;
      OK(a.GetDirectoryShards(test.inode, stripes));
      CHECK(stripes.size() == 2);
      outside = stripes[0] != static_cast<uint16_t>(test.inode) && stripes[1] != static_cast<uint16_t>(test.inode);
      Listing empty;
      for (auto owner : stripes) OK(a.ListShard(test.inode, owner, "", 1, empty));
      Entry item;
      OK(a.CreateFile(test.inode, "child", item));
      CHECK(b.Rmdir(parent.inode, "removable").code == KYTESTORE_BUSY);
      OK(b.Unlink(test.inode, "child"));
      OK(b.Rmdir(parent.inode, "removable"));
      for (auto owner : stripes) CHECK(a.ListShard(test.inode, owner, "", 1, empty).code == KYTESTORE_NOT_FOUND);
      CHECK(a.CreateFile(test.inode, "late", item).code == KYTESTORE_NOT_FOUND);
    }
    CHECK(outside);
  } else if (mode.starts_with("fixed-partial-")) {
    dir.inode = std::stoull(std::string(mode.substr(std::string_view("fixed-partial-").size())));
  } else {
    OK(b.ResolveFile(kRoot, "dataset", {&parent}));
    OK(b.ResolveFile(parent.inode, "corpus", {&dir}));
  }
  std::vector<uint16_t> owners;
  OK(b.GetDirectoryShards(dir.inode, owners));
  CHECK(owners.size() == kWidth && std::set<uint16_t>(owners.begin(), owners.end()).size() == kWidth);
  const auto missing = 6 - owners[0] - owners[1] - owners[2];
  CHECK(missing >= 0 && missing < 4);
  Listing bad;
  bad.next = "unchanged";
  CHECK(a.ListShard(dir.inode, missing, "", 64, bad).code == KYTESTORE_INVALID_ARGUMENT);
  CHECK(bad.next == "unchanged");
  std::vector<FileInput> inputs;
  std::vector<std::string> names;
  std::array<unsigned, 4> counts{};
  for (uint32_t i = 0; i < kCount; ++i) {
    names.push_back(Name(i));
    inputs.push_back({names.back(), Contents(i)});
    uint16_t owner = 99;
    OK(a.ShardFor(dir.inode, names.back(), owner));
    CHECK(owner == owners[DirectoryHash(names.back()) % kWidth]);
    ++counts[owner];
  }
  std::vector<BatchResult> results;
  if (create) {
    OK(a.IngestFiles(dir.inode, Sources(inputs), results));
    for (auto& item : results) OK(item.status);
  }
  auto check_read = [&](ReadOrder order) {
    const auto before = b.GetClientStats().read_rpcs;
    OK(b.PRead(dir.inode, names, results, order));
    CHECK(results.size() == names.size());
    for (size_t i = 0; i < names.size(); ++i) {
      OK(results[i].status);
      CHECK(results[i].data == inputs[i].data && results[i].entry.name == names[i]);
      CHECK(static_cast<uint16_t>(results[i].entry.inode) == owners[DirectoryHash(names[i]) % kWidth]);
    }
    return b.GetClientStats().read_rpcs - before;
  };
  // First use after an owner change can retry before FIFO admission. Count exact frames on warm routes.
  const auto initial = check_read(ReadOrder::kDirectoryHash);
  const auto packed = check_read(ReadOrder::kInput);
  size_t reads = 0;
  for (auto n : counts) reads += (n + *tuned.max_reads_per_rpc - 1) / *tuned.max_reads_per_rpc;
  std::fprintf(stderr, "PRead first=%lu warm=%lu expected=%zu\n", initial, packed, reads);
  CHECK(initial >= reads && packed == reads);
  std::vector<BatchResult> metadata;
  auto before_lookup = b.GetClientStats();
  OK(b.LookupMany(dir.inode, names, metadata, ReadOrder::kDirectoryHash));
  size_t requests = 0;
  for (auto n : counts) requests += (n + *tuned.max_lookups_per_rpc - 1) / *tuned.max_lookups_per_rpc;
  CHECK(b.GetClientStats().read_rpcs - before_lookup.read_rpcs == requests);
  CHECK(metadata.size() == names.size());
  for (size_t i = 0; i < names.size(); ++i) {
    OK(metadata[i].status);
    CHECK(metadata[i].data.empty() && metadata[i].entry.name == names[i]);
    CHECK(metadata[i].entry.inode == results[i].entry.inode && metadata[i].entry.size == inputs[i].data.size());
  }
  // The owner of each component decides locality, even for two names under
  // the same parent. Rejections must not apply a valid prefix of a batch.
  auto name_for = [&](Inode parent, int owner) {
    for (unsigned i = 0; i < kCount; ++i) {
      uint16_t shard;
      OK(a.ShardFor(parent, names[i], shard));
      if (shard == owner) return i;
    }
    CHECK(false);
    return 0u;
  };
  const auto x = name_for(dir.inode, owners[0]);
  const auto y = name_for(dir.inode, owners[1]);
  const auto z = name_for(dir.inode, owners[2]);
  std::array<Stats, 4> before;
  for (auto owner : owners) OK(b.GetStats(owner, before[owner]));
  if (mode.starts_with("fixed-partial-")) {
    const auto outside = name_for(kRoot, missing);
    CHECK(!a.Rename(kRoot, names[outside], dir.inode, names[x]).ok());
  } else {
    CHECK(a.Rename(dir.inode, names[x], dir.inode, names[y]).code == KYTESTORE_ALREADY_EXISTS);
    std::vector<BatchResult> invalid(1);
    invalid[0].data = "preserved";
    CHECK(a.RenameMany(dir.inode, dir.inode, {{names[x], names[y]}, {names[z], "bad/name"}}, invalid).code ==
          KYTESTORE_INVALID_ARGUMENT);
    CHECK(invalid.size() == 1 && invalid[0].data == "preserved");
  }
  std::vector<BatchResult> checked;
  OK(b.PRead(dir.inode, {names[x], names[y], names[z]}, checked));
  CHECK(checked.size() == 3);
  size_t j = 0;
  for (auto i : {x, y, z}) {
    const auto& row = checked[j++];
    OK(row.status);
    CHECK(row.entry.inode == results[i].entry.inode && row.data == inputs[i].data);
  }
  for (auto owner : owners) {
    Stats after;
    OK(b.GetStats(owner, after));
    CHECK(after.mutations == before[owner].mutations && after.appends == before[owner].appends &&
          after.syncs == before[owner].syncs);
  }
  std::printf("unchanged_after_conflict=%s unchanged=3 appends=0 syncs=0\n", std::string(mode).c_str());
  CHECK(counts[missing] == 0);
  std::set<std::string> listed;
  for (auto shard : owners) {
    CHECK(counts[shard] > 1100 && counts[shard] < 1620);
    Listing page;
    unsigned total = 0;
    do {
      OK(a.ListShard(dir.inode, shard, page.next, 97, page));
      if (!page.next.empty()) {
        Listing other;
        auto wrong = owners[shard == owners[0] ? 1 : 0];
        CHECK(b.ListShard(dir.inode, wrong, page.next, 97, other).code == KYTESTORE_INVALID_ARGUMENT);
      }
      for (const auto& e : page.entries) {
        CHECK(static_cast<uint16_t>(e.inode) == shard && listed.insert(e.name).second);
        ++total;
      }
    } while (!page.next.empty());
    CHECK(total == counts[shard]);
  }
  CHECK(listed == Walk(b, dir.inode, 61) && listed.size() == kCount);
  std::printf("fixed_layout=%lu,%d files=%u,%u,%u,%u\n", dir.inode, missing, counts[0], counts[1], counts[2],
              counts[3]);
}
// A real one-shard owner with its cache disabled must resolve the inode
// but never gather cold file data. Exercise both SDK dispatch paths.
static void DirectReads(const Options& options) {
  Client client;
  OK(client.Open(options));
  Entry entry;
  std::string bytes(kMaxFileBytes, 'a');
  OK(client.CreateFile("/direct", entry, bytes));
  OK(client.CreateFile("/inlined", entry, "small"));
  FileHandle file;
  OK(client.OpenFile("/direct", file, {.access = FileAccess::kReadOnly}));
  Stats before, after;
  OK(client.GetStats(0, before));
  auto first = client.PReadAsync(file, 0, kMaxFileBytes).get();
  OK(first.status);
  CHECK(first.data == bytes);
  auto initial = client.GetClientStats();
  CHECK(initial.data_blob_opens == 1 && initial.data_blob_reads == 1 && initial.data_blob_bytes == bytes.size());
  std::string actual;
  OK(client.ReadFile("/direct", actual));
  CHECK(actual == bytes && client.GetClientStats().data_blob_opens == 1);
  OK(client.GetStats(0, after));
  CHECK(after.content_ranges == before.content_ranges);
  // A retained Blob handle must also observe a newly published tail.
  OK(client.PWrite("/direct", kMaxFileBytes - 2, "wxyz"));
  bytes.replace(kMaxFileBytes - 2, 2, "wxyz");
  OK(client.GetStats(0, before));
  OK(client.PRead(file, 0, kMaxRangeBytes, actual));
  CHECK(actual == bytes);
  auto batch = client
                   .MultiPReadAsync(
                       "/", {{"direct", kMaxFileBytes - 3, 8}, {"inlined", 1, 3}, {"direct", 0, 2}, {"absent", 0, 2}})
                   .get();
  OK(batch.status);
  CHECK(batch.rows.size() == 4 && batch.rows[0].data == "awxyz" && batch.rows[1].data == "mal" &&
        batch.rows[2].data == "aa" && batch.rows[3].status.code == KYTESTORE_NOT_FOUND);
  OK(client.Unlink("/direct"));
  OK(client.CreateFile("/direct", entry, "replacement"));
  OK(client.PRead(file, 0, kMaxRangeBytes, actual));
  CHECK(actual == bytes);
  OK(client.GetStats(0, after));
  auto stats = client.GetClientStats();
  CHECK(stats.data_blob_reads >= 5 && stats.data_blob_retries == 0);
  CHECK(after.content_ranges == before.content_ranges);
  OK(client.CloseFile(file));
}
static void Exercise(const Options& options, std::string_view mode) {
  sdk::internal::InodeClient a;
  Options discover = options;
  discover.shard_count = 0;
  FilesystemInfo info;
  CHECK(a.GetFilesystemInfo(info).code == KYTESTORE_CLOSED);
  OK(a.Open(discover));
  OK(a.GetFilesystemInfo(info));
  CHECK(info.shard_count == options.shard_count && info.version == 9 && info.filesystem_id);
  if (mode.starts_with("fixed-")) return FixedWidth(options, a, mode);
  if (mode == "multi") {
    discover.shard_count = options.shard_count + 1;
    CHECK(sdk::internal::InodeClient{}.Open(discover).code == KYTESTORE_CONFLICT);
  }
  Entry dir;
  if (mode.starts_with("stripe-")) return Striped(a, options, mode);
  if (mode == "write") {
    sdk::internal::InodeClient b;
    OK(b.Open(options));
    OK(a.Mkdir(kRoot, "train", dir));
    Listing first;
    OK(a.ListFiles(kRoot, "", 1, first));
    CHECK(first.entries.size() == 1 && first.next.empty());
    CHECK(b.ListFiles(kRoot, "malformed", 1, first).code == KYTESTORE_INVALID_ARGUMENT);
    CHECK(first.entries.size() == 1 && first.entries.front().inode == dir.inode);
    CHECK(b.ListFiles(kRoot, "", kMaxList + 1, first).code == KYTESTORE_INVALID_ARGUMENT);
    Entry e;
    OK(b.Mkdir(kRoot, "empty", e));
    OK(a.Rmdir(kRoot, "empty"));
    Populate(a, b, dir.inode);
    Stats after;
    OK(a.GetStats(static_cast<uint16_t>(dir.inode), after));
    CHECK(after.collections && after.page_reads && after.appends == after.syncs);
    // 46 whole-file replacements exceed the inline limit. Each uses a temporary writer open and close.
    CHECK(after.mutations == 150 + 2 * 46 && after.data_appends > 0 && after.data_syncs == after.data_appends);
  } else if (mode == "read") {
    OK(a.ResolveFile(kRoot, "train", {&dir}));
    Stats after;
    OK(a.GetStats(static_cast<uint16_t>(dir.inode), after));
    CHECK(after.replay_bytes);
  } else if (mode == "resume") {
    OK(a.ResolveFile(kRoot, "train", {&dir}));
    OK(a.CreateFile(dir.inode, "after-failover", dir, "new session"));
    Observe(options, a);
    return;
  } else if (mode == "check-resume") {
    OK(a.ResolveFile(kRoot, "train", {&dir}));
    std::string data;
    OK(a.ReadFile(dir.inode, "after-failover", data));
    CHECK(data == "new session");
    OK(a.Unlink(dir.inode, "after-failover"));
  } else if (mode == "multi") {
    Entry e;
    std::string roots[2];
    for (int i = 0; i < 8; ++i) {
      OK(a.Mkdir(kRoot, Name(i), e));
      roots[e.inode % 2] = e.name;
      OK(a.CreateFile(e.inode, "part", dir, "v"));
    }
    CHECK(!roots[0].empty() && !roots[1].empty());
    CHECK(a.Rename(kRoot, roots[0], kRoot, roots[1]).code == KYTESTORE_ALREADY_EXISTS);
    CHECK(Walk(a, kRoot, 1).size() == 8);
    Observe(options, a);
    return;
  } else
    std::abort();
  Verify(a, dir.inode);
  std::vector<uint16_t> owners;
  OK(a.GetDirectoryShards(dir.inode, owners));
  CHECK(owners == std::vector<uint16_t>{static_cast<uint16_t>(dir.inode)});
  Observe(options, a);
  if (mode == "check-resume") DirectReads(options);
}
}  // namespace neofs::test
int main(int argc, char** argv) {
  if (argc == 5 && std::string_view(argv[4]) == "--limited") {
    OK(neofs::sdk::SetProcessLimits({2, 1024ull << 20}));
  } else if (argc != 4)
    return 2;
  neofs::sdk::Options o;
  o.resources = {4, 128ull << 20};
  o.coordinator_endpoints = argv[1];
  o.shard_count = std::atoi(argv[2]);
  neofs::test::Exercise(o, argv[3]);
}
