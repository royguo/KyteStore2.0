// Retain the SDK sessions and a shared writer through each owner change.
// A plain reader must fail closed until the application reopens it.
#include <array>
#include <chrono>
#include <filesystem>
#include <fstream>
#include <map>
#include <thread>

#include "../check.h"
#include "kytestore/cpp/sdk.h"
#include "protocol.h"
#include "resources.h"

namespace neofs::test {
using namespace std::chrono_literals;
using Grants = std::array<kytestore_lease_state_t, 6>;
static std::string Key(Client& sdk, uint16_t shard) {
  for (unsigned i = 0;; ++i) {
    auto name = "file-" + std::to_string(i);
    uint16_t actual;
    OK(sdk.ShardFor("/", name, actual));
    if (actual == shard) return "/" + name;
  }
}
static void Wait(auto ready) {
  auto deadline = std::chrono::steady_clock::now() + 50s;
  while (!ready()) {
    CHECK(std::chrono::steady_clock::now() < deadline);
    std::this_thread::sleep_for(100ms);
  }
}
static Grants Owners(Client& client, kytestore::Sdk& blob, unsigned nodes) {
  Grants grants{};
  Wait([&] {
    std::map<uint64_t, unsigned> loads;
    for (size_t i = 0; i < grants.size(); ++i) {
      Stats stats;
      if (!client.GetStats(i, stats).ok()) return false;
      OK(blob.InspectLease(1, "neofs.shard." + std::to_string(i), grants[i]));
      if (!grants[i].owner || !grants[i].head.low) return false;
      ++loads[grants[i].owner];
    }
    if (loads.size() != nodes) return false;
    for (auto [id, count] : loads)
      if (count != grants.size() / nodes) return false;
    return true;
  });
  // A cold shard-zero owner starts with an empty table. Require all six
  // absolute reports to converge again, including any colocated shards.
  SpaceUsage u;
  Wait([&] { return client.GetSpaceUsage(u, 0).ok() && u.Complete(); });
  CHECK(u.total_shards == 6 && u.capacity_bytes == 4096);
  return grants;
}
static void Width(Client& sdk, std::string_view directory, uint16_t expected) {
  std::vector<uint16_t> shards;
  OK(sdk.GetDirectoryShards(directory, shards));
  CHECK(shards.size() == expected);
}
static void Report(Client& sdk, const Grants& owners, const std::string& path, bool balanced) {
  std::map<uint64_t, size_t> counts;
  for (auto& grant : owners) counts[grant.owner] = 0;
  size_t total = 0;
  OK(sdk.ListFiles(path, false, [&](auto, const auto& entry) {
    auto shard = static_cast<uint16_t>(entry.inode);
    CHECK(shard < owners.size() && entry.size == 4096);
    ++counts.at(owners[shard].owner);
    ++total;
    return Status{};
  }));
  CHECK(total == 768);
  std::printf("ingest %s 768 x 4 KiB:", path.c_str());
  for (auto [peer, count] : counts) {
    if (balanced) CHECK(count >= 576 / counts.size() && count <= 960 / counts.size());
    std::printf(" %lu=%zu", peer, count);
  }
  std::puts("");
  std::fflush(stdout);
}
static void Distribution(Client& sdk, const Grants& owners, std::string path, DirectoryOptions layout, unsigned width) {
  Entry entry;
  OK(sdk.Mkdir(path, entry, layout));
  Width(sdk, path, width);
  std::vector<FileInput> files;
  for (unsigned i = 0; i < 768; ++i) files.push_back({"part-" + std::to_string(i), std::string(4096, char(i))});
  std::vector<BatchResult> result;
  OK(sdk.IngestFiles(path, Sources(files), result));
  CHECK(result.size() == files.size());
  for (const auto& row : result) OK(row.status);
  Report(sdk, owners, path, width >= 3);
}
// Normal SDK reads can fetch extents directly from CS. Also exercise the
// NM's gather path by asking each owner to return the bytes in its reply.
static void OwnerReads(Client& sdk, kytestore::PeerConnection& peer, const Grants& owners) {
  FileInfo dir;
  OK(sdk.Stat("/full", dir));
  std::array<std::vector<unsigned>, 6> rows;
  for (unsigned i = 0; i < 768; ++i) {
    auto name = "part-" + std::to_string(i);
    rows.at(Route(dir.inode, name, owners.size())).push_back(i);
  }
  std::vector<std::thread> callers;
  for (uint16_t id = 0; id < owners.size(); ++id) {
    callers.emplace_back([&, id] {
      const auto& files = rows[id];
      CHECK(!files.empty() && files.size() <= kMaxReadRpcItems);
      Request request{Op::Read, dir.inode};
      for (auto i : files) request.batch.emplace_back("part-" + std::to_string(i));
      std::string bytes;
      auto request_bytes = EncodeForShard(id, request);
      BindGrant(request_bytes, owners[id].fence);
      // New read-only peers can precede the NM's next CO snapshot. Only
      // retry the pre-admission refusal, never a decoded row or a lost reply.
      Wait([&] {
        auto s = peer.Call(owners[id].owner, request_bytes, bytes);
        if (s.code == KYTESTORE_UNAVAILABLE) return false;
        OK(s);
        return true;
      });
      Reply reply;
      OK(DecodeReply(bytes, reply, files.size()));
      CHECK(reply.extents.empty() && reply.results.size() == files.size());
      for (size_t i = 0; i < files.size(); ++i) {
        OK(reply.results[i].status);
        CHECK(reply.results[i].data == std::string(4096, char(files[i])));
      }
    });
  }
  for (auto& caller : callers) caller.join();
}

// Each phase keeps the same SDK sessions. Read all six shards while the
// coordinator prepares, applies and releases six-way directory transactions.
// The final phase routes every participant back into a colocated FIFO.
static void ConcurrentWork(Client& a, Client& b, std::string_view phase) {
  std::vector<std::thread> readers;
  for (unsigned i = 0; i < 6; ++i) {
    readers.emplace_back([&, i] {
      for (unsigned n = i; n < 768; n += 6) {
        std::string data;
        OK(a.ReadFile("/full/part-" + std::to_string(n), data));
        CHECK(data == std::string(4096, char(n)));
      }
    });
  }
  for (unsigned i = 0; i < 4; ++i) {
    auto path = "/stripe-" + std::string(phase) + "-" + std::to_string(i);
    Entry entry;
    OK(b.Mkdir(path, entry, DirectoryOptions{6}));
    Width(b, path, 6);
    OK(b.Rmdir(path));
  }
  for (auto& thread : readers) thread.join();
}
static void Takeover(const char* endpoint, const std::filesystem::path& work) {
  Options options;
  options.coordinator_endpoints = endpoint;
  options.resources = {2, 256ull << 20};
  Client a, b;
  OK(a.Open(options));
  OK(b.Open(options));
  kytestore::Sdk blob;
  kytestore::SdkOptions connection;
  connection.coordinator_endpoints = endpoint;
  OK(blob.Initialize(connection));
  auto initial = Owners(a, blob, 3);
  options.shard_count = initial.size();
  Resources r{};
  OK(SizeResources(options, AvailableResources(), false, r));
  kytestore::PeerConnection peer;
  OK(peer.Open(
      blob, Scope(options), r.MakePeerOptions(options),
      [](uint64_t, std::string_view, std::string&) { return Error(KYTESTORE_UNSUPPORTED); },
      kytestore::ShardPlacement{{0}}));
  auto barrier = [&](const char* phase) {
    std::ofstream(work / phase) << "ok";
    Wait([&] { return std::filesystem::exists(work / (std::string(phase) + ".continue")); });
  };
  OK(a.MkdirAll("/default/parent/child"));
  for (auto path : {"/default", "/default/parent", "/default/parent/child"}) Width(b, path, 3);
  Distribution(a, initial, "/local", {1}, 1);
  Distribution(a, initial, "/parts", {}, 3);
  Distribution(a, initial, "/full", {6}, 6);
  OwnerReads(a, peer, initial);
  ConcurrentWork(a, b, "preferred");
  Entry info;
  const auto zero = Key(a, 0), three = Key(a, 3);
  const std::string payload(4096, 'A');
  OK(a.CreateFile(zero, info, payload));
  OK(a.CreateFile(three, info, "other"));
  FileHandle handle, shared;
  OK(a.OpenFile(zero, shared));
  OK(a.OpenFile(zero, handle, {.access = FileAccess::kReadOnly}));
  std::string bytes;
  OK(a.PRead(handle, 0, 4096, bytes));
  CHECK(bytes == payload);
  auto check_handoff = [&](std::string_view expected) {
    OK(a.PRead(shared, 0, 4096, bytes));
    CHECK(bytes == expected);
    FileHandle fresh;
    OK(a.OpenFile(zero, fresh, {.access = FileAccess::kReadOnly}));
    CHECK(fresh.inode == handle.inode && fresh.token != handle.token);
    // Delay the stale operations until a new pin exists on the same inode.
    auto old = a.PReadAsync(handle, 0, 4096).get();
    CHECK(old.status.code == KYTESTORE_CLOSED && old.data.empty());
    FileHandle stale_dup;
    CHECK(a.Dup(handle, stale_dup).code == KYTESTORE_CLOSED && !stale_dup.token);
    CHECK(a.RenewFile(handle).code == KYTESTORE_CLOSED);
    CHECK(a.CloseFile(handle).code == KYTESTORE_CLOSED);
    handle = std::move(fresh);
    OK(a.PRead(handle, 0, 4096, bytes));
    CHECK(bytes == expected);
  };
  // Keep writing and checking a healthy shard while both candidates are
  // waiting for MS. The two sessions must not need a reconnect or a retry.
  const auto stable = Key(a, 4);
  OK(a.CreateFile(stable, info));
  SpaceUsage usage;
  Wait([&] {
    return a.GetSpaceUsage(usage, 0).ok() && usage.Complete() && usage.file_count == 3 * 768 + 3 &&
           usage.user_bytes == 3 * 768 * 4096 + 4096 + 5 && usage.directory_count == 7;
  });
  auto rpc = a.GetClientStats().peer_rpcs;
  FilesystemStatus status;
  OK(a.GetStatus(status));
  CHECK(status.capacity_bytes == 4096 && status.remaining_bytes == 0 && status.used.logical_bytes == usage.user_bytes);
  std::string text;
  OK(a.GetConfigJson(text));
  CHECK(text.find("extent-cache-capacity-bytes") != text.npos && text.find("blob-max-inflight-rpcs") != text.npos);
  CHECK(text.find("blob-workers-per-disk") != text.npos && text.find("blob-worker-limit") != text.npos);
  CHECK(text.find("publication-workers") != text.npos);
  CHECK(text.find("small-handle-batch") != text.npos);
  OK(a.GetMetricsText(text));
  CHECK(text.find("kytestore_neofs_sdk_publication_workers_limit{") != text.npos);
  CHECK(text.find("kytestore_neofs_sdk_small_handle_batch_limit{") != text.npos);
  CHECK(text.find("kytestore_neofs_sdk_blob_io_threads{") != text.npos);
  CHECK(text.find("kytestore_neofs_sdk_blob_dispatchers_per_disk_peak{") != text.npos);
  CHECK(text.ends_with("# EOF\n") && text.find("kytestore_neofs_sdk_space_queries_total{") != std::string::npos);
  CHECK(a.GetClientStats().peer_rpcs == rpc && a.GetClientStats().space_cache_hits > 0);
  unsigned acknowledged = 0;
  std::ofstream(work / "pause") << "ok";
  Wait([&] {
    const auto value = std::to_string(++acknowledged);
    OK(a.WriteFile(stable, value));
    OK(b.ReadFile(stable, bytes));
    CHECK(bytes == value);
    return std::filesystem::exists(work / "pause.continue");
  });
  std::printf("unaffected shard verified %u consecutive writes and reads\n", acknowledged);
  auto failed = Owners(a, blob, 2);
  CHECK(failed[0].owner != failed[3].owner);
  for (unsigned i : {0, 3}) {
    CHECK(failed[i].fence > initial[i].fence && failed[i].owner != initial[i].owner);
    auto name = "neofs.shard." + std::to_string(i);
    auto old = initial[i];
    CHECK(blob.RenewLease(1, name, 4000, old).code == KYTESTORE_CONFLICT);
    CHECK(blob.ReleaseLease(1, name, old).code == KYTESTORE_CONFLICT);
    CHECK(blob.PublishLeaseHead(1, name, old, old.head).code == KYTESTORE_CONFLICT);
  }
  for (unsigned i : {1, 2, 4, 5}) CHECK(initial[i].fence == failed[i].fence);
  Report(a, failed, "/parts", false);
  Report(a, failed, "/full", true);
  OwnerReads(a, peer, failed);
  ConcurrentWork(a, b, "takeover");
  OK(b.Mkdir("/during"));
  Width(a, "/during", 2);
  Width(a, "/parts", 3);
  check_handoff(payload);
  OK(b.WriteFile(zero, "after-fence"));
  OK(a.Rename(three, Key(a, 1)));
  OK(b.ReadFile(Key(b, 1), bytes));
  CHECK(bytes == "other");
  OK(a.RemoveTree("/default"));
  barrier("revive");
  OK(a.ReadFile(zero, bytes));
  CHECK(bytes == "after-fence");
  barrier("replace");
  auto restored = Owners(a, blob, 3);
  OwnerReads(a, peer, restored);
  ConcurrentWork(a, b, "failback");
  CHECK(restored[0].fence > failed[0].fence && restored[3].fence > failed[3].fence);
  CHECK(restored[0].owner == restored[3].owner && restored[0].owner != initial[0].owner);
  Width(a, "/during", 2);
  check_handoff("after-fence");
  barrier("kill");
  auto alone = Owners(a, blob, 1);
  check_handoff("after-fence");
  OK(a.CloseFile(handle));
  OK(a.CloseFile(shared));
  OwnerReads(a, peer, alone);
  ConcurrentWork(a, b, "alone");
  OK(b.Mkdir("/alone"));
  Width(a, "/alone", 1);
  Width(a, "/parts", 3);
  OK(b.Rename(Key(b, 1), three));
  OK(a.RemoveTree("/during"));
  for (unsigned i = 0; i < 768; ++i) {
    auto result = a.ReadFileAsync("/parts/part-" + std::to_string(i)).get();
    OK(result.status);
    CHECK(result.data == std::string(4096, char(i)));
  }
  OK(a.ReadFile(three, bytes));
  CHECK(bytes == "other");
  OK(a.ReadFile(stable, bytes));
  CHECK(bytes == std::to_string(acknowledged));
  Wait([&] {
    return a.GetSpaceUsage(usage, 0).ok() && usage.Complete() && usage.file_count == 3 * 768 + 3 &&
           usage.user_bytes == 3 * 768 * 4096 + 11 + 5 + std::to_string(acknowledged).size() &&
           usage.directory_count == 5;
  });
  barrier("alone");
  std::puts("takeover verified nodes=3,2,3,1 shards=6 stale_grants=rejected sdk_reads=3840 nm_reads=3072 removals=16");
}
}  // namespace neofs::test
int main(int argc, char** argv) {
  CHECK(argc == 3);
  neofs::test::Takeover(argv[1], argv[2]);
}
