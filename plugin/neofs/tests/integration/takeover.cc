// Retain the same SDK sessions and open handles through a primary failure,
// a cold replacement and a second failure on another machine.
#include <array>
#include <chrono>
#include <filesystem>
#include <fstream>
#include <map>
#include <thread>

#include "../check.h"
#include "kytestore/cpp/sdk.h"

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
  auto barrier = [&](const char* phase) {
    std::ofstream(work / phase) << "ok";
    Wait([&] { return std::filesystem::exists(work / (std::string(phase) + ".continue")); });
  };
  OK(a.MkdirAll("/default/parent/child"));
  for (auto path : {"/default", "/default/parent", "/default/parent/child"}) Width(b, path, 3);
  Distribution(a, initial, "/local", {1}, 1);
  Distribution(a, initial, "/parts", {}, 3);
  Distribution(a, initial, "/full", {6}, 6);
  Entry info;
  const auto zero = Key(a, 0), three = Key(a, 3);
  const std::string payload(4096, 'A');
  OK(a.CreateFile(zero, info, payload));
  OK(a.CreateFile(three, info, "other"));
  FileHandle handle;
  OK(a.OpenFile(zero, handle, {.access = FileAccess::kReadOnly}));
  std::string bytes;
  OK(a.PRead(handle, 0, 4096, bytes));
  CHECK(bytes == payload);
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
  OK(a.GetMetricsText(text));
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
  OK(b.Mkdir("/during"));
  Width(a, "/during", 2);
  Width(a, "/parts", 3);
  OK(a.PRead(handle, 0, 4096, bytes));
  CHECK(bytes == payload);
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
  CHECK(restored[0].fence > failed[0].fence && restored[3].fence > failed[3].fence);
  CHECK(restored[0].owner == restored[3].owner && restored[0].owner != initial[0].owner);
  Width(a, "/during", 2);
  OK(a.PRead(handle, 0, 4096, bytes));
  CHECK(bytes == "after-fence");
  OK(a.CloseFile(handle));
  barrier("kill");
  Owners(a, blob, 1);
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
  std::puts("takeover verified nodes=3,2,3,1 shards=6 stale_grants=rejected reads=768");
}
}  // namespace neofs::test
int main(int argc, char** argv) {
  CHECK(argc == 3);
  neofs::test::Takeover(argv[1], argv[2]);
}
