// Keep SDKs alive across an actual NM crash. The test runner controls
// only the process boundary. All assertions use the installed public API.
#include <chrono>
#include <csignal>
#include <filesystem>
#include <fstream>
#include <thread>

#include "../check.h"

namespace neofs::test {
using namespace std::chrono_literals;
static void Eventually(auto condition, std::chrono::seconds timeout = 10s) {
  auto until = std::chrono::steady_clock::now() + timeout;
  while (!condition()) {
    CHECK(std::chrono::steady_clock::now() < until);
    std::this_thread::sleep_for(50ms);
  }
}
static std::string Path(Client& client, uint16_t shard, const char* prefix = "token-test-") {
  for (int i = 0;; ++i) {
    auto name = prefix + std::to_string(i);
    uint16_t home;
    OK(client.ShardFor("/", name, home));
    if (home == shard) return "/" + name;
  }
}
// The harness pauses NM after the first durable publication. A successful
// second PWrite must therefore require only CS, and the next SDK must be
// able to recover it without any code running in the crashed SDK.
static void Abandon(std::string endpoint, const std::filesystem::path& work, bool recover) {
  Options options;
  options.coordinator_endpoints = endpoint;
  options.resources = {2, 128ull << 20};
  Client sdk;
  OK(sdk.Open(options));
  auto path = Path(sdk, 0);
  FileHandle file;
  if (!recover) {
    OK(sdk.OpenFile(path, file, {.create = true, .exclusive = true, .writer_mode = WriterMode::kExclusive}));
    OK(sdk.PWrite(file, 0, std::string(kMaxFileBytes, 'x')));
    OK(sdk.FSync(file));
    std::ofstream(work / "tail-ready") << path;
    Eventually([&] { return std::filesystem::exists(work / "tail-write"); });
    auto before = sdk.GetClientStats();
    OK(sdk.PWrite(file, 0, std::string(kMaxRangeBytes, 'y')));
    auto after = sdk.GetClientStats();
    CHECK(after.direct_appends == before.direct_appends + 1 && after.direct_publishes == before.direct_publishes);
    std::raise(SIGKILL);
    CHECK(false);
  }
  Eventually(
      [&] {
        bool restored = false;
        auto s = sdk.RecoverLease(path, restored);
        if (s.code == KYTESTORE_BUSY || s.code == KYTESTORE_UNAVAILABLE || s.code == KYTESTORE_IO_TIMEOUT) return false;
        OK(s);
        return restored;
      },
      70s);
  OK(sdk.OpenFile(path, file, {.writer_mode = WriterMode::kExclusive}));
  std::string got;
  OK(sdk.PRead(file, 0, kMaxRangeBytes, got));
  CHECK(got == std::string(kMaxRangeBytes, 'y'));
  OK(sdk.PWrite(file, 0, std::string(kMaxFileBytes, 'z')));
  OK(sdk.CloseFile(file));
  OK(sdk.PRead(path, 0, kMaxRangeBytes, got));
  CHECK(got == std::string(kMaxFileBytes, 'z') + std::string(kMaxRangeBytes - kMaxFileBytes, 'y'));
  OK(sdk.Unlink(path));
}

static void FirstRead(const std::string& endpoint) {
  Options options;
  options.coordinator_endpoints = endpoint;
  options.resources = {2, 128ull << 20};
  Client writer;
  OK(writer.Open(options));
  // Keep both shards stable while comparing the first cold read. Each
  // descriptor is a new pin, so an older mapping cannot explain a hit.
  std::vector<std::pair<std::string, std::string>> values;
  for (auto size : {0u, 127u, 1024u, 1025u, 4095u, 4096u, 4097u, 65536u}) {
    auto path = "/first-read-" + std::to_string(size);
    std::string bytes(size, 'a' + size % 17);
    FileHandle file;
    OK(writer.CreateStream(path, file, false, false));
    if (size) OK(writer.PWrite(file, 0, bytes));
    OK(writer.CloseFile(file));
    values.emplace_back(path, bytes);
  }
  for (auto mode : {0, 1, 2}) {
    options.cache_extents = mode != 0;
    options.auto_renew_files = mode != 1;
    Client sdk;
    OK(sdk.Open(options));
    // Establish both peer connections before counting RPCs. GetStats
    // touches neither the file handles nor their cached mappings.
    Stats stats;
    for (uint16_t shard : {0, 1}) OK(sdk.GetStats(shard, stats));
    for (auto& [path, bytes] : values) {
      FileHandle file;
      FileInfo info;
      sdk::InodeAttributes fields;
      const auto before = sdk.GetClientStats();
      // The path can borrow the attribute output. Replacing the map
      // must not invalidate the name before OpenRead copies it.
      fields.extended["user.path"] = path;
      OK(sdk.OpenRead(fields.extended.at("user.path"), file, info, &fields));
      CHECK(fields.extended.empty());
      CHECK(info.size == bytes.size() && info.inode == file.inode && info.name == path.substr(1));
      CHECK(sdk.GetClientStats().peer_rpcs == before.peer_rpcs + 1);
      auto result = sdk.PReadAsync(file, 0, 4096).get();
      OK(result.status);
      CHECK(result.data == bytes.substr(0, 4096));
      const auto after = sdk.GetClientStats();
      CHECK(after.peer_rpcs == before.peer_rpcs + (mode == 2 ? 1 : 2));
      CHECK(after.extent_cache_hits == before.extent_cache_hits + (mode == 2));
      std::string actual;
      OK(sdk.PRead(file, 1, 65536, actual));
      CHECK(actual == (bytes.empty() ? bytes : bytes.substr(1)));
      OK(sdk.CloseFile(file));
      CHECK(!sdk.GetClientStats().extent_cache_bytes);
    }
  }
  for (auto& [path, _] : values) OK(writer.Unlink(path));
}

// Two SDKs, three independent reader pins on one inode and an unrelated hot
// file on the same owner. Count physical metadata requests, not peer traffic
// that also includes the writer publications and reader heartbeats.
static void HandleIsolation(const std::string& endpoint) {
  Options options;
  options.coordinator_endpoints = endpoint;
  options.resources = {2, 128ull << 20};
  Client writer, reader;
  OK(writer.Open(options));
  OK(reader.Open(options));
  constexpr size_t block = kMaxFileBytes;
  const std::string a(block, 'a'), b(block, 'b'), cold(block, 'c');
  auto path = [&](std::string stem) {
    for (unsigned i = 0;; ++i) {
      auto name = stem + std::to_string(i);
      uint16_t home;
      OK(writer.ShardFor("/", name, home));
      if (!home) return "/" + name;
    }
  };
  const auto file = path("selective-"), alias = path("alias-"), hot = path("hot-");
  auto create = [&](const std::string& name, const std::string& contents) {
    FileHandle h;
    OK(writer.CreateStream(name, h, false, false));
    OK(writer.PWrite(h, 0, contents));
    OK(writer.CloseFile(h));
  };
  create(file, a);
  create(hot, cold);
  OK(writer.Link(file, alias));
  FileHandle w, local, remote, other, neighbor, remote_hot;
  OK(writer.OpenFile(file, w, {.writer_mode = WriterMode::kExclusive}));
  OpenOptions ro{.access = FileAccess::kReadOnly};
  OK(writer.OpenFile(alias, local, ro));
  OK(reader.OpenFile(file, remote, ro));
  OK(reader.OpenFile(alias, other, ro));
  OK(writer.OpenFile(hot, neighbor, ro));
  OK(reader.OpenFile(hot, remote_hot, ro));
  CHECK(w.inode == local.inode && w.inode == other.inode && w.inode == remote.inode);
  CHECK(w.inode != neighbor.inode && static_cast<uint16_t>(w.inode) == static_cast<uint16_t>(neighbor.inode));
  auto get = [](Client& sdk, const FileHandle& f) {
    std::string data;
    OK(sdk.PRead(f, 0, kMaxFileBytes, data));
    return data;
  };
  auto warm = [&](Client& sdk, const FileHandle& f, const std::string& expected) {
    Eventually([&] {
      const auto before = sdk.GetClientStats().extent_cache_hits;
      CHECK(get(sdk, f) == expected);
      return sdk.GetClientStats().extent_cache_hits > before;
    });
  };
  warm(reader, remote, a);
  warm(reader, other, a);
  warm(reader, remote_hot, cold);
  warm(writer, local, a);
  warm(writer, neighbor, cold);
  auto check_hot = [&](Client& sdk, const FileHandle& h) {
    const auto before = sdk.GetClientStats().read_rpcs;
    CHECK(get(sdk, h) == cold);
    CHECK(sdk.GetClientStats().read_rpcs == before);
  };
  for (int i = 0; i < 32; ++i) {
    OK(writer.PWrite(w, 0, i % 2 ? b : a));
    check_hot(writer, neighbor);
  }
  OK(writer.FSync(w));
  CHECK(get(writer, local) == b);
  check_hot(writer, neighbor);
  // An open through a different name follows the same inode after the next pull.
  Eventually([&] {
    const auto visible = get(reader, remote);
    CHECK(visible == a || visible == b);
    return visible == b;
  });
  check_hot(reader, remote_hot);
  CHECK(get(reader, other) == b);
  check_hot(reader, remote_hot);
  // Force a guarded (non-deferred) publication and a miss before the next heartbeat.
  OK(writer.PWrite(w, 0, "x"));
  auto newest = b;
  newest[0] = 'x';
  CHECK(get(writer, w) == newest);
  check_hot(writer, neighbor);
  CHECK(get(writer, local) == newest);
  check_hot(writer, neighbor);
  Eventually([&] { return get(reader, other) == newest; });
  check_hot(reader, remote_hot);
  // C++ copies retain a closed descriptor. Only Dup creates a second
  // descriptor that keeps the token and the learned mapping alive.
  FileHandle duplicate;
  OK(reader.Dup(remote_hot, duplicate));
  auto copy = remote_hot;
  OK(reader.CloseFile(other));
  OK(reader.CloseFile(remote));
  const auto one = reader.GetClientStats().extent_cache_bytes;
  CHECK(one > 0);
  OK(reader.CloseFile(remote_hot));
  CHECK(reader.GetClientStats().extent_cache_bytes == one);
  check_hot(reader, duplicate);
  CHECK(reader.CloseFile(copy).code == KYTESTORE_CLOSED);
  OK(reader.CloseFile(duplicate));
  CHECK(reader.GetClientStats().extent_cache_bytes == 0);
  {
    FileHandle abandoned;
    OK(reader.OpenFile(hot, abandoned, ro));
    warm(reader, abandoned, cold);
    CHECK(reader.GetClientStats().extent_cache_bytes > 0);
  }
  CHECK(reader.GetClientStats().extent_cache_bytes == 0);
  OK(writer.CloseFile(local));
  OK(writer.CloseFile(neighbor));
  OK(writer.CloseFile(w));
  for (const auto& name : {file, alias, hot}) OK(writer.Unlink(name));
}

static void CheckRestart(std::string endpoint, const std::filesystem::path& work) {
  Options options;
  options.coordinator_endpoints = endpoint;
  options.resources = {2, 128ull << 20};
  Client a, b, reader;
  options.auto_renew_files = false;
  OK(a.Open(options));  // A will not renew before writer B arrives.
  options.auto_renew_files = true;
  OK(b.Open(options));
  options.extent_cache_capacity_bytes = 68ull << 20;
  OK(reader.Open(options));
  CHECK(reader.GetClientStats().settings.extent_cache_capacity_bytes == (68ull << 20));
  const auto path = Path(a, 0), neighbor = Path(a, 1);
  const std::string original(8 * kMaxFileBytes, 'A'), replacement(original.size(), 'B');
  FileHandle first, next, pin;
  OpenOptions writer{.create = true, .writer_mode = WriterMode::kExclusive};
  // Revoke a live, automatically renewed handle before it ever appends.
  // The stale SDK cannot use its local deadline to stage a replayable tail.
  FileHandle abandoned;
  OK(b.OpenFile(path, abandoned, writer));
  WriterLeaseInfo abandoned_lease;
  OK(a.GetWriterLease(path, abandoned_lease));
  OK(a.RecoverLease(path, abandoned_lease.lease_id));
  OK(a.OpenFile(path, first, writer));
  const auto appends = b.GetClientStats().direct_appends;
  CHECK(b.PWrite(abandoned, 0, original).code == KYTESTORE_CLOSED);
  CHECK(b.GetClientStats().direct_appends == appends);
  OK(a.PWrite(first, 0, original));
  Entry entry;
  OK(a.CreateFile(neighbor, entry));
  OK(a.PWrite(neighbor, 0, original));
  OK(reader.OpenFile(path, pin, {.access = FileAccess::kReadOnly}));
  // Replace across shards, then unlink the moved file. Each inode is
  // retained only by a reader. Only the source owner will be restarted.
  const auto source = Path(a, 0, "pin-source-"), moved = Path(a, 1, "pin-moved-");
  const std::string prior(kMaxFileBytes, 'U');
  OK(b.CreateFile(source, entry, prior));
  OK(b.CreateFile(moved, entry, "victim"));
  FileHandle orphan, victim;
  OK(reader.OpenFile(source, orphan, {.access = FileAccess::kReadOnly}));
  OK(reader.OpenFile(moved, victim, {.access = FileAccess::kReadOnly}));
  OK(b.Rename(source, moved, RenameMode::kReplace));
  FileInfo old_info;
  OK(reader.FStat(victim, old_info));
  CHECK(old_info.inode == victim.inode && !old_info.nlink);
  OK(reader.FStat(orphan, old_info));
  CHECK(old_info.inode == orphan.inode && old_info.nlink == 1);
  OK(b.Unlink(moved));
  Entry rebound;
  OK(b.CreateFile(source, rebound, "recreated"));
  CHECK(rebound.inode != orphan.inode);
  OK(reader.RenewFile(orphan));
  OK(reader.FStat(orphan, old_info));
  CHECK(old_info.inode == orphan.inode && !old_info.nlink);
  auto saved = reader.PReadAsync(orphan, 0, kMaxFileBytes).get();
  OK(saved.status);
  CHECK(saved.data == prior);
  WriterLeaseInfo lease;
  OK(a.GetWriterLease(path, lease));
  CHECK(lease.active && lease.exclusive);
  auto warm = [&](const auto& file, char expected) {
    Eventually([&] {
      auto count = reader.GetClientStats().extent_cache_hits;
      auto result = reader.PReadAsync(file, kMaxFileBytes, kMaxFileBytes).get();
      OK(result.status);
      CHECK(result.data == std::string(kMaxFileBytes, expected));
      return reader.GetClientStats().extent_cache_hits > count;
    });
  };
  OK(b.Mkdir("/empty-striped", entry, DirectoryLayout::kStriped));
  warm(pin, 'A');
  warm(neighbor, 'A');
  OK(reader.RemoveTree("/empty-striped"));
  const auto warm_hits = reader.GetClientStats().extent_cache_hits;
  for (auto& handle : {false, true}) {
    std::string bytes;
    if (handle) {
      OK(reader.PRead(pin, kMaxFileBytes, 4096, bytes));
    } else {
      OK(reader.PRead(neighbor, kMaxFileBytes, 4096, bytes));
    }
    CHECK(bytes == std::string(4096, 'A'));
  }
  CHECK(reader.GetClientStats().extent_cache_hits == warm_hits + 2);
  auto before = reader.GetClientStats();
  std::string data;
  OK(reader.PRead(pin, 7 * kMaxFileBytes, 4096, data));
  CHECK(data == original.substr(7 * kMaxFileBytes) && reader.GetClientStats().peer_rpcs == before.peer_rpcs);
  std::ofstream(work / "warm") << "ready";
  Eventually([&] { return std::filesystem::exists(work / "offline"); }, 15s);
  // Both the reader deadline and CO route have expired. The other shard
  // is still polled, despite sharing the SDK's renewal worker.
  CHECK(!reader.PRead(pin, 0, 4096, data).ok());
  warm(neighbor, 'A');
  std::ofstream(work / "checked") << "ready";
  Eventually([&] { return std::filesystem::exists(work / "replaced"); }, 30s);
  Eventually(
      [&] {
        Stats stats;
        return b.GetStats(0, stats).ok() && reader.GetStats(0, stats).ok() && a.GetStats(0, stats).ok();
      },
      15s);
  CHECK(b.OpenFile(path, next, writer).code == KYTESTORE_BUSY);
  OK(b.RecoverLease(path, lease.lease_id));
  OK(b.OpenFile(path, next, writer));
  CHECK(a.PWrite(first, 0, "stale").code == KYTESTORE_CLOSED);
  CHECK(a.RenewFile(first).code == KYTESTORE_CLOSED);
  CHECK(a.RecoverLease(path, lease.lease_id).code == KYTESTORE_CONFLICT);
  OK(b.PWrite(next, 0, replacement));
  // The first independent reader requires a published mapping. The next
  // overwrite below separately exercises timer publication without a barrier.
  OK(b.FSync(next));
  // A fresh owner cannot authenticate either volatile descriptor, even
  // if the name still exists or a different file now occupies that name.
  CHECK(reader.PRead(pin, 0, 4096, data).code == KYTESTORE_CLOSED);
  CHECK(reader.CloseFile(pin).code == KYTESTORE_CLOSED);
  auto lost = reader.PReadAsync(orphan, 0, kMaxFileBytes).get();
  CHECK(lost.status.code == KYTESTORE_CLOSED && lost.data.empty());
  CHECK(reader.FStat(orphan, old_info).code == KYTESTORE_CLOSED);
  CHECK(reader.CloseFile(orphan).code == KYTESTORE_CLOSED);
  OK(reader.RenewFile(victim));
  OK(reader.PRead(victim, 0, kMaxFileBytes, data));
  CHECK(data == "victim");
  OK(reader.CloseFile(victim));
  FileHandle fresh;
  OK(reader.OpenFile(source, fresh, {.access = FileAccess::kReadOnly}));
  CHECK(fresh.inode == rebound.inode);
  OK(reader.PRead(fresh, 0, kMaxFileBytes, data));
  CHECK(data == "recreated");
  OK(reader.CloseFile(fresh));
  OK(b.Unlink(source));
  OK(reader.OpenFile(path, pin, {.access = FileAccess::kReadOnly}));
  OK(reader.PRead(pin, 0, 4096, data));
  CHECK(data == replacement.substr(0, 4096));
  warm(pin, 'B');
  // No push invalidation. Each read may see one complete version until
  // the next pull. The old mapping must then stop winning.
  OK(b.PWrite(next, 0, original));
  Eventually([&] {
    OK(reader.PRead(pin, 0, 8192, data));
    CHECK(data == replacement.substr(0, 8192) || data == original.substr(0, 8192));
    return data == original.substr(0, 8192);
  });
  CHECK(reader.GetClientStats().extent_invalidations > before.extent_invalidations);
  warm(pin, 'A');
  OK(b.PRead(next, 0, 4096, data));
  OK(b.PWrite(next, 0, replacement));
  OK(b.PRead(next, 0, 4096, data));
  CHECK(data == replacement.substr(0, 4096));
  OK(b.CloseFile(next));

  // A reused name refers to a new inode, while the unlinked file must
  // still be addressable through its old, independently renewed descriptor.
  warm(path, 'B');
  OK(b.Unlink(path));
  FileHandle recreated;
  OK(b.OpenFile(path, recreated, writer));
  OK(b.PWrite(recreated, 0, std::string(original.size(), 'C')));
  OK(b.CloseFile(recreated));
  Eventually([&] {
    OK(reader.PRead(path, 0, 4096, data));
    CHECK(data == replacement.substr(0, 4096) || data == std::string(4096, 'C'));
    return data.front() == 'C';
  });
  warm(path, 'C');
  warm(pin, 'B');
  OK(reader.CloseFile(pin));
  OK(b.Unlink(path));
  OK(b.Unlink(neighbor));
  auto stats = reader.GetClientStats();
  std::printf("token restart verified hits=%llu invalidations=%llu heartbeats=%llu failures=%llu\n",
              (unsigned long long)stats.extent_cache_hits, (unsigned long long)stats.extent_invalidations,
              (unsigned long long)stats.token_heartbeats, (unsigned long long)stats.token_failures);
}
}  // namespace neofs::test
int main(int argc, char** argv) {
  if (argc == 4) {
    const std::string_view mode = argv[3];
    if (mode == "handles") {
      // Exercise selective invalidation before the first-read fixture
      // unlinks its data. Reclaiming dead Blobs can reset shard history.
      neofs::test::HandleIsolation(argv[1]);
      neofs::test::FirstRead(argv[1]);
      std::puts("local and remote handle invalidation verified");
      return 0;
    }
    CHECK(mode == "abandon" || mode == "recover");
    neofs::test::Abandon(argv[1], argv[2], mode == "recover");
    return 0;
  }
  CHECK(argc == 3);
  neofs::test::CheckRestart(argv[1], argv[2]);
}
