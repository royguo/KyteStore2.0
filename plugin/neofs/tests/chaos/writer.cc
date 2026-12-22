// A process boundary is essential here. Exit without running destructors,
// then rebuild the expected contents from the seed in a different SDK.
#include <chrono>
#include <filesystem>
#include <fstream>
#include <thread>

#include "../check.h"

namespace neofs::test {
using namespace std::chrono_literals;
using Path = std::filesystem::path;

static std::string Name(Client& c, uint64_t seed, uint16_t shard) {
  for (unsigned i = 0;; ++i) {
    std::string key = "writer-" + std::to_string(seed) + "-" + std::to_string(i);
    uint16_t id;
    OK(c.ShardFor("/", key, id));
    if (id == shard) return "/" + key;
  }
}

static std::string Payload(uint64_t seed, unsigned version) {
  std::string bytes(kMaxRangeBytes, '\0');
  for (size_t pos = 0; pos < bytes.size(); ++pos) {
    const auto block = pos / kMaxFileBytes;
    bytes[pos] = static_cast<char>(seed * 71 + version * 11 + block * 23 + pos * 3);
  }
  return bytes;
}

static void Mark(const Path& dir, const char* phase) {
  std::ofstream out(dir / phase);
  out << "ok";
  out.close();
  CHECK(out.good());
}

static void Wait(const Path& dir, const char* phase) {
  const auto end = std::chrono::steady_clock::now() + 45s;
  while (!std::filesystem::exists(dir / phase)) {
    CHECK(std::chrono::steady_clock::now() < end);
    std::this_thread::sleep_for(5ms);
  }
}

static void Recover(Client& c, const std::string& name, const std::string& expected, bool recover) {
  if (recover) {
    // A busy grant must stay exclusive while NM fences the append session.
    auto until = std::chrono::steady_clock::now() + 80s;
    bool recovered = false;
    while (!recovered) {
      auto s = c.RecoverLease(name, recovered);
      if (s.ok())
        CHECK(recovered);
      else {
        CHECK(s.code == KYTESTORE_BUSY || s.code == KYTESTORE_UNAVAILABLE || s.code == KYTESTORE_IO_TIMEOUT);
        CHECK(std::chrono::steady_clock::now() < until);
        std::this_thread::sleep_for(100ms);
      }
    }
  }
  FileHandle h;
  OK(c.OpenFile(name, h, {.writer_mode = WriterMode::kExclusive}));
  FileInfo stat;
  OK(c.FStat(h, stat));
  CHECK(stat.size == expected.size());
  auto got = c.PReadAsync(h, 0, expected.size()).get();
  OK(got.status);
  CHECK(got.data == expected);
  OK(c.CloseFile(h));
}

static void Burst(Client& c, const FileHandle& h, uint64_t seed) {
  // Repeated offsets, queue reuse, a lost future and both sides of a
  // segment rollover. The final barrier runs before future consumption.
  FileHandle other;
  OK(c.Dup(h, other));
  for (unsigned version = 2; version <= 20; ++version) {
    auto bytes = Payload(seed, version);
    std::vector<std::future<Status>> writes;
    for (unsigned i = 0; i < 64; ++i) {
      size_t p = ((i * 11) % 64) * kMaxFileBytes;
      writes.push_back(c.PWriteAsync(i % 2 ? other : h, p, std::string_view(bytes).substr(p, kMaxFileBytes)));
    }
    bytes.assign(bytes.size(), '!');
    writes.pop_back();
    if (version == 20)
      OK(c.CloseFile(other));
    else if (version % 2)
      OK(c.FDataSync(h));
    else
      OK(c.Flush(h));
    for (auto& f : writes) OK(f.get());
    auto r = c.PReadAsync(h, 0, kMaxRangeBytes).get();
    OK(r.status);
    CHECK(r.data == Payload(seed, version));
    if (version == 8) {
      // The partial overwrite depends on two blocks from the previous
      // unpublished append. It must follow it and preserve both edges.
      auto expected = Payload(seed, 42);
      auto full = c.PWriteAsync(other, 0, expected);
      auto patch = c.PWriteAsync(h, kMaxFileBytes - 1, "XY");
      expected.replace(kMaxFileBytes - 1, 2, "XY");
      OK(c.Flush(other));
      OK(full.get());
      OK(patch.get());
      auto slice = c.PReadAsync(h, 0, kMaxRangeBytes).get();
      OK(slice.status);
      CHECK(slice.data == expected);
    }
  }
  auto stats = c.GetClientStats();
  CHECK(stats.async_writes == 19 * 64 + 2 && stats.write_groups < stats.async_writes);
  CHECK(stats.direct_publishes > 0 && stats.direct_publishes <= stats.direct_syncs &&
        stats.direct_syncs < stats.async_writes);
  CHECK(!stats.direct_errors && !stats.write_rejected);
}

static void Writer(Client& c, const Path& dir, const std::string& mode, uint64_t seed, uint16_t shard) {
  const auto name = Name(c, seed, shard);
  if (mode == "recover" || mode == "cold" || mode == "rollover-check") {
    Recover(c, name, Payload(seed, mode == "rollover-check" ? 20 : 1), mode == "recover");
    return;
  }
  OpenOptions create{.create = true, .exclusive = true, .writer_mode = WriterMode::kExclusive};
  FileHandle h, other, neighbor;
  OK(c.OpenFile(name, h, create));
  OK(c.PWrite(h, 0, Payload(seed, 0)));
  OK(c.FSync(h));
  if (mode == "rollover") {
    Burst(c, h, seed);
    OK(c.CloseFile(h));
    return;
  }
  if (mode == "barrier") {
    OK(c.OpenFile(Name(c, seed + 1000000, shard), neighbor, create));
    OK(c.PWrite(neighbor, 0, std::string(kMaxFileBytes, 'a')));
    OK(c.FSync(neighbor));
    OK(c.OpenFile(Name(c, seed, 1 - shard), other, create));
    OK(c.PWrite(other, 0, Payload(seed, 0)));
    OK(c.FSync(other));
  }
  Mark(dir, "ready");
  Wait(dir, "go");
  auto before = c.GetClientStats();
  const bool overlap = mode == "barrier" || mode == "lost";
  auto bytes = Payload(seed, overlap ? 7 : 1);
  auto f = c.PWriteAsync(h, 0, bytes);
  bytes.clear();
  OK(f.get());
  auto after = c.GetClientStats();
  CHECK(after.direct_appends == before.direct_appends + 1 && after.direct_publishes == before.direct_publishes);
  Mark(dir, "appended");
  if (mode == "kill") {
    Wait(dir, "unexpected");
    CHECK(false);
  }
  if (overlap) {
    // The controller has stopped this NM. Wait until MS confirms prefix
    // one, then overwrite it on the same stream. The second CS receipt
    // must not wait for NM. Cold reopen must see the second version.
    auto until = std::chrono::steady_clock::now() + 2s;
    while (c.GetClientStats().direct_syncs == before.direct_syncs) {
      CHECK(std::chrono::steady_clock::now() < until);
      std::this_thread::sleep_for(1ms);
    }
    OK(c.PWriteAsync(h, 0, Payload(seed, 1)).get());
    auto overlap_stats = c.GetClientStats();
    CHECK(overlap_stats.direct_appends == before.direct_appends + 2);
    CHECK(overlap_stats.direct_publishes == before.direct_publishes);
    Mark(dir, "overlapped");
  }
  if (mode == "barrier") {
    // The background publisher for the paused shard may be blocked. An
    // independent shard must still be able to force its own publication.
    OK(c.PWriteAsync(other, 0, Payload(seed, 1)).get());
    OK(c.FSync(other));
    OK(c.CloseFile(other));
    Mark(dir, "independent");
  }
  Mark(dir, "syncing");
  Status s;
  if (mode == "barrier") {
    // FSync waits for this file's prefix, not under the shard append
    // mutex. The controller keeps NM stopped until the neighbor returns.
    auto barrier = std::async(std::launch::async, [&] { return c.FSync(h); });
    CHECK(barrier.wait_for(50ms) == std::future_status::timeout);
    OK(c.PWriteAsync(neighbor, 0, std::string(kMaxFileBytes, 'b')).get());
    // Force a second barrier on this same stream. If both MS receipts
    // are already available the publisher can group them. Neither file
    // may cross its barrier before the stopped NM acknowledges the group.
    auto second = std::async(std::launch::async, [&] { return c.FSync(neighbor); });
    CHECK(second.wait_for(50ms) == std::future_status::timeout);
    CHECK(barrier.wait_for(0ms) == std::future_status::timeout);
    Mark(dir, "neighbor");
    s = barrier.get();
    OK(second.get());
  } else {
    s = c.FSync(h);
  }
  Mark(dir, "returned");
  if (mode == "barrier") {
    std::string got;
    OK(c.PRead(neighbor, 0, kMaxFileBytes, got));
    CHECK(got == std::string(kMaxFileBytes, 'b'));
    OK(c.CloseFile(neighbor));
  }
  if (mode == "barrier" || mode == "ms") {
    OK(s);
    OK(c.CloseFile(h));
  } else {
    CHECK(mode == "lost" && !s.ok());
    CHECK(!c.CloseFile(h).ok());
    // Once another owner has replayed the old tail, the failed grant
    // must remain fenced without poisoning a successor on this same SDK.
    Wait(dir, "replaced");
    auto calls = c.GetClientStats().peer_rpcs;
    CHECK(!c.RenewFile(h).ok());
    CHECK(c.GetClientStats().peer_rpcs == calls);
    Recover(c, name, Payload(seed, 1), true);
    FileHandle successor;
    OK(c.OpenFile(name, successor, {.writer_mode = WriterMode::kExclusive}));
    auto before = c.GetClientStats().direct_appends;
    CHECK(!c.PWriteAsync(h, 0, Payload(seed, 9)).get().ok());
    CHECK(c.GetClientStats().direct_appends == before);
    OK(c.PWriteAsync(successor, 0, Payload(seed, 1)).get());
    OK(c.CloseFile(successor));
  }
}
}  // namespace neofs::test

int main(int argc, char** argv) {
  using namespace neofs::test;
  CHECK(argc == 6);
  Options o;
  o.resources = {2, 256ull << 20};
  o.coordinator_endpoints = argv[1];
  o.async_write_depth = 128;
  Client sdk;
  OK(sdk.Open(o));
  Writer(sdk, argv[2], argv[3], std::stoull(argv[4]), std::stoi(argv[5]));
}
