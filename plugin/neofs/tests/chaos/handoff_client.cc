// Keep the writer, reader and independent CO observer alive across every
// handoff. The application explicitly replaces each lost read-only handle.
#include <atomic>
#include <chrono>
#include <filesystem>
#include <fstream>
#include <future>
#include <thread>

#include "../check.h"
#include "neofs/sdk/stream.h"
#include "resources.h"
#include "shard_routes.h"

namespace {
// Hold a real reply without blocking the Peer reactor. Only this test binary
// intercepts completions. Transfer the owned response to the SDK exactly once.
struct Delayed {
  std::atomic<bool> armed{false}, arrived{false};
  kytestore_peer_completion_t callback{};
  kytestore_blob_status_t status{};
  kytestore_peer_bytes_t bytes{};
  static void Hold(void* context, kytestore_blob_status_t status, kytestore_peer_bytes_t bytes) {
    auto& delay = *static_cast<Delayed*>(context);
    delay.status = status;
    delay.bytes = bytes;
    delay.arrived = true;
  }
  void Deliver() {
    CHECK(arrived && !status.code);
    callback.done(callback.context, status, bytes);
  }
};
Delayed lookup, create;
}  // namespace

extern "C" decltype(kytestore_blob_peer_call_async) __real_kytestore_blob_peer_call_async;
extern "C" kytestore_blob_status_t __wrap_kytestore_blob_peer_call_async(kytestore_peer_t* peer, uint64_t id,
                                                                         kytestore_blob_string_view_t request,
                                                                         kytestore_peer_completion_t done) {
  std::string_view frame(request.data, request.size);
  uint64_t target, source;
  uint16_t shard;
  if ((lookup.armed || create.armed) && neofs::TakeGrant(frame, target, source) &&
      neofs::RequestShard(frame, 6, shard) && shard == 1) {
    neofs::Request req;
    CHECK(neofs::DecodePeerRequest(frame, req));
    Delayed* delay = nullptr;
    if (req.op == neofs::Op::Create) delay = &create;
    if (req.op == neofs::Op::PRead || req.op == neofs::Op::ReadRanges) delay = &lookup;
    if (delay && delay->armed.exchange(false)) {
      delay->callback = done;
      done = {delay, Delayed::Hold};
    }
  }
  return __real_kytestore_blob_peer_call_async(peer, id, request, done);
}
namespace neofs::test {
using namespace std::chrono_literals;
static void Wait(auto ready) {
  auto deadline = std::chrono::steady_clock::now() + 60s;
  while (!ready()) {
    CHECK(std::chrono::steady_clock::now() < deadline);
    std::this_thread::sleep_for(50ms);
  }
}
static std::string Path(Client& client, uint16_t shard, const char* prefix) {
  for (unsigned i = 0;; ++i) {
    auto name = prefix + std::to_string(i);
    uint16_t actual;
    OK(client.ShardFor("/", name, actual));
    if (actual == shard) return "/" + name;
  }
}
static std::string Value(unsigned step) { return std::string(2 * kMaxFileBytes, 'A' + step); }

static void Run(const char* endpoint, bool cold) {
  Options options;
  options.resources = {2, 256ull << 20};
  options.coordinator_endpoints = endpoint;
  options.extent_cache_capacity_bytes = 32ull << 20;
  Client reader, writer;
  OK(reader.Open(options));
  const auto path = Path(reader, 1, "hot-"), sibling = Path(reader, 4, "other-"), stale = Path(reader, 1, "late-");
  const auto pending = Path(reader, 1, "committed-");
  if (cold) {
    std::string bytes;
    OK(reader.PRead(path, 0, 2 * kMaxFileBytes + 1, bytes));
    CHECK(bytes == Value(5));
    CHECK(reader.ReadFile(stale, bytes).code == KYTESTORE_NOT_FOUND);
    OK(reader.PRead(sibling, 0, 2 * kMaxFileBytes + 1, bytes));
    CHECK(bytes == Value(6));
    OK(reader.ReadFile(pending, bytes));
    CHECK(bytes == "one");
    return;
  }
  OK(writer.Open(options));
  kytestore::Sdk blob;
  kytestore::SdkOptions connection;
  connection.coordinator_endpoints = endpoint;
  OK(blob.Initialize(connection));
  options.shard_count = 6;
  Resources r{};
  OK(SizeResources(options, AvailableResources(), false, r));
  kytestore::PeerConnection observer;
  OK(observer.OpenWithBackgroundRoutes(
      blob, Scope(options), r.MakePeerOptions(options),
      [](uint64_t, std::string_view, std::string&) { return Error(KYTESTORE_UNSUPPORTED); }, {{0}}));
  ShardMap map;
  auto grant = [&](uint64_t expected, uint64_t minimum) {
    kytestore_lease_state_t lease{};
    Wait([&] {
      if (!map.Load(observer, 6).ok() || !map.Epoch(1) || map.Epoch(1) <= minimum) return false;
      OK(blob.InspectLease(1, "neofs.shard.1", lease));
      if (lease.owner != map.Owner(1).sdk_id || (expected && expected != lease.owner) || lease.fence != map.Epoch(1))
        return false;
      Stats stats;
      return reader.GetStats(1, stats).ok() && writer.GetStats(1, stats).ok();
    });
    return lease;
  };
  auto previous = grant(0, 0);
  const auto stable = map.Epoch(4);
  CHECK(stable);
  FileHandle w, pin, other;
  OK(writer.OpenFile(path, w, {.create = true, .writer_mode = WriterMode::kExclusive}));
  OK(writer.PWrite(w, 0, Value(0)));
  OK(writer.FSync(w));
  Entry file;
  OK(writer.CreateFile(sibling, file));
  OK(writer.PWrite(sibling, 0, Value(6)));
  OK(reader.OpenFile(path, pin, {.access = FileAccess::kReadOnly}));
  OK(reader.OpenFile(sibling, other, {.access = FileAccess::kReadOnly}));
  auto hit = [&](const FileHandle& handle, unsigned step) {
    auto before = reader.GetClientStats().extent_cache_hits;
    auto result = reader.PReadAsync(handle, 0, kMaxFileBytes).get();
    OK(result.status);
    CHECK(result.data == Value(step).substr(0, kMaxFileBytes));
    return reader.GetClientStats().extent_cache_hits > before;
  };
  auto warm = [&](unsigned step) {
    Wait([&] { return hit(pin, step); });
    Wait([&] { return hit(other, 6); });
    std::ofstream("checked-" + std::to_string(step)) << reader.GetClientStats().extent_invalidations;
  };
  FileStream buffered;
  OK(buffered.Open(reader, path, 4096, 4096));
  std::string prefix;
  OK(buffered.Read(1, prefix));  // Leave 4095 bytes of the first grant in the read-ahead window.
  CHECK(prefix == "A");
  Client delayed;
  auto uncached = options;
  uncached.cache_extents = false;  // Always send the refill RPC that this test intercepts.
  OK(delayed.Open(uncached));
  FileStream refill;
  std::string refill_bytes = "untouched";
  std::future<Status> outstanding;
  FileHandle old;
  OK(delayed.OpenFile(path, old, {.access = FileAccess::kReadOnly}));
  lookup.armed = true;
  auto old_read = delayed.PReadAsync(old, 0, kMaxFileBytes);
  Wait([] { return lookup.arrived.load(); });
  create.armed = true;
  auto old_write = std::async(std::launch::async, [&] {
    Entry entry;
    return delayed.CreateFile(pending, entry, "one");
  });
  Wait([] { return create.arrived.load(); });
  WriterLeaseInfo original;
  OK(writer.GetWriterLease(path, original));
  CHECK(original.active && original.exclusive);
  // Probe during withdrawal, lease acquisition, replay and normal service,
  // not only after a ready message. The contender must never receive a handle.
  Client contender;
  OK(contender.Open(options));
  std::atomic<bool> stop{false};
  unsigned busy = 0, unavailable = 0;
  std::thread compete([&] {
    while (!stop.load()) {
      FileHandle rival;
      auto s = contender.OpenFile(path, rival, {.writer_mode = WriterMode::kExclusive});
      if (s.code == KYTESTORE_BUSY) {
        ++busy;
      } else {
        CHECK(s.code == KYTESTORE_UNAVAILABLE || s.code == KYTESTORE_IO_TIMEOUT ||
              s.code == KYTESTORE_DEADLINE_EXCEEDED || s.code == KYTESTORE_OUTCOME_UNKNOWN);
        ++unavailable;
      }
      std::this_thread::sleep_for(40ms);
    }
  });
  warm(0);
  uint64_t repeat = 0, withdrawn = 0;
  for (unsigned step = 1; step <= 5; ++step) {
    const auto marker = "next-" + std::to_string(step);
    uint64_t expected = 0;
    Wait([&] { return bool(std::ifstream(marker) >> expected); });
    auto current = grant(expected, previous.fence);
    CHECK(current.owner != previous.owner && map.Epoch(4) == stable);
    if (step == 2) {
      repeat = current.owner;
      withdrawn = current.fence;
    }
    if (step == 4) CHECK(current.owner == repeat);  // Same process, fresh grant.
    CHECK(map.Preferred(1) == (step == 3 || step == 5));
    WriterLeaseInfo observed;
    OK(reader.GetWriterLease(path, observed));
    CHECK(observed.active && observed.exclusive && observed.lease_id == original.lease_id);
    CHECK(hit(other, 6));
    // Change the bytes under the new grant. Reusing the old mapping
    // would now be observable even if the inode and length are identical.
    const auto old_token = pin.token;
    const auto marker_version = step + 7;
    OK(writer.PWrite(w, 0, Value(marker_version)));
    OK(writer.FSync(w));
    auto stale_read = reader.PReadAsync(pin, 0, kMaxFileBytes).get();
    CHECK(stale_read.status.code == KYTESTORE_CLOSED && stale_read.data.empty());
    CHECK(reader.CloseFile(pin).code == KYTESTORE_CLOSED);
    OK(reader.OpenFile(path, pin, {.access = FileAccess::kReadOnly}));
    CHECK(pin.inode == w.inode && pin.token != old_token);
    // OPEN can install the first extent directly. Check every byte on
    // the first read, including a hit, then require a reusable mapping.
    Wait([&] { return hit(pin, marker_version); });
    FileHandle rival;
    CHECK(reader.OpenFile(path, rival, {.writer_mode = WriterMode::kExclusive}).code == KYTESTORE_BUSY);
    auto reject = [&](uint64_t target, uint64_t fence) {
      auto wire = EncodeForShard(1, {Op::Create, kRoot, stale.substr(1), 0, "stale"});
      BindGrant(wire, fence);
      std::string bytes;
      CHECK(observer.Call(target, wire, bytes).code == KYTESTORE_UNAVAILABLE);
    };
    reject(current.owner, previous.fence);
    reject(previous.owner, previous.fence);
    if (step == 4) reject(current.owner, withdrawn);
    // Use the same exclusive open description on a new MS fence.
    OK(writer.PWrite(w, 0, Value(step)));
    OK(writer.FSync(w));
    std::string bytes;
    if (step == 1) {
      Stats stats;
      Wait([&] { return delayed.GetStats(1, stats).ok(); });
      // These completions came from the first NM *before* isolation. Do
      // not return its old data or resend its already committed mutation.
      create.Deliver();
      CHECK(old_write.get().code == KYTESTORE_OUTCOME_UNKNOWN);
      lookup.Deliver();
      auto result = old_read.get();
      CHECK(result.status.code == KYTESTORE_UNAVAILABLE && result.data.empty());
      // The delayed reply did not populate the cache or revive the pin.
      auto retried = delayed.PReadAsync(old, 0, kMaxFileBytes).get();
      CHECK(retried.status.code == KYTESTORE_CLOSED && retried.data.empty());
      CHECK(delayed.CloseFile(old).code == KYTESTORE_CLOSED);
      OK(delayed.OpenFile(path, old, {.access = FileAccess::kReadOnly}));
      retried = delayed.PReadAsync(old, 0, kMaxFileBytes).get();
      OK(retried.status);
      CHECK(retried.data == Value(1).substr(0, kMaxFileBytes));
      OK(reader.ReadFile(pending, bytes));
      CHECK(bytes == "one");
      OK(delayed.CloseFile(old));

      // Hold the refill for a read that would combine 4095 cached bytes
      // with one newly requested byte. A handoff must invalidate both.
      OK(refill.Open(delayed, path, 4096, 4096));
      OK(refill.Read(1, prefix));
      CHECK(prefix == "B");
      lookup.arrived = false;
      lookup.armed = true;
      outstanding = std::async(std::launch::async, [&] { return refill.Read(4096, refill_bytes); });
      Wait([] { return lookup.arrived.load(); });
    } else if (step == 2) {
      Stats stats;
      Wait([&] { return delayed.GetStats(1, stats).ok(); });
      lookup.Deliver();
      CHECK(outstanding.get().code == KYTESTORE_UNAVAILABLE);
      uint64_t pos;
      OK(refill.GetPos(pos));
      CHECK(pos == 1 && refill_bytes == "untouched");
      CHECK(refill.Read(4096, refill_bytes).code == KYTESTORE_CLOSED);
      CHECK(refill_bytes == "untouched");
      CHECK(refill.Close().code == KYTESTORE_CLOSED);
      OK(refill.Open(delayed, path, 4096, 4096));
      OK(refill.Seek(pos));
      OK(refill.Read(4096, refill_bytes));
      OK(refill.GetPos(pos));
      CHECK(pos == 4097 && refill_bytes == std::string(4096, 'C'));
      OK(refill.Close());
    }
    OK(writer.PRead(w, 0, Value(step).size(), bytes));
    CHECK(bytes == Value(step));
    Wait([&] {
      OK(reader.PRead(pin, 0, Value(step).size(), bytes));
      CHECK(bytes == Value(step) || bytes == Value(marker_version));
      return bytes == Value(step);
    });
    // A cached prefix from the old owner must not escape. Resume from
    // the last delivered offset only after explicitly reopening the file.
    uint64_t cursor;
    OK(buffered.GetPos(cursor));
    CHECK(cursor == step);
    bytes = "untouched";
    CHECK(buffered.Read(1, bytes).code == KYTESTORE_CLOSED);
    CHECK(bytes == "untouched");
    CHECK(buffered.Close().code == KYTESTORE_CLOSED);
    OK(buffered.Open(reader, path, 4096, 4096));
    OK(buffered.Seek(cursor));
    OK(buffered.Read(1, bytes));
    CHECK(bytes == std::string(1, static_cast<char>('A' + step)));
    OK(buffered.GetPos(cursor));
    CHECK(cursor == 1 + step);
    CHECK(reader.ReadFile(stale, bytes).code == KYTESTORE_NOT_FOUND);
    previous = current;
    warm(step);
  }
  stop = true;
  compete.join();
  CHECK(busy > 0 && unavailable > 0);
  OK(writer.CloseFile(w));
  FileHandle successor;
  OK(contender.OpenFile(path, successor, {.writer_mode = WriterMode::kExclusive}));
  WriterLeaseInfo next;
  OK(contender.GetWriterLease(path, next));
  CHECK(next.active && next.exclusive && next.lease_id != original.lease_id);
  CHECK(writer.RecoverLease(path, original.lease_id).code == KYTESTORE_CONFLICT);
  OK(contender.CloseFile(successor));
  OK(buffered.Close());
  OK(reader.CloseFile(pin));
  OK(reader.CloseFile(other));
  // Shard zero hosts the decision log and the space registry. Lose only
  // its grant, while the just-restored shard 1 stays on its preferred NM.
  auto zero = map.Epoch(0);
  CHECK(zero);
  SpaceUsage usage;
  Wait([&] { return reader.GetSpaceUsage(usage, 0).ok() && usage.Complete(); });
  std::ofstream("ready-zero") << zero;
  Wait([&] { return std::filesystem::exists("zero-replaced"); });
  Wait([&] {
    Stats stats;
    return map.Load(observer, 6).ok() && map.Epoch(0) > zero && !map.Preferred(0) && reader.GetStats(0, stats).ok() &&
           reader.GetSpaceUsage(usage).ok() && usage.Complete();
  });
  CHECK(map.Epoch(1) == previous.fence && map.Epoch(4) == stable);
  kytestore_lease_state_t decision{};
  OK(blob.InspectLease(1, "neofs.shard.0", decision));
  CHECK(decision.owner == map.Owner(0).sdk_id && decision.fence == map.Epoch(0) && usage.reported_shards == 6);
  const auto moved = Path(reader, 5, "moved-");
  OK(reader.Rename(pending, moved));
  std::string value;
  CHECK(reader.ReadFile(pending, value).code == KYTESTORE_NOT_FOUND);
  OK(reader.ReadFile(moved, value));
  CHECK(value == "one");
  OK(reader.Rename(moved, pending));
  auto stats = reader.GetClientStats();
  CHECK(stats.extent_invalidations >= 5);
  std::ofstream("done.tmp") << stats.extent_invalidations << ' ' << stats.extent_cache_hits << ' ' << busy << ' '
                            << unavailable;
  std::filesystem::rename("done.tmp", "done");
}
}  // namespace neofs::test

int main(int argc, char** argv) {
  CHECK(argc == 3);
  neofs::test::Run(argv[1], std::string_view(argv[2]) == "cold");
}
