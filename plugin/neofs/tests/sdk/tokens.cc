#include <future>
#include <random>

#include "../owner.h"
#include "codec.h"
#include "format/records.h"
#include "sdk/io/extent_cache.h"

namespace neofs::test {
using namespace std::chrono_literals;
using sdk::internal::ExtentCache;
using sdk::internal::TokenRenewal;
using Clock = TokenRenewal::Clock;

static std::string Proof(uint16_t shard, uint64_t generation) {
  Encoder e;
  e.U16(shard);
  e.U64(1);
  e.U64(2);
  e.U64(generation);
  return std::move(e.bytes);
}
static Reply Locate(Owner& owner, const Request& r) {
  Request decoded;
  CHECK(DecodePeerRequest(EncodeRequest(r, true, true), decoded));
  CHECK(decoded.locate && decoded.reusable);
  owner.fs->Attach(decoded);
  Reply mapped, wire;
  OK(owner.fs->Apply(decoded, mapped));
  mapped.mapping_proof = Proof(0, 10);
  auto frame = EncodeReply(mapped, KYTESTORE_OK, true);
  OK(DecodeReply(frame, wire, BatchLimit(r.op), true, true));
  CHECK(wire.mapping_proof == mapped.mapping_proof);
  Reply broken;
  CHECK(!DecodeReply(std::string_view(frame).substr(0, frame.size() - 1), broken, BatchLimit(r.op), true, true).ok());
  return wire;
}
static void Mappings() {
  Owner owner;
  owner.Call({Op::Create, kRoot, "f"});
  std::string bytes;
  for (unsigned i = 0; i < 16; ++i) bytes += std::string(kMaxFileBytes, 'a' + i);
  owner.Call({Op::PWrite, kRoot, "f", 0, bytes + "end"});
  Request first{Op::PRead, kRoot, "f", 3 * kMaxFileBytes, {}, kMaxFileBytes};
  auto located = Locate(owner, first);
  CHECK(located.extents.size() == 1 && located.extents[0].before == 3 && located.extents[0].after == 12);
  auto& part = located.extents[0];
  ExtentCache cache(2048);
  TokenRenewal leases({});
  Reply hit;
  auto get = [&](const Request& r) {
    hit = {};
    return cache.Probe(0, 11, r, leases, hit);
  };
  CHECK(!get(first).generation);
  auto now = Clock::now();
  CHECK(cache.Confirm(0, 11, cache.Begin(0, 11), Proof(0, 10), now));
  cache.Learn(0, get(first), first, located, 1ULL << 32);
  const auto blob = owner.disk.objects.at({part.cluster, part.blob});
  std::mt19937 rng(58273);
  for (size_t i = 0; i < 2000; ++i) {
    auto r = first;
    r.destination = rng() % bytes.size();
    r.limit = 1 + rng() % std::min<size_t>(16384, bytes.size() - r.destination);
    CHECK(get(r).hit);
    std::string read;
    for (const auto& x : hit.extents) {
      CHECK(x.target == read.size() && x.blob == part.blob);
      read += blob->substr(x.offset, x.length);
    }
    CHECK(read == bytes.substr(r.destination, r.limit));
  }
  // Do not infer EOF, bridge a hole or reuse a mapping on a different inode.
  CHECK(!get({Op::PRead, kRoot, "f", bytes.size() - 1, {}, 2}).hit);
  CHECK(!get({Op::PRead, kRoot, "other", 0, {}, 4096}).hit);
  Request batch{Op::ReadRanges};
  batch.batch = {{"f", RangeSpec(4096, 4096)}, {"f", RangeSpec(4092, 8)}};
  CHECK(!get(batch).hit);  // A single lookup cannot invent batch inode attributes.
  cache.Learn(0, get(batch), batch, Locate(owner, batch), 1ULL << 32);
  CHECK(get(batch).hit && hit.results.size() == 2 && hit.extents.size() == 3);
  batch.batch.push_back({"missing", RangeSpec(0, 100)});
  CHECK(!get(batch).hit && hit.extents.empty() && hit.results.empty());

  // Old replies before a local edit, remote commit, topology transition
  // and timeout cannot reinstall an old run or extend a newer grant.
  auto issued = get(first);
  issued.hit = false;
  auto previous = cache.Begin(0, 11);
  cache.Forget(0);
  CHECK(!cache.Confirm(0, 11, previous, Proof(0, 10), now));
  CHECK(cache.Confirm(0, 11, cache.Begin(0, 11), Proof(0, 10), now));
  cache.Learn(0, issued, first, located, 1ULL << 32);
  CHECK(!get(first).hit);
  cache.Learn(0, get(first), first, located, 1ULL << 32);
  CHECK(get(first).hit);
  CHECK(cache.Confirm(0, 11, cache.Begin(0, 11), Proof(0, 11), now));
  CHECK(!get(first).hit);
  cache.Learn(0, get(first), first, located, 1ULL << 32);
  // The returned map belongs to revision 10 and the latest grant to 11.
  // Successful IO can still be returned, but no mixed cache can survive.
  CHECK(!get(first).generation);
  CHECK(cache.Confirm(0, 11, cache.Begin(0, 11), Proof(0, 11), now));
  located.mapping_proof = Proof(0, 11);
  cache.Learn(0, get(first), first, located, 1ULL << 32);
  CHECK(get(first).hit);
  auto old = cache.Begin(0, 11);
  CHECK(!cache.Probe(0, 12, first, leases, hit).hit);
  CHECK(!cache.Confirm(0, 11, old, Proof(0, 11), now));
  CHECK(!cache.Confirm(0, 12, cache.Begin(0, 12), Proof(1, 11), now));
  CHECK(!cache.Confirm(0, 12, cache.Begin(0, 12), Proof(0, 11), now, now + ExtentCache::kLifetime));
  CHECK(cache.Confirm(0, 11, cache.Begin(0, 11), Proof(0, 12), now));
  located.mapping_proof = Proof(0, 12);
  auto bad = located;
  bad.extents[0].before = 4;
  cache.Learn(0, get(first), first, bad, 1ULL << 32);
  cache.Learn(0, get(first), first, located, part.offset + part.length);
  CHECK(!get(first).hit);
  cache.Learn(0, get(first), first, located, 1ULL << 32);
  CHECK(get(first).hit && !cache.Probe(0, 11, first, leases, hit, now + ExtentCache::kLifetime).hit);
  CHECK(!get(first).hit);
  CHECK(cache.Confirm(0, 11, cache.Begin(0, 11), Proof(0, 14), Clock::now()));
  // Fragment the run. No reuse across the short replacement or its previous version.
  owner.Call({Op::Truncate, kRoot, "f", 2 * kMaxFileBytes + 7});
  first.destination = 0;
  auto short_file = Locate(owner, first);
  short_file.mapping_proof = Proof(0, 14);
  CHECK(short_file.extents[0].after == 1);
  for (size_t i = 0; i < 500; ++i) {
    first.name = std::string(180, 'x') + std::to_string(i);
    cache.Learn(0, get(first), first, short_file, 1ULL << 32);
  }
  ClientStats stats;
  cache.Statistics(stats);
  CHECK(stats.extent_cache_bytes && stats.extent_cache_bytes <= 2048 && stats.extent_cache_hits >= 2000);
}
// Exercise real index allocations, including eviction beyond the old 64 MiB cap.
// Keep the routine suite small and make the large run opt-in for memory-limited CI.
static void Capacity() {
  const bool large = std::getenv("NEOFS_TEST_LARGE_CACHE") != nullptr;
  const uint64_t capacity = large ? 72ull << 20 : 256ull << 10;
  const size_t count = large ? 500000 : 2048;
  TokenRenewal leases({});
  ExtentCache cache(capacity);
  ClientStats stats;
  cache.Statistics(stats);
  CHECK(!stats.extent_cache_bytes);
  Request r{Op::PRead, kRoot, "0", 0, {}, 4096};
  Reply mapped, hit;
  mapped.mapping_proof = Proof(0, 1);
  mapped.extents.push_back({0, 4096, 0, 1, 100, kDataHeader, 4096});
  for (size_t i = 0; i < count; ++i) {
    if (i % 1024 == 0) {
      CHECK(cache.Confirm(0, 1, cache.Begin(0, 1), mapped.mapping_proof, Clock::now()));
      cache.Statistics(stats);
      CHECK(stats.extent_cache_bytes <= capacity);
    }
    r.name = std::to_string(i);
    mapped.extents.front().blob = i + 100;
    auto ticket = cache.Probe(0, 1, r, leases, hit);
    CHECK(!ticket.hit && ticket.generation);
    cache.Learn(0, ticket, r, mapped, 65536);
  }
  cache.Statistics(stats);
  CHECK(stats.extent_cache_bytes <= capacity && capacity - stats.extent_cache_bytes < 1024);
  CHECK(cache.Probe(0, 1, r, leases, hit).hit && hit.extents.at(0).blob == count + 99);
  r.name = "0";
  CHECK(!cache.Probe(0, 1, r, leases, hit).hit);
  std::printf("Extent cache entries submitted=%zu retained_bytes=%llu capacity_bytes=%llu\n", count,
              (unsigned long long)stats.extent_cache_bytes, (unsigned long long)capacity);
}
// Random fills in one 16 MiB file. Each 512 KiB region is deliberately
// mapped to a different Blob. Track the complete file, including its SLRU slot.
static void Fragmented() {
  constexpr uint32_t pieces = 32, blocks = 128;
  constexpr uint64_t stride = kMaxFileBytes + kDataHeader;
  constexpr uint64_t region = blocks * kMaxFileBytes, bytes = pieces * region;
  constexpr uint64_t cluster = UINT64_MAX - 1;
  constexpr uint64_t capacity = KYTESTORE_BLOB_MAX_CAPACITY_BYTES;
  constexpr uint64_t physical = capacity - stride * blocks + kDataHeader;
  ExtentCache cache(2048);
  TokenRenewal leases({});
  Reply mapped, hit;
  mapped.mapping_proof = Proof(0, 1);
  CHECK(cache.Confirm(0, 1, cache.Begin(0, 1), mapped.mapping_proof, Clock::now()));
  auto get = [&](const Request& r) {
    hit = {};
    return cache.Probe(0, 1, r, leases, hit);
  };
  auto usage = [&] {
    ClientStats stats;
    cache.Statistics(stats);
    return stats.extent_cache_bytes;
  };
  Request r{Op::PRead, kRoot, "many", 0, {}, kMaxFileBytes};
  for (unsigned i = 0; i < pieces; ++i) {
    const uint64_t j = i * 13 % pieces;
    r.destination = j * region + 2 * kMaxFileBytes;
    auto ticket = get(r);
    CHECK(!ticket.hit && ticket.generation);
    mapped.extents = {{0, kMaxFileBytes, 0, cluster, 100 + j, physical + 2 * stride, kMaxFileBytes, 2, blocks - 3}};
    cache.Learn(0, ticket, r, mapped, capacity);
    auto used = usage();
    CHECK(used && used <= 2048);
    cache.Learn(0, ticket, r, mapped, capacity);
    CHECK(usage() == used);
  }
  const auto before = usage();
  CHECK(before <= 1024);
  Request batch{Op::ReadRanges, kRoot};
  batch.batch.emplace_back(r.name, RangeSpec(r.destination, kMaxFileBytes));
  CHECK(!get(batch).hit);
  mapped.results.push_back({{}, {{}, 65536, false, bytes, 3, 12, 34}, {}});
  cache.Learn(0, get(batch), batch, mapped, capacity);
  CHECK(usage() > before && usage() <= before + 64);
  for (unsigned i = 0; i < pieces; ++i) {
    r.destination = (i + 1) * region - kMaxFileBytes;
    CHECK(get(r).hit && hit.extents.size() == 1);
    auto x = hit.extents[0];
    CHECK(x.cluster == cluster && x.blob == 100 + i && x.offset == capacity - kMaxFileBytes);
    batch.batch[0].data = RangeSpec(r.destination, kMaxFileBytes);
    CHECK(get(batch).hit && hit.results.size() == 1 && hit.extents[0].blob == x.blob);
    const auto& attrs = hit.results[0].entry;
    CHECK(attrs.inode == 65536 && !attrs.directory && attrs.size == bytes && attrs.nlink == 3);
    CHECK(attrs.creation_time_ms == 12 && attrs.modification_time_ms == 34);
  }
  r.limit = kMaxFileBytes + 1;
  CHECK(!get(r).hit);
  r.destination = region - kMaxFileBytes;
  CHECK(get(r).hit && hit.extents.size() == 2);
  CHECK(hit.extents[0].blob == 100 && hit.extents[0].offset == capacity - kMaxFileBytes);
  CHECK(hit.extents[1].blob == 101 && hit.extents[1].target == kMaxFileBytes && hit.extents[1].offset == physical);
  batch.batch[0].data = RangeSpec(region - 3, 16);
  CHECK(get(batch).hit && hit.extents.size() == 2 && hit.results.size() == 1);
  CHECK(hit.extents[0].offset == capacity - 3 && hit.extents[0].length == 3);
  CHECK(hit.extents[1].target == 3 && hit.extents[1].length == 13 && hit.extents[1].blob == 101);
  batch.batch.emplace_back(r.name, RangeSpec(bytes - 1, 2));
  CHECK(!get(batch).hit && hit.extents.empty() && hit.results.empty());
  r.limit = kMaxFileBytes;
  ++r.parent;
  CHECK(!get(r).hit);
  --r.parent;
  CHECK(cache.Confirm(1, 1, cache.Begin(1, 1), Proof(1, 1), Clock::now()));
  CHECK(!cache.Probe(1, 1, r, leases, hit).hit && get(r).hit);
  cache.Forget(1);
  CHECK(get(r).hit);
  cache.ForgetAll();
  CHECK(!get(r).hit && !get(batch).hit);
}

// Randomly fill 4,096 discontinuous records of one file, then read every
// block, including both sides of every split. The older per-run index would
// evict most of the file at this capacity.
static void ManyLeaves() {
  constexpr unsigned blocks = 4096;
  constexpr auto stride = kDataHeader + kMaxFileBytes;
  constexpr auto budget = 128u << 10;
  TokenRenewal leases({});
  ExtentCache cache(budget);
  Reply mapped, hit;
  Request r{Op::PRead, kRoot, "large", 0, {}, kMaxFileBytes};
  mapped.mapping_proof = Proof(0, 1);
  CHECK(cache.Confirm(0, 1, cache.Begin(0, 1), mapped.mapping_proof, Clock::now()));
  for (unsigned i = 0; i < blocks; ++i) {
    auto block = i * 2741 % blocks;
    r.destination = block * kMaxFileBytes;
    mapped.extents = {{0, kMaxFileBytes, 0, 1, 2, kDataHeader + 2 * block * stride, kMaxFileBytes}};
    auto t = cache.Probe(0, 1, r, leases, hit);
    CHECK(!t.hit && t.generation);
    cache.Learn(0, t, r, mapped, 1ull << 32);
  }
  ClientStats stats;
  cache.Statistics(stats);
  CHECK(stats.extent_cache_bytes > 24 * blocks && stats.extent_cache_bytes <= budget);
  for (unsigned i = 0; i < blocks; ++i) {
    r.destination = i * kMaxFileBytes;
    CHECK(cache.Probe(0, 1, r, leases, hit).hit);
    CHECK(hit.extents.size() == 1 && hit.extents[0].offset == kDataHeader + 2 * i * stride);
  }
  r.limit = kMaxRangeBytes;
  for (unsigned i = 0; i + r.limit / kMaxFileBytes <= blocks; i += 31) {
    r.destination = i * kMaxFileBytes;
    CHECK(cache.Probe(0, 1, r, leases, hit).hit && hit.extents.size() == r.limit / kMaxFileBytes);
    for (size_t j = 0; j < hit.extents.size(); ++j) {
      CHECK(hit.extents[j].target == j * kMaxFileBytes);
      CHECK(hit.extents[j].offset == kDataHeader + 2 * (i + j) * stride);
    }
  }
}

static void Merging() {
  ExtentCache cache(2048);
  TokenRenewal leases({});
  const uint64_t stride = kDataHeader + kMaxFileBytes;
  Reply mapped, hit;
  mapped.mapping_proof = Proof(0, 1);
  CHECK(cache.Confirm(0, 1, cache.Begin(0, 1), mapped.mapping_proof, Clock::now()));
  auto fill = [&](uint64_t block, uint64_t physical, uint64_t blob = 100) {
    Request r{Op::PRead, kRoot, "sparse", block * kMaxFileBytes, {}, kMaxFileBytes};
    mapped.extents = {{0, kMaxFileBytes, 0, 1, blob, physical, kMaxFileBytes}};
    cache.Learn(0, {cache.Begin(0, 1), false}, r, mapped, 1ull << 30);
  };
  const uint64_t start = (INT64_MAX / kMaxFileBytes) - 5;
  Request read{Op::PRead, kRoot, "sparse", start * kMaxFileBytes, {}, 3 * kMaxFileBytes};
  auto probe = [&] { return cache.Probe(0, 1, read, leases, hit); };
  auto usage = [&] {
    ClientStats stats;
    cache.Statistics(stats);
    return stats.extent_cache_bytes;
  };
  fill(start + 2, kDataHeader + 2 * stride);
  auto single = usage();
  fill(start, kDataHeader);
  CHECK(!probe().hit && usage() > single && hit.extents.empty());
  fill(start + 1, kDataHeader + stride);
  CHECK(probe().hit && usage() == single && hit.extents.size() == 3);
  for (auto& x : hit.extents) CHECK(x.offset == kDataHeader + (x.target / kMaxFileBytes) * stride);
  fill(start + 3, kDataHeader + 5 * stride);
  read.limit += kMaxFileBytes;
  CHECK(probe().hit && usage() > single && hit.extents.size() == 4);
  CHECK(hit.extents.back().offset == kDataHeader + 5 * stride);
  fill(start, kDataHeader, 200);
  CHECK(!probe().generation);  // Different addresses for the same block under one proof.
  CHECK(cache.Confirm(0, 1, cache.Begin(0, 1), mapped.mapping_proof, Clock::now()));
  read.limit = kMaxFileBytes;
  CHECK(!probe().hit);
  fill(start, kDataHeader, 200);
  CHECK(probe().hit && hit.extents[0].blob == 200);
  read.destination = UINT64_MAX - 127;
  CHECK(!probe().hit);
}

static void OpenPins() {
  TokenRenewal leases({});
  OpenToken handle{65536, 7};
  auto pin = leases.Track(handle);
  ExtentCache cache(65536);
  auto now = Clock::now();
  for (uint16_t shard : {0, 1})
    CHECK(cache.Confirm(shard, 10 + shard, cache.Begin(shard, 10 + shard), Proof(shard, 1), now));
  Request r{Op::PRead, handle.inode, "_", 0, {}, 4096};
  r.direct = true;
  r.token = handle.token;
  Reply mapped, hit;
  mapped.mapping_proof = Proof(0, 1);
  mapped.extents.push_back({0, 4096, 0, 1, 100, kDataHeader, 4096});
  auto issue = [&] { return cache.Probe(0, 10, r, leases, hit); };
  cache.Learn(0, issue(), r, mapped, 65536);
  cache.Forget(1);
  CHECK(issue().hit);
  ++r.token;
  CHECK(!issue().hit);
  --r.token;
  pin.reset();
  CHECK(!issue().hit);
}
static void RefreshOnDemand() {
  std::promise<void> first, retry;
  auto next = retry.get_future();
  std::atomic<unsigned> polls = 0;
  TokenRenewal keeper(
      [&](uint16_t shard, auto handles, auto) {
        CHECK(shard == 3 && handles.empty());
        if (++polls == 1) {
          first.set_value();
          return Status{};
        }
        if (polls == 2) retry.set_value();
        return Error(KYTESTORE_UNAVAILABLE);
      },
      30s, {}, 30s);
  OK(keeper.Start());
  auto pin = keeper.Track({65539, 7});
  keeper.Observe(3, true);
  CHECK(first.get_future().wait_for(3s) == std::future_status::ready);
  // A miss within a valid revision does not request another heartbeat.
  for (unsigned i = 0; i < 1000; ++i) keeper.Observe(3, false);
  CHECK(next.wait_for(125ms) == std::future_status::timeout);
  for (unsigned i = 0; i < 1000; ++i) keeper.Observe(3, true);
  CHECK(next.wait_for(3s) == std::future_status::ready);
  // Once an owner is unavailable, further misses respect periodic backoff.
  for (unsigned i = 0; i < 150; ++i) {
    keeper.Observe(3, true);
    std::this_thread::sleep_for(1ms);
  }
  CHECK(polls == 2 && keeper.Live({65539, 7}));
}

// A successful renewal reply racing a failed PublishData must not
// resurrect the old grant or disable a different open on the same shard.
static void FailedGrant() {
  std::promise<void> entered, release, again;
  auto gate = release.get_future();
  std::atomic<unsigned> calls{0};
  OpenToken lost{65539, kSingleWriterToken | 8}, neighbor{131075, kSingleWriterToken | 9};
  TokenRenewal keeper(
      [&](uint16_t shard, auto batch, auto) {
        CHECK(shard == 3);
        auto n = ++calls;
        if (n == 1) {
          CHECK(batch.size() == 2);
          entered.set_value();
          gate.wait();
        } else {
          CHECK(batch.size() == 1 && batch[0].token == neighbor.token);
          if (n == 2) again.set_value();
        }
        return Status{};
      },
      10ms);
  auto t = Clock::now();
  auto a = keeper.Track(lost, t), b = keeper.Track(neighbor, t);
  OK(keeper.Start());
  CHECK(entered.get_future().wait_for(3s) == std::future_status::ready);
  keeper.Fail(lost, KYTESTORE_UNAVAILABLE);
  keeper.Fail(lost, KYTESTORE_IO_TIMEOUT);
  release.set_value();
  CHECK(again.get_future().wait_for(3s) == std::future_status::ready);
  CHECK(!keeper.Live(lost) && keeper.Failure(lost) == KYTESTORE_UNAVAILABLE);
  CHECK(keeper.Live(neighbor) && keeper.Failure(neighbor) == KYTESTORE_OK);
  keeper.Fail(neighbor, KYTESTORE_IO_TIMEOUT);  // Removes a queued renewal too.
  CHECK(!keeper.Live(neighbor));
  a.reset();
  CHECK(keeper.Failure(lost) == KYTESTORE_OK && keeper.Failure(neighbor) == KYTESTORE_IO_TIMEOUT);
  b.reset();
  CHECK(keeper.Failure(neighbor) == KYTESTORE_OK);
}
static void Polling() {
  std::promise<void> read, renewed;
  std::atomic<unsigned> calls{0}, writes{0};
  TokenRenewal keeper(
      [&](uint16_t shard, auto handles, auto codes) {
        CHECK(shard == 3);
        if (handles.empty()) {
          if (++calls == 1) read.set_value();
        } else {
          CHECK(handles.size() == 1 && handles[0].token == 7);
          if (++writes == 1) return Error(KYTESTORE_UNAVAILABLE);
          codes[0] = KYTESTORE_CLOSED;
          renewed.set_value();
        }
        return Status{};
      },
      10ms, {}, 5ms);
  OK(keeper.Start());
  auto pin = keeper.Track({65539, 7});
  keeper.Observe(3, true);
  CHECK(read.get_future().wait_for(3s) == std::future_status::ready);
  CHECK(renewed.get_future().wait_for(3s) == std::future_status::ready);
  for (int i = 0; i < 100 && keeper.Live({65539, 7}); ++i) std::this_thread::sleep_for(1ms);
  CHECK(!keeper.Live({65539, 7}) && writes == 2);
}
}  // namespace neofs::test
int main() {
  neofs::test::Mappings();
  neofs::test::Capacity();
  neofs::test::Fragmented();
  neofs::test::Merging();
  neofs::test::ManyLeaves();
  neofs::test::OpenPins();
  neofs::test::RefreshOnDemand();
  neofs::test::Polling();
  neofs::test::FailedGrant();
}
