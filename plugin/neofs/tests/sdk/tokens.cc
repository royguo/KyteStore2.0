#include <future>
#include <random>

#include "../owner.h"
#include "codec.h"
#include "format/open_layout.h"
#include "format/records.h"
#include "runtime.h"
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
  cache.Learn(0, get(first), first, located, 1ULL << 32, leases);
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
  cache.Learn(0, get(batch), batch, Locate(owner, batch), 1ULL << 32, leases);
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
  cache.Learn(0, issued, first, located, 1ULL << 32, leases);
  CHECK(!get(first).hit);
  cache.Learn(0, get(first), first, located, 1ULL << 32, leases);
  CHECK(get(first).hit);
  CHECK(cache.Confirm(0, 11, cache.Begin(0, 11), Proof(0, 11), now));
  CHECK(!get(first).hit);
  cache.Learn(0, get(first), first, located, 1ULL << 32, leases);
  // The returned map belongs to revision 10 and the latest grant to 11.
  // Successful IO can still be returned, but no mixed cache can survive.
  CHECK(!get(first).generation);
  CHECK(cache.Confirm(0, 11, cache.Begin(0, 11), Proof(0, 11), now));
  located.mapping_proof = Proof(0, 11);
  cache.Learn(0, get(first), first, located, 1ULL << 32, leases);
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
  cache.Learn(0, get(first), first, bad, 1ULL << 32, leases);
  cache.Learn(0, get(first), first, located, part.offset + part.length, leases);
  CHECK(!get(first).hit);
  cache.Learn(0, get(first), first, located, 1ULL << 32, leases);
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
    cache.Learn(0, get(first), first, short_file, 1ULL << 32, leases);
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
    cache.Learn(0, ticket, r, mapped, 65536, leases);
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
    cache.Learn(0, ticket, r, mapped, capacity, leases);
    auto used = usage();
    CHECK(used && used <= 2048);
    cache.Learn(0, ticket, r, mapped, capacity, leases);
    CHECK(usage() == used);
  }
  const auto before = usage();
  CHECK(before <= 1024);
  Request batch{Op::ReadRanges, kRoot};
  batch.batch.emplace_back(r.name, RangeSpec(r.destination, kMaxFileBytes));
  CHECK(!get(batch).hit);
  mapped.results.push_back({{}, {{}, 65536, false, bytes, 3, 12, 34}, {}});
  cache.Learn(0, get(batch), batch, mapped, capacity, leases);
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
    cache.Learn(0, t, r, mapped, 1ull << 32, leases);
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
    cache.Learn(0, {cache.Begin(0, 1).generation, false}, r, mapped, 1ull << 30, leases);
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
  ExtentCache cache(65536);
  TokenRenewal leases({}, 1s, {}, 1s, [&](OpenToken key) { cache.Release(key); });
  OpenToken handle{65536, 7};
  auto pin = leases.Track(handle);
  auto duplicate = pin;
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
  auto bytes = [&] {
    ClientStats stats;
    cache.Statistics(stats);
    return stats.extent_cache_bytes;
  };
  auto pending = issue();
  cache.Learn(0, pending, r, mapped, 65536, leases);
  cache.Forget(1);
  CHECK(issue().hit);
  const auto one = bytes();
  CHECK(one);
  pin.reset();
  CHECK(issue().hit && bytes() == one);

  // Same inode, independent token. An unregistered or expired descriptor
  // cannot displace a hot entry, even with a checked owner reply.
  ++r.token;
  cache.Learn(0, issue(), r, mapped, 65536, leases);
  CHECK(!issue().hit && bytes() == one);
  auto expired = leases.Track({handle.inode, r.token}, now - std::chrono::milliseconds(kFileLeaseMs));
  cache.Learn(0, issue(), r, mapped, 65536, leases);
  CHECK(!issue().hit && bytes() == one);
  ++r.token;
  auto other = leases.Track({handle.inode, r.token});
  cache.Learn(0, issue(), r, mapped, 65536, leases);
  CHECK(issue().hit && bytes() == 2 * one);
  duplicate.reset();
  CHECK(issue().hit && bytes() == one);
  r.token = handle.token;
  cache.Learn(0, pending, r, mapped, 65536, leases);
  CHECK(!issue().hit && bytes() == one);

  // Owner replacement fences old replies. Relearning the same token
  // replaces its old runs without retaining a second generation.
  r.token += 2;
  r.destination = 4096;
  auto old = issue();
  CHECK(!old.hit && old.generation);
  r.destination = 0;
  cache.Forget(0);
  CHECK(cache.Confirm(0, 10, cache.Begin(0, 10), Proof(0, 2), Clock::now()));
  CHECK(!issue().hit);
  mapped.mapping_proof = Proof(0, 2);
  mapped.extents[0].blob = 101;
  cache.Learn(0, issue(), r, mapped, 65536, leases);
  CHECK(issue().hit && hit.extents.front().blob == 101 && bytes() == one);
  r.destination = 4096;
  cache.Learn(0, old, r, mapped, 65536, leases);
  CHECK(!issue().hit && bytes() == one);
  leases.Fail({handle.inode, r.token}, KYTESTORE_CLOSED);
  CHECK(!issue().hit && bytes() == 0);
  other.reset();
  CHECK(bytes() == 0);
}

static void HandleChurn() {
  // A second touch promotes each short-lived open. Without final-close
  // cleanup the protected set would evict even the repeatedly used file.
  ExtentCache cache(4096);
  TokenRenewal leases({}, 1s, {}, 1s, [&](OpenToken key) { cache.Release(key); });
  Request r{Op::PRead, 65536, "_", 0, {}, 4096};
  r.direct = true;
  Reply mapped, hit;
  mapped.mapping_proof = Proof(0, 1);
  mapped.extents = {{0, 4096, 0, 1, 100, kDataHeader, 4096}};
  CHECK(cache.Confirm(0, 1, cache.Begin(0, 1), mapped.mapping_proof, Clock::now()));
  auto probe = [&] { return cache.Probe(0, 1, r, leases, hit); };
  auto open = [&](uint64_t token) {
    r.token = token;
    auto pin = leases.Track({r.parent, token});
    cache.Learn(0, probe(), r, mapped, 65536, leases);
    CHECK(probe().hit);
    return pin;
  };
  auto hot = open(1);
  for (uint64_t i = 2; i <= 256; ++i) open(i);
  r.token = 1;
  CHECK(probe().hit);
  hot.reset();
  ClientStats stats;
  cache.Statistics(stats);
  CHECK(stats.extent_cache_bytes == 0);
}
static std::string Delta(uint64_t base, uint64_t end, std::initializer_list<Inode> files) {
  Encoder e;
  e.bytes = Proof(0, end);
  ReaderProof::AppendChanges(e, base, files);
  return std::move(e.bytes);
}

static Request HandleRead(OpenToken key, uint64_t offset = 0, uint32_t size = kMaxFileBytes) {
  Request r{Op::PRead, key.inode, "_", offset, {}, size};
  r.direct = true;
  r.token = key.token;
  return r;
}
static void OpenContents() {
  ExtentCache cache(8192);
  TokenRenewal leases({}, 1s, {}, 1s, [&](OpenToken key) { cache.Release(key); });
  const auto now = Clock::now();
  const auto generation = cache.BeginOpen(0, 11);
  const OpenToken small{1ULL << 16, kReadOnlyPin | 1}, empty{2ULL << 16, kReadOnlyPin | 2},
      mapped{3ULL << 16, kReadOnlyPin | 3};
  auto a = leases.Track(small), b = leases.Track(empty), c = leases.Track(mapped);
  auto install = [&](OpenToken key, uint64_t size, const OpenLayout& layout) {
    return cache.InstallOpen(11, generation, key, {{}, key.inode, false, size, 1}, layout, leases, now, true, now);
  };
  // Concurrent mutable opens on different inodes can share a cold start.
  const ReaderProof proof{0, 1, 2, 10};
  CHECK(install(small, 4, {proof, std::string("a\0bc", 4), {}}));
  CHECK(install(empty, 0, {proof, {}, {}}));
  CHECK(install(mapped, 4097, {proof, {}, {0, {1, 70}, kDataHeader, 4097}}));
  Reply hit;
  auto probe = [&](const Request& r) { return cache.Probe(0, 11, r, leases, hit, now); };
  CHECK(probe(HandleRead(small, 1)).hit && hit.data == std::string("\0bc", 3));
  CHECK(probe(HandleRead(empty)).hit && hit.data.empty() && hit.extents.empty());
  CHECK(probe(HandleRead(mapped, 4097)).hit && hit.data.empty() && hit.extents.empty());
  CHECK(probe(HandleRead(mapped, 4094)).hit && hit.extents.size() == 2);
  CHECK(hit.extents[0].size == 3 && hit.extents[0].offset == kDataHeader + 4094 && hit.extents[0].length == 2);
  CHECK(hit.extents[1].size == 3 && hit.extents[1].offset == 2 * kDataHeader + 4096 && hit.extents[1].target == 2 &&
        hit.extents[1].length == 1);

  Request group{Op::ReadRanges};
  group.direct = group.handle_ranges = true;
  group.batch = {{EncodeHandle(small), RangeSpec(2, 4)},
                 {EncodeHandle(mapped), RangeSpec(4096, 4096)},
                 {EncodeHandle(empty), RangeSpec(0, 4)},
                 {EncodeHandle(small), RangeSpec(5, 4)}};
  CHECK(probe(group).hit && hit.results.size() == 4 && hit.extents.size() == 1 && hit.data.empty());
  CHECK(hit.results[0].entry.inode == small.inode && hit.results[0].data == "bc");
  CHECK(hit.results[1].entry.size == 4097 && hit.results[1].data.empty() && hit.extents[0].row == 1 &&
        hit.extents[0].length == 1 && hit.extents[0].size == 1);
  CHECK(hit.results[2].entry.inode == empty.inode && hit.results[2].data.empty() && hit.results[3].data.empty());
  cache.FailedRead(0, group, hit.extents);
  sdk::internal::MissingRanges missing;
  Reply local;
  CHECK(!cache.Probe(0, 11, group, leases, local, now, &missing).hit);
  CHECK(missing.rows == std::vector<uint16_t>{1} && local.extents.empty());
  Reply remote;
  remote.results.push_back(hit.results[1]);
  remote.extents = {{0, 1, 0, 1, 71, kDataHeader, 1}};
  CHECK(missing.Join(local, remote).code == KYTESTORE_CONFLICT);
  remote.mapping_proof = Proof(0, 10);
  OK(missing.Join(local, remote));
  CHECK(remote.results[0].data == "bc" && remote.extents[0].row == 1);
  leases.Fail(small, KYTESTORE_CLOSED);
  CHECK(!probe(HandleRead(small)).hit && probe(HandleRead(empty)).hit);
  b.reset();
  CHECK(!probe(HandleRead(empty)).hit);
}

static void OpenPrefix() {
  ExtentCache cache(4096);
  TokenRenewal leases({});
  const auto now = Clock::now();
  OpenToken key{1ULL << 16, kReadOnlyPin | 1};
  Entry info{{}, key.inode, false, 3 * kMaxFileBytes, 1};
  OpenLayout layout{{0, 1, 2, 10}, {}, {}};
  auto pin = leases.Track(key);
  auto install = [&] { return cache.InstallOpen(11, cache.BeginOpen(0, 11), key, info, layout, leases, now, true); };
  CHECK(!install());  // A leading hole is not an empty file.
  layout.first = {0, {1, 70}, kDataHeader, 1025};
  CHECK(install());
  Reply hit;
  auto get = [&](uint64_t offset, uint32_t size) {
    return cache.Probe(0, 11, HandleRead(key, offset, size), leases, hit);
  };
  CHECK(get(1, 1024).hit && hit.extents[0].offset == kDataHeader + 1 && hit.extents[0].length == 1024);
  CHECK(!get(1024, 2).hit && !get(1025, 1).hit);
  // A normal miss can populate a later full block without filling the hole.
  const auto later = HandleRead(key, 4096);
  Reply reply;
  reply.mapping_proof = Proof(0, 10);
  reply.extents = {{0, 4096, 0, 1, 71, kDataHeader, 4096}};
  cache.Learn(0, get(4096, 4096), later, reply, 65536, leases);
  CHECK(get(4096, 4096).hit && hit.extents[0].blob == 71);
  CHECK(get(0, 1025).hit && !get(0, 4097).hit && !get(4095, 2).hit);
  layout.first.length = 4096;
  CHECK(install() && get(0, 4096).hit && !get(0, 4097).hit);
}

static void OpenFences() {
  ExtentCache cache(4096);
  TokenRenewal leases({});
  const auto sent = Clock::now();
  const auto expiry = sent + ExtentCache::kLifetime;
  const OpenToken first{1ULL << 16, kReadOnlyPin | 1}, alias{first.inode, kReadOnlyPin | 2},
      other{2ULL << 16, kReadOnlyPin | 3}, old{first.inode, kReadOnlyPin | 4};
  auto a = leases.Track(first), b = leases.Track(alias), d = leases.Track(old);
  OpenLayout layout{{0, 1, 2, 10}, "abcd", {}};
  auto generation = cache.BeginOpen(0, 11);
  auto install = [&](OpenToken key, Clock::time_point start, Clock::time_point now, bool reopen = false) {
    return cache.InstallOpen(11, generation, key, {{}, key.inode, false, 4, 1}, layout, leases, start, reopen, now);
  };
  Reply hit;
  auto get = [&](OpenToken key, Clock::time_point now) {
    return cache.Probe(0, 11, HandleRead(key), leases, hit, now);
  };
  CHECK(!install(other, sent, sent));  // Unregistered token.
  auto c = leases.Track(other, sent, false);
  CHECK(!install(other, sent, sent));  // Manual renewal.
  c.reset();
  c = leases.Track(other);
  CHECK(!install(first, sent, expiry));
  CHECK(install(first, sent, sent + 1s) && install(alias, sent, sent + 1s));
  CHECK(install(other, sent + 1s, sent + 1s, true));
  CHECK(get(first, sent + 2s).hit && get(alias, sent + 2s).hit);
  // A rejected hint still fences fills and retires all aliases before OPEN returns.
  auto pending = get(old, sent + 2s);
  CHECK(!pending.hit && pending.generation);
  layout.proof.shard = 1;
  CHECK(!install(first, sent, sent + 2s, true));
  layout.proof.shard = 0;
  CHECK(!get(first, sent + 2s).hit && !get(alias, sent + 2s).hit && get(other, sent + 2s).hit);
  Reply late;
  late.mapping_proof = Proof(0, 10);
  late.extents = {{0, 4096, 0, 1, 70, kDataHeader, 4096}};
  cache.Learn(0, pending, HandleRead(old), late, 65536, leases);
  CHECK(!get(old, sent + 2s).hit);

  // A later OPEN cannot extend the old grant. Cold admission after expiry
  // may establish a fresh grant but cannot resurrect the old handles.
  layout.proof.end = 9;
  CHECK(!install(alias, sent + 1s, expiry));  // Delayed OPEN predates the last observed commit.
  layout.proof.end = 10;
  CHECK(install(first, expiry, expiry));
  CHECK(!get(other, expiry).hit && get(first, expiry).hit);
  cache.Edited(0, {&first.inode, 1});
  CHECK(!install(first, expiry, expiry) && !get(first, expiry).hit);
  generation = cache.BeginOpen(0, 11);
  CHECK(install(first, expiry, expiry));
  layout.proof.end++;
  CHECK(!install(alias, expiry, expiry) && !get(first, expiry).hit);
  std::string base;
  CHECK(cache.Confirm(0, 11, cache.Begin(0, 11, &base), Delta(10, 11, {other.inode}), expiry, expiry));
  CHECK(get(first, expiry).hit && !install(alias, expiry, expiry));
  generation = cache.BeginOpen(0, 11);
  layout.proof.low++;
  CHECK(!install(alias, expiry, expiry) && !get(first, expiry).hit);
  generation = cache.BeginOpen(0, 11);
  CHECK(install(first, expiry, expiry));
  cache.BeginOpen(0, 12);
  CHECK(!install(alias, expiry, expiry));
  cache.BeginOpen(0, 11);
  CHECK(!install(alias, expiry, expiry) && !get(first, expiry).hit);
  ExtentCache tiny(512);
  layout.small.assign(1024, 'x');
  CHECK(!tiny.InstallOpen(11, tiny.BeginOpen(0, 11), first, {{}, first.inode, false, 1024, 1}, layout, leases, sent,
                          false));
  ClientStats stats;
  tiny.Statistics(stats);
  CHECK(stats.extent_cache_bytes == 0);
}
// Cached fragments are usable only as whole rows. A caller whose second
// block is missing must retain neither the first fragment nor its old EOF.
static void PartialHandleRanges() {
  constexpr Inode inode = 3ull << 16;
  TokenRenewal leases({});
  OpenToken handle{inode, 5};
  auto pin = leases.Track(handle);
  ExtentCache cache(4096);
  const auto now = Clock::now();
  CHECK(cache.Confirm(0, 11, cache.Begin(0, 11), Proof(0, 10), now));
  Request req{Op::ReadRanges};
  req.direct = req.handle_ranges = true;
  req.batch = {{EncodeHandle(handle), RangeSpec(4096, 4096)}};
  Reply mapped;
  auto ticket = cache.Probe(0, 11, req, leases, mapped);
  mapped.mapping_proof = Proof(0, 10);
  mapped.results.push_back({{}, {{}, inode, false, 16384, 1}, {}});
  mapped.extents = {{0, 4096, 0, 1, 71, kDataHeader, 4096}};
  cache.Learn(0, ticket, req, mapped, 65536, leases);
  req.batch.emplace_back(EncodeHandle(handle), RangeSpec(4096, 8192));
  req.batch.emplace_back(EncodeHandle(handle), RangeSpec(4096, 4096));
  req.batch.emplace_back(EncodeHandle(handle), RangeSpec(0, 4096));
  sdk::internal::MissingRanges missing;
  Reply local;
  auto part = cache.Probe(0, 11, req, leases, local, now, &missing);
  CHECK(!part.hit && part.base == 10 && local.results.size() == 4);
  CHECK(local.extents.size() == 2 && local.extents[0].row == 0 && local.extents[1].row == 2);
  CHECK(missing.rows.size() == 2 && missing.rows[0] == 1 && missing.rows[1] == 3);
  auto wire = missing.Select(req);
  CHECK(wire.direct && wire.handle_ranges && wire.batch.size() == 2);
  CHECK(wire.batch[0].data == req.batch[1].data && wire.batch[1].data == req.batch[3].data);
  Reply remote;
  remote.results.assign(2, mapped.results[0]);
  remote.extents = {{0, 8192, 0, 1, 71, kDataHeader, 4096},
                    {0, 8192, 4096, 1, 81, kDataHeader, 4096},
                    {1, 4096, 0, 1, 82, kDataHeader, 4096}};
  for (auto proof : {std::string{}, Proof(1, 10), Proof(0, 11)}) {
    remote.mapping_proof = proof;
    CHECK(missing.Join(local, remote).code == KYTESTORE_CONFLICT);
  }
  remote.mapping_proof = Proof(0, 10);
  auto bad = remote;
  bad.extents.back().row = 2;
  CHECK(missing.Join(local, bad).code == KYTESTORE_PROTOCOL_ERROR);
  bad = remote;
  bad.results.pop_back();
  CHECK(missing.Join(local, bad).code == KYTESTORE_PROTOCOL_ERROR);
  auto invalid = missing;
  invalid.rows.back() = static_cast<uint16_t>(req.batch.size());
  CHECK(invalid.Join(local, remote).code == KYTESTORE_PROTOCOL_ERROR);
  invalid.rows.back() = invalid.rows.front();
  CHECK(invalid.Join(local, remote).code == KYTESTORE_PROTOCOL_ERROR);
  OK(missing.Join(local, remote));
  CHECK(remote.results.size() == 4 && remote.extents.size() == 5);
  for (size_t i = 0; i < remote.extents.size(); ++i) {
    CHECK(remote.extents[i].row == (i < 2 ? i : i - 1));
  }
  // A cached row may have been evicted while the lookup was in flight.
  // Learn only the specified rows, even if the assembled result contains
  // other valid full blocks. A later miss can always fetch those again.
  cache.Learn(0, part, req, remote, 65536, leases, std::span(missing.rows).last(1));
  Reply subset;
  sdk::internal::MissingRanges still_missing;
  CHECK(!cache.Probe(0, 11, req, leases, subset, now, &still_missing).hit);
  CHECK(still_missing.rows.size() == 1 && still_missing.rows.front() == 1);
  CHECK(subset.extents.size() == 3 && subset.extents.back().blob == 82);
  cache.Learn(0, part, req, remote, 65536, leases, missing.rows);
  Reply hit;
  CHECK(cache.Probe(0, 11, req, leases, hit, now, &missing).hit && missing.rows.empty());
  CHECK(hit.extents.size() == 5 && hit.extents[2].blob == 81 && hit.extents[4].blob == 82);
  // Matching offsets and even an identical inode are insufficient. An
  // adjacent handle has its own lifetime and must ask the owner.
  auto other = req;
  other.batch[1].name = EncodeHandle({inode, handle.token + 1});
  hit = {};
  CHECK(!cache.Probe(0, 11, other, leases, hit, now, &missing).hit);
  CHECK(missing.rows.size() == 1 && missing.rows[0] == 1);
  CHECK(hit.extents.size() == 3 && hit.extents[1].row == 2);
  cache.Edited(0, {&inode, 1});
  hit = {};
  CHECK(!cache.Probe(0, 11, req, leases, hit, now, &missing).hit && missing.rows.empty() && hit.extents.empty());
}

static void SelectiveInvalidation() {
  // Equal low bits, different files. Two independent opens of A may include a hard link.
  constexpr Inode a = 1ULL << 16, b = 257ULL << 16;
  TokenRenewal leases({});
  auto reader = [&](Inode id, uint64_t token) {
    Request r{Op::PRead, id, "_", 0, {}, 4096};
    r.direct = true;
    r.token = token;
    return r;
  };
  const auto first = reader(a, 1), alias = reader(a, 2), hot = reader(b, 3);
  auto p = leases.Track({a, 1}), q = leases.Track({a, 2}), t = leases.Track({b, 3});
  const Request name{Op::PRead, kRoot, "file", 0, {}, 4096};
  ExtentCache cache(4096);
  Reply mapped;
  auto probe = [&](const Request& r) {
    Reply hit;
    return cache.Probe(0, 7, r, leases, hit);
  };
  auto learn = [&](const Request& r, auto ticket, const std::string& proof, uint64_t blob) {
    mapped.mapping_proof = proof;
    mapped.extents = {{0, 4096, 0, 1, blob, kDataHeader, 4096}};
    cache.Learn(0, ticket, r, mapped, 65536, leases);
  };
  auto fill = [&](const Request& r, uint64_t end) {
    auto ticket = probe(r);
    CHECK(!ticket.hit && ticket.base == end);
    learn(r, ticket, Proof(0, end), end);
    CHECK(probe(r).hit);
  };
  auto bytes = [&] {
    ClientStats stats;
    cache.Statistics(stats);
    return stats.extent_cache_bytes;
  };
  const auto sent = Clock::now();
  CHECK(cache.Confirm(0, 7, cache.Begin(0, 7), Proof(0, 10), sent));
  const auto old = probe(first);
  fill(first, 10);
  auto cost = bytes();
  fill(alias, 10);
  fill(hot, 10);
  CHECK(cost && bytes() == cost * 3);
  // A failed physical read evicts only that open token. A logical
  // overwrite below must instead drop every token for the same inode.
  Request batch{Op::ReadRanges};
  batch.direct = batch.handle_ranges = true;
  batch.batch = {{EncodeHandle({b, 3}), RangeSpec(0, 4096)}, {EncodeHandle({a, 2}), RangeSpec(0, 4096)}};
  ReadExtent failed{1, 4096, 0, 1, 10, kDataHeader, 4096};
  cache.FailedRead(0, batch, {&failed, 1});
  CHECK(!probe(alias).hit && probe(hot).hit && probe(first).hit && bytes() == cost * 2);
  learn(alias, probe(alias), Proof(0, 10), 999);
  cache.FailedRead(0, batch, {&failed, 1});
  CHECK(probe(alias).hit && probe(first).hit);
  cache.FailedRead(0, first, {&failed, 1});
  CHECK(!probe(first).hit && probe(alias).hit && probe(hot).hit);
  fill(first, 10);
  fill(name, 10);
  const auto named = bytes() - cost * 3;
  std::string previous;
  const auto pending = cache.Begin(0, 7, &previous);
  CHECK(previous == Proof(0, 10));
  cache.Edited(0, {&a, 1});
  learn(first, old, Proof(0, 10), 10);
  CHECK(!probe(first).hit && !probe(alias).hit && !probe(name).hit && probe(hot).hit);
  CHECK(bytes() == cost + named);
  // A local write cannot acknowledge another client's earlier modification of B.
  CHECK(cache.Confirm(0, 7, pending, Delta(10, 12, {b}), sent));
  CHECK(!probe(hot).hit && !probe(first).hit);
  fill(first, 12);
  fill(alias, 12);
  fill(hot, 12);
  const auto before = cache.Begin(0, 7, &previous);
  CHECK(cache.Confirm(0, 7, before, Delta(12, 13, {a}), sent));
  CHECK(!probe(first).hit && !probe(alias).hit && probe(hot).hit);
  CHECK(!cache.Confirm(0, 7, before, Proof(0, 11), sent));
  // A local submission can precede its remote publication. A second
  // invalidation must fence every fill that raced with that publication.
  auto racing = probe(alias);
  fill(first, 13);
  cache.Edited(0, {&a, 1});
  learn(alias, racing, Proof(0, 13), 13);
  CHECK(!probe(alias).hit);
  const auto older = cache.Begin(0, 7);
  learn(first, probe(first), Delta(13, 14, {a}), 14);
  CHECK(probe(first).hit && probe(hot).hit);
  CHECK(!cache.Confirm(0, 7, older, Proof(0, 13), sent));
  // Without a complete change set, a newer miss suspends reuse. Only a
  // subsequent poll may restore B, and no older reply may advance the cursor.
  learn(alias, probe(alias), Proof(0, 15), 15);
  CHECK(!probe(hot).generation);
  auto suspended = cache.Begin(0, 7, &previous);
  CHECK(previous == Proof(0, 14));
  CHECK(cache.Confirm(0, 7, suspended, Delta(14, 15, {a}), sent));
  CHECK(!probe(first).hit && probe(hot).hit);
  learn(first, probe(first), Delta(15, 16, {a}), 16);
  Reply out;
  CHECK(!cache.Probe(0, 7, hot, leases, out, sent + ExtentCache::kLifetime).hit);
  CHECK(!probe(first).generation);
  // A gap, duplicate inode or foreign shard cannot authorize a partial reuse.
  for (const auto& malformed :
       {Delta(8, 12, {a}), Delta(10, 12, {a, a}), Delta(10, 12, {a + 1}), Delta(10, 12, {}), Delta(10, 12, {kRoot})}) {
    CHECK(cache.Confirm(0, 7, cache.Begin(0, 7), Proof(0, 10), sent));
    fill(hot, 10);
    CHECK(!cache.Confirm(0, 7, cache.Begin(0, 7, &previous), malformed, sent));
    CHECK(!probe(hot).generation);
  }
  CHECK(cache.Confirm(0, 7, cache.Begin(0, 7), Proof(0, 20), sent));
  fill(hot, 20);
  auto full = cache.Begin(0, 7);
  CHECK(cache.Confirm(0, 7, full, Proof(0, 21), sent));
  CHECK(!probe(hot).hit);
  fill(hot, 21);
  // Every poll loses the race with a mapping miss for longer than the
  // original lifetime. Only polls extend the deadline. Never reinstall A.
  for (uint64_t i = 0; i < 6; ++i) {
    const auto at = sent + (i + 1) * 1s;
    const uint64_t base = 21 + i * 2;
    auto poll = cache.Begin(0, 7, &previous);
    CHECK(previous == Proof(0, base));
    cache.Edited(0, {&a, 1});
    learn(first, probe(first), Delta(base, base + 2, {a}), base + 2);
    CHECK(cache.Confirm(0, 7, poll, Delta(base, base + 1, {a}), at, at));
    CHECK(cache.Probe(0, 7, hot, leases, out, at + 500ms).hit);
    CHECK(cache.Probe(0, 7, first, leases, out, at + 500ms).hit && out.extents[0].blob == base + 2);
  }
  auto overlap = cache.Begin(0, 7, &previous);
  CHECK(previous == Proof(0, 33));
  learn(alias, probe(alias), Delta(33, 34, {a}), 34);
  CHECK(cache.Confirm(0, 7, overlap, Delta(33, 35, {a, b}), sent + 7s, sent + 7s));
  CHECK(!probe(alias).hit && !probe(hot).hit);
  auto prior = cache.Begin(0, 7, &previous);
  cache.Begin(0, 8);
  CHECK(!cache.Confirm(0, 7, prior, Delta(21, 22, {a}), sent));
  CHECK(!cache.Probe(0, 8, hot, leases, out).generation);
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
  OK(keeper.Start(OneWorker()));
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
  std::promise<void> entered, again;
  kytestore::BlobSdkEvent gate;
  std::atomic<unsigned> calls{0};
  OpenToken lost{65539, kSingleWriterToken | 8}, neighbor{131075, kSingleWriterToken | 9};
  TokenRenewal keeper(
      [&](uint16_t shard, auto batch, auto) {
        CHECK(shard == 3);
        auto n = ++calls;
        if (n == 1) {
          CHECK(batch.size() == 2);
          entered.set_value();
          OK(gate.WaitFor(3s));
        } else {
          CHECK(batch.size() == 1 && batch[0].token == neighbor.token);
          if (n == 2) again.set_value();
        }
        return Status{};
      },
      10ms);
  auto t = Clock::now();
  auto a = keeper.Track(lost, t), b = keeper.Track(neighbor, t);
  OK(keeper.Start(OneWorker()));
  CHECK(entered.get_future().wait_for(3s) == std::future_status::ready);
  keeper.Fail(lost, KYTESTORE_UNAVAILABLE);
  keeper.Fail(lost, KYTESTORE_IO_TIMEOUT);
  gate.Signal();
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
// Stop the first RPC after it borrows the identities. None of the
// remaining batches may keep a closed handle alive. Reuse the numeric
// key in this test to reject even a delayed CLOSED for a new registration.
static void RenewalCancellation() {
  std::promise<void> entered, next;
  kytestore::BlobSdkEvent gate;
  std::atomic<unsigned> rounds{0};
  std::vector<OpenToken> first;
  const OpenToken survivor{65538, 1000};
  TokenRenewal keeper(
      [&](uint16_t shard, auto handles, auto codes) {
        CHECK(shard == 2);
        if (++rounds == 1) {
          CHECK(handles.size() == kMaxBatch);
          first.assign(handles.begin(), handles.end());
          entered.set_value();
          OK(gate.WaitFor(3s));
          codes[0] = KYTESTORE_CLOSED;
        } else {
          CHECK(handles.size() == 1 && handles.front().token == survivor.token);
          codes[0] = KYTESTORE_CLOSED;
          next.set_value();
        }
        return Status{};
      },
      1s);
  std::vector<std::shared_ptr<void>> opens;
  const auto due = Clock::now() - 2s;
  for (unsigned i = 1; i <= 3 * kMaxBatch; ++i) opens.push_back(keeper.Track({65538, i}, due));
  OK(keeper.Start(OneWorker()));
  CHECK(entered.get_future().wait_for(3s) == std::future_status::ready);
  opens.clear();
  for (auto h : first) CHECK(!keeper.Live(h));
  auto fresh = keeper.Track(first[0], Clock::now() + 30s);
  CHECK(fresh && !keeper.Track(first[0]));
  auto alive = keeper.Track(survivor, due);
  gate.Signal();
  CHECK(next.get_future().wait_for(3s) == std::future_status::ready);
  CHECK(keeper.Live(first[0]) && keeper.Failure(first[0]) == KYTESTORE_OK);
  fresh.reset();
  CHECK(!keeper.Live(first[0]));
}

static void RenewalRevocation() {
  ExtentCache cache(4096);
  const OpenToken h{65536, kReadOnlyPin | 11};
  std::promise<void> retired;
  std::atomic<int> calls{0};
  TokenRenewal leases(
      [&](uint16_t, auto keys, auto codes) {
        CHECK(keys.size() == 1 && keys[0].token == h.token);
        codes[0] = KYTESTORE_CLOSED;
        return Status{};
      },
      1s, {}, 1s,
      [&](OpenToken token) {
        cache.Release(token);
        if (++calls == 1) retired.set_value();
      });
  auto pin = leases.Track(h, Clock::now() - 2s);
  Request r{Op::PRead, h.inode, "_", 0, {}, 4096};
  r.direct = true;
  r.token = h.token;
  Reply mapped, hit;
  mapped.mapping_proof = Proof(0, 1);
  mapped.extents = {{0, 4096, 0, 1, 100, kDataHeader, 4096}};
  CHECK(cache.Confirm(0, 1, cache.Begin(0, 1), mapped.mapping_proof, Clock::now()));
  auto probe = [&] { return cache.Probe(0, 1, r, leases, hit); };
  auto miss = probe();
  cache.Learn(0, miss, r, mapped, 65536, leases);
  CHECK(probe().hit);
  OK(leases.Start(OneWorker()));
  CHECK(retired.get_future().wait_for(3s) == std::future_status::ready);
  CHECK(leases.ReaderClosed(h) && !leases.Live(h));
  cache.Learn(0, miss, r, mapped, 65536, leases);
  ClientStats stats;
  cache.Statistics(stats);
  CHECK(stats.extent_cache_bytes == 0 && !probe().hit);
  pin.reset();
  CHECK(leases.Failure(h) == KYTESTORE_OK);
}

static void ReaderRejection() {
  ExtentCache cache(4096);
  TokenRenewal leases({}, 1s, {}, 1s, [&](OpenToken h) { cache.Release(h); });
  const OpenToken old{65536, kReadOnlyPin | 7}, fresh{65536, kReadOnlyPin | 8};
  auto pin = leases.Track(old), duplicate = pin, other = leases.Track(fresh);
  Request r{Op::PRead, old.inode, "_", 0, {}, 4096};
  r.direct = true;
  r.token = old.token;
  Reply mapped, hit;
  mapped.mapping_proof = Proof(0, 1);
  mapped.extents = {{0, 4096, 0, 1, 100, kDataHeader, 4096}};
  CHECK(cache.Confirm(0, 1, cache.Begin(0, 1), mapped.mapping_proof, Clock::now()));
  auto probe = [&] { return cache.Probe(0, 1, r, leases, hit); };
  auto pending = probe();
  cache.Learn(0, pending, r, mapped, 65536, leases);
  CHECK(probe().hit);

  // In-place recovery changes the head even with the same route and WAL end.
  auto poll = cache.Begin(0, 1);
  Encoder next;
  ReaderProof{0, 1, 3, 1}.Encode(next);
  CHECK(cache.Confirm(0, 1, poll, next.bytes, Clock::now()));
  CHECK(!cache.Confirm(0, 1, poll, mapped.mapping_proof, Clock::now()));
  cache.Learn(0, pending, r, mapped, 65536, leases);
  CHECK(!probe().hit);
  mapped.mapping_proof = next.bytes;
  r.token = fresh.token;
  cache.Learn(0, probe(), r, mapped, 65536, leases);
  CHECK(probe().hit);

  // A delayed read and close for the old open cannot affect its replacement.
  Request batch{Op::ReadRanges};
  batch.direct = batch.handle_ranges = true;
  batch.batch = {{EncodeHandle(fresh), RangeSpec(0, 1)}, {EncodeHandle(old), RangeSpec(0, 1)}};
  Reply reply;
  reply.results.resize(2);
  reply.results[1].status = Error(KYTESTORE_CLOSED);
  leases.ObserveReply(batch, KYTESTORE_UNAVAILABLE, reply);
  CHECK(leases.Live(old));
  leases.ObserveReply(batch, KYTESTORE_OK, reply);
  pin.reset();
  CHECK(leases.ReaderClosed(old) && !leases.Live(old) && leases.Live(fresh) && probe().hit);
  reply.results[0].data = "a";
  reply.results[1] = {{}, {}, "b"};
  OK(leases.CheckRead(batch, reply));
  CHECK(reply.results[0].status.ok() && reply.results[0].data == "a");
  CHECK(reply.results[1].status.code == KYTESTORE_CLOSED && reply.results[1].data.empty());
  r.token = old.token;
  Reply late;
  late.data = "old";
  CHECK(leases.CheckRead(r, late).code == KYTESTORE_CLOSED && late.data.empty());
  r.op = Op::CloseFile;
  leases.ObserveReply(r, KYTESTORE_CLOSED, {});
  duplicate.reset();
  CHECK(!leases.ReaderClosed(old) && leases.Live(fresh));
  r.token = fresh.token;
  leases.ObserveReply(r, KYTESTORE_CLOSED, {});
  CHECK(leases.ReaderClosed(fresh));
  ClientStats stats;
  cache.Statistics(stats);
  CHECK(stats.extent_cache_bytes == 0);

  const OpenToken manual{65536, kReadOnlyPin | 9};
  auto explicit_renewal = leases.Track(manual, Clock::now(), false);
  CHECK(explicit_renewal && !leases.Live(manual) && !leases.ReaderClosed(manual));
  r.op = Op::RenewFile;
  r.token = manual.token;
  leases.ObserveReply(r, KYTESTORE_CLOSED, {});
  CHECK(leases.ReaderClosed(manual));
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
  OK(keeper.Start(OneWorker()));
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
  neofs::test::HandleChurn();
  neofs::test::OpenContents();
  neofs::test::OpenPrefix();
  neofs::test::OpenFences();
  neofs::test::PartialHandleRanges();
  neofs::test::SelectiveInvalidation();
  neofs::test::RefreshOnDemand();
  neofs::test::Polling();
  neofs::test::RenewalCancellation();
  neofs::test::RenewalRevocation();
  neofs::test::ReaderRejection();
  neofs::test::FailedGrant();
}
