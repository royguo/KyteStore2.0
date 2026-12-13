#include <array>
#include <cassert>
#include <random>
#include <set>

#include "bucket/files.h"
#include "bucket/ttl.h"
#include "shard/wire.h"
#include "suites.h"

namespace kytestore::kitecache::tests {
static void OrderedBinaryKeys() {
  std::mt19937_64 rng(0xebe5);
  std::set<std::string> keys{"", std::string(2048, '\0'), std::string(2048, '\xff')};
  for (int i = 0; i < 5000; ++i) {
    std::string key(rng() % 128, '\0');
    for (auto& c : key) c = static_cast<char>(rng());
    keys.insert(key);
    keys.insert(key + '\0');
  }
  std::string previous;
  for (const auto& key : keys) {
    const auto seek = BucketKey::SeekKey(key);
    assert(previous < seek);
    for (uint64_t expiry : std::array<uint64_t, 4>{0, 1, 1ULL << 63, UINT64_MAX}) {
      auto bytes = BucketKey::Encode(key, expiry);
      std::string actual;
      uint64_t deadline = 42;
      assert(bytes.starts_with(seek) && BucketKey::Decode(bytes, actual, deadline));
      assert(actual == key && deadline == expiry);
      assert(BucketKey::Expired(bytes, expiry) == (expiry != 0));
      if (expiry) assert(!BucketKey::Expired(bytes, expiry - 1));
      previous = std::move(bytes);
    }
  }
}

static void UnsafeDirectories() {
  FileDirectory good;
  good.current = "MANIFEST-000001";
  good.manifest = "M";
  good.entries.emplace("000007.sst", FileDirectory::Entry{1, 701, false, {1, 33}});
  good.entries.emplace("000008.blob", FileDirectory::Entry{2, 702, false, {1, 34}});
  std::string bytes;
  assert(good.Encode("id/1", bytes).ok());
  FileDirectory seen;
  assert(seen.Decode("id/1", bytes).ok());
  for (size_t n = 0; n < bytes.size(); ++n) {
    assert(seen.Decode("id/1", std::string_view(bytes).substr(0, n)).code == KYTESTORE_CORRUPTION);
    assert(seen.entries == good.entries && seen.manifest == "M");
  }
  for (const auto* name : {"000007.sst", "000008.blob"}) {
    auto invalid = bytes;
    invalid[invalid.find(name) + std::string_view(name).size() + 16] = std::string_view(name).ends_with(".sst") ? 2 : 1;
    assert(seen.Decode("id/1", invalid).code == KYTESTORE_CORRUPTION);
  }
  for (BlobId id : {BlobId{}, BlobId{1, 0}, BlobId{0, 34}, BlobId{1, 33}}) {
    auto bad = good;
    bad.entries.at("000008.blob").id = id;
    std::string discarded;
    assert(bad.Encode("id/1", discarded).code == KYTESTORE_CORRUPTION);
  }
  // Keep both names and tokens intact. Reject a missing or aliased immutable object ID.
  for (char low : {char(0), char(33)}) {
    auto bad = bytes;
    bad[bad.find("000008.blob") + std::string_view("000008.blob").size() + 32] = low;
    assert(seen.Decode("id/1", bad).code == KYTESTORE_CORRUPTION && seen.entries == good.entries);
  }
  auto invalid = good;
  invalid.entries.at("000008.blob").policy = true;
  assert(invalid.Encode("id/1", bytes).code == KYTESTORE_CORRUPTION);
  for (const char* name : {"../7.sst", "7.sst/1", "/8.blob", "x.sst", "7.log", "1.blob.old", "1.sst\n"}) {
    auto bad = good;
    bad.entries.emplace(name, FileDirectory::Entry{3, 3, false, {1, 35}});
    assert(bad.Encode("id/1", bytes).code == KYTESTORE_CORRUPTION);
  }
  for (const char* name : {"MANIFEST-", "MANIFEST-../x", "MANIFEST-12\n", "000001", "CURRENT"}) {
    auto bad = good;
    bad.current = name;
    assert(bad.Encode("id/1", bytes).code == KYTESTORE_CORRUPTION);
  }
}

static void RandomWire() {
  KiteCacheOptions o;
  o.shard_count = 32;
  o.bucket_count = 4096;
  std::mt19937_64 rng(143);
  for (int i = 0; i < 2500; ++i) {
    o.namespace_id = 1 + rng() % 65535;
    std::string key(rng() % 251, '\0'), value(rng() % 577, '\0');
    for (auto& k : key) k = static_cast<char>(rng());
    for (auto& v : value) v = static_cast<char>(rng());
    Forwarded original{static_cast<uint16_t>(rng() % 32),
                       KiteCache::BucketForKey(key, o.bucket_count),
                       {Operation::Put, key, value, rng()}};
    std::string bytes;
    assert(original.Encode(o, bytes).ok());
    Forwarded result{};
    assert(Forwarded::Decode(o, bytes, result).ok());
    assert(result.request.key == key && result.request.value == value &&
           result.request.ttl_ms == original.request.ttl_ms);
    assert(result.bucket == original.bucket && result.source_shard == original.source_shard);
    auto different = o;
    different.namespace_id = o.namespace_id == 1 ? 2 : 1;
    assert(Forwarded::Decode(different, bytes, result).code == KYTESTORE_PROTOCOL_ERROR);
    bytes.resize(rng() % bytes.size());
    assert(Forwarded::Decode(o, bytes, result).code == KYTESTORE_PROTOCOL_ERROR);
  }
}

void EncodingTests() {
  OrderedBinaryKeys();
  UnsafeDirectories();
  RandomWire();
}
}  // namespace kytestore::kitecache::tests
