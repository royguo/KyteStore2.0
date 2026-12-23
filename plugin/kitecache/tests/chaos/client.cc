#include <algorithm>
#include <atomic>
#include <cassert>
#include <chrono>
#include <cstdlib>
#include <future>
#include <iostream>
#include <sstream>
#include <vector>

#include "file_faults.h"
#include "kytestore/cpp/process_limits.h"
#include "kytestore/kitecache/kitecache.h"
#include "kytestore/kitecache/metrics_endpoint.h"
using namespace kytestore;
using namespace kytestore::kitecache;

// The first eight bytes identify the version. The remaining deterministic bytes bind that
// version to a binary sample, so swapping equal-sized values or tearing one block fails verification.
static std::string Sample(std::string_view key, uint64_t version, size_t size) {
  assert(size >= 8 && size <= (1U << 24));
  std::string data(size, 0);
  for (size_t i = 0; i < 8; ++i) data[i] = static_cast<char>(version >> (i * 8));
  uint64_t bits = version ^ 14695981039346656037ULL;
  for (unsigned char c : key) bits = (bits ^ c) * 1099511628211ULL;
  for (size_t i = 8; i < size; ++i) {
    bits ^= bits >> 12;
    bits ^= bits << 25;
    bits ^= bits >> 27;
    data[i] = static_cast<char>((bits * 2685821657736338717ULL) >> 56);
  }
  return data;
}

int main(int argc, char** argv) {
  if (argc != 8 && argc != 13 && argc != 20) return 2;
  Sdk sdk;
  KiteCache cache;
  KiteCacheOptions o;
  // A managed cache must work without any external SDK allocated by its caller.
  const bool managed = std::string_view(argv[5]) == "managed";
  if (managed) {
    assert(kytestore::process::SetLimits({1, 1ULL << 30}).ok());
  } else {
    assert(sdk.Initialize({argv[1], 3000}).ok());
  }
  o.namespace_id = std::stoul(argv[2]);
  o.capacity_bytes = std::stoull(argv[3]);
  o.shard_count = std::stoul(argv[6]);
  o.bucket_count = std::stoul(argv[7]);
  if (argc >= 13) {
    o.replica_count = std::stoul(argv[8]);
    const std::string layout(argv[9]);
    if (layout == "aw" || layout == "uaw") {
      o.replica_type = layout == "aw" ? ReplicaType::EcAw : ReplicaType::EcUaw;
      o.ec = {2, 1, 0};
    } else if (layout != "replica")
      return 2;
    o.memtable_bytes = std::stoull(argv[10]);
    o.max_memory_bytes = std::stoull(argv[11]);
    o.blob_threshold_bytes = std::stoull(argv[12]);
  }
  if (argc == 20) {
    auto& e = o.eviction;
    e.interval_ms = std::stoul(argv[13]);
    e.buckets_per_round = std::stoul(argv[14]);
    e.keys_per_batch = std::stoul(argv[15]);
    e.high_watermark_percent = std::stoul(argv[16]);
    e.low_watermark_percent = std::stoul(argv[17]);
    o.l0_file_trigger = std::stoul(argv[18]);
    e.delete_flush_interval_ms = std::stoul(argv[19]);
  }
  o.peer.bind_ipv4 = o.peer.advertise_ipv4 = 0x7f000001;
  o.peer.lease_ms = 600;
  const std::string mode = argv[5];
  const auto* ids = std::getenv("KITECACHE_TEST_SHARD_IDS");
  assert(ids && (std::string_view(argv[4]) == "writer" || std::string_view(argv[4]) == "follower"));
  std::istringstream roles(ids);
  std::string shard_id;
  while (std::getline(roles, shard_id, ',')) o.shard_ids.push_back(std::stoul(shard_id));
  if (mode == "training") o.peer.lease_ms = 1500;
  if (mode == "training" || mode == "manual") o.publish_interval_ms = 0;
  if (mode == "timed") o.publish_interval_ms = 400;
  if (std::string_view(argv[4]) == "follower") {
    o.run_as_read_follower = true;
    o.follower.refresh_interval_ms = 300;
    o.follower.max_staleness_ms = 3000;
    o.follower.fallback_to_writer = mode == "fallback";
    if (const char* limit = std::getenv("KITECACHE_TEST_MAX_OPEN_BUCKETS"))
      o.follower.max_open_buckets = std::stoul(limit);
    if (o.follower.fallback_to_writer) {
      // Fail the first background open. Leave time to authenticate the forwarded hop before the next check.
      o.follower.refresh_interval_ms = 1500;
      assert(ArmFileFault("unavailable"));
    }
  }
  if (mode == "lost-cleanup") assert(ArmFileFault(mode));
  if (mode == "house-cleaner" || mode == "lost-cleanup") {
    o.house_cleaner.interval_ms = 300;
    o.house_cleaner.startup_delay_ms = 300;
    o.house_cleaner.page_size = 1;  // A single Flush spans several listing pages.
    o.house_cleaner.buckets_per_round = 1;
  }
  if (mode == "wide-peer") o.peer.max_message_bytes = 2U << 20;
  if (mode == "clean") o.recovery_policy = RecoveryPolicy::kCleanStart;
  const std::string group = "kitecache";
  const std::string prefix = "__kitecache/descriptor/";
  const bool bad_head =
      mode == "incomplete-head" || mode == "legacy-head" || mode == "legacy-files" || mode == "invalid-layout";
  if (mode == "hold-grant" || mode == "hold-published" || bad_head) {
    kytestore_lease_state_t grant{};
    assert(sdk.AcquireLease(o.namespace_id, group, 5701, mode == "hold-published" ? 15000 : 900, grant).ok());
    if (mode != "hold-published") {
      BlobId partial{};
      auto name = prefix + std::to_string(grant.fence);
      BlobCreateOptions opts{};
      opts.blob_name = name;
      opts.capacity_bytes = 512;
      opts.namespace_id = o.namespace_id;
      assert(sdk.CreateBlob(opts, partial).ok());
      if (bad_head) {
        if (mode != "incomplete-head") {
          // A v6 descriptor must persist an explicit copy count, even if the creator requested defaults.
          std::string bytes = "KiteCache/6\n";
          if (mode == "legacy-head") bytes = "KiteCache/4\n";
          if (mode == "legacy-files") bytes = "KiteCache/5\n";
          bytes += std::to_string(o.namespace_id) + "\n1048576\n2\n128\n";
          if (mode == "invalid-layout") bytes += "1\n0\n0\n0\n0\n";
          BlobHandle writer;
          BlobAppendResult result;
          uint64_t end = 0;
          assert(sdk.OpenBlob(partial, BlobOpenMode::Append, writer).ok());
          assert(writer.Append(bytes, result).ok() && writer.SyncBlobMeta(end).ok() && end == bytes.size());
          assert(writer.Close().ok());
        }
        assert(sdk.PublishLeaseHead(o.namespace_id, group, grant, partial).ok());
        assert(sdk.ReleaseLease(o.namespace_id, group, grant).ok());
        return 0;
      }
    } else {
      assert(grant.head.low && sdk.PublishLeaseHead(o.namespace_id, group, grant, grant.head).ok());
    }
    std::cout << "holding " << grant.fence << std::endl;
    std::string line;
    std::getline(std::cin, line);
    return 0;
  }
  if (mode == "namespace") {
    auto s = sdk.CreateNamespace(o.namespace_id, "kitecache-test-" + std::to_string(o.namespace_id));
    return s.ok() ? 0 : 1;
  }
  if (mode == "rename") assert(sdk.RenameNamespace(o.namespace_id, "renamed-kitecache").ok());
  if (mode == "busy-second") assert(ArmFileFault(mode));
  if (mode == "lose-second") assert(ArmFileFault("lose-second"));
  if (mode.starts_with("input-crc-")) FailBlobReads(std::stoull(mode.substr(10)), BlobReadFault::kInputCrc);
  if (mode.starts_with("mixed-directory-")) FailBlobReads(std::stoull(mode.substr(16)), BlobReadFault::kMixedDirectory);
  if (mode == "block-native") assert(ArmFileFault("block"));
  if (mode == "fail-restore") assert(ArmFileFault("unavailable"));
  if (mode == "fail-refresh") assert(ArmFileFault("directory-refresh-timeout"));
  // Observe the authoritative directory around a lost Append response during single-bucket repair.
  const auto current_head = [&] {
    kytestore_lease_state_t descriptor{}, bucket{};
    assert(sdk.InspectLease(o.namespace_id, group, descriptor).ok());
    std::string text;
    assert(descriptor.head.low && FormatBlobId(descriptor.head, text).ok());
    assert(sdk.InspectLease(o.namespace_id, "kitecache-bucket/" + text + "/0", bucket).ok());
    return bucket.head;
  };
  BlobId before{};
  if (mode == "timeout-replacement") {
    before = current_head();
    assert(before.low && ArmFileFault(mode));
  }
  if (managed) o.resources = {1, 128ULL << 20, 4};
  if (mode == "over-budget") o.resources.memory_bytes = 512ULL << 20;
  auto s = managed ? cache.Initialize(argv[1], o) : cache.Initialize(sdk, o);
  if (mode == "timeout-replacement") {
    assert(s.code == KYTESTORE_UNAVAILABLE && s.cause_code == KYTESTORE_IO_TIMEOUT);
    const auto after = current_head();
    assert(before.high == after.high && before.low == after.low);
  }
  if (!s.ok()) {
    std::cerr << "initialize ns=" << o.namespace_id << " status=" << s.code << " cause=" << s.cause_code << " "
              << s.message << "\n";
    std::cout << "error " << s.code << std::endl;
    return 0;
  }
  ResourcePlan applied;
  assert(cache.GetResourcePlan(applied).ok());
  assert(applied.blob.max_memory_bytes + applied.rocksdb_bytes + applied.work_bytes <= applied.limits.memory_bytes);
  if (managed) {
    ResourcePlan offline;
    assert(KiteCache::PlanResources(o, offline).ok());
    assert(applied.blob.io_threads == 1 && applied.blob.max_inflight_rpcs == 4);
    assert(applied.rocksdb_bytes == offline.rocksdb_bytes && applied.rocksdb_bytes == (80ULL << 20));
    assert(applied.compaction_threads == !o.run_as_read_follower);
    assert(kytestore::process::Available().cpu_cores == 1);
    assert(kytestore::process::SetLimits({1, 0}).code == KYTESTORE_BUSY);
    std::string config;
    assert(cache.GetConfigJson(config).ok());
    assert(config.find(R"("name":"max-memory-bytes","value":"83886080")") != std::string::npos);
  }
  MetricsEndpoint endpoint;
  BucketUsage usage{11, 22, 66};
  assert(cache.GetBucketUsage(o.bucket_count, usage).code == KYTESTORE_OUT_OF_RANGE);
  uint64_t route = 29;
  assert(cache.BucketOwner(o.bucket_count, route).code == KYTESTORE_OUT_OF_RANGE && route == 29);
  assert(usage.user_written_bytes == 11 && usage.logical_bytes == 22 && usage.physical_bytes == 66);
  auto info = cache.Info();
  auto id = cache.DescriptorId();
  std::cout << "open " << id.high << " " << id.low << " " << info.sdk_id << " " << info.shard_id << std::endl;
  assert(cache.Initialize(sdk, o).code == KYTESTORE_ALREADY_EXISTS);
  std::string bytes = "untouched";
  bool found = false;
  ShardSnapshot initial;
  assert(cache.LocalShard(initial).ok() && initial.sdk_id == info.sdk_id && initial.shard_id == info.shard_id);
  std::future<Status> pending;
  std::atomic<bool> writing{false};
  std::vector<std::future<uint64_t>> writers;
  const auto stop_writers = [&] {
    writing = false;
    uint64_t successes = 0;
    for (auto& writer : writers) successes += writer.get();
    writers.clear();
    return successes;
  };
  for (std::string command; std::getline(std::cin, command);) {
    std::istringstream args(command);
    std::string verb, key, value;
    uint64_t ttl = 0;
    args >> verb >> key;
    auto io = TakeForegroundIo();
    if (verb == "metrics") {
      if (!endpoint.Port()) assert(endpoint.Start(cache, 0x7f000001, 0).ok());
      std::cout << "metrics " << endpoint.Port() << std::endl;
      continue;
    }
    if (verb == "follower") {
      FollowerStats stats;
      assert(cache.GetFollowerStats(stats).ok());
      std::cout << "follower " << stats.views << " " << stats.oldest_check_age_ms << " " << stats.changed << " "
                << stats.unchanged << " " << stats.errors << " " << stats.fallbacks << std::endl;
      continue;
    }
    if (verb == "sample-put" || verb == "sample-get" || verb == "sample-route") {
      const auto calls = PeerCalls();
      uint64_t version = 0;
      size_t size = 0;
      Status status;
      bool verified = false;
      if (verb == "sample-put") {
        assert(args >> version >> size);
        assert(version);
        status = cache.Put(key, Sample(key, version, size));
        verified = status.ok();
      } else {
        assert(args >> size);
        status = cache.Get(key, value);
        if (status.ok() && value.size() == size && size >= 8) {
          for (size_t i = 0; i < 8; ++i) version |= uint64_t(static_cast<unsigned char>(value[i])) << (8 * i);
          verified = version && Sample(key, version, size) == value;
        }
      }
      std::cout << "sample " << status.code << " " << (status.ok() ? version : 0) << " " << verified;
      if (verb == "sample-route") std::cout << " " << PeerCalls() - calls << " " << LastPeer();
      std::cout << std::endl;
      continue;
    }
    if (verb == "usage") {
      auto status = cache.GetBucketUsage(std::stoul(key), usage);
      std::cout << "usage " << status.code << " " << usage.user_written_bytes << " " << usage.logical_bytes << " "
                << usage.physical_bytes << std::endl;
      continue;
    }
    if (verb == "ns-usage") {
      NamespaceUsage ns;
      auto status = sdk.GetNamespaceUsage(o.namespace_id, ns);
      std::cout << "ns-usage " << status.code << " " << ns.logical_bytes << " " << ns.physical_bytes << std::endl;
      continue;
    }
    if (verb == "pressure-start") {
      assert(!writing.exchange(true));
      for (unsigned i = 0; i < 6; ++i) {
        writers.push_back(std::async(std::launch::async, [&, i] {
          uint64_t written = 0;
          for (unsigned n = i; writing; ++n) {
            auto k = "k" + std::to_string(10 + n % 90);
            if (KiteCache::BucketForKey(k, o.bucket_count) != 0) continue;
            auto result = cache.Put(k, "9");
            if (result.code == KYTESTORE_BUSY || result.code == KYTESTORE_CONFLICT) break;
            assert(result.ok());
            ++written;
          }
          return written;
        }));
      }
      std::cout << "started" << std::endl;
      continue;
    }
    if (verb == "pressure-stop") {
      std::cout << "writes " << stop_writers() << std::endl;
      continue;
    }
    if (verb == "rebuilds") {
      EvictionStats stats;
      assert(cache.GetEvictionStats(stats).ok());
      std::cout << "rebuilds " << stats.bucket_rebuilds << std::endl;
      continue;
    }
    if (verb == "sst-errors" || verb == "output-crc" || verb == "output-bytes") {
      if (verb != "sst-errors")
        FailBlobReads(std::stoull(key), verb == "output-crc" ? BlobReadFault::kOutputCrc : BlobReadFault::kOutputBytes);
      std::cout << "errors " << BlobReadErrors() << std::endl;
      continue;
    }
    if (verb == "unlink-file" || verb == "file-id") {
      args >> value;
      std::string text;
      assert(FormatBlobId(id, text).ok());
      BlobListPage page;
      const auto kind = value == "sst" ? "sst/data" : value == "policy" ? "sst/policy" : value;
      const auto prefix = "__kitecache/bucket/" + text + "/" + key + "/" + kind + "/";
      assert(sdk.ListBlobs(prefix, "", 64, page, o.namespace_id).ok());
      assert(!page.entries.empty());
      auto& object = page.entries.front();
      BlobStat info;
      assert(sdk.StatBlob(object.id, info).ok() &&
             info.replica_count == (value == "directory" || value == "policy" ? 3 : 1));
      if (verb == "file-id") {
        assert(page.entries.size() == 1);
        std::cout << "file " << object.id.high << " " << object.id.low << std::endl;
        continue;
      }
      std::cout << "status " << sdk.UnlinkBlob(object.id, object.name).code << std::endl;
      continue;
    }
    if (verb == "cleaner") {
      HouseCleanerStats stats;
      assert(cache.GetHouseCleanerStats(stats).ok());
      std::cout << "cleaner " << stats.scans << " " << stats.pages << " " << stats.unlinked << " " << stats.failures
                << std::endl;
      continue;
    }
    if (verb == "orphan") {
      // A stale writer can still create a Blob after the new owner has completed its first sweep.
      // Use the public SDK to leave one unreferenced output without generating a local RocksDB event.
      std::string text;
      assert(FormatBlobId(id, text).ok());
      const auto name = "__kitecache/bucket/" + text + "/0/sst/data/" + std::to_string(id.low);
      BlobId orphan{};
      assert(sdk.CreateBlob({4096, ReplicaType::Replica, name, {}, 1, 0, o.namespace_id}, orphan).ok());
      std::cout << "orphan " << orphan.low << std::endl;
      continue;
    }
    if (verb == "eviction") {
      EvictionStats stats;
      assert(cache.GetEvictionStats(stats).ok());
      std::cout << "eviction " << stats.rounds << " " << stats.buckets_visited << " " << stats.expired_keys << " "
                << stats.evicted_keys << " " << stats.pressure_puts << " " << stats.compactions << " " << stats.failures
                << std::endl;
      continue;
    }
    if (verb == "peer-calls") {
      std::cout << "calls " << PeerCalls() << std::endl;
      continue;
    }
    if (verb == "block-put") {
      args >> value;
      assert(!pending.valid() && ArmFileFault("block-peer"));
      pending = std::async(std::launch::async, [&, key, value] { return cache.Put(key, value); });
      assert(WaitForBlockedSync());
      std::cout << "blocked" << std::endl;
      continue;
    }
    if (verb == "resume-put") {
      ResumeSync();
      std::cout << "status " << pending.get().code << std::endl;
      continue;
    }
    if (verb == "binary") {
      key.append("\0x", 2);
      const std::string payload("a\0b\xff", 4);
      assert(cache.Put(key, payload).ok());
      assert(cache.Get(key, bytes).ok() && bytes == payload);
      assert(cache.Put(key, {}).ok() && cache.Get(key, bytes).ok() && bytes.empty());
      assert(cache.Delete(key).ok());
      std::cout << "binary " << KiteCache::BucketForKey(key, o.bucket_count) << std::endl;
      continue;
    }
    if (verb == "owner") {
      uint64_t owner = UINT64_MAX;
      auto status = cache.BucketOwner(std::stoul(key), owner);
      assert(status.ok() || owner == UINT64_MAX);
      std::cout << "owner " << status.code << " " << owner << std::endl;
      continue;
    }
    if (verb == "subscriptions") {
      ShardSnapshot snapshot;
      assert(cache.LocalShard(snapshot).ok());
      std::cout << "subscriptions";
      for (auto shard : snapshot.shard_ids) std::cout << " " << shard;
      std::cout << std::endl;
      continue;
    }
    if (verb == "roles") {
      ShardSnapshot snapshot;
      assert(cache.LocalShard(snapshot).ok());
      std::cout << "roles " << snapshot.shard_ids.size();
      for (auto shard : snapshot.shard_ids) std::cout << " " << shard;
      std::cout << " " << snapshot.grants.size();
      for (auto grant : snapshot.grants) std::cout << " " << grant.shard_id;
      std::cout << std::endl;
      continue;
    }
    if (verb == "local") {
      ShardSnapshot snapshot;
      assert(cache.LocalShard(snapshot).ok());
      std::cout << "local " << snapshot.shard_id << " " << snapshot.fence;
      for (auto b : snapshot.buckets) std::cout << " " << b;
      std::cout << std::endl;
      continue;
    }
    if (verb == "counters") {
      auto c = ShardCounters();
      std::cout << "counters " << c.grants << " " << c.renewals << " " << c.bindings << " " << c.releases << std::endl;
      continue;
    }
    if (verb == "reader-io") {
      const auto counts = ReaderCounters();
      std::cout << "reader-io " << counts.lookups << " " << counts.stats << " " << counts.opens << std::endl;
      continue;
    }
    if (verb == "head-io") {
      const auto stats = HeadCounters();
      std::cout << "inspected " << stats.batches << " " << stats.slots << std::endl;
      continue;
    }
    if (verb == "transfers") {
      const auto t = TransferCounters();
      std::cout << "transfers " << t.read_bytes << " " << t.appends << " " << t.syncs << std::endl;
      continue;
    }
    if (verb == "io") {
      std::cout << "io " << io.inspections << " " << io.reads << " " << io.appends << " " << io.syncs << " "
                << io.mutations << " " << io.lists << std::endl;
      continue;
    }
    if (verb == "put" || verb == "del" || verb == "touch" || verb == "flush") {
      if (verb == "put") {
        args >> value >> ttl;
        s = cache.Put(key, value, ttl);
      } else if (verb == "del")
        s = cache.Delete(key);
      else if (verb == "touch") {
        args >> ttl;
        s = cache.Touch(key, ttl);
      } else
        s = cache.Flush();
      if (!s.ok())
        std::cerr << verb << " ns=" << o.namespace_id << " status=" << s.code << " cause=" << s.cause_code << " "
                  << s.message << "\n";
      std::cout << "status " << s.code << std::endl;
      continue;
    }
    if (verb == "get" || verb == "exist") {
      if (verb == "get") {
        bytes = "unchanged";
        s = cache.Get(key, bytes);
        assert(s.ok() || bytes == "unchanged");
        std::cout << "get " << s.code << " " << (s.ok() ? bytes : "0") << std::endl;
      } else {
        found = true;
        s = cache.Exist(key, found);
        assert(s.ok() || found);
        std::cout << "exist " << s.code << " " << (s.ok() && found) << std::endl;
      }
      continue;
    }
    if (verb == "files" || verb == "damage-blob") {
      std::string text;
      assert(FormatBlobId(id, text).ok());
      const auto prefix = "__kitecache/bucket/" + text + "/0/";
      BlobListPage page;
      assert(sdk.ListBlobs(prefix, "", 64, page, o.namespace_id).ok() && !page.has_more);
      unsigned tables = 0, blobs = 0, heads = 0;
      BlobId blob{};
      const auto copies = o.replica_count ? o.replica_count : 1;
      BlobStat stat;
      assert(sdk.StatBlob(id, stat).ok() && stat.replica_type == ReplicaType::Replica && stat.replica_count == 3);
      for (const auto& e : page.entries) {
        auto status = sdk.StatBlob(e.id, stat);
        if (status.code == KYTESTORE_NOT_FOUND) continue;  // GC can retire a listed directory before Stat.
        assert(status.ok());
        if (e.name.starts_with(prefix + "directory/")) {
          assert(stat.replica_type == ReplicaType::Replica && stat.replica_count == 3);
          ++heads;
          continue;
        }
        if (e.name.starts_with(prefix + "sst/policy/")) {
          assert(stat.replica_type == ReplicaType::Replica && stat.replica_count == 3);
          ++tables;
          continue;
        }
        if (e.name.starts_with(prefix + "blob/")) {
          ++blobs;
          blob = e.id;
        } else {
          assert(e.name.starts_with(prefix + "sst/data/"));
          ++tables;
        }
        assert(stat.replica_type == o.replica_type);
        if (o.replica_type == ReplicaType::Replica) {
          assert(stat.replica_count == copies);
        } else {
          assert(stat.replica_count == 0 && stat.ec.data_units == 2 && stat.ec.parity_units == 1);
          if (o.replica_type == ReplicaType::EcAw) assert(stat.used_size_bytes % stat.ec.stripe_size_bytes == 0);
        }
      }
      if (verb == "damage-blob") {
        assert(blob.low);
        std::cout << "status " << sdk.TruncateBlob(blob, 0).code << std::endl;
      } else
        std::cout << "files " << tables << " " << blobs << " " << heads << std::endl;
      continue;
    }
    if (verb == "sst-ids" || verb == "damage-table") {
      std::string text;
      assert(FormatBlobId(id, text).ok());
      BlobListPage page;
      assert(sdk.ListBlobs("__kitecache/bucket/" + text + "/0/sst/", "", 64, page, o.namespace_id).ok());
      if (verb == "damage-table") {
        assert(!page.entries.empty());
        s = sdk.TruncateBlob(page.entries.front().id, 0);
        std::cout << "status " << s.code << std::endl;
      } else {
        std::cout << "sst";
        for (const auto& entry : page.entries) std::cout << " " << entry.id.low;
        std::cout << std::endl;
      }
      continue;
    }
    if (verb == "head" || verb == "damage-directory") {
      std::string text;
      assert(FormatBlobId(id, text).ok());
      kytestore_lease_state_t head{};
      s = sdk.InspectLease(o.namespace_id, "kitecache-bucket/" + text + "/0", head);
      if (verb == "damage-directory") {
        assert(s.ok() && head.head.low && head.head.low != id.low);
        s = sdk.TruncateBlob(head.head, 0);
        std::cout << "status " << s.code << std::endl;
        continue;
      }
      std::cout << "head " << s.code << " " << head.fence << " " << head.head.high << " " << head.head.low << std::endl;
      continue;
    }
    if (verb == "wait-sync") {
      assert(WaitForBlockedSync());
      std::cout << "blocked" << std::endl;
      continue;
    }
    if (verb == "resume-sync") {
      ResumeSync();
      std::cout << "resumed" << std::endl;
      continue;
    }
    if (verb == "block-flush") {
      assert(!pending.valid() && ArmFileFault("block"));
      pending = std::async(std::launch::async, [&] { return cache.Flush(); });
      assert(WaitForBlockedSync());
      std::cout << "blocked" << std::endl;
      continue;
    }
    if (verb == "resume-flush") {
      ResumeSync();
      std::cout << "status " << pending.get().code << std::endl;
      continue;
    }
    if (verb == "fault") {
      assert(ArmFileFault(key));
      std::cout << "armed 1" << std::endl;
      continue;
    }
    if (verb == "bulk-put" || verb == "bulk-get") {
      size_t length = 768 * 1024;
      if (args >> length) assert(length <= (16u << 20));
      std::string expected(length, 'x');
      // Fixed incompressible data keeps fragmentation and EC tail tests meaningful with Snappy enabled.
      uint32_t seed = 777;
      for (auto& ch : expected) {
        seed ^= seed << 13;
        seed ^= seed >> 17;
        seed ^= seed << 5;
        ch = static_cast<char>(seed);
      }
      s = verb == "bulk-put" ? cache.Put(key, expected) : cache.Get(key, bytes);
      std::cout << "bulk " << s.code << " " << (s.ok() && (verb == "bulk-put" || bytes == expected)) << std::endl;
      continue;
    }
    if (verb == "timing") {
      using Clock = std::chrono::steady_clock;
      std::cout << "timing";
      for (bool writing : {true, false}) {
        std::vector<int64_t> samples;
        for (int i = 0; i != 100; ++i) {
          auto name = "bench-" + std::to_string(i);
          auto begin = Clock::now();
          s = writing ? cache.Put(name, std::string(1024, '1')) : cache.Get(name, value);
          assert(s.ok() && (writing || value == std::string(1024, '1')));
          samples.push_back(std::chrono::duration_cast<std::chrono::microseconds>(Clock::now() - begin).count());
        }
        std::sort(samples.begin(), samples.end());
        std::cerr << (writing ? "put" : "get") << " p50=" << samples[49] << "us p99=" << samples[98] << "us\n";
        std::cout << " " << samples[49] << " " << samples[98];
      }
      auto begin = Clock::now();
      assert(cache.Flush().ok());
      std::cout << " " << std::chrono::duration_cast<std::chrono::microseconds>(Clock::now() - begin).count()
                << std::endl;
      continue;
    }
    if (command == "snapshot") {
      TopologySnapshot snap;
      assert(cache.Topology(snap).ok());
      std::cout << "members " << snap.Members().size();
      for (unsigned i = 0; i < 2; ++i) {
        auto* m = snap.Writer(i);
        std::cout << " " << (m ? m->sdk_id : 0);
      }
      std::cout << std::endl;
    } else if (command == "candidates") {
      BlobListPage page;
      assert(sdk.ListBlobs(prefix, "", 64, page, o.namespace_id).ok());
      std::cout << "candidates " << page.entries.size() << std::endl;
    } else
      break;
  }
  stop_writers();
  endpoint.Stop();
  cache.Close();
  return 0;
}
