#include "descriptor.h"

#include <unistd.h>

#include <algorithm>
#include <array>
#include <charconv>
#include <chrono>
#include <thread>

#include "protection.h"
#include "shard/plan.h"

namespace kytestore::kitecache {
static constexpr size_t kDescriptorBytes = 512;
static constexpr uint32_t kGrantMs = 15000;
static constexpr std::string_view kMagic = "KiteCache/6\n";

// Normalize omitted SDK defaults before comparing configurations or competing for an initialization grant.
static bool NormalizeProtection(KiteCacheOptions& o) {
  auto& ec = o.ec;
  if (o.replica_type == ReplicaType::Replica) {
    if (!o.replica_count) o.replica_count = kDefaultDataReplicas;
    return o.replica_count <= KYTESTORE_BLOB_MAX_GROUP_UNITS && !ec.data_units && !ec.parity_units &&
           !ec.stripe_size_bytes;
  }
  if (o.replica_count || (o.replica_type != ReplicaType::EcAw && o.replica_type != ReplicaType::EcUaw)) return false;
  if (!ec.data_units && !ec.parity_units) {
    ec.data_units = 8;
    ec.parity_units = 3;
  }
  const unsigned slots = ec.data_units + ec.parity_units * (o.replica_type == ReplicaType::EcAw ? 1U : 2U);
  if (ec.data_units < 2 || !ec.parity_units || ec.parity_units > ec.data_units ||
      slots > KYTESTORE_BLOB_MAX_GROUP_UNITS)
    return false;
  if (!ec.stripe_size_bytes) ec.stripe_size_bytes = ec.data_units * 65536U;
  return ec.stripe_size_bytes <= (16U << 20) && ec.stripe_size_bytes % ec.data_units == 0;
}

Status Descriptor::Prepare(KiteCacheOptions& o, TopologyScope& out) {
  if (!o.capacity_bytes || !o.shard_count || !o.bucket_count || !o.wait_ms || !o.peer.advertise_ipv4)
    return {KYTESTORE_INVALID_ARGUMENT,
            "capacity, shard count, bucket count, wait budget and advertised address are required"};
  // Validate before the descriptor or membership is created. Retry order has no semantic meaning.
  std::sort(o.shard_ids.begin(), o.shard_ids.end());
  if (o.shard_ids.empty() || o.shard_ids.back() >= o.shard_count ||
      std::adjacent_find(o.shard_ids.begin(), o.shard_ids.end()) != o.shard_ids.end())
    return {KYTESTORE_INVALID_ARGUMENT, "provide at least one distinct shard ID below shard_count"};
  if (o.peer.read_only) return {KYTESTORE_INVALID_ARGUMENT, "select readers with run_as_read_follower only"};
  if (o.run_as_read_follower) {
    const auto& f = o.follower;
    if (!f.refresh_interval_ms || f.max_staleness_ms < f.refresh_interval_ms)
      return {KYTESTORE_INVALID_ARGUMENT, "invalid follower refresh interval or staleness limit"};
    // Check the full fixed subscription before touching MS or joining Coordinator. Empty buckets can
    // receive their first publication at any time and must fit the same startup budget.
    uint64_t required = 0;
    for (auto role : o.shard_ids) required += Plan::StripeSize(role, o.shard_count, o.bucket_count);
    if (!f.max_open_buckets || required > f.max_open_buckets)
      return {KYTESTORE_INVALID_ARGUMENT,
              "reader shard_ids require " + std::to_string(required) + " buckets, follower.max_open_buckets=" +
                  std::to_string(f.max_open_buckets) + ". Set follower.max_open_buckets to at least " +
                  std::to_string(std::max<uint64_t>(1, required)) + " or select fewer shards"};
    o.peer.read_only = true;
  }
  if (o.recovery_policy != RecoveryPolicy::kBestEffort && o.recovery_policy != RecoveryPolicy::kCleanStart)
    return {KYTESTORE_INVALID_ARGUMENT, "invalid recovery policy"};
  if (o.recovery_policy == RecoveryPolicy::kCleanStart) {
    if (o.peer.read_only) return {KYTESTORE_INVALID_ARGUMENT, "a reader cannot clear a cache"};
    if (o.shard_count != 1 || o.bucket_count != 1) return {KYTESTORE_UNSUPPORTED, "clean start requires one bucket"};
  }
  if (!NormalizeProtection(o)) return {KYTESTORE_INVALID_ARGUMENT, "invalid cache redundancy policy"};
  if ((o.memtable_bytes && o.memtable_bytes < (64U << 10)) || o.memtable_bytes > (64ULL << 30) ||
      (o.max_memory_bytes && (o.max_memory_bytes < (4U << 20) || o.memtable_bytes > o.max_memory_bytes / 2)) ||
      o.max_memory_bytes > SIZE_MAX / 4 || o.blob_threshold_bytes > UINT32_MAX)
    return {KYTESTORE_INVALID_ARGUMENT, "invalid cache memory or value separation settings"};
  if (!o.l0_file_trigger || o.l0_file_trigger > UINT16_MAX || o.compaction_threads > 128 || o.num_levels < 2 ||
      o.num_levels > kMaxLevels || o.sst_bytes < (64U << 10) || o.sst_bytes > (64ULL << 30) ||
      (o.compression != Compression::kNone && o.compression != Compression::kSnappy))
    return {KYTESTORE_INVALID_ARGUMENT, "invalid cache compaction settings"};
  const auto& cleaner = o.house_cleaner;
  if (!cleaner.interval_ms || !cleaner.startup_delay_ms || !cleaner.buckets_per_round || !cleaner.page_size ||
      cleaner.page_size > KYTESTORE_BLOB_NAME_PAGE_MAX || !cleaner.unlink_concurrency ||
      cleaner.unlink_concurrency > KYTESTORE_BLOB_MAX_UNLINK_CONCURRENCY)
    return {KYTESTORE_INVALID_ARGUMENT, "invalid house cleaner settings"};
  const auto& e = o.eviction;
  if (!e.interval_ms || !e.buckets_per_round || !e.keys_per_batch || e.keys_per_batch > 65536 ||
      !e.low_watermark_percent || e.low_watermark_percent >= e.high_watermark_percent || e.high_watermark_percent > 100)
    return {KYTESTORE_INVALID_ARGUMENT, "invalid cache eviction settings"};
  auto peer = kytestore_blob_peer_validate_options(o.peer);
  if (peer.code) return {peer.code, "invalid peer options"};
  // MS leases, Coordinator topology and the peer network all scope this fixed group by namespace ID.
  out = {ResolveNamespaceId(o.namespace_id), "kitecache", o.shard_count};
  return {};
}
Descriptor::Descriptor(const Sdk& sdk, const TopologyScope& scope, const KiteCacheOptions& options)
    : sdk_(sdk), scope_(scope), options_(options) {
  descriptor_ = std::string(kMagic) + std::to_string(scope.namespace_id) + "\n" +
                std::to_string(options.capacity_bytes) + "\n" + std::to_string(scope.shard_count) + "\n" +
                std::to_string(options.bucket_count) + "\n" +
                std::to_string(static_cast<uint16_t>(options.replica_type)) + "\n" +
                std::to_string(options.replica_count) + "\n" + std::to_string(options.ec.data_units) + "\n" +
                std::to_string(options.ec.parity_units) + "\n" + std::to_string(options.ec.stripe_size_bytes) + "\n";
}

template <class T>
static bool ReadField(std::string_view& bytes, T& value) {
  const auto end = bytes.find('\n');
  if (!end || end == bytes.npos || (end > 1 && bytes.front() == '0')) return false;
  const auto* limit = bytes.data() + end;
  const auto [last, ec] = std::from_chars(bytes.data(), limit, value);
  if (ec != std::errc{} || last != limit) return false;
  bytes.remove_prefix(end + 1);
  return true;
}

Status Descriptor::Verify(BlobId id) const {
  BlobHandle reader;
  auto s = sdk_.OpenBlob(id, BlobOpenMode::ReadOnly, reader);
  if (!s.ok()) return s;
  std::array<char, kDescriptorBytes + 1> buffer{};
  size_t read = 0;
  s = reader.PRead(0, buffer.data(), buffer.size(), read);
  auto closed = reader.Close();
  if (!s.ok()) return s;
  if (!closed.ok()) return closed;
  std::string_view bytes(buffer.data(), read);
  if (bytes == descriptor_) return {};
  if (bytes.starts_with("KiteCache/2\n") || bytes.starts_with("KiteCache/3\n"))
    return {KYTESTORE_UNSUPPORTED, "cache policy requires v4 byte accounting, use a new namespace"};
  // Refuse a mixed fleet before a writer can mistake a different file directory format for damage.
  if (bytes.starts_with("KiteCache/5\n"))
    return {KYTESTORE_UNSUPPORTED, "cache file directories require Blob IDs, use a new namespace"};
  // Earlier descriptors may have persistent bucket overrides that a fixed layout cannot interpret.
  if (bytes.starts_with("KiteCache/4\n"))
    return {KYTESTORE_UNSUPPORTED, "legacy cache layout requires a new namespace"};
  if (read > kDescriptorBytes || !bytes.starts_with(kMagic)) return {KYTESTORE_CORRUPTION, "invalid cache descriptor"};
  bytes.remove_prefix(kMagic.size());
  KiteCacheOptions stored;
  uint16_t type;
  if (!ReadField(bytes, stored.namespace_id) || stored.namespace_id != scope_.namespace_id ||
      !ReadField(bytes, stored.capacity_bytes) || !stored.capacity_bytes || !ReadField(bytes, stored.shard_count) ||
      !stored.shard_count || !ReadField(bytes, stored.bucket_count) || !stored.bucket_count ||
      !ReadField(bytes, type) || !ReadField(bytes, stored.replica_count) || !ReadField(bytes, stored.ec.data_units) ||
      !ReadField(bytes, stored.ec.parity_units) || !ReadField(bytes, stored.ec.stripe_size_bytes) || !bytes.empty())
    return {KYTESTORE_CORRUPTION, "malformed cache descriptor"};
  // Stored protection must be explicit. Only the caller may request defaults.
  stored.replica_type = static_cast<ReplicaType>(type);
  const bool explicit_layout = stored.replica_type == ReplicaType::Replica
                                   ? stored.replica_count != 0
                                   : stored.ec.data_units && stored.ec.stripe_size_bytes;
  if (!explicit_layout || !NormalizeProtection(stored)) return {KYTESTORE_CORRUPTION, "malformed cache protection"};
  return {KYTESTORE_CONFLICT, "cache capacity, shards, buckets or protection differ from the namespace descriptor"};
}
Status Descriptor::Write(const std::string& name, BlobId& id) const {
  auto create = ControlOptions(scope_.namespace_id);
  create.capacity_bytes = kDescriptorBytes;
  create.blob_name = name;
  create.expected_blob_size_bytes = kDescriptorBytes;
  auto s = sdk_.CreateBlob(create, id);
  if (!s.ok()) return s;
  BlobHandle writer;
  s = sdk_.OpenBlob(id, BlobOpenMode::Append, writer);
  if (!s.ok()) return s;
  BlobAppendResult result{};
  s = writer.Append(descriptor_, result);
  uint64_t end = 0;
  if (s.ok() && (result.offset || result.length != descriptor_.size()))
    s = {KYTESTORE_CORRUPTION, "unexpected descriptor append extent"};
  if (s.ok()) s = writer.SyncBlobMeta(end);
  if (s.ok() && end != descriptor_.size()) s = {KYTESTORE_CORRUPTION, "descriptor sync length differs"};
  auto closed = writer.Close();
  return s.ok() ? closed : s;
}
void Descriptor::Collect(uint64_t fence, BlobId head) const {
  if (fence <= 1 || options_.peer.read_only) return;
  std::string after;
  for (;;) {
    BlobListPage page;
    if (!sdk_.ListBlobs(kPrefix, after, 64, page, scope_.namespace_id).ok()) return;
    for (const auto& item : page.entries) {
      if (item.id.high == head.high && item.id.low == head.low) continue;
      if (item.name.compare(0, kPrefix.size(), kPrefix)) continue;
      auto digits = std::string_view(item.name).substr(kPrefix.size());
      uint64_t candidate_fence = 0;
      auto [end, ec] = std::from_chars(digits.data(), digits.data() + digits.size(), candidate_fence);
      if (ec == std::errc{} && end == digits.data() + digits.size() && candidate_fence && candidate_fence < fence)
        sdk_.UnlinkBlob(item.id, item.name);
    }
    if (!page.has_more || page.entries.empty()) return;
    after = page.entries.back().name;
  }
}
Status Descriptor::InitializeGrant(const kytestore_lease_state_t& grant, BlobId& id) const {
  // The acquire response includes the head in the same transaction as the new fence.
  // A concurrent winner might have published and released between the first inspect and this grant.
  if (grant.head.low) {
    id = grant.head;
    return Verify(id);
  }
  const auto name = std::string(kPrefix) + std::to_string(grant.fence);
  BlobId candidate{};
  auto s = Write(name, candidate);
  if (!s.ok()) {
    if (candidate.low) sdk_.UnlinkBlob(candidate, name);
    return s;
  }
  s = sdk_.PublishLeaseHead(scope_.namespace_id, scope_.group, grant, candidate);
  if (s.ok()) {
    id = candidate;
    return {};
  }
  // A lost publication reply can leave a live head. Only an observed newer fence can retire this candidate.
  kytestore_lease_state_t observed{};
  auto read = sdk_.InspectLease(scope_.namespace_id, scope_.group, observed);
  if (read.ok() && observed.head.low) {
    id = observed.head;
    return Verify(id);
  }
  return s;
}
Status Descriptor::Open(BlobId& id) const {
  auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(options_.wait_ms);
  uint32_t delay = 5;
  uint64_t owner = 0;
  for (;;) {
    kytestore_lease_state_t state{};
    auto s = sdk_.InspectLease(scope_.namespace_id, scope_.group, state);
    if (!s.ok() && s.code != KYTESTORE_NOT_FOUND) return s;
    if (state.head.low) {
      id = state.head;
      auto verified = Verify(id);
      if (verified.ok()) Collect(state.fence, id);
      return verified;
    }
    if (options_.peer.read_only && !state.owner) return {KYTESTORE_NOT_FOUND, "cache instance does not exist"};
    if (!options_.peer.read_only && (!state.owner || state.owner == owner)) {
      if (!owner && (::getentropy(&owner, sizeof(owner)) || !owner))
        return {KYTESTORE_IO_ERROR, "cannot allocate initializer identity"};
      // Inspect can recover this opener's private grant after an ambiguous acquire acknowledgement.
      if (!state.owner) s = sdk_.AcquireLease(scope_.namespace_id, scope_.group, owner, kGrantMs, state);
      if (s.ok()) {
        struct Release {
          const Descriptor& directory;           // Owning SDK and resource.
          const kytestore_lease_state_t& grant;  // Fence to release on all exit paths.
          ~Release() { directory.sdk_.ReleaseLease(directory.scope_.namespace_id, directory.scope_.group, grant); }
        } release{*this, state};
        s = InitializeGrant(state, id);
        if (s.ok()) {
          Collect(state.fence, id);
          return {};
        }
        if (s.code != KYTESTORE_CONFLICT || id.low) return s;
      } else if (s.code != KYTESTORE_BUSY && s.code != KYTESTORE_OUTCOME_UNKNOWN)
        return s;
    }
    const auto now = std::chrono::steady_clock::now();
    if (now >= deadline) return {KYTESTORE_DEADLINE_EXCEEDED, "timed out waiting for cache initialization"};
    std::this_thread::sleep_until(std::min(deadline, now + std::chrono::milliseconds(delay)));
    delay = std::min<uint32_t>(delay * 2, 100);
  }
}
}  // namespace kytestore::kitecache
