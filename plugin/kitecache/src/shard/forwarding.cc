#include "bucket/encoding.h"
#include "shard/shard.h"
#include "shard/wire.h"

namespace kytestore::kitecache {
static constexpr std::string_view kPeerUsage =
    "KCU2";  // Age and big-endian bucket ID, reply is three uint64 byte counts.

Status Shard::BucketOwner(uint32_t bucket, uint64_t& sdk_id) const {
  if (bucket >= options_.bucket_count) return {KYTESTORE_OUT_OF_RANGE};
  std::shared_lock lock(gate_);
  if (stopping_ || !routes_.Ready()) return {KYTESTORE_UNAVAILABLE};
  const auto role = static_cast<uint16_t>(bucket % options_.shard_count);
  uint64_t owner = 0;
  // The peer watcher can learn a new writer before this SDK installs its forwarding table.
  // A route hint is usable only when both local views agree, including after a restart.
  if (!peer_.CachedWriter(role, owner).ok() || owner != routes_.Writer(role)) return {KYTESTORE_UNAVAILABLE};
  if (owner == self_.sdk_id && (!active_ || !ownership_.Live(bucket))) return {KYTESTORE_UNAVAILABLE};
  sdk_id = owner;
  return {};
}

Status Shard::LocalUsage(uint32_t bucket, BucketUsage& result) const {
  if (bucket >= options_.bucket_count) return {KYTESTORE_OUT_OF_RANGE};
  std::shared_lock lock(gate_);
  auto it = buckets_.find(bucket);
  if (stopping_ || !active_ || it == buckets_.end()) return {KYTESTORE_BUSY};
  return it->second->Usage(result);
}

Status Shard::Usage(uint32_t bucket, BucketUsage& result) const try {
  CallWindow::Permit permit(calls_);
  if (!permit) return {KYTESTORE_BUSY};
  auto s = LocalUsage(bucket, result);
  if (s.code != KYTESTORE_BUSY) return s;
  // Consult the local routing snapshot only. A peer never forwards again on a stale route.
  uint64_t owner = 0;
  s = BucketOwner(bucket, owner);
  if (!s.ok()) return s;
  if (owner == self_.sdk_id) return {KYTESTORE_BUSY};
  std::string request(kPeerUsage), reply;
  request.push_back(1);  // One hop. Usage is always evaluated by the local writer.
  encoding::Append(request, bucket, 4);
  s = peer_.Call(owner, request, reply);
  if (s.code == KYTESTORE_OUTCOME_UNKNOWN) return {KYTESTORE_UNAVAILABLE, "peer usage interrupted", s.cause_code};
  if (!s.ok()) return s;
  if (reply.size() != 24) return {KYTESTORE_PROTOCOL_ERROR};
  std::string_view bytes(reply);
  result = {encoding::Read(bytes.substr(0, 8)), encoding::Read(bytes.substr(8, 8)), encoding::Read(bytes.substr(16))};
  return {};
} catch (const std::bad_alloc&) {
  return {KYTESTORE_OUT_OF_MEMORY};
}

Status Shard::Handle(uint64_t source, std::string_view request, std::string& result) {
  if (request.starts_with(kPeerUsage)) {
    request.remove_prefix(kPeerUsage.size());
    if (request.size() != 5 || request.front() != 1) return {KYTESTORE_PROTOCOL_ERROR};
    request.remove_prefix(1);
    BucketUsage usage;
    auto s = LocalUsage(static_cast<uint32_t>(encoding::Read(request)), usage);
    if (!s.ok()) return s;
    result.clear();
    encoding::Append(result, usage.user_written_bytes, 8);
    encoding::Append(result, usage.logical_bytes, 8);
    encoding::Append(result, usage.physical_bytes, 8);
    return {};
  }
  Forwarded call{};
  auto s = Forwarded::Decode(options_, request, call);
  if (!s.ok()) return s;

  // This is a terminal handler. Never send an incoming request back into routing, even during a swap.
  std::shared_lock lock(gate_);
  if (stopping_ || !routes_.Ready()) return Forwarded::Moved();
  if (options_.peer.read_only) {
    if (!call.request.ReadOnly()) return {KYTESTORE_UNSUPPORTED};
    if (!follower_ || !Subscribed(call.bucket)) return Forwarded::Moved();
    // Even an SDK with fallback enabled must not forward an inbound read a second time.
    return follower_->Read(call.bucket, call.request, result);
  }
  auto it = buckets_.find(call.bucket);
  if (!active_ || it == buckets_.end()) return Forwarded::Moved();
  if (!ownership_.AllLive()) return {KYTESTORE_CONFLICT};
  // Validate the origin against the same peer directory used for dispatch. This is a local
  // lookup, so a new writer need not wait for a second routing table refresh at the receiver.
  if (!call.request.ReadOnly()) {
    uint64_t registered = 0;
    auto status = peer_.CachedWriter(call.source_shard, registered);
    if (!status.ok() && status.code != KYTESTORE_NOT_FOUND) return status;
    if (source == self_.sdk_id || source != registered) return {KYTESTORE_CONFLICT};
  }
  s = Execute(*it->second, call.request, result);
  // Reserve the route rejection signal strictly for the checks above, even if a backend uses the same codes.
  if (Forwarded::IsMoved(s)) s.cause_code = KYTESTORE_OK;
  return s;
}

// Both entry points hold the same shared gate from lookup through the final lease check. A queued
// pressure Put pins the bucket and its input bytes until the local eviction worker has completed it.
Status Shard::Execute(Bucket& bucket, const Request& request, std::string& result) {
  const auto& [op, key, value, ttl] = request;
  std::string output;
  auto s = bucket.Apply(op, key, value, ttl, output);
  if (op == Operation::Put && s.code == KYTESTORE_BUSY) s = eviction_.Admit(bucket, key, value, ttl);
  if (!ownership_.Live(bucket.Id())) {
    Wake();
    // A pause can invalidate either a hit or a miss. Preserve a storage error that revoked the grant.
    if (s.ok() || s.code == KYTESTORE_NOT_FOUND) return {KYTESTORE_CONFLICT};
  }
  if (s.ok() && request.ReadOnly()) result.swap(output);
  return s;
}

Status Shard::Apply(const Request& request, std::string& result) {
  const auto started = Metrics::Clock::now();
  CallWindow::Permit permit(calls_);
  auto s = permit ? Route(request, result) : Status{KYTESTORE_BUSY};
  metrics_.Complete(request.op, s.code, started, s.ok() && request.op == Operation::Exist && result == "0");
  return s;
}

Status Shard::Route(const Request& request, std::string& result) try {
  if (options_.peer.read_only && !request.ReadOnly()) return {KYTESTORE_UNSUPPORTED};
  const auto id = KiteCache::BucketForKey(request.key, options_.bucket_count);
  std::shared_lock lock(gate_);
  if (stopping_ || !routes_.Ready()) return {KYTESTORE_UNAVAILABLE};
  const auto assigned = static_cast<uint16_t>(id % options_.shard_count);
  bool writer_only = !request.ReadOnly();
  if (follower_ && Subscribed(id)) {
    auto s = follower_->Read(id, request, result);
    if (!options_.follower.fallback_to_writer || (s.code != KYTESTORE_UNAVAILABLE && s.code != KYTESTORE_BUSY))
      return s;
    writer_only = true;
    metrics_.Fallback();
  } else if (!options_.peer.read_only) {
    if (!active_) return {KYTESTORE_BUSY};
    auto local = buckets_.find(id);
    if (local != buckets_.end()) return Execute(*local->second, request, result);
    if (!ownership_.AllLive()) return {KYTESTORE_CONFLICT};
  }

  const auto writer = routes_.Writer(assigned);
  const auto owner = writer_only ? writer
                                 : routes_.Readers().Choose(assigned, writer,
                                                            turns_[assigned].fetch_add(1, std::memory_order_relaxed));
  if (!owner) return {KYTESTORE_UNAVAILABLE, "no eligible peer in the cached topology"};
  if (owner == self_.sdk_id) return {KYTESTORE_BUSY};
  lock.unlock();  // No outbound RPC can delay a swap or block an incoming peer.

  std::string bytes, reply;
  auto s = Forwarded{self_.shard_id, id, request}.Encode(options_, bytes);
  if (!s.ok()) return s;
  metrics_.Forwarded();
  s = peer_.Call(owner, bytes, reply);
  if (!s.ok() && s.code != KYTESTORE_NOT_FOUND) metrics_.Log(Metrics::Event::kForwardFailed, s.code);
  return Forwarded::Complete(request, std::move(s), reply, result);
} catch (const std::bad_alloc&) {
  return {KYTESTORE_OUT_OF_MEMORY};
}
}  // namespace kytestore::kitecache
