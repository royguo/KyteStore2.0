#include "protocol/topology/types.h"
#include "sdk/core/blob_runtime.h"
#include "sdk/peer/runtime.h"
#include "sdk/topology/snapshot.h"

namespace kytestore::blob::peer {
Status Runtime::LoadRoutes(const Deadline& d) {
  if (d.Expired()) return {KYTESTORE_DEADLINE_EXCEEDED, 0};
  kyte::coordinator::topology::Request request{};
  request.op = kyte::coordinator::topology::Op::List;
  request.ns = scope_.namespace_id;
  request.shards = scope_.shard_count;
  request.group = scope_.group;
  kyte::coordinator::topology::Reply reply;
  const auto start = SystemUtil::MonotonicMillis();
  auto s = [&]() -> kyte::coordinator::Result {
    if (d.Expired()) return {kyte::coordinator::Code::kDeadlineExceeded};
    return client_.runtime->directory.Coordinators().PluginTopology(request, reply, d.Remaining());
  }();
  if (!s.ok()) return {static_cast<kytestore_status_t>(s.code), static_cast<kytestore_status_t>(s.cause)};
  PublishRoutes(reply, start);
  return {};
}

void Runtime::PublishRoutes(kyte::coordinator::topology::Reply& reply, uint64_t start) {
  // Only the heartbeat (or the startup List before it) publishes background routes.
  // An unchanged revision extends the deadline without reallocating the writer index.
  if (background_ && revision_ > reply.revision) return;
  if (background_ && revision_ == reply.revision) {
    std::lock_guard lock(mutex_);
    cached_until_ = start + options_.route_cache_ms;
    return;
  }
  auto next = std::make_shared<TopologySnapshot>();
  next->members_ = std::move(reply.members);
  next->masks_ = std::move(reply.masks);
  next->IndexWriters(scope_.shard_count);
  std::shared_ptr<const TopologySnapshot> ready = std::move(next);
  auto positions = std::make_shared<const std::vector<kytestore_topology_position_t>>(std::move(reply.positions));
  // Never hold the lookup lock across network I/O, allocation or destruction of the old snapshot.
  {
    std::lock_guard lock(mutex_);
    routes_.swap(ready);
    positions_.swap(positions);
    revision_ = reply.revision;
    cached_until_ = start + options_.route_cache_ms;
    negative_until_ = 0;
  }
}

void Runtime::RequestRefresh() {
  std::lock_guard lock(mutex_);
  if (requested_) return;
  requested_ = true;
  changed_.notify_all();
}

Status Runtime::PublishPosition(uint16_t shard, uint64_t epoch, uint8_t state) {
  if (!Live()) return {KYTESTORE_CLOSED, 0};
  if (options_.read_only || shard >= scope_.shard_count || !epoch || state < KYTESTORE_POSITION_READY ||
      state > KYTESTORE_POSITION_WITHDRAWN)
    return {KYTESTORE_INVALID_ARGUMENT, 0};
  // The join identity is immutable. Never read or update the heartbeat's
  // sequence or deadline here. Position updates cannot extend the ticket.
  kyte::coordinator::topology::Request r{};
  r.op = kyte::coordinator::topology::Op::PositionUpdate;
  r.ns = scope_.namespace_id;
  r.shards = scope_.shard_count;
  r.group = scope_.group;
  r.member.sdk_id = ticket_.sdk_id;
  r.incarnation = ticket_.incarnation;
  r.member.shard_id = shard;
  r.sequence = epoch;
  r.position_state = state;
  kyte::coordinator::topology::Reply reply;
  auto s = client_.runtime->directory.Coordinators().PluginTopology(r, reply, uint64_t(options_.timeout_ms) * 1000);
  if (!s.ok()) return {static_cast<kytestore_status_t>(s.code), static_cast<kytestore_status_t>(s.cause)};
  if (background_) RequestRefresh();
  return {};
}

Status Runtime::CachedPlacement(uint64_t known, kytestore_peer_placement_view_t& out) {
  if (!background_) return {KYTESTORE_UNSUPPORTED, 0};
  if (!Live()) return {KYTESTORE_CLOSED, 0};
  std::shared_ptr<const TopologySnapshot> view;
  std::shared_ptr<const std::vector<kytestore_topology_position_t>> positions;
  uint64_t revision;
  {
    std::lock_guard lock(mutex_);
    if (SystemUtil::MonotonicMillis() < cached_until_) {
      revision = revision_;
      if (revision == known) {
        out.revision = revision;
        return {};
      }
      view = routes_;
      positions = positions_;
    }
  }
  if (!view) {
    RequestRefresh();
    return {KYTESTORE_UNAVAILABLE, 0};
  }
  auto writers = std::make_unique<Member[]>(view->writers_.size());
  std::copy(view->writers_.begin(), view->writers_.end(), writers.get());
  auto declarations = std::make_unique<kytestore_topology_position_t[]>(positions->size());
  std::copy(positions->begin(), positions->end(), declarations.get());
  out = {revision, view->writers_.size(), writers.release(), positions->size(), declarations.release()};
  return {};
}

Status Runtime::CachedTopology(kytestore_topology_snapshot_t* output) {
  if (!background_) return {KYTESTORE_UNSUPPORTED, 0};
  if (!Live()) return {KYTESTORE_CLOSED, 0};
  std::shared_ptr<const TopologySnapshot> view;
  {
    std::lock_guard lock(mutex_);
    if (SystemUtil::MonotonicMillis() < cached_until_) view = routes_;
  }
  if (!view) {
    RequestRefresh();
    return {KYTESTORE_UNAVAILABLE, 0};
  }
  // Copies of large memberships must never delay a foreground endpoint lookup.
  topology_api::Export(view->members_, view->masks_, output);
  return {};
}

Status Runtime::CachedWriters(uint16_t first, uint64_t* ids, Member* members, size_t count) {
  if (!background_) return {KYTESTORE_UNSUPPORTED, 0};
  if (!Live()) return {KYTESTORE_CLOSED, 0};
  if (first >= scope_.shard_count || count > size_t(scope_.shard_count - first)) return {KYTESTORE_OUT_OF_RANGE, 0};
  {
    std::lock_guard lock(mutex_);
    if (SystemUtil::MonotonicMillis() < cached_until_) {
      // Preserve holes and a single membership view across the range. Placement belongs to the caller.
      for (size_t i = 0; i < count; ++i) {
        const auto* writer = routes_->Writer(static_cast<uint16_t>(first + i));
        if (members)
          members[i] = writer ? *writer : Member{};
        else
          ids[i] = writer ? writer->sdk_id : 0;
      }
      return {};
    }
  }
  RequestRefresh();
  return {KYTESTORE_UNAVAILABLE, 0};
}

Status Runtime::Resolve(uint64_t id, const Deadline& d, Member& result, bool cached_only) {
  const auto cached = [&](bool loaded) -> Status {
    std::lock_guard lock(mutex_);
    const auto now = SystemUtil::MonotonicMillis();
    if (loaded || now < cached_until_) {
      if (const auto* member = routes_->Find(id)) {
        result = *member;
        return {};
      }
      if (loaded) negative_until_ = now + std::min(options_.route_cache_ms, 25u);
      if (now < negative_until_) return {KYTESTORE_NOT_FOUND, 0};
    }
    return {KYTESTORE_BUSY, 0};
  };
  if (auto hit = cached(false); hit.code != KYTESTORE_BUSY) return hit;
  if (background_) {
    RequestRefresh();
    return {KYTESTORE_UNAVAILABLE, 0};
  }
  if (cached_only) return {KYTESTORE_BUSY, 0};
  // The refresher itself can park on CO. A native timed_mutex here
  // would prevent it resuming on the same single-worker runtime.
  {
    std::unique_lock lock(mutex_);
    if (!changed_.wait_for(lock, std::chrono::microseconds(d.Remaining()), [&] { return !refreshing_ || stopping_; }))
      return {KYTESTORE_DEADLINE_EXCEEDED, 0};
    if (stopping_) return {KYTESTORE_CLOSED, 0};
    refreshing_ = true;
  }
  struct Release {
    Runtime& owner;
    ~Release() {
      std::lock_guard lock(owner.mutex_);
      owner.refreshing_ = false;
      owner.changed_.notify_all();
    }
  } release{*this};
  if (auto hit = cached(false); hit.code != KYTESTORE_BUSY) return hit;
  if (auto s = LoadRoutes(d); s.code) return s;
  return cached(true);
}
}  // namespace kytestore::blob::peer
