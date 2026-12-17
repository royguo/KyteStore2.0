#include "sdk/peer/runtime.h"

#include <sys/socket.h>

#include "protocol/topology/types.h"
#include "sdk/core/blob_runtime.h"
namespace kytestore::blob::peer {
bool Runtime::Configure(Options& o) {
  if (!o.advertise_ipv4 || o.read_only > 1) return false;
  if (!o.lease_ms) o.lease_ms = 9000;
  if (!o.timeout_ms) o.timeout_ms = 1000;
  if (!o.idle_ms) o.idle_ms = 30000;
  if (!o.route_cache_ms) o.route_cache_ms = 1000;
  o.route_cache_ms = std::min(o.route_cache_ms, o.lease_ms);
  if (!o.max_outbound) o.max_outbound = 32;
  if (!o.max_per_peer) o.max_per_peer = std::min<uint32_t>(2, o.max_outbound);
  if (!o.max_inbound) o.max_inbound = 64;
  if (!o.workers) o.workers = std::min<uint32_t>(4, o.max_inbound);
  if (!o.max_message_bytes) o.max_message_bytes = KYTESTORE_PEER_DEFAULT_MESSAGE_BYTES;
  return o.lease_ms >= 150 && o.lease_ms <= kyte::coordinator::topology::kMaxLeaseMs && o.timeout_ms <= 60000 &&
         o.idle_ms <= 86400000 && o.max_outbound <= 4096 && o.max_per_peer <= o.max_outbound && o.max_inbound <= 4096 &&
         o.workers <= std::min<uint32_t>(32, o.max_inbound) && o.max_message_bytes <= (16u << 20);
}
bool Runtime::Live() const { return !stopping_ && SystemUtil::MonotonicMillis() < expires_.load(); }
Status Runtime::Start(bool background, kytestore_shard_placement_t placement) {
  background_ = background;
  // Bind before publishing an address. Workers refuse traffic until the grant is visible locally.
  if (auto s = listener_.Start(options_, [this](int fd) { return Receive(fd); }); s.code) return s;
  auto start = SystemUtil::MonotonicMillis();
  auto status = kytestore_blob_topology_join(&client_, scope_.Native(), options_.advertise_ipv4, listener_.Port(),
                                             options_.read_only, options_.lease_ms, placement, &ticket_);
  if (status.code) return status;
  expires_ = start + ticket_.remaining_ms;
  if (!Live()) return {KYTESTORE_DEADLINE_EXCEEDED, 0};
  heartbeat_ = std::thread(&Runtime::Heartbeat, this);
  if (background_) {
    Deadline d(uint64_t(options_.timeout_ms) * 1000);
    if (auto s = LoadRoutes(d); s.code) return s;
    watcher_ = std::thread(&Runtime::WatchRoutes, this);
  }
  return {};
}
void Runtime::StopHeartbeat() noexcept {
  {
    std::lock_guard lock(mutex_);
    stopping_ = true;
  }
  changed_.notify_all();
  listener_.Interrupt();
  async_.Interrupt();
  pool_.Stop();
}

void Runtime::Stop() noexcept {
  StopHeartbeat();
  async_.Join();
  listener_.Stop();
  if (heartbeat_.joinable()) heartbeat_.join();
  if (watcher_.joinable()) watcher_.join();
  if (ticket_.sdk_id) kytestore_blob_topology_leave(&client_, scope_.Native(), &ticket_);
}
void Runtime::Heartbeat() noexcept {
  const auto period = options_.lease_ms / 3;
  const auto tick = std::min({period, options_.idle_ms, uint32_t(500)});
  uint64_t next = SystemUtil::MonotonicMillis() + period;
  while (!stopping_) {
    std::unique_lock lock(mutex_);
    if (changed_.wait_for(lock, std::chrono::milliseconds(tick), [this] { return stopping_.load(); })) break;
    lock.unlock();
    pool_.Sweep();
    auto start = SystemUtil::MonotonicMillis();
    if (start < next || stopping_) continue;
    auto s = kytestore_blob_topology_renew(&client_, scope_.Native(), &ticket_);
    if (!s.code)
      expires_ = start + ticket_.remaining_ms;
    else if (s.code == KYTESTORE_CLOSED || s.code == KYTESTORE_CONFLICT) {
      expires_ = 0;
      next = UINT64_MAX;
      continue;  // Keep retiring idle sockets after Coordinator has permanently closed this membership.
    }
    next = start + (s.code ? std::min(period, uint32_t(250)) : period);
  }
}
kytestore_peer_info_t Runtime::Info() {
  kytestore_peer_info_t info{ticket_.sdk_id, ticket_.shard_id, listener_.Port()};
  pool_.Inspect(info);
  return info;
}
Status Runtime::Prepare(uint64_t dest, std::string_view req, Message& msg) const {
  if (!dest) return {KYTESTORE_INVALID_ARGUMENT, 0};
  if (req.size() > options_.max_message_bytes) return {KYTESTORE_REQUEST_TOO_LARGE, 0};
  if (!Live()) return {KYTESTORE_CLOSED, 0};
  msg = {client_.runtime->directory.Coordinators().cluster_id(),
         scope_.namespace_id,
         scope_.group,
         ticket_.sdk_id,
         dest,
         0,
         static_cast<uint32_t>(req.size())};
  return {};
}
Status Runtime::CallAsync(uint64_t dest, std::string_view req, kytestore_peer_completion_t completion) {
  Deadline deadline(uint64_t(options_.timeout_ms) * 1000);
  Message msg;
  if (auto s = Prepare(dest, req, msg); s.code) return s;
  Member target{};
  // Cache lookup never performs network I/O. Only on-demand peers can need the resolver.
  auto s = Resolve(dest, deadline, target, true);
  if (s.code && s.code != KYTESTORE_BUSY) return s;
  return async_.Submit(target, msg, req, deadline, completion);
}
Status Runtime::Call(uint64_t dest, std::string_view req, kytestore_peer_sink_t out) {
  Message msg;
  if (auto s = Prepare(dest, req, msg); s.code) return s;
  Deadline deadline(uint64_t(options_.timeout_ms) * 1000);
  Member m{};
  if (auto s = Resolve(dest, deadline, m); s.code) return s;
  if (!Live()) return {KYTESTORE_CLOSED, 0};
  auto s = pool_.Call(m, msg, req, deadline, out);
  Observe(s);
  return s;
}
void Runtime::Observe(Status s) {
  if (background_ && (s.code == KYTESTORE_UNAVAILABLE || s.code == KYTESTORE_OUTCOME_UNKNOWN ||
                      s.code == KYTESTORE_CONFLICT || s.code == KYTESTORE_BUSY))
    RequestRefresh();
}
bool Runtime::Receive(int fd) {
  // Drain a short burst while this worker owns the session. Never wait for
  // another request to arrive and rearm after eight frames for fairness.
  Wire::Frame header;
  for (unsigned i = 0; i < 8; ++i) {
    Deadline d(uint64_t(options_.timeout_ms) * 1000);
    auto n = ::recv(fd, header.data(), header.size(), MSG_DONTWAIT);
    if (n < 0 && (errno == EAGAIN || errno == EINTR)) return true;
    if (n <= 0 || !Socket::Read(fd, std::span(header).subspan(n), d) || !Reply(fd, header, d)) return false;
  }
  return true;
}
bool Runtime::Reply(int fd, Wire::Frame& header, const Deadline& d) {
  // Reject mismatched routing identity before allocating a body or entering plugin code.
  Message msg;
  if (!Live() || !Wire::DecodeRequest(header, msg) ||
      msg.cluster != client_.runtime->directory.Coordinators().cluster_id() || msg.ns != scope_.namespace_id ||
      msg.group != scope_.group || msg.destination != ticket_.sdk_id || msg.size > options_.max_message_bytes)
    return false;
  Member sender{};
  auto route = Resolve(msg.source, d, sender);
  if (route.code && (!background_ || route.code != KYTESTORE_UNAVAILABLE)) return false;
  auto data = std::make_unique_for_overwrite<char[]>(msg.size);
  if (!Socket::Read(fd, {data.get(), msg.size}, d) || d.Expired() || !Live()) return false;
  kytestore_peer_reply_t reply(options_.max_message_bytes);
  // A newly registered sender may outrun the local snapshot. Reject explicitly without dispatching.
  auto status = route.code ? route : handler_(context_, msg.source, {data.get(), msg.size}, &reply);
  if (!client::IsValidCode(status.code) || !client::IsValidCode(status.cause_code)) status = {KYTESTORE_INTERNAL, 0};
  if (status.code) reply.bytes = {};
  Wire::EncodeResponse(header, msg.id, status, reply.bytes.size());
  return Socket::Write(fd, header, reply.bytes, d);
}
}  // namespace kytestore::blob::peer
