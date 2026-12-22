#include "sdk/peer/runtime.h"

#include <sys/socket.h>

#include <array>

#include "kytestore/config/peer.h"
#include "protocol/topology/types.h"
#include "sdk/core/blob_runtime.h"
namespace kytestore::blob::peer {
bool Runtime::Configure(Options& o, bool background) {
  if (!o.advertise_ipv4 || o.read_only > 1) return false;
  o = config::ResolvePeer(o, background);
  return o.lease_ms >= 150 && o.lease_ms <= kyte::coordinator::topology::kMaxLeaseMs && o.timeout_ms <= 60000 &&
         o.idle_ms <= 86400000 && o.max_outbound <= 4096 && o.max_per_peer <= o.max_outbound && o.max_inbound <= 4096 &&
         o.workers <= std::min<uint32_t>(32, o.max_inbound) && o.max_message_bytes <= (16u << 20);
}
bool Runtime::Live() const { return !stopping_ && SystemUtil::MonotonicMillis() < expires_.load(); }
Status Runtime::Start(bool background, kytestore_shard_placement_t placement, bool shared) {
  // Ordinary listeners may execute blocking application callbacks. Keep
  // their isolation while all framework-owned loops share the SDK pool.
  auto* runtime = client_.runtime.get();
#ifndef KYTE_BLOB_DATA_CLIENT
  if (!shared) runtime = nullptr;
#endif
  background_ = background;
  // Bind before publishing an address. Workers refuse traffic until the grant is visible locally.
  if (auto s = listener_.Start(
          options_, [this](int fd) { return Receive(fd); }, runtime, shared);
      s.code)
    return s;
  auto start = SystemUtil::MonotonicMillis();
  auto status = kytestore_blob_topology_join(&client_, scope_.Native(), options_.advertise_ipv4, listener_.Port(),
                                             options_.read_only, options_.lease_ms, placement, &ticket_);
  if (status.code) return status;
  expires_ = start + ticket_.remaining_ms;
  if (!Live()) return {KYTESTORE_DEADLINE_EXCEEDED, 0};
  if (background_) {
    Deadline d(uint64_t(options_.timeout_ms) * 1000);
    if (auto s = LoadRoutes(d); s.code) return s;
    if (!Live()) return {KYTESTORE_DEADLINE_EXCEEDED, 0};
  }
  // Shared start may suspend. Start before exposing the peer, never under
  // the submission mutex that other coroutines on this worker might need.
  if (auto s = async_.Start(runtime, !background); s.code) return s;
  return heartbeat_.Start(runtime, [this, start] { Heartbeat(start); });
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
  heartbeat_.Join();
  if (ticket_.sdk_id) kytestore_blob_topology_leave(&client_, scope_.Native(), &ticket_);
}
void Runtime::Heartbeat(uint64_t joined) noexcept {
  const uint32_t period = options_.lease_ms / 3;
  const auto interval = std::min(period, std::max(1u, options_.route_cache_ms / 2));
  const auto cooldown = std::min(25u, interval);
  const auto sweep = std::min(500u, options_.idle_ms);
  // A replay acknowledges only the remaining lifetime of the original
  // grant. A full period from that reply may already be too late.
  auto delay = [&] { return std::min(period, std::max(1u, ticket_.remaining_ms / 3)); };
  uint64_t renew_at = joined + delay(), sweep_at = joined + sweep;
  uint64_t refresh_at = background_ ? joined + interval : UINT64_MAX;
  uint64_t earliest = joined + cooldown;
  bool retry = false;
  while (!stopping_) {
    std::unique_lock lock(mutex_);
    const auto now = SystemUtil::MonotonicMillis();
    const auto route = requested_ && background_ && Live() ? std::min(earliest, refresh_at) : refresh_at;
    const auto next = std::min({renew_at, route, sweep_at});
    if (now < next) {
      const bool requested = requested_;
      changed_.wait_for(lock, std::chrono::milliseconds(next - now),
                        [&] { return stopping_ || requested_ != requested; });
      continue;
    }
    if (now >= renew_at || now >= route) requested_ = false;
    lock.unlock();
    if (now >= sweep_at) {
      pool_.Sweep();
      sweep_at = now + sweep;
    }
    const auto start = SystemUtil::MonotonicMillis();
    if (stopping_) break;
    if (start < std::min(renew_at, route)) continue;
    earliest = start + cooldown;
    if (start >= renew_at) {
      // A lost reply may already have committed. Retry that sequence without
      // the optional snapshot so a slow directory cannot starve renewals.
      kyte::coordinator::topology::Reply reply;
      auto status = topology_api::Renew(&client_, scope_.Native(), &ticket_, background_ && !retry ? revision_ : 0,
                                        uint64_t(period) * 1000, reply);
      if (status.code == KYTESTORE_CLOSED || status.code == KYTESTORE_CONFLICT) {
        expires_ = 0;
        renew_at = refresh_at = UINT64_MAX;
        continue;  // Retire idle sockets until the owner closes this instance.
      }
      retry = status.code != KYTESTORE_OK;
      renew_at = start + (retry ? std::min(period, 250u) : delay());
      if (retry) continue;
      expires_ = start + ticket_.remaining_ms;
      if (!background_) continue;
      if (reply.revision) {
        try {
          PublishRoutes(reply, start);
          refresh_at = start + interval;
          continue;
        } catch (const std::bad_alloc&) {
          // The membership is valid. No partial index may extend the old deadline.
        }
      }
      refresh_at = earliest;
    } else {
      // On a miss or a shorter explicit cache lifetime, fit a List into
      // the remaining time before renewal. An early refresh never renews.
      const auto budget = std::min<uint64_t>(options_.timeout_ms, renew_at - start);
      try {
        if (Live()) LoadRoutes(Deadline(budget * 1000));
      } catch (...) {
        // Keep the old deadline on failure.
      }
      refresh_at = start + interval;
    }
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
  // A short request fits in the already charged exchange stack. Account
  // larger frames until the handler and its borrowed reply both finish.
  std::array<char, 1024> local;
  memory::InstanceBudget::Lease input;
  std::unique_ptr<char[]> large;
  auto* data = local.data();
  if (msg.size > local.size()) {
    input = client_.runtime->base.Sibling();
    if (!input.TryGrow(msg.size)) return false;
    large = std::make_unique_for_overwrite<char[]>(msg.size);
    data = large.get();
  }
  if (!Socket::Read(fd, {data, msg.size}, d) || d.Expired() || !Live()) return false;
  kytestore_peer_reply_t reply(options_.max_message_bytes);
  // A newly registered sender may outrun the local snapshot. Reject explicitly without dispatching.
  auto status = route.code ? route : handler_(context_, msg.source, {data, msg.size}, &reply);
  if (!client::IsValidCode(status.code) || !client::IsValidCode(status.cause_code)) status = {KYTESTORE_INTERNAL, 0};
  if (status.code) reply.bytes = {};
  Wire::EncodeResponse(header, msg.id, status, reply.bytes.size());
  return Socket::Write(fd, header, reply.bytes, d);
}
}  // namespace kytestore::blob::peer
