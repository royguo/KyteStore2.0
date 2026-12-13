#include "sdk/peer/pool.h"

#include <sys/socket.h>
namespace kytestore::blob::peer {
void Pool::Stop() noexcept {
  std::lock_guard lock(mutex_);
  stopped_ = true;
  // An RPC already in flight owns its channel until it resolves or times out. Dropping
  // the pool's references cannot close a socket while its caller is still using it.
  channels_.clear();
}
void Pool::Sweep() {
  std::lock_guard lock(mutex_);
  auto now = SystemUtil::MonotonicMillis();
  std::erase_if(channels_, [&](const auto& c) { return !c->busy && now - c->idle_since >= options_.idle_ms; });
}
void Pool::Inspect(kytestore_peer_info_t& info) {
  std::lock_guard lock(mutex_);
  info.pooled_outbound = channels_.size();
  info.connections_opened = opened_.load();
}
std::shared_ptr<Pool::Channel> Pool::Checkout(const Member& m) {
  std::lock_guard lock(mutex_);
  auto now = SystemUtil::MonotonicMillis();
  if (stopped_) return {};
  size_t same = 0;
  auto victim = channels_.end();
  for (auto it = channels_.begin(); it != channels_.end(); ++it) {
    auto& c = **it;
    const bool target = c.member.sdk_id == m.sdk_id && c.member.ipv4 == m.ipv4 && c.member.port == m.port;
    if (target && c.busy) ++same;
    if (c.busy) continue;
    char next;
    if (target && now - c.idle_since < options_.idle_ms && recv(c.socket.fd, &next, 1, MSG_PEEK | MSG_DONTWAIT) < 0 &&
        (errno == EAGAIN || errno == EWOULDBLOCK)) {
      c.busy = true;
      return *it;
    }
    if (target || victim == channels_.end() || c.idle_since < (*victim)->idle_since) victim = it;
    if (target) break;
  }
  if (same >= options_.max_per_peer) return {};
  if (victim != channels_.end() && (channels_.size() >= options_.max_outbound || (*victim)->member.sdk_id == m.sdk_id))
    channels_.erase(victim);
  if (channels_.size() >= options_.max_outbound) return {};
  auto c = std::make_shared<Channel>();
  c->member = m;
  channels_.push_back(c);
  return c;
}
Status Pool::Call(const Member& dest, Message message, std::string_view request, const Deadline& d,
                  std::string& response) {
  auto channel = Checkout(dest);
  if (!channel) return {KYTESTORE_BUSY, 0};
  bool keep = false;
  Status s;
  try {
    s = Exchange(*channel, message, request, d, response, keep);
  } catch (...) {
    std::lock_guard lock(mutex_);
    std::erase(channels_, channel);
    throw;
  }
  std::lock_guard lock(mutex_);
  if (keep) {
    channel->idle_since = SystemUtil::MonotonicMillis();
    channel->busy = false;
  } else
    std::erase(channels_, channel);
  return s;
}
Status Pool::Exchange(Channel& c, Message m, std::string_view data, const Deadline& d, std::string& response,
                      bool& keep) {
  if (d.Expired()) return {KYTESTORE_DEADLINE_EXCEEDED, 0};
  if (c.socket.fd < 0) {
    if (auto s = Socket::Connect(c.member, d, c.socket); s.code) return s;
    ++opened_;
  }
  m.id = sequence_.fetch_add(1);
  if (!m.id) m.id = sequence_.fetch_add(1);
  Wire::Frame header;
  Wire::EncodeRequest(header, m);
  const auto uncertain = [&] {
    return Status{KYTESTORE_OUTCOME_UNKNOWN, d.Expired() ? KYTESTORE_DEADLINE_EXCEEDED : KYTESTORE_UNAVAILABLE};
  };
  if (!Transfer::Transfer(c.socket.fd, header, true, d)) return uncertain();
  if (!Transfer::Transfer(c.socket.fd, {const_cast<char*>(data.data()), data.size()}, true, d) ||
      !Transfer::Transfer(c.socket.fd, header, false, d))
    return uncertain();
  uint32_t length = 0;
  Status s{};
  if (!Wire::DecodeResponse(header, m.id, s, length) || length > options_.max_message_bytes)
    return {KYTESTORE_OUTCOME_UNKNOWN, KYTESTORE_PROTOCOL_ERROR};
  std::string result(length, '\0');
  if (!Transfer::Transfer(c.socket.fd, result, false, d)) return uncertain();
  if (!s.code) response = std::move(result);
  keep = true;
  return s;
}
}  // namespace kytestore::blob::peer
