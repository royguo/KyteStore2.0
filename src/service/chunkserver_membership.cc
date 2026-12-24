#include "service/chunkserver_membership.h"

#include <algorithm>

#include "common/log.h"
#include "common/text.h"
#include "service/store_identity.h"

namespace kyte::v2::local {
kytestore_status_t ChunkServerMembership::ResolveTarget(void* context, const char* node, const char* disk,
                                                        uint64_t timeout_us, kytestore_target_endpoint_t* endpoint,
                                                        kytestore_error_t* error) {
  if (!context || !node || !disk || !endpoint) return KYTESTORE_INVALID_ARGUMENT;
  if (!timeout_us) return KYTESTORE_DEADLINE_EXCEEDED;
  ChunkServerEndpoint address;
  auto result = static_cast<coordinator::Membership*>(context)->Resolve(node, disk, address, timeout_us);
  if (!result.ok()) {
    if (error) kytestore::text::CopyCString(error->message, {result.message});
    return static_cast<kytestore_status_t>(result.code);
  }
  if (address.ip.size() >= sizeof(endpoint->ip)) return KYTESTORE_INVALID_ARGUMENT;
  kytestore::text::CopyCString(endpoint->ip, {address.ip});
  endpoint->port = address.port;
  endpoint->rdma_port = address.rdma_port;
  return KYTESTORE_OK;
}
CoordinatorHeartbeatReply MockCoordinatorClient::Report(const ChunkServerReport& report, uint64_t session) {
  const auto& disk = report.disk_ids.front();
  if (auto valid = coordinator::MembershipPolicy::Validate(report); !valid.ok()) return {valid};
  const auto now = clock_();
  auto found = disks_.find(disk);
  if (found != disks_.end() && found->second.node != report.node_id)
    return {{Code::kConflict, "disk registered with another node"}};
  if (!session && !report.attempt_id.empty()) {
    auto it = receipts_.find(report.attempt_id);
    if (it != receipts_.end()) {
      if (it->second.disk != disk) return {{Code::kConflict, "registration attempt belongs to another disk"}};
      session = it->second.session;
    }
  }
  if (session) {
    if (found == disks_.end()) return {{Code::kNotFound, "no registration for this disk"}};
    auto check = coordinator::MembershipPolicy::CheckSession(session, found->second.session,
                                                             found->second.endpoint == report.endpoint);
    if (check.ok())
      check = coordinator::MembershipPolicy::CheckHeartbeat(report, found->second.heartbeat_sn, found->second.period,
                                                            found->second.accepts_new_groups, found->second.dashboard);
    if (!check.ok()) return {check};
    if (now > found->second.expires_us) return {{Code::kNotFound, "membership session expired"}};
    if (report.heartbeat_sn == found->second.heartbeat_sn) return {{}, session, 0, found->second.expires_us - now};
  }
  if (!session) {
    uint64_t wait_us = 0;
    const ChunkServerEndpoint* incumbent = nullptr;
    std::vector<Registration*> reused_endpoints;
    for (auto& [id, record] : disks_) {
      if (!record.session) continue;
      if (id != disk && record.endpoint.SharesListener(report.endpoint)) reused_endpoints.push_back(&record);
      if (record.node != report.node_id || now > record.expires_us) continue;
      if (coordinator::MembershipPolicy::Conflicts(report, id, record.endpoint) &&
          record.expires_us - now + 1 > wait_us) {
        wait_us = record.expires_us - now + 1;
        incumbent = &record.endpoint;
      }
    }
    if (incumbent)
      return {{Code::kBusy, "previous endpoint " + incumbent->ip + ":" + std::to_string(incumbent->port) + " is alive"},
              0,
              wait_us};
    // Re-registering the same address is immediate and fences any earlier incarnation.
    if (generation_ == UINT64_MAX) return {{Code::kOutOfRange, "membership session exhausted"}};
    session = ++generation_;
    if (!report.attempt_id.empty()) receipts_.emplace(report.attempt_id, Receipt{disk, session});
    found = disks_.insert_or_assign(disk, Registration{report.node_id, report.endpoint, session}).first;
    // One data listener serves one disk. Publish the new owner before retiring the old route.
    for (auto* reused_endpoint : reused_endpoints) reused_endpoint->session = 0;
  }
  found->second.heartbeat_sn = report.heartbeat_sn;
  found->second.period = report.interval_seconds;
  found->second.dashboard = report.dashboard;
  found->second.accepts_new_groups = report.accepts_new_groups;
  found->second.expires_us = now + MembershipOptions::LeaseMicros(report.interval_seconds);
  return {{}, session, 0, found->second.expires_us - now};
}
Result MockCoordinatorClient::Resolve(std::string_view node, std::string_view disk, ChunkServerEndpoint& endpoint,
                                      uint64_t timeout_us, uint64_t* session) const {
  if (!timeout_us) return {Code::kDeadlineExceeded, {}};
  auto it = disks_.find(disk);
  if (it == disks_.end() || it->second.node != node) return {Code::kNotFound, "unknown disk on node"};
  if (!it->second.session || clock_() > it->second.expires_us) return {Code::kUnavailable, "disk has no live endpoint"};
  if (session) *session = it->second.session;
  endpoint = it->second.endpoint;
  return {};
}
Result MockCoordinatorClient::ListDisks(const coordinator::DiskPage& page, std::vector<coordinator::LiveDisk>& out,
                                        uint64_t timeout_us) const {
  if (!timeout_us) return {Code::kDeadlineExceeded, {}};
  auto valid = coordinator::MembershipPolicy::Validate(page);
  if (!valid.ok()) return valid;
  const auto now = clock_();
  std::vector<coordinator::LiveDisk> disks;
  for (auto it = disks_.upper_bound(page.after_disk_id); it != disks_.end() && disks.size() < page.limit; ++it) {
    const auto& r = it->second;
    if (page.view != coordinator::DiskPage::View::Restricted && r.session && now <= r.expires_us)
      disks.push_back({r.node, it->first, r.endpoint, r.session, r.accepts_new_groups, r.expires_us - now});
  }
  out = std::move(disks);
  return {};
}
bool MockCoordinatorClient::NodeAlive(std::string_view node) const {
  const auto now = clock_();
  for (const auto& [disk, record] : disks_)
    if (record.session && record.node == node && now <= record.expires_us) return true;
  return false;
}
std::vector<std::string> MockCoordinatorClient::LiveDisks(std::string_view node) const {
  const auto now = clock_();
  std::vector<std::string> ids;
  for (const auto& [disk, record] : disks_)
    if (record.session && record.node == node && now <= record.expires_us) ids.push_back(disk);
  return ids;
}
Result MockMetaServerClient::Heartbeat(std::string_view node, std::string_view disk, uint64_t session,
                                       unsigned free_percent) {
  last_node = node;
  last_disk = disk;
  last_session = session;
  last_free_percent = free_percent;
  ++reports;
  return {};
}
Result ChunkServerMembership::CoordinatorHeartbeat(bool accepts_new_groups) {
  const auto start = kytestore::SystemUtil::MonotonicMicros();
  // Keep the period sent in this call stable across a yielding client.
  if (report_.attempt_id.empty()) {
    auto result = StoreIdentity::RandomId(report_.attempt_id);
    if (!result.ok()) return result;
  }
  if (last_heartbeat_sn_ == UINT64_MAX) return {Code::kOutOfRange, "heartbeat sequence exhausted"};
  report_.heartbeat_sn = ++last_heartbeat_sn_;
  ChunkServerReport sent = report_;
  sent.accepts_new_groups = accepts_new_groups;
  auto session = session_;
  const auto proposed_expiry = start + MembershipOptions::LeaseMicros(sent.interval_seconds);
  // Coordinator may apply a shorter lease even when its reply is lost.
  if (session) expires_us_ = std::min(expires_us_.load(), proposed_expiry);
  auto reply = clients_.coordinator.Report(sent, session);
  if (reply.status.code == Code::kNotFound) {
    // Coordinator explicitly allows re-registration after expiry. A superseded holder
    // keeps presenting its old token and cannot evict the current listener.
    session = session_ = expires_us_ = 0;
    auto result = StoreIdentity::RandomId(report_.attempt_id);
    if (!result.ok()) return result;
    report_.observer.reset();
    sent.observer.reset();
    sent.attempt_id = report_.attempt_id;
    reply = clients_.coordinator.Report(sent, 0);
  }
  if (reply.observer)
    report_.observer = std::move(reply.observer);
  else if (reply.status.ok())
    report_.observer.reset();
  next_coordinator_us_ = report_.interval_seconds * 1000000;
  if (!reply.status.ok() || !reply.session || (session && reply.session != session)) {
    if (reply.status.ok()) reply.status = {Code::kProtocolError, "invalid coordinator membership session"};
    if (reply.status.code == Code::kConflict || (reply.status.code == Code::kBusy && reply.retry_after_us) ||
        reply.status.code == Code::kProtocolError)
      expires_us_ = 0;
    // A lost response to an interval increase must not delay retry past the old lease.
    if (!reply.retry_after_us && reply.status.code != Code::kConflict &&
        !HasLease(kytestore::SystemUtil::MonotonicMicros()))
      next_coordinator_us_ = std::min(next_coordinator_us_, MembershipOptions::kDependencyRetryUs);
    if (confirmed_interval_us_) next_coordinator_us_ = std::min(next_coordinator_us_, confirmed_interval_us_ / 2);
    // A takeover wait belongs to the incumbent lease and can exceed our own heartbeat period.
    if (reply.status.code == Code::kBusy && reply.retry_after_us) next_coordinator_us_ = reply.retry_after_us;
    LOG_EVERY_N_SECONDS(WARNING, 5,
                        "coordinator_heartbeat node=%s disk=%s ip=%s port=%u code=%s retry_after_us=%llu detail=%s",
                        sent.node_id.c_str(), sent.disk_ids.front().c_str(), sent.endpoint.ip.c_str(),
                        unsigned(sent.endpoint.port), kytestore::client::CodeName(reply.status.code),
                        (unsigned long long)reply.retry_after_us, reply.status.message.c_str());
    return reply.status;
  }
  if (session_ != reply.session)
    LOG(INFO, "registered node=%s disk=%s ip=%s port=%u membership_session=%llu rdma_port=%u", sent.node_id.c_str(),
        sent.disk_ids.front().c_str(), sent.endpoint.ip.c_str(), unsigned(sent.endpoint.port),
        (unsigned long long)reply.session, unsigned(sent.endpoint.rdma_port));
  if (access_ != reply.policy.access) {
    access_ = reply.policy.access;
    LOG(INFO, "event=disk_policy_applied disk=%s mode=%s revision=%llu", sent.disk_ids.front().c_str(),
        coordinator::DiskPolicy::Name(access_).data(), (unsigned long long)reply.policy.revision);
  }
  session_ = reply.session;
  confirmed_interval_us_ = sent.interval_seconds * 1000000;
  // The client's lease starts at send time. Only the Coordinator compares arrival times.
  expires_us_ = start + std::min(proposed_expiry - start, reply.remaining_lease_us);
  // A replay near expiry may have far less than a full heartbeat interval left.
  const auto now = kytestore::SystemUtil::MonotonicMicros();
  const auto remaining = expires_us_ > now ? expires_us_ - now : 0;
  if (remaining < next_coordinator_us_) next_coordinator_us_ = std::max<uint64_t>(1, remaining / 2);
  return {};
}
Result ChunkServerMembership::MetaHeartbeat(unsigned free_percent) {
  if (access_ == coordinator::DiskAccess::Offline) return {};
  if (!MayServe(kytestore::SystemUtil::MonotonicMicros()))
    return {Code::kUnavailable, "awaiting coordinator registration"};
  auto result = clients_.meta.Heartbeat(report_.node_id, report_.disk_ids.front(), session_, free_percent);
  if (!result.ok())
    LOG_EVERY_N_SECONDS(WARNING, 5, "meta_heartbeat node=%s disk=%s code=%s detail=%s", report_.node_id.c_str(),
                        report_.disk_ids.front().c_str(), kytestore::client::CodeName(result.code),
                        result.message.c_str());
  return result;
}
}  // namespace kyte::v2::local
