#include "coordinator/membership.h"

#include <arpa/inet.h>

#include <fstream>

#include "client/control_endpoint_pool.h"
#include "common/system_util.h"

namespace kyte::coordinator {
Result CoordinatorService::Discover(ServiceDirectory& view, control::RetryBudget& budget) const {
  return Discover(view, budget.deadline.Remaining());
}
Result MembershipPolicy::CheckHeartbeat(const ChunkServerReport& report, uint64_t previous_sn, uint64_t previous_period,
                                        bool previous_accepts_new_groups, std::string_view previous_dashboard) {
  if (report.heartbeat_sn < previous_sn ||
      (report.heartbeat_sn == previous_sn &&
       (report.interval_seconds != previous_period || report.accepts_new_groups != previous_accepts_new_groups ||
        report.dashboard != previous_dashboard)))
    return {Code::kConflict, "stale heartbeat or changed fields in a retry"};
  return {};
}
bool MembershipPolicy::ValidEndpoint(const ChunkServerEndpoint& ep) {
  in_addr addr{};
  return ep.HasPort() && ep.ip.find('\0') == std::string::npos && inet_pton(AF_INET, ep.ip.c_str(), &addr) == 1 &&
         addr.s_addr != INADDR_ANY;
}
bool MembershipPolicy::ValidDashboard(std::string_view route) {
  if (route.empty()) return true;
  if (route.size() > 54) return false;
  auto slash = route.find('/'), colon = route.find(':');
  uint64_t port;
  return colon < slash && slash != route.npos && kytestore::SystemUtil::ValidStorageId(route.substr(slash + 1)) &&
         kytestore::SystemUtil::ParseUnsigned(route.substr(colon + 1, slash - colon - 1), port) && port <= UINT16_MAX &&
         ValidEndpoint({std::string(route.substr(0, colon)), static_cast<uint16_t>(port)});
}
Result MembershipPolicy::Validate(const InventoryPage& p) {
  if (p.limit && p.limit <= 256) {
    if (p.role == "cs" && !p.after_port && (p.after.empty() || kytestore::SystemUtil::ValidStorageId(p.after)))
      return {};
    if ((p.role == "ms" || p.role == kCoordinatorRole) &&
        ((p.after.empty() && !p.after_port) || ValidEndpoint({p.after, p.after_port})))
      return {};
  }
  return {Code::kInvalidArgument, "invalid inventory role, cursor or page size"};
}
Result MembershipPolicy::Validate(const ControlServiceReport& report) {
  if (report.endpoint.rdma_port || !ValidDashboard(report.dashboard) || !ValidEndpoint(report.endpoint) ||
      !kytestore::SystemUtil::ValidStorageId(report.instance_id) || !report.heartbeat_sn || !report.interval_seconds ||
      report.interval_seconds > LeasePolicy::kMaxIntervalSeconds)
    return {Code::kInvalidArgument, "invalid control service lease report"};
  return {};
}
std::string_view DiskPolicy::Name(DiskAccess mode) {
  switch (mode) {
    case DiskAccess::Active:
      return "active";
    case DiskAccess::NoAllocate:
      return "no-allocate";
    case DiskAccess::Offline:
      return "offline";
  }
  return {};
}
std::optional<DiskAccess> DiskPolicy::Parse(std::string_view text) {
  for (auto mode : {DiskAccess::Active, DiskAccess::NoAllocate, DiskAccess::Offline})
    if (text == Name(mode)) return mode;
  return {};
}
Result DiskPolicy::ReadToken(std::string_view path, std::string& token) {
  std::ifstream input{std::string(path), std::ios::binary};
  char bytes[34];
  input.read(bytes, sizeof(bytes));
  const auto n = input.gcount();
  if (!input.eof() || (n != 32 && (n != 33 || bytes[32] != '\n')) ||
      !kytestore::SystemUtil::ValidStorageId({bytes, 32}))
    return {Code::kInvalidArgument, "disk admin token file must contain 32 lowercase hex digits"};
  token.assign(bytes, 32);
  return {};
}
Result MembershipPolicy::Validate(const DiskPolicyRequest& r) {
  if (!kytestore::SystemUtil::ValidStorageId(r.disk_id) || (r.ip.empty() && r.node_id.empty()) ||
      (!r.ip.empty() && !ValidEndpoint({r.ip, 1})) ||
      (!r.node_id.empty() && !kytestore::SystemUtil::ValidStorageId(r.node_id)) ||
      !kytestore::SystemUtil::ValidStorageId(r.token) || (r.desired && DiskPolicy::Name(*r.desired).empty()))
    return {Code::kInvalidArgument, "disk policy requires a disk ID, matching IP or node ID, and operator credential"};
  return {};
}
Result MembershipPolicy::Validate(const DiskPage& page) {
  if ((!page.after_disk_id.empty() && !kytestore::SystemUtil::ValidStorageId(page.after_disk_id)) || !page.limit ||
      page.limit > DiskPage::kMaxEntries || page.view > DiskPage::View::Restricted)
    return {Code::kInvalidArgument, "invalid disk cursor or page size"};
  return {};
}
Result MembershipPolicy::Validate(const ChunkServerReport& r) {
  if (!ValidDashboard(r.dashboard) || !kytestore::SystemUtil::ValidStorageId(r.node_id) ||
      !kytestore::SystemUtil::ValidStorageId(r.disk_ids.front()) ||
      (!r.attempt_id.empty() && !kytestore::SystemUtil::ValidStorageId(r.attempt_id)) || !ValidEndpoint(r.endpoint) ||
      !r.heartbeat_sn || !r.interval_seconds || r.interval_seconds > LeasePolicy::kMaxIntervalSeconds)
    return {Code::kInvalidArgument, "invalid membership report"};
  return {};
}
bool MembershipPolicy::Conflicts(const ChunkServerReport& r, std::string_view disk, const ChunkServerEndpoint& old) {
  return old.ip != r.endpoint.ip || (disk == r.disk_ids.front() && old != r.endpoint);
}
Result MembershipPolicy::CheckSession(uint64_t requested, uint64_t current, bool same_endpoint) {
  if (!current || requested != current || !same_endpoint) return {Code::kConflict, "membership session superseded"};
  return {};
}
Result MembershipPolicy::ValidateEndpoints(const std::vector<ChunkServerEndpoint>& endpoints) {
  if (endpoints.size() > 32) return {Code::kInvalidArgument, "endpoint list exceeds 32 entries"};
  for (const auto& ep : endpoints) {
    if (!ep.port || ep.rdma_port || ep.ip.empty() || ep.ip.size() > ChunkServerEndpoint::kMaxHostBytes ||
        ep.ip.find_first_not_of("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789.-") !=
            std::string::npos)
      return {Code::kInvalidArgument, "invalid service hostname or port"};
  }
  return {};
}
Result MembershipPolicy::ParseEndpoints(std::string_view list, std::vector<ChunkServerEndpoint>& out) {
  std::vector<ChunkServerEndpoint> parsed;
  while (!list.empty()) {
    auto comma = list.find(',');
    auto entry = list.substr(0, comma);
    auto colon = entry.find(':');
    uint64_t port = 0;
    auto host = entry.substr(0, colon);
    if (colon == entry.npos || !kytestore::SystemUtil::ParseUnsigned(entry.substr(colon + 1), port) || !port ||
        port > UINT16_MAX || (comma != list.npos && comma + 1 == list.size()) || parsed.size() >= 32)
      return {Code::kInvalidArgument, "endpoint list requires up to 32 comma-separated host:port entries"};
    parsed.push_back({std::string(host), static_cast<uint16_t>(port)});
    if (comma == list.npos) break;
    list.remove_prefix(comma + 1);
  }
  auto valid = ValidateEndpoints(parsed);
  if (valid.ok()) out = std::move(parsed);
  return valid;
}
}  // namespace kyte::coordinator
