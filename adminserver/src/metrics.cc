#include <sstream>

#include "inventory.h"

namespace kyte::admin {
// Every gauge uses the same lease and capacity decision as the console page.
std::string Inventory::Metrics() const {
  std::ostringstream text;
  text << R"help(# HELP kytestore_admin_inventory_live Whether AdminServer has a recent confirmed Coordinator directory.
# TYPE kytestore_admin_inventory_live gauge
# HELP kytestore_admin_inventory_timestamp_seconds Unix timestamp of the last complete Coordinator directory walk.
# TYPE kytestore_admin_inventory_timestamp_seconds gauge
# HELP kytestore_admin_registered_targets Registered processes in the last complete directory, by role.
# TYPE kytestore_admin_registered_targets gauge
# HELP kytestore_admin_live_targets Processes with a currently valid lease in the latest confirmed directory, by role.
# TYPE kytestore_admin_live_targets gauge
# HELP kytestore_admin_disk_registered One per registered disk with its last Coordinator access policy.
# TYPE kytestore_admin_disk_registered gauge
# HELP kytestore_admin_disk_lease_live Whether the disk lease is currently valid in the latest confirmed directory.
# TYPE kytestore_admin_disk_lease_live gauge
# HELP kytestore_admin_disk_lease_pending Local expiry awaiting Coordinator confirmation.
# TYPE kytestore_admin_disk_lease_pending gauge
# HELP kytestore_admin_disk_lease_losses_total Observed lease losses outside offline periods.
# TYPE kytestore_admin_disk_lease_losses_total counter
# HELP kytestore_admin_disk_observed_live_seconds_total Observed live time excluding offline periods.
# TYPE kytestore_admin_disk_observed_live_seconds_total counter
# HELP kytestore_admin_disk_capacity_sampled Whether a current lease has a recent valid physical capacity sample.
# TYPE kytestore_admin_disk_capacity_sampled gauge
# HELP kytestore_admin_disk_usable_bytes Usable backend bytes on a disk with a valid capacity sample.
# TYPE kytestore_admin_disk_usable_bytes gauge
# HELP kytestore_admin_disk_used_bytes Allocated backend bytes on a disk with a valid capacity sample.
# TYPE kytestore_admin_disk_used_bytes gauge
)help";
  const auto& cat = *source_->catalog;
  auto label = [](const std::string& value) { return json::serialize(json::value(value)); };
  auto scope = "kyte_cluster=" + label(cat.cluster);
  auto emit = [&](const char* name, const std::string& labels, auto value) {
    text << "kytestore_admin_" << name << '{' << labels << "} " << value << '\n';
  };
  emit("inventory_live", scope, live_);
  if (cat.cluster.empty()) return text.str();
  emit("inventory_timestamp_seconds", scope, Clock::to_time_t(cat.at));
  for (auto i : roles_.at("cs").rows) {
    auto& t = cat.targets[i];
    auto& s = measurements_[i];
    auto disk = scope + ",kyte_node=" + label(t.node) + ",kyte_disk=" + label(t.disk);
    auto policy = disk + ",policy=" + label(t.policy);
    emit("disk_registered", policy, 1);
    if (!live_) continue;
    emit("disk_lease_live", policy, s.live);
    emit("disk_lease_pending", policy, s.pending);
    auto it = source_->leases.find(t.disk);
    auto h = it == source_->leases.end() ? History{} : it->second;
    emit("disk_lease_losses_total", disk, h.losses);
    emit("disk_observed_live_seconds_total", disk, h.seconds);
    emit("disk_capacity_sampled", disk, s.sampled);
    if (s.sampled) {
      emit("disk_usable_bytes", disk, s.usable);
      emit("disk_used_bytes", disk, s.used);
    }
  }
  for (auto& [role, g] : roles_) {
    auto service = scope + ",kyte_role=" + label(role);
    emit("registered_targets", service, g.totals.registered);
    if (live_) emit("live_targets", service, g.totals.live);
  }
  return text.str();
}
}  // namespace kyte::admin
