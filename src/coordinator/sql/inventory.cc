#include "common/system_util.h"
#include "coordinator/sql/store.h"

namespace kyte::coordinator {
using namespace metastore;

Result SqlCoordinatorStore::Inventory(const InventoryPage& page, std::vector<InventoryEntry>& out) const {
  auto status = MembershipPolicy::Validate(page);
  if (!status.ok()) return status;
  std::unique_ptr<SqlSession> db;
  status = pool_.Acquire(db);
  if (!status.ok()) return StorageStatus(std::move(status));
  // The stable disk index includes expired and superseded routes. The separate service index also pages by RPC port.
  static const SqlStatement disks([](const SqlDialect& d) {
    return "SELECT " + d.Hex("node_id") + "," + d.Hex("disk_id") +
           ",ip,port,dashboard,CASE WHEN session=0 THEN 0 ELSE expires_us END,"
           "expires_us,period_s,access_mode,accepts_new_groups," +
           d.Clock() + "," + d.Authority() + ",COALESCE(rdma_port,0) FROM rs_disks WHERE cluster_id=? AND disk_id>" +
           d.Id() + " ORDER BY disk_id LIMIT ?";
  });
  static const SqlStatement services([](const SqlDialect& d) {
    return "SELECT NULL,NULL,ip,port,dashboard,expires_us,expires_us,period_s,NULL,0," + d.Clock() + "," +
           d.Authority() +
           " FROM rs_services WHERE cluster_id=? AND role=? AND (ip>? OR (ip=? AND port>?)) "
           "ORDER BY ip,port LIMIT ?";
  });
  SqlRows rows;
  if (page.role == "cs")
    status = db->Query(disks.For(*db), {cluster_id_, page.after, page.limit}, rows);
  else
    status = db->Query(services.For(*db),
                       {cluster_id_, page.role, page.after, page.after, uint64_t(page.after_port), page.limit}, rows);
  if (!status.ok()) return StorageStatus(std::move(status));
  if (rows.empty()) {
    status = db->CheckAuthority();
    if (status.ok()) out.clear();
    return StorageStatus(std::move(status));
  }
  std::vector<InventoryEntry> entries;
  entries.reserve(rows.size());
  for (const auto& row : rows) {
    InventoryEntry e;
    uint64_t port = 0, rdma = 0, expiry, last_expiry, period, now, mode;
    const auto number = [&](size_t i, uint64_t& n) {
      return row[i] && kytestore::SystemUtil::ParseUnsigned(*row[i], n);
    };
    if (row.size() != (page.role == "cs" ? 13U : 12U) ||
        (page.role == "cs" && (!number(12, rdma) || rdma > UINT16_MAX)) || (row[3] && !number(3, port)) ||
        port > UINT16_MAX || !row[4] || !number(5, expiry) || !number(6, last_expiry) || !number(7, period) ||
        period > LeasePolicy::kMaxIntervalSeconds || (row[9] != "0" && row[9] != "1") || !number(10, now) ||
        (row[8] && (!number(8, mode) || mode > unsigned(DiskAccess::Offline))))
      return {Code::kCorruption, "malformed inventory row"};
    if (row[11] != "primary") return {Code::kUnavailable, "inventory requires an authoritative metastore"};
    e.node = row[0].value_or("");
    e.disk = row[1].value_or("");
    e.rpc = {row[2].value_or(""), static_cast<uint16_t>(port), static_cast<uint16_t>(rdma)};
    e.dashboard = *row[4];
    e.remaining_us = expiry > now ? expiry - now : 0;
    const auto duration = LeasePolicy::LeaseMicros(period);
    e.seen_us = last_expiry >= duration ? last_expiry - duration : 0;
    if (row[8]) e.access = DiskPolicy::Name(static_cast<DiskAccess>(mode));
    e.accepts = row[9] == "1";
    entries.push_back(std::move(e));
  }
  out = std::move(entries);
  return {};
}
}  // namespace kyte::coordinator
