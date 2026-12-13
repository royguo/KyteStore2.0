#include "store.h"

#include <algorithm>

#include "common/system_util.h"

namespace kyte::coordinator {
using kytestore::SystemUtil;
using metastore::SqlDialect;
using metastore::SqlRows;
using metastore::SqlSession;
using metastore::SqlStatement;

bool SqlCoordinatorStore::DecodePolicy(const std::optional<std::string>& mode,
                                       const std::optional<std::string>& revision, DiskPolicy& out) {
  uint64_t value;
  if (!mode || !revision || !SystemUtil::ParseUnsigned(*mode, value) || value > unsigned(DiskAccess::Offline) ||
      !SystemUtil::ParseUnsigned(*revision, out.revision))
    return false;
  out.access = static_cast<DiskAccess>(value);
  return true;
}
Result SqlCoordinatorStore::StorageStatus(Result result) {
  // Only a successful lookup of an absent or expired disk authorizes a fresh registration.
  if (result.code == Code::kNotFound) result.code = Code::kUnavailable;
  if (result.code == Code::kUnavailable || result.code == Code::kBusy || result.code == Code::kOutcomeUnknown)
    result.control_hint.scope = control::FailureScope::Dependency;
  return result;
}
Result SqlCoordinatorStore::ReadClock(SqlSession& db, uint64_t& now) {
  static const SqlStatement clock_sql([](const SqlDialect& d) { return "SELECT " + d.Clock(); });
  SqlRows rows;
  auto status = db.Query(clock_sql.For(db), {}, rows);
  if (!status.ok()) return StorageStatus(std::move(status));
  if (rows.size() != 1 || !rows[0][0] || !SystemUtil::ParseUnsigned(*rows[0][0], now))
    return {Code::kCorruption, "invalid membership clock"};
  return {};
}
CoordinatorHeartbeatReply SqlCoordinatorStore::Renew(SqlSession& db, const ChunkServerReport& r, uint64_t session) {
  static const SqlStatement membership([](const SqlDialect& d) {
    return "SELECT " + d.Hex("node_id") +
           ",ip,COALESCE(port,0),session,heartbeat_sn,period_s,expires_us,accepts_new_groups,access_mode,access_"
           "revision,dashboard,COALESCE(rdma_port,0) "
           "FROM "
           "rs_disks WHERE cluster_id=? AND "
           "disk_id=" +
           d.Id() + " FOR UPDATE";
  });
  static const SqlStatement renew([](const SqlDialect& d) {
    return "UPDATE rs_disks SET "
           "renewals=renewals+1,heartbeat_sn=?,period_s=?,accepts_new_groups=?,dashboard=?,expires_us=" +
           d.Clock() + "+? WHERE cluster_id=? AND disk_id=" + d.Id() + " AND expires_us>=" + d.Clock();
  });
  const auto& disk = r.disk_ids.front();
  SqlRows rows;
  // Take the row lock before evaluating the database clock. A statement waiting for a lock
  // would otherwise use its statement-start NOW() to renew an already expired lease.
  auto status = db.Query(membership.For(db), {cluster_id_, disk}, rows);
  if (!status.ok()) return {StorageStatus(std::move(status))};
  if (rows.empty()) return {{Code::kNotFound, "unregistered disk"}};
  const auto& row = rows.front();
  if (row.size() != 12) return {{Code::kCorruption, "invalid stored membership"}};
  if (row[0] != r.node_id) return {{Code::kConflict, "disk belongs to another node"}};
  uint64_t current = 0, previous_sn = 0, previous_period = 0;
  if (!row[3] || !row[4] || !row[5] || !SystemUtil::ParseUnsigned(*row[3], current) ||
      !SystemUtil::ParseUnsigned(*row[4], previous_sn) || !SystemUtil::ParseUnsigned(*row[5], previous_period))
    return {{Code::kCorruption, "invalid stored membership session"}};
  DiskPolicy policy;
  if (!DecodePolicy(row[8], row[9], policy)) return {{Code::kCorruption, "invalid stored disk policy"}};
  status = MembershipPolicy::CheckSession(session, current,
                                          row[1] == r.endpoint.ip && row[2] == std::to_string(r.endpoint.port) &&
                                              row[11] == std::to_string(r.endpoint.rdma_port));
  if (!status.ok()) return {status};
  if (row[7] != "0" && row[7] != "1") return {{Code::kCorruption, "invalid placement eligibility"}};
  status = MembershipPolicy::CheckHeartbeat(r, previous_sn, previous_period, row[7] == "1", row[10].value_or(""));
  if (!status.ok()) return {status};
  if (r.heartbeat_sn == previous_sn) {
    uint64_t now, expiry;
    if (!row[6] || !SystemUtil::ParseUnsigned(*row[6], expiry)) return {{Code::kCorruption, "invalid lease expiry"}};
    status = ReadClock(db, now);
    if (!status.ok()) return {status};
    if (now > expiry) return {{Code::kNotFound, "membership session expired"}};
    return {{}, session, 0, expiry - now, {}, policy};
  }
  uint64_t changed = 0;
  status = db.Write(renew.For(db),
                    {r.heartbeat_sn, r.interval_seconds, uint64_t(r.accepts_new_groups), r.dashboard,
                     LeasePolicy::LeaseMicros(r.interval_seconds), cluster_id_, disk},
                    &changed);
  if (!status.ok()) return {StorageStatus(std::move(status))};
  if (!changed) return {{Code::kNotFound, "membership session expired"}};
  return {{}, session, 0, LeasePolicy::LeaseMicros(r.interval_seconds), {}, policy};
}
// Serialize registration against the stable disk ID and competing routes of the node. Existing live leases
// delay endpoint replacement. Install the new route and session under the same transaction.
CoordinatorHeartbeatReply SqlCoordinatorStore::Register(SqlSession& db, const ChunkServerReport& r) {
  static const SqlStatement lock_node([](const SqlDialect& d) {
    return "INSERT INTO rs_nodes(cluster_id,node_id) VALUES(?," + d.Id() + ")" +
           (d.postgres ? " ON CONFLICT (cluster_id,node_id) DO UPDATE SET node_id=excluded.node_id"
                       : " ON DUPLICATE KEY UPDATE node_id=rs_nodes.node_id");
  });
  static const SqlStatement attempt([](const SqlDialect& d) {
    return "SELECT session," + d.Hex("disk_id") + " FROM rs_attempts WHERE cluster_id=? AND attempt_id=" + d.Id();
  });
  static const SqlStatement binding([](const SqlDialect& d) {
    return "SELECT " + d.Hex("node_id") +
           ",access_mode,access_revision FROM rs_disks WHERE cluster_id=? AND disk_id=" + d.Id() + " FOR UPDATE";
  });
  static const SqlStatement incumbents([](const SqlDialect& d) {
    return "SELECT " + d.Hex("disk_id") +
           ",session,renewals,period_s,expires_us FROM rs_disks WHERE cluster_id=? AND node_id=" + d.Id() +
           " AND session<>0 AND (ip<>? OR (disk_id=" + d.Id() +
           " AND (COALESCE(port,0)<>? OR COALESCE(rdma_port,0)<>?))) FOR UPDATE";
  });
  static const SqlStatement release_disk([](const SqlDialect& d) {
    return "UPDATE rs_disks SET session=0,ip=NULL,port=NULL,rdma_port=NULL WHERE cluster_id=? AND disk_id=" + d.Id();
  });
  static const SqlStatement release_endpoint([](const SqlDialect& d) {
    return "UPDATE rs_disks SET session=0,ip=NULL,port=NULL,rdma_port=NULL WHERE cluster_id=? AND ip=? AND (port=? OR "
           "rdma_port=?) AND disk_id<>" +
           d.Id();
  });
  static const SqlStatement add_receipt([](const SqlDialect& d) {
    return "INSERT INTO rs_attempts(cluster_id,attempt_id,disk_id) VALUES(?," + d.Id() + "," + d.Id() + ")";
  });
  static const SqlStatement update_route([](const SqlDialect& d) {
    return "UPDATE rs_disks SET "
           "ip=?,port=NULLIF(?,0),rdma_port=NULLIF(?,0),session=?,renewals=1,heartbeat_sn=?,period_s=?,accepts_new_"
           "groups=?,dashboard=?,expires_us=" +
           d.Clock() + "+? WHERE cluster_id=? AND disk_id=" + d.Id();
  });
  static const SqlStatement create_route([](const SqlDialect& d) {
    return "INSERT INTO "
           "rs_disks(ip,port,rdma_port,session,renewals,heartbeat_sn,period_s,accepts_new_groups,dashboard,expires_us,"
           "cluster_id,"
           "disk_id,"
           "node_id,access_mode,access_revision,access_fence_us) VALUES(?,NULLIF(?,0),NULLIF(?,0),?,1,?,?,?,?," +
           d.Clock() + "+?,?," + d.Id() + "," + d.Id() + ",0,0,0)";
  });
  const auto& disk = r.disk_ids.front();
  // Serialize arrivals for this node, including insertion of a previously unseen sibling.
  auto status = db.Write(lock_node.For(db), {cluster_id_, r.node_id});
  if (!status.ok()) return {StorageStatus(std::move(status))};
  SqlRows rows;
  status = db.Query(attempt.For(db), {cluster_id_, r.attempt_id}, rows);
  if (!status.ok()) return {StorageStatus(std::move(status))};
  if (!rows.empty()) {
    uint64_t receipt = 0;
    if (rows[0][1] != disk) return {{Code::kConflict, "registration attempt belongs to another disk"}};
    if (!rows[0][0] || !SystemUtil::ParseUnsigned(*rows[0][0], receipt) || !receipt)
      return {{Code::kCorruption, "invalid registration receipt"}};
    return Renew(db, r, receipt);
  }
  status = db.Query(binding.For(db), {cluster_id_, disk}, rows);
  if (!status.ok()) return {StorageStatus(std::move(status))};
  const bool known = !rows.empty();
  if (known && rows[0][0] != r.node_id) return {{Code::kConflict, "disk belongs to another node"}};

  DiskPolicy policy;
  if (known && !DecodePolicy(rows[0][1], rows[0][2], policy))
    return {{Code::kCorruption, "invalid stored disk policy"}};
  // The node index limits the scan to siblings. Renewals and endpoint replacement lock the same disk rows.
  status = db.Query(
      incumbents.For(db),
      {cluster_id_, r.node_id, r.endpoint.ip, disk, uint64_t(r.endpoint.port), uint64_t(r.endpoint.rdma_port)}, rows);
  if (!status.ok()) return {StorageStatus(std::move(status))};
  uint64_t now = 0, wait = 0;
  if (!rows.empty()) {
    status = ReadClock(db, now);
    if (!status.ok()) return {status};
  }
  for (const auto& row : rows) {
    uint64_t token, seq, period, expiry;
    if (!row[0] || !row[1] || !row[2] || !row[3] || !row[4] || !SystemUtil::ParseUnsigned(*row[1], token) ||
        !SystemUtil::ParseUnsigned(*row[2], seq) || !SystemUtil::ParseUnsigned(*row[3], period) ||
        !SystemUtil::ParseUnsigned(*row[4], expiry) || !token || !period || period > LeasePolicy::kMaxIntervalSeconds)
      return {{Code::kCorruption, "invalid incumbent membership"}};
    wait = std::max(wait, Observe(*row[0], token, seq, period));
    if (expiry >= now) wait = std::max(wait, expiry - now + 1);
  }
  if (wait) return {{Code::kBusy, "previous endpoint has a live or unconfirmed lease"}, 0, wait};
  // Keep permanent disk bindings. NULL endpoint columns release the unique reverse route.
  for (const auto& row : rows) {
    status = db.Write(release_disk.For(db), {cluster_id_, *row[0]});
    if (!status.ok()) return {StorageStatus(std::move(status))};
  }
  status = db.Write(release_endpoint.For(db),
                    {cluster_id_, r.endpoint.ip, uint64_t(r.endpoint.port), uint64_t(r.endpoint.rdma_port), disk});
  if (!status.ok()) return {StorageStatus(std::move(status))};
  status = db.Write(add_receipt.For(db), {cluster_id_, r.attempt_id, disk});
  if (!status.ok()) return {StorageStatus(std::move(status))};
  status = db.Query(
      db.Postgres() ? "SELECT currval(pg_get_serial_sequence('rs_attempts','session'))" : "SELECT LAST_INSERT_ID()", {},
      rows);
  if (!status.ok()) return {StorageStatus(std::move(status))};
  uint64_t token = 0;
  if (rows.size() != 1 || !rows[0][0] || !SystemUtil::ParseUnsigned(*rows[0][0], token) || !token)
    return {{Code::kCorruption, "invalid assigned session"}};
  const auto duration = LeasePolicy::LeaseMicros(r.interval_seconds);
  if (known)
    status = db.Write(update_route.For(db),
                      {r.endpoint.ip, uint64_t(r.endpoint.port), uint64_t(r.endpoint.rdma_port), token, r.heartbeat_sn,
                       r.interval_seconds, uint64_t(r.accepts_new_groups), r.dashboard, duration, cluster_id_, disk});
  else
    status = db.Write(create_route.For(db), {r.endpoint.ip, uint64_t(r.endpoint.port), uint64_t(r.endpoint.rdma_port),
                                             token, r.heartbeat_sn, r.interval_seconds, uint64_t(r.accepts_new_groups),
                                             r.dashboard, duration, cluster_id_, disk, r.node_id});
  if (!status.ok()) return {StorageStatus(std::move(status))};
  return {{}, token, 0, duration, {}, policy};
}
CoordinatorHeartbeatReply SqlCoordinatorStore::Report(const ChunkServerReport& report, uint64_t session) {
  auto status = MembershipPolicy::Validate(report);
  if (!status.ok()) return {status};
  if (!session && report.attempt_id.empty()) return {{Code::kInvalidArgument, "registration requires attempt_id"}};
  // A deadlock victim has rolled back. Retry with the same receipt and release its connection between attempts.
  // A live incumbent supplies a wait hint; an ambiguous commit must be resolved by the caller.
  constexpr unsigned max_attempts = 3;
  const auto started = SystemUtil::MonotonicMicros();
  for (unsigned attempt = 1;; ++attempt) {
    auto reply = ReportTransaction(report, session);
    if (reply.status.code != Code::kBusy || reply.retry_after_us || attempt == max_attempts ||
        SystemUtil::MonotonicMicros() - started >= LeasePolicy::kRpcTimeoutUs)
      return reply;
  }
}
CoordinatorHeartbeatReply SqlCoordinatorStore::ReportTransaction(const ChunkServerReport& report, uint64_t session) {
  std::unique_ptr<SqlSession> db;
  auto status = pool_.Acquire(db);
  if (status.ok()) status = db->Begin();
  if (!status.ok()) return {StorageStatus(std::move(status))};
  status = db->CheckAuthority();
  if (!status.ok()) return {StorageStatus(std::move(status))};
  auto reply = session ? Renew(*db, report, session) : Register(*db, report);
  if (reply.status.code == Code::kAlreadyExists)
    return {StorageStatus({Code::kBusy, "concurrent membership claim; retry"})};
  if (!reply.status.ok()) return reply;
  status = db->CheckAuthority();
  if (status.ok()) status = db->Commit();
  return status.ok() ? reply : CoordinatorHeartbeatReply{StorageStatus(std::move(status))};
}
Result SqlCoordinatorStore::Resolve(std::string_view node, std::string_view disk, ChunkServerEndpoint& endpoint,
                                    uint64_t timeout_us, uint64_t* session) const {
  if (!timeout_us) return {Code::kDeadlineExceeded, "membership resolution deadline expired"};
  if (!SystemUtil::ValidStorageId(node) || !SystemUtil::ValidStorageId(disk))
    return {Code::kInvalidArgument, "invalid node or disk ID"};
  std::unique_ptr<SqlSession> db;
  auto result = pool_.Acquire(db);
  if (!result.ok()) return StorageStatus(std::move(result));
  SqlRows rows;
  // The role and the route come from the same statement, including a missing route.
  static const SqlStatement sql([](const SqlDialect& d) {
    return "SELECT " + d.Authority() +
           ",d.disk_id IS NOT NULL,d.ip,COALESCE(d.port,0),(d.session<>0 AND d.expires_us>=" + d.Clock() +
           "),d.session,d.access_mode,(d.access_fence_us>=" + d.Clock() +
           "),COALESCE(d.rdma_port,0) FROM (SELECT 1) p LEFT JOIN rs_disks d ON d.cluster_id=? AND d.disk_id=" +
           d.Id() + " AND d.node_id=" + d.Id();
  });
  result = db->Query(sql.For(*db), {cluster_id_, disk, node}, rows);
  if (!result.ok()) return StorageStatus(std::move(result));
  if (auto role = db->CheckAuthority(rows); !role.ok()) return StorageStatus(std::move(role));
  const auto& row = rows.front();
  if (rows.size() != 1 || row.size() != 9) return {Code::kCorruption, "invalid disk route record"};
  if (row[1] != "1") return {Code::kNotFound, "unknown disk on node"};
  if (row[6] != "0" && row[6] != "1" && row[6] != "2") return {Code::kCorruption, "invalid disk access mode"};
  if (row[6] == "2") {
    if (row[7] == "1") return {Code::kBusy, "disk isolation is waiting for the previous lease to expire"};
    return {Code::kUnavailable, "disk is administratively offline"};
  }
  if (row[4] != "1") return {Code::kUnavailable, "disk has no live endpoint"};
  uint64_t port, rdma;
  if (!row[8] || !SystemUtil::ParseUnsigned(*row[8], rdma) || rdma > UINT16_MAX || !row[2] || !row[3] ||
      !SystemUtil::ParseUnsigned(*row[3], port) || port > UINT16_MAX)
    return {Code::kCorruption, "invalid stored route"};
  ChunkServerEndpoint resolved{*row[2], static_cast<uint16_t>(port), static_cast<uint16_t>(rdma)};
  if (!MembershipPolicy::ValidEndpoint(resolved)) return {Code::kCorruption, "invalid stored endpoint"};
  uint64_t token;
  if (!row[5] || !SystemUtil::ParseUnsigned(*row[5], token) || !token)
    return {Code::kCorruption, "invalid stored disk session"};
  if (session) *session = token;
  endpoint = std::move(resolved);
  return {};
}
Result SqlCoordinatorStore::ListDisks(const DiskPage& page, std::vector<LiveDisk>& out, uint64_t timeout_us) const {
  if (!timeout_us) return {Code::kDeadlineExceeded, "disk discovery deadline expired"};
  auto result = MembershipPolicy::Validate(page);
  if (!result.ok()) return result;
  std::unique_ptr<SqlSession> db;
  result = pool_.Acquire(db);
  if (!result.ok()) return StorageStatus(std::move(result));
  SqlRows rows;
  const auto page_sql = [](const SqlDialect& d, DiskPage::View view) {
    std::string filter = "access_mode IN (1,2)";
    if (view != DiskPage::View::Restricted) {
      filter = "session<>0 AND expires_us>=" + d.Clock();
      if (view == DiskPage::View::WithOffline) filter += " OR access_mode=2";
    }
    return "SELECT " + d.Authority() + "," + d.Hex("d.node_id") + "," + d.Hex("d.disk_id") +
           ",d.ip,COALESCE(d.port,0),d.session,d.accepts_new_groups," + d.Clock() +
           ",d.expires_us,d.access_mode,d.access_revision,COALESCE(d.rdma_port,0)" +
           " FROM (SELECT 1) p LEFT JOIN (SELECT "
           "node_id,disk_id,ip,port,rdma_port,session,accepts_new_groups,expires_us,access_mode,access_revision FROM "
           "rs_disks WHERE cluster_id=? AND disk_id>" +
           d.Id() + " AND (" + filter + ")" + " ORDER BY disk_id LIMIT ?) d ON TRUE ORDER BY d.disk_id";
  };
  static const SqlStatement live([page_sql](const SqlDialect& d) { return page_sql(d, DiskPage::View::Live); });
  static const SqlStatement placement(
      [page_sql](const SqlDialect& d) { return page_sql(d, DiskPage::View::WithOffline); });
  static const SqlStatement restricted(
      [page_sql](const SqlDialect& d) { return page_sql(d, DiskPage::View::Restricted); });
  const auto& sql = page.view == DiskPage::View::Live          ? live
                    : page.view == DiskPage::View::WithOffline ? placement
                                                               : restricted;
  result = db->Query(sql.For(*db), {cluster_id_, page.after_disk_id, page.limit}, rows);
  if (!result.ok()) return StorageStatus(std::move(result));
  if (auto role = db->CheckAuthority(rows); !role.ok()) return StorageStatus(std::move(role));
  std::vector<LiveDisk> disks;
  for (const auto& row : rows) {
    if (row.size() != 12) return {Code::kCorruption, "invalid disk directory record"};
    if (!row[2]) {
      if (rows.size() != 1 || row[1]) return {Code::kCorruption, "incomplete disk directory page"};
      break;
    }
    if (!row[1] || !SystemUtil::ValidStorageId(*row[1]) || !SystemUtil::ValidStorageId(*row[2]))
      return {Code::kCorruption, "invalid disk directory identity"};
    uint64_t port, rdma, session, now, expiry;
    DiskPolicy policy;
    if (!row[7] || !row[8] || !row[9] || !SystemUtil::ParseUnsigned(*row[7], now) ||
        !SystemUtil::ParseUnsigned(*row[8], expiry) || !DecodePolicy(row[9], row[10], policy))
      return {Code::kCorruption, "invalid disk directory policy or lease"};
    if (policy.access != DiskAccess::Active && (!row[3] || row[5] == "0" || expiry < now)) {
      disks.push_back({*row[1], *row[2], {}, 0, false, 0, policy.access, policy.revision});
      continue;
    }
    if (!row[11] || !SystemUtil::ParseUnsigned(*row[11], rdma) || rdma > UINT16_MAX || !row[3] || !row[4] || !row[5] ||
        !SystemUtil::ParseUnsigned(*row[4], port) || port > UINT16_MAX ||
        !SystemUtil::ParseUnsigned(*row[5], session) || !session || (row[6] != "0" && row[6] != "1"))
      return {Code::kCorruption, "invalid disk directory record"};
    LiveDisk disk{*row[1],
                  *row[2],
                  {*row[3], static_cast<uint16_t>(port), static_cast<uint16_t>(rdma)},
                  session,
                  row[6] == "1" && policy.access == DiskAccess::Active,
                  expiry > now ? expiry - now : 0,
                  policy.access,
                  policy.revision};
    if (!MembershipPolicy::ValidEndpoint(disk.endpoint)) return {Code::kCorruption, "invalid stored endpoint"};
    disks.push_back(std::move(disk));
  }
  out = std::move(disks);
  return {};
}
}  // namespace kyte::coordinator
