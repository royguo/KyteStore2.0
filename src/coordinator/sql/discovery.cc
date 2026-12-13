#include "common/system_util.h"
#include "store.h"

namespace kyte::coordinator {
using metastore::SqlDialect;
using metastore::SqlRows;
using metastore::SqlSession;
using metastore::SqlStatement;

Result SqlCoordinatorStore::PublishService(std::string_view role, const ControlServiceReport& m) {
  static const SqlStatement claim([](const SqlDialect& d) {
    return "INSERT INTO rs_services(cluster_id,role,ip,port,instance_id,heartbeat_sn,period_s,expires_us,dashboard) "
           "VALUES(?,?,?,?," +
           d.Id() + ",0,0,0,'')" +
           (d.postgres ? " ON CONFLICT (cluster_id,role,ip,port) DO NOTHING"
                       : " ON DUPLICATE KEY UPDATE ip=rs_services.ip");
  });
  static const SqlStatement incumbent([](const SqlDialect& d) {
    return "SELECT " + d.Hex("instance_id") +
           ",heartbeat_sn,period_s,expires_us,dashboard FROM rs_services WHERE cluster_id=? AND role=? AND ip=? AND "
           "port=? FOR UPDATE";
  });
  static const SqlStatement renew([](const SqlDialect& d) {
    return "UPDATE rs_services SET instance_id=" + d.Id() +
           ",heartbeat_sn=?,period_s=?,expires_us=?,dashboard=? WHERE cluster_id=? AND role=? AND ip=? AND port=?";
  });
  if (role != kCoordinatorRole && role != "ms") return {Code::kInvalidArgument, "invalid control service role"};
  auto status = MembershipPolicy::Validate(m);
  if (!status.ok()) return status;
  std::unique_ptr<SqlSession> db;
  status = pool_.Acquire(db);
  if (status.ok()) status = db->Begin();
  if (status.ok()) status = db->CheckAuthority();
  const auto port = uint64_t(m.endpoint.port);
  // Serialize claims for an address across Coordinator processes. A replay never extends its lease.
  if (status.ok())
    status = db->Write(claim.For(*db), {cluster_id_, std::string(role), m.endpoint.ip, port, m.instance_id});
  SqlRows rows;
  if (status.ok()) status = db->Query(incumbent.For(*db), {cluster_id_, std::string(role), m.endpoint.ip, port}, rows);
  if (!status.ok()) return StorageStatus(std::move(status));
  uint64_t sn, period, expiry, now;
  if (rows.size() != 1 || rows[0].size() != 5 || !rows[0][0] || !rows[0][1] || !rows[0][2] || !rows[0][3] ||
      !kytestore::SystemUtil::ParseUnsigned(*rows[0][1], sn) ||
      !kytestore::SystemUtil::ParseUnsigned(*rows[0][2], period) ||
      !kytestore::SystemUtil::ParseUnsigned(*rows[0][3], expiry))
    return {Code::kCorruption, "invalid stored control service lease"};
  status = ReadClock(*db, now);
  if (!status.ok()) return status;
  if (rows[0][0] == m.instance_id) {
    if (sn > m.heartbeat_sn || (sn == m.heartbeat_sn && (period != m.interval_seconds || rows[0][4] != m.dashboard)))
      return {Code::kConflict, "stale control service heartbeat"};
    if (sn == m.heartbeat_sn)
      return expiry >= now ? Result{} : Result{Code::kNotFound, "control service lease expired"};
  } else if (expiry >= now)
    return {Code::kBusy, "another control service instance holds this endpoint"};
  status = db->Write(renew.For(*db), {m.instance_id, m.heartbeat_sn, m.interval_seconds,
                                      now + LeasePolicy::LeaseMicros(m.interval_seconds), m.dashboard, cluster_id_,
                                      std::string(role), m.endpoint.ip, port});
  if (status.ok()) status = db->CheckAuthority();
  if (status.ok()) status = db->Commit();
  return StorageStatus(std::move(status));
}

Result SqlCoordinatorStore::ListMeta(const ChunkServerEndpoint& after, uint64_t limit,
                                     std::vector<ChunkServerEndpoint>& out) const {
  std::unique_ptr<SqlSession> db;
  auto result = pool_.Acquire(db);
  if (!result.ok()) return StorageStatus(std::move(result));
  // Include an authority row even for an empty directory. The binary IP collation matches the wire cursor.
  static const SqlStatement sql([](const SqlDialect& d) {
    return "SELECT " + d.Authority() +
           ",m.ip,m.port FROM (SELECT 1) p LEFT JOIN (SELECT ip,port FROM rs_services WHERE cluster_id=? AND role='ms' "
           "AND (ip>? "
           "OR (ip=? AND port>?)) AND expires_us>=" +
           d.Clock() + " ORDER BY ip,port LIMIT ?) m ON TRUE ORDER BY m.ip,m.port";
  });
  SqlRows rows;
  result = db->Query(sql.For(*db), {cluster_id_, after.ip, after.ip, uint64_t(after.port), limit}, rows);
  if (!result.ok()) return StorageStatus(std::move(result));
  if (auto role = db->CheckAuthority(rows); !role.ok()) return StorageStatus(std::move(role));
  std::vector<ChunkServerEndpoint> endpoints;
  for (const auto& row : rows) {
    if (row.size() != 3) return {Code::kCorruption, "invalid MetaServer directory record"};
    if (!row[1]) {
      if (rows.size() != 1 || row[2]) return {Code::kCorruption, "incomplete MetaServer directory page"};
      break;
    }
    uint64_t port;
    if (!row[2] || !kytestore::SystemUtil::ParseUnsigned(*row[2], port) || port > UINT16_MAX)
      return {Code::kCorruption, "invalid stored MetaServer port"};
    ChunkServerEndpoint endpoint{*row[1], static_cast<uint16_t>(port)};
    if (!MembershipPolicy::ValidEndpoint(endpoint)) return {Code::kCorruption, "invalid stored MetaServer address"};
    endpoints.push_back(std::move(endpoint));
  }
  out = std::move(endpoints);
  return {};
}
}  // namespace kyte::coordinator
