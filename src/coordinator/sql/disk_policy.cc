#include "common/log.h"
#include "common/system_util.h"
#include "store.h"

namespace kyte::coordinator {
using kytestore::SystemUtil;
using metastore::SqlDialect;
using metastore::SqlRows;
using metastore::SqlSession;
using metastore::SqlStatement;

CoordinatorHeartbeatReply SqlCoordinatorStore::ManageDisk(const DiskPolicyRequest& r) {
  auto status = MembershipPolicy::Validate(r);
  if (!status.ok()) return {status};
  static const SqlStatement lookup([](const SqlDialect& d) {
    return "SELECT " + d.Hex("node_id") +
           ",ip,access_mode,access_revision,expires_us,access_fence_us FROM rs_disks "
           "WHERE cluster_id=? AND disk_id=" +
           d.Id() + " FOR UPDATE";
  });
  static const SqlStatement update([](const SqlDialect& d) {
    return "UPDATE rs_disks SET access_mode=?,access_revision=?,access_fence_us=? WHERE cluster_id=? AND disk_id=" +
           d.Id();
  });
  std::unique_ptr<SqlSession> db;
  status = pool_.Acquire(db);
  if (status.ok()) status = db->Begin();
  if (status.ok()) status = db->CheckAuthority();
  SqlRows rows;
  if (status.ok()) status = db->Query(lookup.For(*db), {cluster_id_, r.disk_id}, rows);
  if (!status.ok()) return {StorageStatus(std::move(status))};
  if (rows.empty()) return {{Code::kNotFound, "unknown disk ID"}};
  const auto& row = rows.front();
  if (!row[0]) return {{Code::kCorruption, "missing disk owner"}};
  if ((!r.node_id.empty() && row[0] != r.node_id) || (!r.ip.empty() && row[1] != r.ip))
    return {{Code::kConflict, "disk identity does not match the supplied node or IP"}};
  DiskPolicy policy;
  uint64_t expiry, fence, now;
  if (!DecodePolicy(row[2], row[3], policy) || !row[4] || !row[5] || !SystemUtil::ParseUnsigned(*row[4], expiry) ||
      !SystemUtil::ParseUnsigned(*row[5], fence))
    return {{Code::kCorruption, "invalid stored disk policy"}};
  status = ReadClock(*db, now);
  if (!status.ok()) return {status};
  const bool change = r.desired && *r.desired != policy.access;
  if (r.desired && r.expected_revision != policy.revision &&
      (change || !policy.revision || r.expected_revision != policy.revision - 1))
    return {{Code::kConflict, "disk policy revision changed"}};
  if (change) {
    if (policy.revision >= INT64_MAX) return {{Code::kOutOfRange, "disk policy revision exhausted"}};
    policy = {*r.desired, policy.revision + 1};
    // Hold definitive absence until every prior serving lease has expired. Renewals cannot extend this fence.
    fence = policy.access == DiskAccess::Active ? 0 : expiry;
    status = db->Write(update.For(*db), {uint64_t(policy.access), policy.revision, fence, cluster_id_, r.disk_id});
  }
  if (status.ok()) status = db->CheckAuthority();
  if (status.ok()) status = db->Commit();
  if (!status.ok()) return {StorageStatus(std::move(status))};
  if (change)
    LOG(INFO, (kytestore::logging::Fields{0, *row[0], r.disk_id}),
        "event=disk_policy cluster_id=%llu ip=%s access=%s revision=%llu", (unsigned long long)cluster_id_,
        row[1] ? row[1]->c_str() : "-", DiskPolicy::Name(policy.access).data(), (unsigned long long)policy.revision);
  return {{}, 0, fence > now ? fence - now : 0, 0, {}, policy};
}
}  // namespace kyte::coordinator
