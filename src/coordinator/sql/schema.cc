#include "common/system_util.h"
#include "store.h"

namespace kyte::coordinator {
using namespace metastore;
Result SqlCoordinatorStore::Schema(SchemaAction action) {
  if (!cluster_id_) return {Code::kInvalidArgument, "missing physical cluster ID"};
  static constexpr SqlColumn scope{"cluster_id", "bigint unsigned"};
  static constexpr SqlColumn dashboard{"dashboard", "varbinary(54)"};
  static constexpr SqlColumn clusters[] = {scope};
  static constexpr SqlColumn nodes[] = {scope, {"node_id", "binary(16)"}};
  static constexpr SqlColumn disks[] = {scope,
                                        {"disk_id", "binary(16)"},
                                        {"node_id", "binary(16)"},
                                        {"ip", "varbinary(15)", true},
                                        {"port", "smallint unsigned", true},
                                        {"rdma_port", "smallint unsigned", true},
                                        {"session", "bigint unsigned"},
                                        {"renewals", "bigint unsigned"},
                                        {"heartbeat_sn", "bigint unsigned"},
                                        {"period_s", "int unsigned"},
                                        {"expires_us", "bigint unsigned"},
                                        {"accepts_new_groups", "tinyint unsigned"},
                                        {"access_mode", "tinyint unsigned"},
                                        {"access_revision", "bigint unsigned"},
                                        {"access_fence_us", "bigint unsigned"},
                                        dashboard};
  static constexpr SqlColumn attempts[] = {{"session", "bigint unsigned", false, "auto_increment"},
                                           scope,
                                           {"attempt_id", "binary(16)"},
                                           {"disk_id", "binary(16)"}};
  static constexpr SqlColumn metas[] = {scope,
                                        {"role", "varbinary(2)"},
                                        dashboard,
                                        {"ip", "varbinary(15)"},
                                        {"port", "smallint unsigned"},
                                        {"instance_id", "binary(16)"},
                                        {"heartbeat_sn", "bigint unsigned"},
                                        {"period_s", "int unsigned"},
                                        {"expires_us", "bigint unsigned"}};
  static constexpr SqlIndex cluster_keys[] = {{"PRIMARY", "cluster_id", true}};
  static constexpr SqlIndex node_keys[] = {{"PRIMARY", "cluster_id,node_id", true}};
  static constexpr SqlIndex disk_keys[] = {{"PRIMARY", "cluster_id,disk_id", true},
                                           {"by_node", "cluster_id,node_id,disk_id", false},
                                           {"by_access", "cluster_id,access_mode,disk_id", false},
                                           {"by_endpoint", "cluster_id,ip,port", true},
                                           {"by_rdma_endpoint", "cluster_id,ip,rdma_port", true}};
  static constexpr SqlIndex attempt_keys[] = {{"PRIMARY", "session", true},
                                              {"by_attempt", "cluster_id,attempt_id", true}};
  static constexpr SqlIndex meta_keys[] = {{"PRIMARY", "cluster_id,role,ip,port", true}};
  static constexpr SqlTable tables[] = {
      {"rs_clusters", "CREATE TABLE IF NOT EXISTS rs_clusters(cluster_id BIGINT UNSIGNED PRIMARY KEY) ENGINE=InnoDB",
       clusters, cluster_keys},
      {"rs_nodes",
       "CREATE TABLE IF NOT EXISTS rs_nodes(cluster_id BIGINT UNSIGNED NOT NULL,node_id BINARY(16) NOT NULL,"
       "PRIMARY KEY(cluster_id,node_id)) ENGINE=InnoDB",
       nodes, node_keys},
      {"rs_disks",
       "CREATE TABLE IF NOT EXISTS rs_disks(cluster_id BIGINT UNSIGNED NOT NULL,disk_id BINARY(16) NOT NULL,node_id "
       "BINARY(16) NOT NULL,"
       "ip VARBINARY(15),port SMALLINT UNSIGNED,rdma_port SMALLINT UNSIGNED,session BIGINT UNSIGNED NOT NULL,renewals "
       "BIGINT UNSIGNED NOT NULL,"
       "heartbeat_sn BIGINT UNSIGNED NOT NULL,period_s INT UNSIGNED NOT NULL,expires_us BIGINT UNSIGNED NOT NULL,"
       "accepts_new_groups TINYINT UNSIGNED NOT NULL,access_mode TINYINT UNSIGNED NOT NULL,"
       "access_revision BIGINT UNSIGNED NOT NULL,access_fence_us BIGINT UNSIGNED NOT NULL,dashboard VARBINARY(54) NOT "
       "NULL,"
       "PRIMARY KEY(cluster_id,disk_id),INDEX by_access(cluster_id,access_mode,disk_id),INDEX "
       "by_node(cluster_id,node_id,disk_id),UNIQUE KEY "
       "by_endpoint(cluster_id,ip,port),UNIQUE KEY by_rdma_endpoint(cluster_id,ip,rdma_port)) ENGINE=InnoDB",
       disks, disk_keys},
      {"rs_attempts",
       "CREATE TABLE IF NOT EXISTS rs_attempts(session BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,cluster_id BIGINT "
       "UNSIGNED NOT NULL,"
       "attempt_id BINARY(16) NOT NULL,disk_id BINARY(16) NOT NULL,UNIQUE KEY by_attempt(cluster_id,attempt_id)) "
       "ENGINE=InnoDB",
       attempts, attempt_keys},
      {"rs_services",
       "CREATE TABLE IF NOT EXISTS rs_services(cluster_id BIGINT UNSIGNED NOT NULL,role VARBINARY(2) NOT "
       "NULL,dashboard VARBINARY(54) NOT NULL,ip VARBINARY(15) NOT NULL,"
       "port SMALLINT UNSIGNED NOT NULL,instance_id BINARY(16) NOT NULL,heartbeat_sn BIGINT UNSIGNED NOT NULL,period_s "
       "INT UNSIGNED NOT NULL,"
       "expires_us BIGINT UNSIGNED NOT NULL,PRIMARY KEY(cluster_id,role,ip,port)) ENGINE=InnoDB",
       metas, meta_keys}};
  std::unique_ptr<SqlSession> session;
  auto result = pool_.Acquire(session);
  if (!result.ok()) return result;
  result = session->CheckAuthority();
  if (!result.ok()) return result;
  SqlSchemaBackend backend(*session);
  const auto run = [&](bool apply) -> Result {
    for (const auto& table : tables) {
      auto status = apply ? backend.EnsureTable(table) : backend.VerifyTable(table);
      if (!status.ok()) return status;
    }
    return {};
  };
  const auto initialize = [&]() -> Result {
    auto status = run(true);
    if (!status.ok()) return status;
    // A stopped initializer may leave empty tables. Existing membership cannot be adopted without its format version.
    SqlRows rows;
    status = session->Query(
        "SELECT 1 WHERE EXISTS(SELECT 1 FROM rs_clusters) OR EXISTS(SELECT 1 FROM rs_nodes) OR "
        "EXISTS(SELECT 1 FROM rs_disks) OR EXISTS(SELECT 1 FROM rs_attempts) OR EXISTS(SELECT 1 FROM rs_services)",
        {}, rows);
    if (status.ok() && !rows.empty()) return {Code::kConflict, "unversioned Coordinator catalog contains data"};
    return status;
  };
  static constexpr SqlColumn topology_columns[] = {
      scope, {"record_key", "varbinary(192)"}, {"value_bytes", "mediumblob"}};
  static constexpr SqlIndex topology_keys[] = {{"PRIMARY", "cluster_id,record_key", true}};
  static constexpr SqlTable topology{
      "rs_plugin_topology",
      "CREATE TABLE IF NOT EXISTS rs_plugin_topology(cluster_id BIGINT UNSIGNED NOT NULL,"
      "record_key VARBINARY(192) NOT NULL,"
      "value_bytes MEDIUMBLOB NOT NULL,PRIMARY KEY(cluster_id,record_key)) ENGINE=InnoDB",
      topology_columns, topology_keys};
  const SchemaStep steps[] = {{initialize, [&] { return run(false); }},
                              {[&] { return backend.EnsureTable(topology); },
                               [&] {
                                 auto existing = run(false);
                                 return existing.ok() ? backend.VerifyTable(topology) : existing;
                               }}};
  // This key and the rs_* tables identify the existing catalog across service renames.
  const SchemaPlan plan{"rootserver", steps, 6, "Coordinator"};
  result = action == SchemaAction::Apply ? SchemaManager::Apply(backend, plan) : SchemaManager::Check(backend, plan);
  if (!result.ok()) return result;
  if (action == SchemaAction::Apply) {
    result = session->Begin();
    if (result.ok())
      result = session->Write(session->Postgres()
                                  ? "INSERT INTO rs_clusters(cluster_id) VALUES(?) ON CONFLICT(cluster_id) DO NOTHING"
                                  : "INSERT INTO rs_clusters(cluster_id) VALUES(?) "
                                    "ON DUPLICATE KEY UPDATE cluster_id=rs_clusters.cluster_id",
                              {cluster_id_});
    if (result.ok()) result = session->CheckAuthority();
    if (result.ok()) result = session->Commit();
    if (!result.ok()) return result;
  }
  SqlRows rows;
  result = session->Query("SELECT cluster_id FROM rs_clusters WHERE cluster_id=?", {cluster_id_}, rows);
  if (!result.ok()) return result;
  if (rows.empty()) return {Code::kNotFound, "cluster has not been provisioned with schema apply"};
  uint64_t provisioned;
  if (rows.size() != 1 || rows.front().size() != 1 || !rows.front()[0] ||
      !kytestore::SystemUtil::ParseUnsigned(*rows.front()[0], provisioned) || provisioned != cluster_id_)
    return {Code::kCorruption, "invalid physical cluster ID in registry"};
  return {};
}
}  // namespace kyte::coordinator
