#include "coordinator/sql/store.h"

namespace kyte::coordinator {
using metastore::SqlBytes;
using metastore::SqlRows;
using metastore::SqlSession;
class SqlTopologyRows final : public topology::Rows {
 public:
  SqlTopologyRows(SqlSession& db, uint64_t cluster, std::string prefix)
      : db_(db), cluster_(cluster), prefix_(std::move(prefix)) {}
  std::optional<std::string> Get(std::string_view key) override {
    SqlRows rows;
    auto encoded = prefix_ + std::string(key);
    Require(db_.QueryBytes("SELECT value_bytes FROM rs_plugin_topology WHERE cluster_id=? AND record_key=?",
                           {cluster_, SqlBytes{encoded}}, rows));
    if (rows.empty()) return std::nullopt;
    return Value(rows.front());
  }
  void Put(std::string_view key, std::string_view value) override {
    auto encoded = prefix_ + std::string(key);
    auto query = db_.Postgres() ? "INSERT INTO rs_plugin_topology(cluster_id,record_key,value_bytes) VALUES(?,?,?) "
                                  "ON CONFLICT(cluster_id,record_key) DO UPDATE SET value_bytes=EXCLUDED.value_bytes"
                                : "INSERT INTO rs_plugin_topology(cluster_id,record_key,value_bytes) VALUES(?,?,?) "
                                  "ON DUPLICATE KEY UPDATE value_bytes=VALUES(value_bytes)";
    Require(db_.Write(query, {cluster_, SqlBytes{encoded}, SqlBytes{value}}));
  }
  void Erase(std::string_view key) override {
    auto encoded = prefix_ + std::string(key);
    Require(
        db_.Write("DELETE FROM rs_plugin_topology WHERE cluster_id=? AND record_key=?", {cluster_, SqlBytes{encoded}}));
  }
  Records Scan(std::string_view lower, std::string_view upper, size_t limit) override {
    const auto start = prefix_ + std::string(lower), end = prefix_ + std::string(upper);
    SqlRows rows;
    Require(
        db_.QueryBytes("SELECT record_key,value_bytes FROM rs_plugin_topology WHERE cluster_id=? AND record_key>=? "
                       "AND record_key<? ORDER BY record_key LIMIT " +
                           std::to_string(limit),
                       {cluster_, SqlBytes{start}, SqlBytes{end}}, rows));
    Records result;
    for (auto& row : rows) {
      if (row.size() != 2 || !row[0] || !row[1] || !row[0]->starts_with(prefix_)) throw Result{Code::kCorruption};
      result.emplace_back(row[0]->substr(prefix_.size()), std::move(*row[1]));
    }
    return result;
  }

 private:
  static void Require(Result s) {
    if (!s.ok()) throw s;
  }
  static std::string Value(std::vector<std::optional<std::string>>& row) {
    if (row.size() != 1 || !row[0]) throw Result{Code::kCorruption, "invalid plugin topology value"};
    return std::move(*row[0]);
  }
  SqlSession& db_;      // Transaction owned by the current Coordinator request.
  uint64_t cluster_;    // Physical cluster owning these records.
  std::string prefix_;  // Namespace and group prefix in the primary key.
};
template <class Action>
Result SqlCoordinatorStore::TopologyTransaction(const std::string& prefix, SqlSession::Isolation isolation,
                                                Action action) {
  for (unsigned attempt = 1;; ++attempt) {
    std::unique_ptr<SqlSession> db;
    auto s = pool_.Acquire(db);
    if (s.ok()) s = db->Begin(isolation);
    if (s.ok()) s = db->CheckAuthority();
    if (s.ok()) {
      SqlTopologyRows rows(*db, cluster_id_, prefix);
      try {
        s = action(*db, rows);
        if (!s.ok()) return s;
        s = db->Commit();
      } catch (const Result& error) {
        s = error;
      }
    }
    s = StorageStatus(std::move(s));
    if (attempt >= 4 || s.code != Code::kBusy || s.cause != Code::kConflict) return s;
  }
}
Result SqlCoordinatorStore::PluginTopology(const topology::Request& r, topology::Reply& out) {
  if (r.cluster != cluster_id_) return {Code::kClusterMismatch};
  topology::Reply reply;
  // A list reads one consistent group snapshot and never authorizes a write. Avoid serializable
  // range dependencies on every membership heartbeat. Joins still check overlaps and publish
  // the entire registration in a single serializable transaction.
  auto isolation =
      r.op == topology::Op::List ? SqlSession::Isolation::RepeatableRead : SqlSession::Isolation::Serializable;
  auto s = TopologyTransaction(topology::Directory::Prefix(r), isolation, [&](SqlSession& db, topology::Rows& rows) {
    uint64_t now = 0;
    auto clock = ReadClock(db, now);
    return clock.ok() ? topology::Directory::Apply(rows, now, r, reply) : clock;
  });
  if (s.ok()) out = std::move(reply);
  return s;
}
Result SqlCoordinatorStore::ResourceTopology(const resources::Request& r, resources::Reply& out) {
  if (r.cluster != cluster_id_) return {Code::kClusterMismatch};
  resources::Reply reply;
  auto s = TopologyTransaction(
      resources::Directory::Prefix(r), SqlSession::Isolation::Serializable,
      [&](SqlSession&, topology::Rows& rows) { return resources::Directory::Apply(rows, r, reply); });
  if (!s.ok()) return s;
  out = std::move(reply);
  return out.Outcome();
}
}  // namespace kyte::coordinator
