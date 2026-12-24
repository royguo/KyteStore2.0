#include "catalog_tasks.h"

#include "common/system_util.h"
#include "metaserver/record_format.h"

namespace kyte::meta::sql {
using metastore::Result;
using metastore::SqlColumn;
using metastore::SqlIndex;
using metastore::SqlParam;
using metastore::SqlRows;
using metastore::SqlSession;
using metastore::SqlTable;

bool CatalogTasks::Owns(Table table) {
  return table == Table::SessionExpiry || table == Table::Reclaim || table == Table::PendingTrim ||
         table == Table::Detached || table == Table::GcDue;
}

std::span<const SqlTable> CatalogTasks::Tables() {
  static constexpr SqlColumn maintenance_cols[] = {
      {"cluster_id", "bigint unsigned"}, {"action", "tinyint unsigned"},         {"owner_id", "bigint unsigned"},
      {"subject_id", "bigint unsigned"}, {"available_at_us", "bigint unsigned"}, {"progress", "bigint unsigned"}};
  static constexpr SqlIndex maintenance_indexes[] = {
      {"PRIMARY", "cluster_id,action,owner_id,subject_id", true},
      {"due", "cluster_id,action,available_at_us,owner_id,subject_id", false}};
  static constexpr SqlColumn gc_cols[] = {{"cluster_id", "bigint unsigned"},
                                          {"object_kind", "tinyint unsigned"},
                                          {"object_id", "bigint unsigned"},
                                          {"available_at_us", "bigint unsigned"},
                                          {"progress", "bigint unsigned"}};
  static constexpr SqlIndex gc_indexes[] = {{"PRIMARY", "cluster_id,object_kind,object_id", true},
                                            {"due", "cluster_id,available_at_us,object_id,object_kind", false}};
  static constexpr SqlTable tables[] = {{"ms_task_catalog_maintenance", {}, maintenance_cols, maintenance_indexes},
                                        {"ms_task_gc", {}, gc_cols, gc_indexes}};
  return tables;
}

struct CatalogTaskKey {
  uint64_t action;   // Stable catalog Table tag or GC object kind.
  uint64_t owner;    // Session, Blob, or original GC object ID in this cluster.
  uint64_t subject;  // Original Group for detached work. Zero for all other tasks.
  uint64_t due;      // Metastore time in microseconds. Immediate reclaim work uses zero.

  static CatalogTaskKey From(const StoreKey& key) {
    switch (key.table) {
      case Table::GcDue: {
        if (!key.index || key.name.size() != 1) RecordFormat::Invalid();
        const Table kind = Table(static_cast<uint8_t>(key.name.front()));
        if (kind != Table::Session && kind != Table::Group && kind != Table::Blob) RecordFormat::Invalid();
        return {uint64_t(kind), key.index, 0, key.owner};
      }
      case Table::SessionExpiry:
        if (!key.index || !key.name.empty()) RecordFormat::Invalid();
        return {uint64_t(key.table), key.index, 0, key.owner};
      case Table::Detached:
        if (!key.index) RecordFormat::Invalid();
        [[fallthrough]];
      case Table::PendingTrim:
      case Table::Reclaim:
        if (!key.owner || !key.name.empty() || (key.table == Table::Reclaim && key.index)) RecordFormat::Invalid();
        return {uint64_t(key.table), key.owner, key.index, 0};
      default:
        RecordFormat::Invalid();
    }
  }
};

static constexpr std::string_view kMaintenanceMatch =
    " FROM ms_task_catalog_maintenance WHERE cluster_id=? AND action=? AND owner_id=? AND subject_id=? "
    "AND available_at_us=?";
static constexpr std::string_view kGcMatch =
    " FROM ms_task_gc WHERE cluster_id=? AND object_kind=? AND object_id=? AND available_at_us=?";
static constexpr std::string_view kMaintenanceInsert =
    "INSERT INTO ms_task_catalog_maintenance(cluster_id,action,owner_id,subject_id,available_at_us,progress) VALUES";
static constexpr std::string_view kGcInsert =
    "INSERT INTO ms_task_gc(cluster_id,object_kind,object_id,"
    "available_at_us,progress) VALUES";
static uint64_t Scalar(const std::optional<std::string>& text) {
  uint64_t n;
  if (!text || !kytestore::SystemUtil::ParseUnsigned(*text, n)) RecordFormat::Invalid();
  return n;
}

Result CatalogTasks::Find(SqlSession& db, uint64_t cluster_id, const StoreKey& key, std::string_view lock,
                          std::optional<StoreRow>& out) {
  out.reset();
  const auto k = CatalogTaskKey::From(key);
  const bool gc = key.table == Table::GcDue;
  std::string sql = "SELECT progress";
  sql.append(gc ? kGcMatch : kMaintenanceMatch).append(lock);
  SqlRows rows;
  auto s = gc ? db.Query(sql, {cluster_id, k.action, k.owner, k.due}, rows)
              : db.Query(sql, {cluster_id, k.action, k.owner, k.subject, k.due}, rows);
  if (!s.ok() || rows.empty()) return s;
  if (rows.size() != 1 || rows.front().size() != 1) RecordFormat::Invalid();
  out = Scalar(rows.front().front());
  return {};
}

Result CatalogTasks::Range(SqlSession& db, uint64_t cluster_id, const StoreKey& first, const StoreKey& last,
                           size_t limit, bool reverse, std::string_view lock, StorePage& out) {
  out.clear();
  if (first.table != last.table || !Owns(first.table)) RecordFormat::Invalid();
  if (!limit || last < first) return {};
  const bool gc = first.table == Table::GcDue;
  const bool expiry = first.table == Table::SessionExpiry;
  std::string query;
  std::vector<SqlParam> p{cluster_id};
  if (gc) {
    // StoreKey orders equal deadlines by object ID and then the one-byte kind. The zero kind represents
    // an empty suffix in a range boundary. Every stored object has a nonzero kind.
    const auto kind_bound = [](const std::string& name) -> uint64_t {
      if (name.size() > 1) RecordFormat::Invalid();
      return name.empty() ? 0 : uint8_t(name.front());
    };
    query =
        "SELECT available_at_us,object_id,object_kind,progress FROM ms_task_gc WHERE cluster_id=? AND "
        "(available_at_us,object_id,object_kind) BETWEEN (?,?,?) AND (?,?,?) ORDER BY ";
    p.insert(p.end(),
             {first.owner, first.index, kind_bound(first.name), last.owner, last.index, kind_bound(last.name)});
    query += reverse ? "available_at_us DESC,object_id DESC,object_kind DESC" : "available_at_us,object_id,object_kind";
  } else {
    if (!first.name.empty() || !last.name.empty()) RecordFormat::Invalid();
    query = expiry ? "SELECT available_at_us,owner_id,progress FROM ms_task_catalog_maintenance WHERE cluster_id=? "
                     "AND action=? AND (available_at_us,owner_id) BETWEEN (?,?) AND (?,?) ORDER BY "
                   : "SELECT owner_id,subject_id,progress FROM ms_task_catalog_maintenance WHERE cluster_id=? "
                     "AND action=? AND (owner_id,subject_id) BETWEEN (?,?) AND (?,?) ORDER BY ";
    p.insert(p.end(), {uint64_t(first.table), first.owner, first.index, last.owner, last.index});
    if (expiry)
      query += reverse ? "available_at_us DESC,owner_id DESC" : "available_at_us,owner_id";
    else
      query += reverse ? "owner_id DESC,subject_id DESC" : "owner_id,subject_id";
  }
  query.append(" LIMIT ?").append(lock);
  p.emplace_back(uint64_t(limit));
  SqlRows rows;
  auto s = db.QueryBound(query, p, rows);
  if (!s.ok()) return s;
  out.reserve(rows.size());
  for (const auto& row : rows) {
    if (row.size() != (gc ? 4 : 3)) RecordFormat::Invalid();
    StoreKey key{first.table, Scalar(row[0]), Scalar(row[1])};
    if (gc) {
      auto kind = Scalar(row[2]);
      if (kind > UINT8_MAX) RecordFormat::Invalid();
      key.name.push_back(static_cast<char>(kind));
    }
    CatalogTaskKey::From(key);
    out.emplace_back(std::move(key), Scalar(row.back()));
  }
  return {};
}

Result CatalogTasks::Write(SqlSession& db, uint64_t cluster_id, const StoreKey& key, const StoreRow& row, bool replace,
                           uint64_t& affected) {
  const auto k = CatalogTaskKey::From(key);
  const auto* progress = std::get_if<uint64_t>(&row);
  if (!progress || (key.table == Table::Detached && *progress != k.subject)) RecordFormat::Invalid();
  if (key.table == Table::GcDue) {
    // Discovery can be replayed after collection deferred this object. Wake it early and preserve its
    // cursor. Only Reschedule, under the candidate lock, is allowed to advance a collector's progress.
    static const std::string prefix =
        std::string(kGcInsert) + "(?,?,?,?,?) ON CONFLICT(cluster_id,object_kind,object_id)";
    static const std::string schedule = prefix +
                                        " DO UPDATE SET available_at_us=LEAST(ms_task_gc.available_at_us,"
                                        "excluded.available_at_us)";
    static const std::string insert = prefix + " DO NOTHING";
    return db.Write(replace ? schedule : insert, {cluster_id, k.action, k.owner, k.due, *progress}, &affected);
  }
  static const std::string prefix =
      std::string(kMaintenanceInsert) + "(?,?,?,?,?,?) ON CONFLICT(cluster_id,action,owner_id,subject_id)";
  static const std::string schedule = prefix +
                                      " DO UPDATE SET progress=excluded.progress,"
                                      "available_at_us=excluded.available_at_us";
  static const std::string reclaim = prefix +
                                     " DO UPDATE SET progress=GREATEST(ms_task_catalog_maintenance.progress,"
                                     "excluded.progress)";
  static const std::string insert = prefix + " DO NOTHING";
  const auto& query = !replace ? insert : key.table == Table::Reclaim ? reclaim : schedule;
  return db.Write(query, {cluster_id, k.action, k.owner, k.subject, k.due, *progress}, &affected);
}

Result CatalogTasks::InsertNew(SqlSession& db, uint64_t cluster_id, std::span<const StorePage::value_type> rows,
                               uint64_t& affected) {
  affected = 0;
  // The normal caller detaches a page of Groups. Bind the whole page as one insert in its catalog transaction.
  for (bool gc : {false, true}) {
    std::string query(gc ? kGcInsert : kMaintenanceInsert);
    std::vector<SqlParam> params;
    for (const auto& [key, row] : rows) {
      if ((key.table == Table::GcDue) != gc) continue;
      const auto k = CatalogTaskKey::From(key);
      const auto* progress = std::get_if<uint64_t>(&row);
      if (!progress || (key.table == Table::Detached && *progress != k.subject)) RecordFormat::Invalid();
      if (!params.empty()) query += ',';
      query += gc ? "(?,?,?,?,?)" : "(?,?,?,?,?,?)";
      params.insert(params.end(), {cluster_id, k.action, k.owner});
      if (!gc) params.emplace_back(k.subject);
      params.insert(params.end(), {k.due, *progress});
    }
    if (!params.empty()) {
      uint64_t n = 0;
      auto s = db.WriteBound(query, params, &n);
      if (!s.ok()) return s;
      affected += n;
    }
  }
  return {};
}

Result CatalogTasks::Remove(SqlSession& db, uint64_t cluster_id, const StoreKey& key, uint64_t& affected) {
  const auto k = CatalogTaskKey::From(key);
  static const std::string gc = "DELETE" + std::string(kGcMatch);
  static const std::string catalog = "DELETE" + std::string(kMaintenanceMatch);
  if (key.table == Table::GcDue) return db.Write(gc, {cluster_id, k.action, k.owner, k.due}, &affected);
  return db.Write(catalog, {cluster_id, k.action, k.owner, k.subject, k.due}, &affected);
}

Result CatalogTasks::Reschedule(SqlSession& db, uint64_t cluster_id, const StoreKey& old_key, const StoreKey& new_key,
                                uint64_t progress, uint64_t& affected) {
  const auto k = CatalogTaskKey::From(old_key);
  if (old_key.table != new_key.table || old_key.index != new_key.index || old_key.name != new_key.name)
    RecordFormat::Invalid();
  if (old_key.table == Table::GcDue)
    return db.Write(
        "UPDATE ms_task_gc SET available_at_us=?,progress=? WHERE cluster_id=? AND object_kind=? "
        "AND object_id=? AND available_at_us=?",
        {new_key.owner, progress, cluster_id, k.action, k.owner, k.due}, &affected);
  if (old_key.table != Table::SessionExpiry) RecordFormat::Invalid();
  return db.Write(
      "UPDATE ms_task_catalog_maintenance SET available_at_us=?,progress=? WHERE cluster_id=? AND "
      "action=? AND owner_id=? AND subject_id=? AND available_at_us=?",
      {new_key.owner, progress, cluster_id, k.action, k.owner, k.subject, k.due}, &affected);
}
}  // namespace kyte::meta::sql
