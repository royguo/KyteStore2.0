#include <algorithm>
#include <charconv>

#include "metastore/sql.h"
#include "postgres/schema.h"

namespace kyte::metastore {
static constexpr SqlColumn version_columns[] = {{"component", "varbinary(64)"}, {"version", "int unsigned"}};
static constexpr SqlIndex version_indexes[] = {{"PRIMARY", "component", true}};
static constexpr SqlTable version_table{
    "kyte_schema_versions",
    "CREATE TABLE IF NOT EXISTS kyte_schema_versions(component VARBINARY(64) NOT NULL PRIMARY KEY,"
    "version INT UNSIGNED NOT NULL) ENGINE=InnoDB",
    version_columns, version_indexes};

SqlSchemaBackend::~SqlSchemaBackend() {
  if (!lock_.empty()) session_.Discard();
}
Result SqlSchemaBackend::VerifyTable(const SqlTable& table) {
  if (session_.Postgres()) return PgSchema::Verify(session_, table);
  SqlRows rows;
  auto result =
      session_.Query("SELECT ENGINE FROM information_schema.tables WHERE table_schema=DATABASE() AND table_name=?",
                     {table.name}, rows);
  if (!result.ok()) return result;
  const auto mismatch = [&](std::string_view part) {
    return Result{Code::kConflict,
                  "incompatible MySQL table " + std::string(table.name) + " (" + std::string(part) + ")"};
  };
  if (rows.size() != 1 || rows.front().size() != 1 || rows.front()[0] != "InnoDB")
    return mismatch("engine or missing table");
  result = session_.Query(
      "SELECT column_name,column_type,is_nullable,extra FROM information_schema.columns "
      "WHERE table_schema=DATABASE() AND table_name=? ORDER BY ordinal_position",
      {table.name}, rows);
  if (!result.ok()) return result;
  if (rows.size() != table.columns.size()) return mismatch("column count");
  for (size_t i = 0; i < rows.size(); ++i) {
    auto& c = table.columns[i];
    if (rows[i].size() != 4 || rows[i][0] != c.name || rows[i][1] != c.type ||
        rows[i][2] != (c.nullable ? "YES" : "NO") || rows[i][3] != c.extra)
      return mismatch(c.name);
  }
  result = session_.Query(
      "SELECT index_name,non_unique,GROUP_CONCAT(column_name ORDER BY seq_in_index),"
      "SUM(sub_part IS NOT NULL OR is_visible<>'YES' OR expression IS NOT NULL) "
      "FROM information_schema.statistics WHERE table_schema=DATABASE() AND table_name=? "
      "GROUP BY index_name,non_unique",
      {table.name}, rows);
  if (!result.ok()) return result;
  if (rows.size() != table.indexes.size()) return mismatch("index count");
  for (const auto& idx : table.indexes) {
    if (std::none_of(rows.begin(), rows.end(), [&](const auto& r) {
          return r.size() == 4 && r[0] == idx.name && r[1] == (idx.unique ? "0" : "1") && r[2] == idx.columns &&
                 r[3] == "0";
        }))
      return mismatch(idx.name);
  }
  return {};
}
Result SqlSchemaBackend::EnsureTable(const SqlTable& table) {
  if (session_.Postgres()) return PgSchema::Ensure(session_, table);
  auto result = session_.Admin(table.create_sql);
  return result.ok() ? VerifyTable(table) : result;
}
Result SqlSchemaBackend::Lock(std::string_view component) {
  if (session_.InTransaction()) return {Code::kConflict, "schema migration requires a separate SQL lease"};
  if (!lock_.empty()) return {Code::kConflict, "schema connection already owns a lock"};
  SqlRows rows;
  std::string name(component);
  Result result;
  if (session_.Postgres()) {
    // Coordinator and MS share this lock while publishing into the same version table.
    result = session_.Query("SELECT pg_try_advisory_lock(hashtextextended('kytestore:public:schema',0))", {}, rows);
  } else {
    result = session_.Query("SELECT SHA2(CONCAT(DATABASE(),CHAR(0),?),256)", {component}, rows);
    if (!result.ok()) return result;
    if (rows.size() != 1 || rows[0].size() != 1 || !rows[0][0] || rows[0][0]->empty())
      return {Code::kProtocolError, "invalid schema lock name"};
    name = *rows[0][0];
    result = session_.Query("SELECT GET_LOCK(?,0)", {std::string_view(name)}, rows);
  }
  if (result.ok()) {
    if (rows.size() != 1 || rows[0].size() != 1 || (rows[0][0] != "1" && rows[0][0] != "0"))
      result = {Code::kProtocolError, "invalid schema lock acknowledgement"};
    else if (rows[0][0] == "0")
      return {Code::kBusy, "schema migration already in progress"};
  }
  if (!result.ok()) {
    session_.Discard();
    return result;
  }
  lock_ = std::move(name);
  return {};
}
Result SqlSchemaBackend::Unlock() {
  if (lock_.empty()) return {Code::kConflict, "schema connection has no lock"};
  SqlRows rows;
  auto result =
      session_.Postgres()
          ? session_.Query("SELECT pg_advisory_unlock(hashtextextended('kytestore:public:schema',0))", {}, rows)
          : session_.Query("SELECT RELEASE_LOCK(?)", {std::string_view(lock_)}, rows);
  lock_.clear();
  if (result.ok() && (rows.size() != 1 || rows[0].size() != 1 || rows[0][0] != "1"))
    result = {Code::kConflict, "schema migration lock lost"};
  if (!result.ok()) session_.Discard();
  return result;
}
Result SqlSchemaBackend::Version(std::string_view component, uint32_t& version) {
  SqlRows rows;
  auto result = session_.Query("SELECT version FROM kyte_schema_versions WHERE component=?", {component}, rows);
  if (result.code == Code::kNotFound) {
    version = 0;
    return {};
  }
  if (!result.ok()) return result;
  result = VerifyTable(version_table);
  if (!result.ok()) return result;
  version = 0;
  if (rows.empty()) return {};
  if (rows.size() != 1 || rows[0].size() != 1) return {Code::kCorruption, "invalid stored schema version"};
  const auto& text = rows[0][0];
  if (text) {
    auto [end, ec] = std::from_chars(text->data(), text->data() + text->size(), version);
    if (ec == std::errc{} && end == text->data() + text->size() && version) return {};
  }
  return {Code::kCorruption, "invalid stored schema version"};
}
Result SqlSchemaBackend::Publish(std::string_view component, uint32_t previous, uint32_t next) {
  if (!next || (previous && (previous >= next || next - previous != 1)))
    return {Code::kInvalidArgument, "invalid schema version change"};
  if (session_.InTransaction()) return {Code::kConflict, "schema publication requires a separate SQL lease"};
  if (lock_.empty()) return {Code::kConflict, "schema publication requires the migration lock"};
  uint64_t changed = 0;
  Result result;
  if (previous == 0) {
    result = EnsureTable(version_table);
    if (result.ok())
      result = session_.Write("INSERT INTO kyte_schema_versions(component,version) VALUES (?,?)",
                              {component, uint64_t(next)}, &changed);
  } else {
    result = session_.Write("UPDATE kyte_schema_versions SET version=? WHERE component=? AND version=?",
                            {uint64_t(next), component, uint64_t(previous)}, &changed);
  }
  if (result.ok() && changed != 1) return {Code::kConflict, "schema version changed during migration"};
  return result;
}
}  // namespace kyte::metastore
