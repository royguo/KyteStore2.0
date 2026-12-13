#include <fstream>

#include "coordinator/sql/store.h"
#include "metaserver/sql_store.h"
#include "ut/common/postgres_peer.h"

namespace kytestore::tests::postgres_catalog_contract {
using namespace kyte::metastore;
using postgres_peer::Parameters;
using postgres_peer::Reply;
// A fixed catalog from a freshly initialized PostgreSQL database provides an independent schema contract.
// Mutations below change one server response at a time, without a live database in the hosted UT.
class Catalog {
 public:
  Catalog() {
    std::ifstream in(std::string(KYTE_TEST_SOURCE_DIR) + "/tests/ut/metastore/postgres_catalog.rows");
    assert(in.good());
    for (std::string line; std::getline(in, line);) {
      if (line.empty() || line[0] == '#') continue;
      std::vector<std::string> cells;
      size_t start = 0, end = 0;
      while ((end = line.find('|', start)) != line.npos) {
        cells.emplace_back(line.substr(start, end - start));
        start = end + 1;
      }
      cells.emplace_back(line.substr(start));
      assert(cells.size() == (cells[1] == "C" ? 9 : 8));
      snapshot[{cells[0], cells[1]}].emplace_back(cells.begin() + 2, cells.end());
    }
  }
  enum class Error { None, Occupied, DamagedIndex, VersionShape, Procedure, ScopeShape, WrongCluster, NoScope };
  std::atomic<Error> error{Error::None};
  std::atomic<unsigned> publications{0}, ddl{0};
  Reply Answer(std::string_view q, const Parameters& p) {
    std::lock_guard lock(mutex_);
    if (q == "DISCARD ALL" || q == "COMMIT" || q == "ROLLBACK" || q.starts_with("BEGIN "))
      return {std::string(q.substr(0, q.find(' ')))};
    if (q.starts_with("SELECT CASE")) return {"SELECT 1", {{"primary"}}};
    if (q.find("pg_try_advisory_lock") != q.npos || q.find("pg_advisory_unlock") != q.npos)
      return {"SELECT 1", {{"1"}}};
    if (q.starts_with("SELECT version FROM")) {
      if (error == Error::VersionShape) return {"SELECT 2", {{"4"}, {"4"}}};
      auto it = version.find(*p.at(0));
      return it == version.end() ? Reply{"SELECT 0"} : Reply{"SELECT 1", {{it->second}}};
    }
    if (q.find("pg_index i") != q.npos || q.find("pg_attribute a") != q.npos) {
      auto kind = q.starts_with("SELECT idx.relname") ? "I" : "C";
      const auto& table = *p.at(0);
      auto rows = snapshot.at({table, kind});
      if (error == Error::DamagedIndex && table == "ms_task_gc" && kind == std::string_view("I")) rows[0][4] = "0";
      return {"SELECT " + std::to_string(rows.size()), std::move(rows)};
    }
    if (q.starts_with("CREATE ")) {
      ++ddl;
      return {"CREATE"};
    }
    if (q.starts_with("SELECT 1 WHERE EXISTS")) {
      return error == Error::Occupied ? Reply{"SELECT 1", {{"1"}}} : Reply{"SELECT 0"};
    }
    if (q.find("to_regprocedure") != q.npos) return {"SELECT 1", {{error == Error::Procedure ? "0" : "1"}}};
    if (q.starts_with("INSERT INTO kyte_schema_versions")) {
      assert(p.size() == 2 && version.emplace(*p[0], *p[1]).second);
      ++publications;
      return {"INSERT 0 1"};
    }
    if (q.starts_with("UPDATE kyte_schema_versions SET version=")) {
      assert(p.size() == 3 && version.at(*p[1]) == *p[2]);
      version[*p[1]] = *p[0];
      return {"UPDATE 1"};
    }
    if (q.starts_with("INSERT INTO rs_clusters")) {
      assert((p == Parameters{"42"}));
      return {"INSERT 0 1"};
    }
    if (q.starts_with("SELECT cluster_id FROM rs_clusters")) {
      if (error == Error::NoScope) return {"SELECT 0"};
      if (error == Error::WrongCluster) return {"SELECT 1", {{"71"}}};
      if (error == Error::ScopeShape) return {"SELECT 1", {{"88", "duplicate"}}};
      return {"SELECT 1", {{"42"}}};
    }
    std::fprintf(stderr, "unexpected schema query %.*s\n", int(q.size()), q.data());
    std::abort();
  }

 private:
  std::mutex mutex_;
  std::map<std::pair<std::string, std::string>, SqlRows> snapshot;
  std::map<std::string, std::string> version;
};

void Run() {
  Catalog catalog;
  postgres_peer::Peer peer([&](auto q, const auto& p) { return catalog.Answer(q, p); }, 2);
  kyte::coordinator::SqlCoordinatorStore coordinator(peer.Options(), 42);
  kyte::meta::SqlMetadataStore ms(peer.Options(), 42);
  using Action = kyte::coordinator::CoordinatorStore::SchemaAction;
  assert(ms.CheckSchema().code == KYTESTORE_CONFLICT && coordinator.Schema(Action::Check).code == Code::kConflict);
  kyte::coordinator::SqlCoordinatorStore unconfigured(peer.Options(), 0);
  assert(unconfigured.Schema(Action::Apply).code == Code::kInvalidArgument);
  catalog.error = Catalog::Error::Occupied;
  assert(ms.ApplySchema().code == KYTESTORE_CONFLICT && coordinator.Schema(Action::Apply).code == Code::kConflict &&
         !catalog.publications);
  catalog.error = Catalog::Error::None;
  assert(coordinator.Schema(Action::Apply).ok() && coordinator.cluster_id() == 42 && ms.ApplySchema().ok() &&
         catalog.publications == 2);
  auto ddl = catalog.ddl.load();
  assert(ms.ApplySchema().ok() && coordinator.Schema(Action::Apply).ok() && catalog.publications == 2 &&
         catalog.ddl == ddl);
  catalog.error = Catalog::Error::DamagedIndex;
  assert(ms.CheckSchema().code == KYTESTORE_CONFLICT);
  catalog.error = Catalog::Error::Procedure;
  assert(ms.CheckSchema().code == KYTESTORE_CONFLICT);
  catalog.error = Catalog::Error::VersionShape;
  assert(ms.CheckSchema().code == KYTESTORE_CORRUPTION && coordinator.Schema(Action::Check).code == Code::kCorruption);
  catalog.error = Catalog::Error::NoScope;
  assert(coordinator.Schema(Action::Check).code == Code::kNotFound && coordinator.cluster_id() == 42);
  catalog.error = Catalog::Error::WrongCluster;
  assert(coordinator.Schema(Action::Check).code == Code::kCorruption);
  catalog.error = Catalog::Error::ScopeShape;
  assert(coordinator.Schema(Action::Check).code == Code::kCorruption && coordinator.cluster_id() == 42);
  catalog.error = Catalog::Error::None;
  assert(ms.CheckSchema().ok() && coordinator.Schema(Action::Check).ok() && coordinator.cluster_id() == 42 &&
         catalog.publications == 2);
}
}  // namespace kytestore::tests::postgres_catalog_contract
