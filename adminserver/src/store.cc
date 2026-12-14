#include "store.h"

#include <libpq-fe.h>
#include <poll.h>

#include <stdexcept>

namespace kyte::admin {
using std::runtime_error;
using Steady = std::chrono::steady_clock;
static void WaitFor(PGconn* db, short events, Steady::time_point deadline) {
  pollfd p{PQsocket(db), events, 0};
  while (p.fd >= 0) {
    auto left = std::chrono::duration_cast<Millis>(deadline - Steady::now()).count();
    if (left <= 0) break;
    int rc = poll(&p, 1, static_cast<int>(left));
    if (rc > 0) return;
    if (rc == 0 || errno != EINTR) break;
  }
  throw runtime_error("PostgreSQL timeout");
}
// Never pass libpq's free-form connection errors to a browser or the log.
// A timeout or failed statement discards the entire session before retry.
std::shared_ptr<PGresult> Store::Query(const char* sql, std::initializer_list<const char*> params) try {
  auto deadline = Steady::now() + 5s;
  const char* failed = "check PostgreSQL connectivity, database permissions and settings";
  if (!db_) {
    const char* keys[] = {"dbname", "application_name", nullptr};
    const char* values[] = {uri_.c_str(), "kytestore-admin", nullptr};
    db_.reset(PQconnectStartParams(keys, values, 1), PQfinish);
    if (!db_) throw runtime_error(failed);
    for (;;) {
      auto status = PQconnectPoll(db_.get());
      if (status == PGRES_POLLING_OK) break;
      if (status == PGRES_POLLING_FAILED) throw runtime_error(failed);
      WaitFor(db_.get(), status == PGRES_POLLING_READING ? POLLIN : POLLOUT, deadline);
    }
    if (PQsetnonblocking(db_.get(), 1) != 0) throw runtime_error(failed);
  }
  auto* db = db_.get();
  if (!PQsendQueryParams(db, sql, static_cast<int>(params.size()), nullptr, params.begin(), nullptr, nullptr, 0))
    throw runtime_error(failed);
  for (;;) {
    int rc = PQflush(db);
    if (rc < 0) throw runtime_error(failed);
    if (!rc) break;
    WaitFor(db, POLLOUT, deadline);
  }
  std::shared_ptr<PGresult> result;
  for (;;) {
    while (PQisBusy(db)) {
      WaitFor(db, POLLIN, deadline);
      if (!PQconsumeInput(db)) throw runtime_error(failed);
    }
    auto* row = PQgetResult(db);
    if (!row) break;
    result.reset(row, PQclear);
    if (PQresultStatus(row) != PGRES_TUPLES_OK && PQresultStatus(row) != PGRES_COMMAND_OK) {
      auto* state = PQresultErrorField(row, PG_DIAG_SQLSTATE);
      throw runtime_error(state ? "PostgreSQL " + std::string(state) : failed);
    }
  }
  if (!result) throw runtime_error(failed);
  return result;
} catch (...) {
  db_.reset();
  throw;
}
Catalog Store::Load() {
  Query("BEGIN");
  Query("CREATE SCHEMA IF NOT EXISTS kyte_admin");
  Query(
      "CREATE TABLE IF NOT EXISTS kyte_admin.catalog_v1("
      "singleton boolean PRIMARY KEY CHECK(singleton), cluster_id text NOT NULL, snapshot jsonb NOT NULL)");
  auto row = Query("SELECT cluster_id,snapshot FROM kyte_admin.catalog_v1 WHERE singleton");
  Query("COMMIT");
  if (!PQntuples(row.get())) return {};
  try {
    return Catalog::Restore(PQgetvalue(row.get(), 0, 1), PQgetvalue(row.get(), 0, 0));
  } catch (const std::exception&) {
    throw runtime_error("invalid saved admin inventory");
  }
}
void Store::Save(const Catalog& cat) {
  auto snapshot = cat.Serialize();
  // First discovery binds the singleton. Two consoles racing to initialize
  // one database cannot overwrite each other's cluster identity.
  auto row = Query(
      "INSERT INTO kyte_admin.catalog_v1(singleton,cluster_id,snapshot) VALUES(true,$1,$2::jsonb) "
      "ON CONFLICT(singleton) DO UPDATE SET snapshot=excluded.snapshot WHERE catalog_v1.cluster_id=excluded.cluster_id",
      {cat.cluster.c_str(), snapshot.c_str()});
  if (std::string_view(PQcmdTuples(row.get())) != "1")
    throw runtime_error("admin database is bound to another cluster");
}
}  // namespace kyte::admin
