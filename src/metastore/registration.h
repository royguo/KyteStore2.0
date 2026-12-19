#pragma once
#include "common/settings.h"
#include "kytestore/config/registry.h"
#include "metastore/options.h"

namespace kyte::metastore {
// Select the driver before accepting driver-specific options. Both control
// services and standalone schema tools must use the same environment prefix.
inline void RegisterOptions(kytestore::config::Registry& r, MetaStoreOptions& db, const config::Settings& settings,
                            bool document_all = false) {
  r.Bind("metastore-backend", db.backend, "metastore", "Metadata provider, fdb, postgres or mysql")
      .Env("KYTE_METASTORE_BACKEND");
  MetaStoreOptions selected;
  if (auto backend = settings.Find("metastore-backend", "KYTE_METASTORE_BACKEND")) selected.backend = *backend;
  std::string env(selected.EnvironmentPrefix());
  if (selected.backend == "fdb" || document_all)
    r.Bind("metastore-cluster-file", db.cluster_file, "metastore", "FoundationDB cluster file")
        .Env("KYTE_FDB_CLUSTER_FILE");
  if (selected.backend != "fdb" || document_all) {
    const auto sql = selected.backend == "fdb" ? std::string("KYTE_PG_") : env;
    r.Bind("metastore-host", db.host, "metastore", "SQL server address").Env(sql + "HOST");
    r.Bind("metastore-database", db.database, "metastore", "Database dedicated to this service").Env(sql + "DATABASE");
    r.Bind("metastore-user", db.user, "metastore", "SQL login name").Env(sql + "USER");
    r.Bind("metastore-password", db.password, "metastore", "SQL login credential").Sensitive().Env(sql + "PASSWORD");
    r.Bind("metastore-tls-ca", db.tls_ca, "metastore", "SQL server CA file").Sensitive().Env(sql + "TLS_CA");
    r.Custom(
         "metastore-port", "metastore", "SQL TCP port selected by driver", [&db] { return std::to_string(db.Port()); },
         [&db](std::string_view v) { return kytestore::config::Parse(v, db.port.emplace()) ? "" : "invalid port"; })
        .Type("integer")
        .Range(1, UINT16_MAX)
        .Env(sql + "PORT")
        .Automatic({"metastore-backend"}, [&db] { return std::to_string(db.Port()); });
    r.Bind("metastore-pool-size", db.pool_size, "metastore", "Maximum pooled SQL connections")
        .Range(1, UINT32_MAX)
        .Env(sql + "POOL_SIZE");
    r.Custom(
         "metastore-pool-wait-ms", "metastore", "Time to wait for a connection slot",
         [&db] { return std::to_string(db.pool_wait.count()); },
         [&db](std::string_view v) {
           uint32_t n;
           if (!kytestore::config::Parse(v, n)) return "invalid timeout";
           db.pool_wait = std::chrono::milliseconds(n);
           return "";
         })
        .Type("integer")
        .Unit("ms")
        .Range(1, UINT32_MAX)
        .Env(sql + "POOL_WAIT_MS");
  }
  r.Bind("metastore-io-timeout-seconds", db.io_timeout_seconds, "metastore", "Storage operation timeout")
      .Unit("s")
      .Range(1, UINT32_MAX)
      .Env(env + "IO_TIMEOUT_SECONDS");
}
}  // namespace kyte::metastore
