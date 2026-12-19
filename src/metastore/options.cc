#include "metastore/options.h"

#include "common/settings.h"
#include "metastore/registration.h"

namespace kyte::metastore {
bool MetaStoreOptions::DriverAvailable() const noexcept {
#ifdef KYTE_WITH_FDB
  if (backend == "fdb") return true;
#endif
#ifdef KYTE_WITH_POSTGRES
  if (backend == "postgres") return true;
#endif
#ifdef KYTE_WITH_MYSQL
  if (backend == "mysql") return true;
#endif
  return false;
}
std::string_view MetaStoreOptions::EnvironmentPrefix() const noexcept {
  if (backend == "fdb") return "KYTE_FDB_";
  return backend == "mysql" ? "KYTE_MYSQL_" : "KYTE_PG_";
}
Result MetaStoreOptions::Validate() const {
  if (backend == "fdb") {
    if (cluster_file.empty() || cluster_file.find('\0') != std::string::npos || !io_timeout_seconds)
      return {Code::kInvalidArgument, "FDB requires metastore-cluster-file and a positive I/O timeout"};
    return {};
  }
  if (backend != "postgres" && backend != "mysql") return {Code::kUnsupported, "unsupported metastore backend"};
  for (const auto* value : {&host, &database, &user, &password, &tls_ca})
    if (value->find('\0') != std::string::npos) return {Code::kInvalidArgument, "NUL in metastore connection option"};
  if (host.empty() || database.empty() || user.empty() || !Port() || !pool_size || pool_wait.count() <= 0 ||
      !io_timeout_seconds)
    return {Code::kInvalidArgument, "metastore requires an endpoint, database, user, positive pool size and timeouts"};
  return {};
}
Result MetaStoreOptions::FromEnvironment(MetaStoreOptions& out) { return FromSettings({}, out); }
Result MetaStoreOptions::FromSettings(const config::Settings& settings, MetaStoreOptions& out) {
  MetaStoreOptions value;
  kytestore::config::Registry registry;
  RegisterOptions(registry, value, settings);
  auto subset = [](const config::Settings::Values& values) {
    config::Settings::Values out;
    for (const auto& [key, v] : values)
      if (key.starts_with("metastore-")) out.emplace(key, v);
    return out;
  };
  auto error = registry.Resolve(subset(settings.file), subset(settings.flags));
  if (!error.empty()) return {Code::kInvalidArgument, std::move(error)};
  auto result = value.Validate();
  if (result.ok()) out = std::move(value);
  return result;
}
}  // namespace kyte::metastore
