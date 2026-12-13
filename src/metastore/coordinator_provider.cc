#include "coordinator/store.h"
#include "metastore/provider.h"
#ifdef KYTE_COORDINATOR_SQL
#include "coordinator/sql/store.h"
#endif
#ifdef KYTE_WITH_FDB
#include "metastore/fdb/provider.h"
#endif

namespace kyte::metastore {
Result Provider::Open(const MetaStoreOptions& options, uint64_t cluster,
                      std::unique_ptr<coordinator::CoordinatorStore>& out) {
  if (!cluster) return {Code::kInvalidArgument, "Coordinator requires a nonzero cluster ID"};
  if (auto s = options.Validate(); !s.ok()) return s;
#ifdef KYTE_WITH_FDB
  if (options.backend == "fdb") return fdb::OpenCoordinator(options, cluster, out);
#endif
#ifdef KYTE_COORDINATOR_SQL
  if (options.DriverAvailable()) {
    out = std::make_unique<coordinator::SqlCoordinatorStore>(options, cluster);
    return {};
  }
#endif
  return {Code::kUnsupported, "metastore driver is not built: " + options.backend};
}
}  // namespace kyte::metastore
