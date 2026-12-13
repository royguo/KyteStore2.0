#pragma once
#include "metastore/provider.h"

namespace kyte::metastore::fdb {
Result OpenCoordinator(const MetaStoreOptions&, uint64_t, std::unique_ptr<coordinator::CoordinatorStore>&);
Result OpenCatalog(const MetaStoreOptions&, uint64_t, std::unique_ptr<meta::MetadataStore>&);
}  // namespace kyte::metastore::fdb
