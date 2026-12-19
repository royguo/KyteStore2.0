#pragma once
#include "kytestore/config/registry.h"
#include "kytestore/cpp/blob_types.h"
#include "kytestore_rocksdb/database.h"

namespace kytestore_rocksdb {
// Report only plugin-owned fields. Upstream owns the remaining RocksDB options.
inline std::string ConfigJson(const OpenOptions& o, uint64_t manifest_roll_bytes) {
  const OpenOptions defaults;
  kytestore::config::Registry r;
  r.Observe("coordinator-endpoints", o.connection.endpoints, defaults.connection.endpoints, "discovery",
            "Coordinator seed addresses.")
      .Required();
  r.Observe("directory", o.connection.directory, defaults.connection.directory, "database",
            "Shared database directory.")
      .Required();
  r.Observe("namespace-id", o.connection.namespace_id, defaults.connection.namespace_id, "database",
            "Business namespace.")
      .Effective([&] { return std::to_string(kytestore::ResolveNamespaceId(o.connection.namespace_id)); },
                 "default namespace");
  r.Observe("namespace-name", o.connection.namespace_name, defaults.connection.namespace_name, "database",
            "Expected name when provided.");
  r.Observe("replicas", o.connection.replicas, defaults.connection.replicas, "storage", "Copies for new Blobs.");
  r.Observe("mode", std::string(o.mode == Mode::Primary ? "primary" : "secondary"), std::string("secondary"),
            "database", "Single writer or independent read-only secondary.");
  r.Observe("log-directory", o.log_directory, defaults.log_directory, "database",
            "Private local RocksDB log directory.")
      .Required();
  r.Observe("create-if-missing", o.create_if_missing, defaults.create_if_missing, "database",
            "Allow primary to create a database.");
  r.Observe("stable-writes", o.stable_writes, defaults.stable_writes, "storage",
            "Acknowledge durable writes, required for primary.");
  r.Observe("manifest-roll-bytes", o.manifest_roll_bytes, defaults.manifest_roll_bytes, "storage",
            "Size threshold to roll MANIFEST.")
      .Default("auto")
      .Effective([manifest_roll_bytes] { return std::to_string(manifest_roll_bytes); }, "RocksDB default")
      .Unit("bytes");
  return kytestore::config::Json(r.Rows());
}
}  // namespace kytestore_rocksdb
