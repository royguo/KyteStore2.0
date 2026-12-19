#pragma once

#include <rocksdb/db.h>

#include <cstdint>
#include <memory>
#include <string>
#include <vector>

namespace kytestore_rocksdb {
enum class Mode { Primary, Secondary };

struct Connection {
  std::string endpoints;         // Comma-separated KyteStore Coordinator RPC seeds.
  std::string directory;         // Logical database directory shared by all clients of this database.
  uint16_t replicas = 3;         // Copies for newly created Blobs, on distinct ChunkServer nodes.
  uint16_t namespace_id = 0;     // Registered business ID. Zero selects the built-in default (1).
  std::string namespace_name{};  // Optional expected name. DB open uses it to register a missing ID.
};

struct OpenOptions {
  Connection connection;           // Shared data and metadata location.
  Mode mode = Mode::Secondary;     // Only one Primary may own the directory.
  std::string log_directory;       // Private local directory for this instance's RocksDB diagnostic log.
  bool create_if_missing = false;  // Permit a Primary to initialize an empty database.
  bool stable_writes = false;  // Primary operator confirms acknowledged data survives power loss on this storage stack.
  uint64_t manifest_roll_bytes = 0;  // Optional MANIFEST rollover size in bytes, zero uses the RocksDB default.
};

// Destroy iterators and other DB-owned resources before calling Close(). Only call db() on an open database.
class Database {
 public:
  static rocksdb::Status Open(const OpenOptions& options, std::unique_ptr<Database>* result);
  ~Database();
  // Call TryCatchUpWithPrimary() on this reference. A failed WAL reader reports an error until
  // MANIFEST replay retires it or the caller reopens the Secondary. Existing iterators retain their view.
  rocksdb::DB& db() const;
  // Local startup settings. Returns an empty string after Close.
  std::string GetConfigJson() const;
  // Aborted leaves the DB open. For other results, stop using db() even if releasing the
  // registration failed. A subsequent Close can retry that release.
  rocksdb::Status Close();

 private:
  struct State;
  explicit Database(std::unique_ptr<State> state);
  std::unique_ptr<State> state_;
};

struct Owner {
  std::string name;  // Primary, a Secondary session, or offline maintenance within this database.
  std::string id;    // Exact KyteStore Blob ID of this registration, required for crash recovery.
};

// Retired files are reclaimable once all database instances have closed.
rocksdb::Status CollectRetired(const Connection& connection);
// Inspect ownership before external fencing. ReleaseFencedOwner requires the original process to be stopped or
// isolated.
rocksdb::Status ListOwners(const Connection& connection, std::vector<Owner>* owners);
rocksdb::Status ReleaseFencedOwner(const Connection& connection, const Owner& fenced);
}  // namespace kytestore_rocksdb
