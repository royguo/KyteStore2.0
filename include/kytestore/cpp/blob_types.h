#pragma once

#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

#include "kytestore/c/blob.h"

namespace kytestore {
using BlobId = kytestore_blob_id_t;
using BlobRange = kytestore_blob_range_t;

enum class RenameMode : uint32_t {
  NoReplace = KYTESTORE_BLOB_RENAME_NO_REPLACE,             // An occupied, distinct destination returns AlreadyExists.
  ReplaceExisting = KYTESTORE_BLOB_RENAME_REPLACE_EXISTING  // Atomically publish over the destination binding.
};

inline constexpr uint64_t kMaxBlobSequence = (uint64_t{1} << KYTESTORE_BLOB_SEQUENCE_BITS) - 1;
inline constexpr uint16_t ResolveNamespaceId(uint16_t id) { return id ? id : KYTESTORE_DEFAULT_NAMESPACE_ID; }

struct BlobNamespace {
  uint16_t id = 0;            // Permanent business namespace identifier within the physical cluster.
  std::string name;           // Unique, byte-exact display identifier.
  std::string description;    // Optional user-supplied text.
  bool soft_deleted = false;  // Administrative marker. Late creates may still use this ID.
};
struct NamespaceUsage {
  uint64_t logical_bytes = 0;   // Estimated retained bytes counted once per Blob, independent of aliases and replicas.
  uint64_t physical_bytes = 0;  // Estimated occupied storage bytes including replicas, parity and allocation overhead.
};
struct NamespacePage {
  std::vector<BlobNamespace> entries;  // All registry states, ordered by ID.
  bool has_more = false;               // Resume strictly after the last entry's ID.
};

struct BlobCreateOptions {
  static constexpr uint64_t kMaxCapacityBytes = KYTESTORE_BLOB_MAX_CAPACITY_BYTES;
  uint64_t capacity_bytes = 0;                      // Maximum retained logical bytes, from one byte through 128 GiB.
  ReplicaType replica_type = ReplicaType::Replica;  // Protection scheme selected at creation.
  std::string_view blob_name{};                     // Required and borrowed for the duration of CreateBlob.
  EcLayout ec{};                                    // Zero selects the default 8+3 layout with 64 KiB packets.
  uint16_t replica_count = 0;             // Replica: 1..64, or zero for the default of three. EC requires zero.
  uint64_t expected_blob_size_bytes = 0;  // Anticipated retained bytes. Zero uses a 4 GiB placement horizon.
  uint16_t namespace_id = KYTESTORE_DEFAULT_NAMESPACE_ID;  // Business namespace for the first name and all aliases.
};

struct BlobBinding {
  std::string name;  // One live Blob name binding in byte order, including hard links.
  BlobId id{};       // Stable identity bound to this name in the page snapshot.
};
struct BlobListPage {
  std::vector<BlobBinding> entries;  // At most the requested limit, ordered by name.
  bool has_more = false;             // Continue with the final entry's name as an exclusive cursor.
};

struct BlobNamePage {
  std::vector<std::string> names;  // Owned names in byte order for this page.
  bool has_more = false;           // Another page exists after the last returned name.
};
}  // namespace kytestore
