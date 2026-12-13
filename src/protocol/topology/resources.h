#pragma once
#include <string>
#include <vector>

#include "client/result.h"
#include "kytestore/c/resource_topology.h"

namespace kyte::coordinator::resources {
using kytestore::client::Code;
using kytestore::client::Result;
constexpr size_t kPageSize = 128;
constexpr size_t kMaxChangeBytes = KYTESTORE_RESOURCE_BATCH_MAX * (20 + 2 * KYTESTORE_RESOURCE_NAME_MAX + 3);
constexpr size_t kMaxPageBytes = kPageSize * (20 + KYTESTORE_RESOURCE_NAME_MAX + 4);
bool ValidName(std::string_view, size_t max_bytes = KYTESTORE_RESOURCE_NAME_MAX);
std::string ResourceKey(uint64_t id);
std::string GroupKey(std::string_view group);
struct Change {
  uint64_t resource;  // Resource ID; zero is valid.
  std::string from;   // Expected group, empty when claiming.
  std::string to;     // Target group, empty when releasing.
};
struct Assignment {
  uint64_t resource;  // Resource ID within the map.
  std::string group;  // Single nonempty owner.
};
struct Request {
  uint64_t cluster = 0;   // Physical cluster discovered from Coordinator.
  uint16_t ns = 0;        // Resolved business namespace.
  std::string directory;  // Optional map name, independent of plugin membership.
  uint64_t revision = 0;  // Expected version for mutation or a continuation; zero starts a snapshot.
  std::string after;      // Exclusive row cursor in a version-pinned read; empty for the first page or a mutation.
  std::string id;         // Caller replay key; empty identifies a read.
  std::vector<Change> changes;  // Sorted by resource; empty for reads.
  Result Validate() const;
  std::string EncodeChanges() const;
};
struct Reply {
  uint64_t revision = 0;            // Committed result or snapshot version.
  bool more = false;                // Another read page exists at this revision.
  std::vector<std::string> groups;  // Owner roles on this page, including empty roles.
  std::vector<Assignment> entries;  // This page only, in ascending ID order.
  bool conflict = false;            // Deterministic rejection; persist its receipt before returning CONFLICT.
  size_t Size() const { return groups.size() + entries.size(); }
  std::string Cursor() const;
  Result Outcome() const { return conflict ? Result{Code::kConflict} : Result{}; }
};
}  // namespace kyte::coordinator::resources
