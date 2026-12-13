#pragma once

#include <cstdint>
#include <functional>
#include <span>
#include <string_view>

#include "client/result.h"

namespace kyte::metastore {
using kytestore::client::Code;
using kytestore::client::Result;

// Each version verifies the complete physical contract at that version.
// Apply steps must also succeed after a partially completed previous attempt.
struct SchemaStep {
  std::function<Result()> apply;   // Apply the migration step.
  std::function<Result()> verify;  // Verify the resulting schema before advancing the version.
};
struct SchemaPlan {
  std::string_view component;         // Stable key for the schema version and migration lock.
  std::span<const SchemaStep> steps;  // Initial schema followed by its supported revisions, in order.
  uint32_t first_version = 1;         // Version installed on an empty store. Older published versions are rejected.
  std::string_view display_name = component;  // Operator-facing name for diagnostics, independent of the stored key.
};

class SchemaBackend {
 public:
  virtual ~SchemaBackend() = default;
  virtual Result Lock(std::string_view component) = 0;
  virtual Result Unlock() = 0;
  virtual Result Version(std::string_view component, uint32_t& version) = 0;
  virtual Result Publish(std::string_view component, uint32_t previous, uint32_t next) = 0;
};

class SchemaManager {
 public:
  static Result Check(SchemaBackend&, const SchemaPlan&);
  static Result Apply(SchemaBackend&, const SchemaPlan&);

 private:
  static Result Run(SchemaBackend&, const SchemaPlan&, bool migrate);
};
}  // namespace kyte::metastore
