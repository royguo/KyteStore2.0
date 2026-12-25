#pragma once

#include <map>

#include "neofs/sdk/types.h"

namespace neofs::sdk {
// Optional metadata belongs to the inode, including when another name
// references it. Reading a file never writes an access timestamp.
struct InodeAttributes {
  CreationAttributes owner;                      // Missing fields inherit the single-user mount defaults.
  int64_t access_time_ms = kTimeUnavailable;     // Explicit access time in Unix milliseconds.
  int64_t change_time_ms = kTimeUnavailable;     // Last attribute edit in Unix milliseconds.
  int64_t directory_time_ms = kTimeUnavailable;  // Explicit mtime for root or striped directories.
  int64_t time_set_ms = kTimeUnavailable;        // When an explicit timestamp last superseded earlier directory edits.
  uint64_t subdirectories = 0;  // Live directory bindings across the available stripes. Not a stored field.
  std::map<std::string, std::string> extended;  // Binary user.* values, ordered by attribute name.
  bool operator==(const InodeAttributes&) const = default;
};

enum class AttributeOp : uint8_t { kSetFields, kSet, kCreate, kReplace, kRemove };
struct AttributeChange {
  AttributeOp op = AttributeOp::kSetFields;         // A field patch or one conditional extended attribute edit.
  CreationAttributes owner;                         // Only specified fields are updated.
  int64_t access_time_ms = kTimeUnavailable;        // Unix milliseconds or omit.
  int64_t modification_time_ms = kTimeUnavailable;  // Unix milliseconds or omit.
  std::string name;                                 // Full user.* name, empty for a field patch.
  std::string value;                                // Binary payload. Empty on removal.
};
}  // namespace neofs::sdk
