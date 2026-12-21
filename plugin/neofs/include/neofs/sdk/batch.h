#pragma once

#include <functional>
#include <vector>

#include "neofs/sdk/types.h"

namespace neofs::sdk {
// Select how StatMany and whole-file PRead pack owner-local requests. Results always follow the input order.
enum class ReadOrder { kInput, kDirectoryHash };

// Positioned reads are independent. Results include the full file size
// and the returned bytes (possibly short at EOF) in caller order.
struct RangeInput {
  std::string name;     // Single filename relative to the batch directory.
  uint64_t offset = 0;  // Start in bytes from the beginning of the file.
  uint32_t length = 0;  // Requested bytes before EOF truncation.
};

struct FileInput {
  std::string name;    // One component in the batch's parent directory.
  std::string data{};  // Whole file contents, including embedded NULs.
};

struct IngestOptions {
  std::optional<uint32_t> rpc_buffer_bytes = std::nullopt;   // 256 KiB..4 MiB. Omit to use the SDK budget.
  std::optional<uint32_t> max_files_per_rpc = std::nullopt;  // 1..256 files. Omit to use the SDK budget.
};

// A synchronous pull source. Keep the data stable until IngestFiles returns.
// The caller supplies input in order within each file. Uploads can overlap across files.
struct FileSource {
  std::string name;   // One component relative to the batch parent.
  uint64_t size = 0;  // Exact byte count. A zero-size source needs no reader.
  std::function<Status(uint64_t, uint32_t, std::string&)> read;  // Offset, exact requested length and output buffer.
};

struct RenameInput {
  std::string name;    // Source component under the common source parent.
  std::string target;  // Destination component under the common destination parent.
};
struct BatchResult {
  Status status;       // Per-item outcome. A rejected name does not cancel its neighbors.
  Entry entry;         // Set for successful lookups, reads and creates (including ingests).
  std::string data{};  // File bytes for successful PRead and MultiPRead items, including embedded NULs.
};

struct ReadResult {
  Status status;     // Final status of one read, including admission and transport errors.
  std::string data;  // Owned bytes, empty on failure or a successful read at EOF.
};
struct ReadBatchResult {
  Status status;                  // Call status. Check each slot even when this is OK.
  std::vector<BatchResult> rows;  // Owned results in input order. Empty if rejected before dispatch.
};
using StatResult = BatchResult;  // StatMany returns only status and entry. The data field stays empty.
}  // namespace neofs::sdk
