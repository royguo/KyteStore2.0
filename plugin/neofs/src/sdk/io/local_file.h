#pragma once

#include <sys/stat.h>

#include "neofs/sdk/batch.h"

namespace neofs::sdk::internal {
// Borrow caller-owned paths. Planning does not hold a descriptor per input.
struct LocalFile {
  const char* path = nullptr;  // Stable NUL-terminated path until the synchronous call returns.
  std::string_view name;       // Final component, shared with the path.
  struct stat original {};     // Identity and timestamps captured before dispatch.
};
Status InspectLocal(const std::vector<std::string>& paths, std::vector<LocalFile>& files);
inline uint64_t Size(const LocalFile& file) { return file.original.st_size; }
inline bool Readable(const LocalFile& file) { return file.path != nullptr; }
// Read directly into an unsent frame. A changed file invalidates this frame.
Status AppendRange(const LocalFile& file, uint64_t offset, uint32_t count, std::string& frame, std::string& scratch);
}  // namespace neofs::sdk::internal
