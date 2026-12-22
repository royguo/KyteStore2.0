#pragma once
#include "storage/segment.h"

namespace kytestore {
class Sdk;
}

namespace neofs::format {
inline constexpr uint16_t kVersion = 9;
inline constexpr uint16_t kReplicas = kDefaultReplication;
// Owners writing KyteTree must reject old stripe journals before acquiring a shard.
inline constexpr uint8_t kSegmentVersion = 22;
inline constexpr size_t kSuperblockBytes = 68;

inline bool ValidRpcMergeFileSizeUpperLimit(uint32_t n) {
  return n >= kMaxFileBytes && n <= kMaxRpcMergeFileSizeUpperLimit;
}
struct Overrides {
  bool shards = false;                          // Explicit count to compare with the superblock.
  bool capacity = false;                        // Explicit segment size in bytes.
  bool segments = false;                        // Explicit per-owner segment limit.
  bool rpc_merge_filesize_upper_limit = false;  // Compare the supplied per-file RPC merge limit at open.
};
FilesystemInfo Describe(const Config& config, SegmentId id);
std::string Encode(const FilesystemInfo& info);
Status Decode(std::string_view bytes, SegmentId id, uint16_t ns, FilesystemInfo& out);
Status Resolve(Config& config, const Overrides& requested, const FilesystemInfo& stored);
Status Read(const kytestore::Sdk& sdk, uint16_t ns, FilesystemInfo& out);
Status Initialize(const kytestore::Sdk& sdk, const Config& config, FilesystemInfo& out);
}  // namespace neofs::format
