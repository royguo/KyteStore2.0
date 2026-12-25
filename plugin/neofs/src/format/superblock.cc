#include "format/superblock.h"

#include "codec.h"
#include "index/placement.h"
#include "kytestore/cpp/sdk.h"

namespace neofs::format {
static constexpr uint32_t kMagic = 0x53464f4e;  // NOFS.
static constexpr uint8_t kDirectoryHash = 1;    // Reversed mixed FNV-1a, ties broken by component bytes.
// Older owners reject a nonzero feature mask before opening the journal.
// Existing volumes with a zero mask retain their original inode vocabulary.
static constexpr uint64_t kSymbolicLinks = 1;
static constexpr uint64_t kInodeAttributes = 2;
FilesystemInfo Describe(const Config& c, SegmentId id) {
  return {id.high,
          id.low,
          kVersion,
          c.options.namespace_id,
          c.options.shard_count,
          c.segments,
          c.capacity,
          c.rpc_merge_filesize_upper_limit,
          c.capacity_bytes,
          c.symbolic_links,
          c.inode_attributes};
}
std::string Encode(const FilesystemInfo& info) {
  Encoder e;
  e.U32(kMagic);
  e.U16(info.version);
  e.U8(kSegmentVersion);
  e.U8(kDirectoryHash);
  e.U64((info.symbolic_links ? kSymbolicLinks : 0) | (info.inode_attributes ? kInodeAttributes : 0));
  e.U64(info.cluster_id);
  e.U64(info.filesystem_id);
  e.U64(kRoot);
  e.U16(info.namespace_id);
  e.U16(info.shard_count);
  e.U32(info.segments);
  e.U64(info.segment_bytes);
  e.U32(info.rpc_merge_filesize_upper_limit);
  e.U64(info.capacity_bytes);
  return std::move(e.bytes);
}
Status Decode(std::string_view bytes, SegmentId id, uint16_t ns, FilesystemInfo& out) {
  if (bytes.size() != kSuperblockBytes) return {KYTESTORE_CORRUPTION, "invalid NeoFS superblock length"};
  Decoder d(bytes);
  if (d.U32() != kMagic) return {KYTESTORE_CORRUPTION, "invalid NeoFS superblock signature"};
  FilesystemInfo info;
  info.version = d.U16();
  auto segment_version = d.U8();
  auto hash = d.U8();
  auto features = d.U64();
  info.symbolic_links = features & kSymbolicLinks;
  info.inode_attributes = features & kInodeAttributes;
  if (info.version != kVersion || segment_version != kSegmentVersion || hash != kDirectoryHash ||
      (features & ~(kSymbolicLinks | kInodeAttributes)))
    return {KYTESTORE_UNSUPPORTED, "unsupported NeoFS version, hash algorithm or feature flags"};
  info.cluster_id = d.U64();
  info.filesystem_id = d.U64();
  const auto root = d.U64();
  info.namespace_id = d.U16();
  info.shard_count = d.U16();
  info.segments = d.U32();
  info.segment_bytes = d.U64();
  info.rpc_merge_filesize_upper_limit = d.U32();
  info.capacity_bytes = d.U64();
  if (!d.Done() || !ValidRpcMergeFileSizeUpperLimit(info.rpc_merge_filesize_upper_limit) || !id.low ||
      info.cluster_id != id.high || info.filesystem_id != id.low || root != kRoot || !ns || info.namespace_id != ns ||
      !info.shard_count || !info.segments || info.segments > kMaxSegments || info.segment_bytes < 32768 ||
      info.segment_bytes > kytestore::BlobCreateOptions::kMaxCapacityBytes)
    return {KYTESTORE_CORRUPTION, "NeoFS superblock identity or geometry is invalid"};
  out = info;
  return {};
}
Status Resolve(Config& c, const Overrides& r, const FilesystemInfo& stored) {
  if ((r.rpc_merge_filesize_upper_limit && c.rpc_merge_filesize_upper_limit != stored.rpc_merge_filesize_upper_limit) ||
      c.options.namespace_id != stored.namespace_id || (r.shards && c.options.shard_count != stored.shard_count) ||
      (r.capacity && c.capacity != stored.segment_bytes) || (r.segments && c.segments != stored.segments))
    return {KYTESTORE_CONFLICT, "requested geometry differs from the NeoFS superblock"};
  if (c.shard >= stored.shard_count) return {KYTESTORE_INVALID_ARGUMENT, "shard outside the formatted range"};
  c.options.shard_count = stored.shard_count;
  c.capacity = stored.segment_bytes;
  c.capacity_bytes = stored.capacity_bytes;
  c.symbolic_links = stored.symbolic_links;
  c.inode_attributes = stored.inode_attributes;
  c.segments = stored.segments;
  c.rpc_merge_filesize_upper_limit = stored.rpc_merge_filesize_upper_limit;
  return {};
}
}  // namespace neofs::format
