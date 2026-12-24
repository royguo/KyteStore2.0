#pragma once
#include "chunkserver/chunk_recovery.h"
#include "chunkserver/rtc_events.h"

namespace kyte::v2::local {
struct ChunkServerConfig;
class DiskMetadataDirectory;
// The creating Photon owner submits all foreground data IO. Cached handles stay
// pinned until completion. Stop serving and join callers before destroying the store.
class PhotonFileChunkFS final : public ChunkFS {
 public:
  // Native-AIO test fixture with a private identity and objects in the same directory.
  explicit PhotonFileChunkFS(const std::string& directory, HandleCacheOptions options = {},
                             std::string_view node_id = {});
  // The opt-in io_uring store opens its object directory relative to the host's locked disk.
  PhotonFileChunkFS(DiskMetadataDirectory&, const ChunkServerConfig&);
  ~PhotonFileChunkFS() override;
  size_t BatchPages() const override;
  bool DeviceFailure(Code code) const override;
  Result Ready() const;
  const std::string& disk_id() const;
  const std::string& node_id() const;
  // Startup-only recovery of the authoritative chunk_meta_checkpoint/journal list.
  // Unknown files are never resurrected; malformed known chunks become Broken.
  Result Recover(MemoryLocalKV& kv, RecoveryStats& stats) override;
  Result VerifyGarbage(ChunkObjectKey key, bool empty_create) override;
  Result InspectForRecovery(uint64_t, ChunkState&, RecoveryStats&, bool&, ChunkInspection) override;
  Result InspectChunk(uint64_t id, ChunkState&, RecoveryStats&, bool& retryable_io,
                      ChunkInspection mode = ChunkInspection::Recover) override;
  Result Create(ChunkObjectKey id, ChunkCreateProfile options = {}, uint64_t unique_id = 0) override;
  Result SyncData(ChunkObjectKey id) override;
  Result SyncCreated(ChunkObjectKey id) override;
  Result Seal(ChunkObjectKey id, uint64_t length, uint64_t seal_time, uint64_t unique_id) override;
  Result Delete(ChunkObjectKey id) override;
  Result Trim(ChunkObjectKey id, uint64_t offset, uint64_t length) override;
  Result TrimClusters(ChunkObjectKey id, std::span<const DiscardedPages> pages) override;
  Result ReadPage(ChunkObjectKey id, uint64_t index, Page& page, IoTrace* trace = nullptr) override;
  Result ReadPages(ChunkObjectKey id, uint64_t index, std::span<Page> pages, IoTrace* trace = nullptr,
                   IoDeadline deadline = {}) override;
  Result WritePage(ChunkObjectKey id, uint64_t index, const Page& page, IoTrace* trace = nullptr) override;
  Result WritePages(ChunkObjectKey id, uint64_t index, std::span<const Page> pages, IoTrace* trace = nullptr,
                    IoDeadline deadline = {}) override;
  std::optional<uint64_t> PhysicalUsedBytes() const override;
  Result GetDiskAllocation(DiskAllocationSpace& space) const override;
  IoResourceMetrics GetIoResources() const override;
  const std::vector<RtcEvent>& CaptureRtcEvents();

 private:
  Result PunchHoles(ChunkObjectKey id, std::span<const DiscardedPages> pages, bool clusters);
  Result PersistWriteSeqLimit(uint64_t upper) override;
  struct Impl;
  std::unique_ptr<Impl> impl_;
};

inline Result RecoverChunks(const std::string& directory, PhotonFileChunkFS& fs, PhotonChunkJournal& journal,
                            MemoryLocalKV& kv, RecoveryStats& stats, std::uint64_t& generation) {
  return RecoverChunks(directory, fs.disk_id(), fs, journal, kv, stats, generation);
}
}  // namespace kyte::v2::local
