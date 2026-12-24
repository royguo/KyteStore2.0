#pragma once
#include "chunkserver/chunk_types.h"
#include "chunkserver/rtc_events.h"
#include "service/chunkserver_options.h"
#include "transport/photon_chunk.h"

namespace kyte::v2::local {
namespace detail {
struct SpdkBenchAccess;
}
// Real SPDK Blobstore backend, hosted by one Photon vCPU / OS owner thread.
// Malloc is volatile. AIO images and explicitly attached NVMe devices can load
// existing typed Blobstores. Formatting must be explicitly requested.
class PhotonSpdkChunkFS final : public ChunkFS {
 public:
  bool DeviceFailure(Code code) const override { return IsDeviceIoError(code); }
  explicit PhotonSpdkChunkFS(MetadataBudget* budget = nullptr);
  ~PhotonSpdkChunkFS() override;
  // Call after photon::init. Only one initialization attempt per process is supported (DPDK EAL).
  // Image attachment is chosen once at mount. Blobstore owns every later IO.
  using ImageOpener = int(const char* name, const char* locked_path, uint32_t block_size);
  Result Initialize(const SpdkChunkOptions& options = {}, ImageOpener* open_image = nullptr);
  // Join all users / stop the RPC server first. Must precede photon::fini.
  // On close/unload failure, retains handles and poller for retry; no new IO.
  // Handle/retry Close errors explicitly. Destruction with an unresolved error
  // terminates the process rather than freeing live callback/poller state.
  Result Close() override;
  Result Create(ChunkObjectKey id, ChunkCreateProfile options = {}, uint64_t unique_id = 0) override;
  Result CreateDurable(ChunkObjectKey id, ChunkCreateProfile options, uint64_t unique_id) override {
    return Create(id, options, unique_id);  // spdk blob creation includes the device barrier.
  }
  ChunkCreateProfile DefaultCreateOptions(uint64_t capacity) const override {
    return {std::min(capacity, LogicalCapacity()), true};
  }
  Result EnsureLength(ChunkObjectKey id, uint64_t length) override;
  Result ReadPage(ChunkObjectKey id, uint64_t index, Page& page, IoTrace* trace = nullptr) override;
  Result WritePage(ChunkObjectKey id, uint64_t index, const Page& page, IoTrace* trace = nullptr) override;
  Result SyncData(ChunkObjectKey id) override;
  Result SyncCreated(ChunkObjectKey id) override;
  Result Seal(ChunkObjectKey id, uint64_t length, uint64_t seal_time, uint64_t unique_id) override;
  Result Delete(ChunkObjectKey id) override;
  Result TrimClusters(ChunkObjectKey id, std::span<const DiscardedPages> pages) override;
  Result Trim(ChunkObjectKey id, uint64_t offset, uint64_t length) override;
  Result AuditMappings(MemoryLocalKV&, const std::atomic<bool>&, BlobAuditStats&) override;
  Result Recover(MemoryLocalKV& directory, RecoveryStats& stats) override;
  Result VerifyGarbage(ChunkObjectKey key, bool empty_create) override;
  Result InspectForRecovery(uint64_t, ChunkState&, RecoveryStats&, bool&, ChunkInspection) override;
  Result InspectChunk(uint64_t id, ChunkState&, RecoveryStats&, bool& retryable_io,
                      ChunkInspection mode = ChunkInspection::Recover) override;
  std::size_t BatchPages() const override;
  size_t RequestBlockPages() const override { return BatchPages(); }
  Result AcquirePages(std::size_t count, PageBuffer& output, IoTrace* trace = nullptr) override;
  Result AcquireBuffer(uint64_t offset, size_t length, ChunkBuffer& output, IoTrace* trace = nullptr) override;
  Result ReadPages(ChunkObjectKey id, uint64_t index, std::span<Page> pages, IoTrace* trace = nullptr,
                   IoDeadline deadline = {}) override;
  Result ReadPageSlice(ChunkObjectKey id, uint64_t index, std::span<Page> block, size_t skip, IoTrace* trace,
                       IoDeadline deadline) override;
  Result WritePages(ChunkObjectKey id, uint64_t index, std::span<const Page> pages, IoTrace* trace = nullptr,
                    IoDeadline deadline = {}) override;
  uint64_t LogicalCapacity() const;
  SpdkIoStats stats() const;
  void SetIdlePollUs(uint32_t us) override;
  std::optional<uint64_t> PhysicalUsedBytes() const override;
  Result GetDiskAllocation(DiskAllocationSpace& space) const override;
  IoResourceMetrics GetIoResources() const override;
  const std::vector<RtcEvent>& CaptureRtcEvents();

 private:
  Result PersistWriteSeqLimit(uint64_t upper) override;
  friend struct detail::SpdkBenchAccess;
  struct Impl;
  kytestore::memory::UniquePtr<Impl> impl_;
};
}  // namespace kyte::v2::local
