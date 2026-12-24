#pragma once

#include <cstddef>
#include <memory>
#include <optional>
#include <span>
#include <string_view>

#include "client/metrics.h"
#include "client/result.h"

struct kytestore_io_pool;
struct kytestore_io_placement;
struct iovec;
namespace kytestore::client {
// Managed, synchronous direct-endpoint client. Concurrent application threads
// submit to a bounded queue; one native owner schedules bounded Photon RPC channels.
// Mutations serialize per Chunk. Queued contiguous appends may share one RPC.
// Shutdown may overlap calls and drains accepted work. Destruction requires
// callers to have returned and must not race any other member call.
class ClientCore {
 public:
  static Result Open(const ClientOptions& options, std::unique_ptr<ClientCore>& output,
                     kytestore_io_pool* pool = nullptr, const kytestore_io_placement* placement = nullptr);
  static uint64_t ExchangeCallerDeadline(uint64_t monotonic_us) noexcept;
  ~ClientCore();
  ClientCore(const ClientCore&) = delete;
  ClientCore& operator=(const ClientCore&) = delete;
  Result Create(std::uint64_t id, ChunkCreateProfile options = {}, uint64_t* created_uid = nullptr);
  Result Append(std::uint64_t id, uint64_t unique_id, std::uint64_t expect_offset, std::string_view data);
  Result AppendWithResult(uint64_t id, uint64_t unique_id, uint64_t expect_offset, std::string_view data,
                          kytestore_append_info_t& info);
  Result AppendVectorWithResult(uint64_t id, uint64_t uid, uint64_t offset, std::span<const iovec> buffers,
                                kytestore_append_info_t& info);
  Result MarkReadOnly(uint64_t id, uint64_t unique_id, uint64_t observed_eof);
  Result GetInfo(std::uint64_t id, ChunkInfo& info, uint64_t creation_tag = 0);
  using ReadAllocator = void* (*)(void*, uint64_t);
  Result ReadAllocated(std::uint64_t id, std::uint64_t offset, std::size_t length, ReadAllocator, void* context);
  Result ReadInto(std::uint64_t id, std::uint64_t offset, std::size_t length, void* output, uint64_t uid = 0);
  Result MultiReadChunk(uint64_t id, uint64_t uid, std::span<kytestore_chunk_read_range_t> ranges);
  Result ReadUnitIntoV(uint64_t id, uint64_t uid, uint64_t offset, std::span<const iovec> output);
  Result Read(std::uint64_t id, std::uint64_t offset, std::size_t length, std::string& output);
  Result TrimClusters(uint64_t id, uint64_t uid, std::string_view body);
  Result Trim(std::uint64_t id, std::uint64_t unique_id, std::uint64_t offset, std::uint64_t length);
  Result SyncChunk(uint64_t id, uint64_t uid, uint64_t end);
  Result FreezeChunk(uint64_t id, uint64_t uid, ChunkFreezeToken token, ChunkInfo& observation);
  Result SealBatch(uint64_t id, uint64_t cluster_id, std::string_view body, uint64_t* mask);
  Result Seal(uint64_t id, kytestore_seal_info_t& decision, ChunkFreezeToken token = {});
  Result Delete(std::uint64_t id, std::uint64_t unique_id, bool notify = false);
  ClientStats GetStats() const;
  kytestore_rdma_qp_info_t OpeningRdmaParams() const;
  ClientMetricsSnapshot GetMetrics() const;
  void Shutdown();

 private:
  struct Impl;
  explicit ClientCore(const ClientOptions& options);
  std::unique_ptr<Impl> impl_;
};
}  // namespace kytestore::client
