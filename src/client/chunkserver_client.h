#pragma once
#include <sys/uio.h>

#include <atomic>
#include <cstddef>
#include <memory>
#include <optional>
#include <span>
#include <string_view>

#include "client/result.h"
#include "protocol/batch_read.h"
#include "protocol/chunk_inventory.h"

namespace kytestore::client {
struct ClientGroupTrace;
// Internal owner-confined RPC client. Initialize Photon on the calling thread
// before construction, and destroy this object before Photon shutdown.
// One serialized lane can lazily bind TCP sockets to independent RTC owners.
// A failed mutation is never replayed when changing sockets.
class ChunkServerClient {
 public:
  explicit ChunkServerClient(RequestOrigin origin = RequestOrigin::User);
  ~ChunkServerClient();
  // Set on lane construction. The SDK pool outlives all of its lanes.
  void TrackWorkerSockets(std::atomic<uint32_t>& count);
  // Only the owner dispatcher calls this. Return the earliest remaining idle deadline, or UINT64_MAX.
  uint64_t ExpireIdleWorkers(uint64_t now, uint64_t idle_us);
  ChunkServerClient(const ChunkServerClient&) = delete;
  ChunkServerClient& operator=(const ChunkServerClient&) = delete;
  Result Connect(const std::string& host, std::uint16_t port,
                 std::uint64_t timeout_us = ClientOptions::kDefaultTimeoutUs, const ChunkServerTarget& expected = {},
                 ChunkServerTarget* observed = nullptr);
  Result Connect(const ChunkServerEndpoint&, TransportProtocol, uint64_t timeout_us,
                 const ChunkServerTarget& expected = {}, ChunkServerTarget* observed = nullptr,
                 kytestore_rdma_params_t params = {});
  kytestore_rdma_qp_info_t RdmaParams() const;
  bool FailedRdmaStream() const;                    // The last data stream failed on RDMA and has yet to be replaced.
  bool NeedsAppendReconnect(uint64_t chunk) const;  // Owner-only preflight before issuing an Append on a reused stream.
  Result SetTimeout(std::uint64_t timeout_us);
  Result Create(std::uint64_t id, ChunkCreateProfile options = {}, uint64_t* created_uid = nullptr);
  Result Append(std::uint64_t id, uint64_t unique_id, std::uint64_t expect_offset, std::string_view data);
  Result AppendV(std::uint64_t id, uint64_t unique_id, uint64_t expect_offset, std::span<const std::string_view> parts,
                 ClientGroupTrace* trace = nullptr, bool grouped = false, uint64_t* assigned_offset = nullptr,
                 kytestore_append_info_t* info = nullptr, uint64_t receipt_deadline_us = 0);
  Result MarkReadOnly(uint64_t id, uint64_t unique_id, uint64_t observed_eof);
  // Requires an explicitly bound node and disk. Only OK supplies a frozen
  // observation. Retry an uncertain outcome with the same UID and token.
  Result SyncChunk(uint64_t id, uint64_t uid, uint64_t end);
  Result FreezeChunk(uint64_t id, uint64_t unique_id, ChunkFreezeToken token, ChunkInfo& observation);
  Result SealBatch(uint64_t id, uint64_t cluster_id, std::string_view body, uint64_t* mask);
  Result Seal(uint64_t id, kytestore_seal_info_t& decision, ChunkFreezeToken token = {});
  Result ScheduleInstall(uint64_t id);
  Result Quarantine(uint64_t id, uint64_t logical_revision, uint64_t observed_journal_sn);
  Result GetReplicaInfo(uint64_t id, ReplicaDescriptor& descriptor);
  Result Repair(const ChunkRepairRequest&, ChunkRepairResult&);
  Result OpenReplica(uint64_t id, ReplicaDescriptor& descriptor);
  // A null route means that this connection cannot carry a multi-Chunk frame.
  const wire::RtcRoute* BatchRoute() const;
  Result BatchRead(std::span<const wire::BatchReadFrame::Key> keys, std::span<kytestore_chunk_read_range_t> ranges,
                   ClientGroupTrace* trace = nullptr);
  Result MultiReadChunk(uint64_t id, uint64_t uid, std::span<kytestore_chunk_read_range_t> ranges,
                        ClientGroupTrace* trace = nullptr);
  Result ReadIntoV(uint64_t id, uint64_t offset, std::span<const iovec> buffers, ClientGroupTrace* trace = nullptr,
                   uint64_t uid = 0);
  static Result ReadVectorSize(std::span<const iovec>, size_t& bytes);
  Result Inventory(const protocol::InventoryCursor&, uint32_t limit, protocol::ChunkInventoryPage&);
  Result GetInfo(std::uint64_t id, ChunkInfo& info, uint64_t creation_tag = 0);
  // Buffer may contain partial bytes on failure; caller must discard them.
  Result ReadInto(std::uint64_t id, std::uint64_t offset, std::size_t length, void* output,
                  ClientGroupTrace* trace = nullptr, uint64_t uid = 0);
  Result Read(std::uint64_t id, std::uint64_t offset, std::size_t length, std::string& output);
  Result TrimClusters(uint64_t id, uint64_t uid, std::string_view body);
  Result Trim(std::uint64_t id, std::uint64_t unique_id, std::uint64_t offset, std::uint64_t length);
  Result Delete(std::uint64_t id, std::uint64_t unique_id, bool notify = false);
  void Close();

 private:
  struct Impl;
  std::unique_ptr<Impl> impl_;
};
}  // namespace kytestore::client
