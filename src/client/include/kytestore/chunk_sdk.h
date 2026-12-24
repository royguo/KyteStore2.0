#pragma once
#include <span>
#include <string>
#include <string_view>
#include <utility>

#include "kytestore/c/client.h"
#include "kytestore/chunk_options.h"
#include "kytestore/cpp/status.h"

namespace kytestore {
// Nestable scope for synchronous SDK calls on the same native caller thread.
class RpcTraceScope {
 public:
  explicit RpcTraceScope(kytestore_trace_options_t options) noexcept
      : previous_(kytestore_client_exchange_trace(options)) {}
  ~RpcTraceScope() { kytestore_client_exchange_trace(previous_); }
  RpcTraceScope(const RpcTraceScope&) = delete;
  RpcTraceScope& operator=(const RpcTraceScope&) = delete;

 private:
  kytestore_trace_options_t previous_;
};
struct ChunkAppendResult : Status {
  kytestore_append_info_t info{};  // Offset and target evidence from the responding ChunkServer.
};
struct ChunkSealResult : Status {
  kytestore_seal_info_t info{};  // Authoritative seal request and locally observed outcome.
};
using ChunkInfo = kytestore_chunk_info_t;
using ChunkSdkMetrics = kytestore_client_metrics_t;

// Language wrapper over the C ABI, with no Photon or server headers. Operations
// and Shutdown may overlap; Open/Close/move/destruction require caller quiescence.
class ChunkSdk {
 public:
  ChunkSdk() = default;
  ~ChunkSdk() { Close(); }
  ChunkSdk(const ChunkSdk&) = delete;
  ChunkSdk& operator=(const ChunkSdk&) = delete;
  ChunkSdk(ChunkSdk&& other) noexcept : client_(std::exchange(other.client_, nullptr)) {}
  ChunkSdk& operator=(ChunkSdk&& other) noexcept {
    if (this != &other) {
      Close();
      client_ = std::exchange(other.client_, nullptr);
    }
    return *this;
  }
  Status Open(const ChunkSdkOptions& options) {
    return OpenWith(options,
                    [&](auto... args) { return kytestore_client_open_target_rdma(options.rdma_params, args...); });
  }
  void Close() noexcept { kytestore_client_close(std::exchange(client_, nullptr)); }
  Status Shutdown() {
    if (!client_) return {};
    return Invoke([&](auto* error) { return kytestore_client_shutdown(client_, error); });
  }
  Status GetMetrics(ChunkSdkMetrics& output) {
    output = {};
    output.struct_size = sizeof(output);
    output.version = KYTESTORE_CLIENT_METRICS_VERSION;
    return Invoke([&](auto* e) { return kytestore_client_get_metrics(client_, &output, e); });
  }
  Status GetMetricsText(std::string& output) {
    try {
      output.resize(KYTESTORE_CLIENT_METRICS_TEXT_CAPACITY);
    } catch (...) {
      output.clear();
      return {KYTESTORE_OUT_OF_MEMORY, "metrics buffer allocation"};
    }
    uint64_t required = 0;
    auto result = Invoke(
        [&](auto* e) { return kytestore_client_metrics_text(client_, output.data(), output.size(), &required, e); });
    if (result.ok())
      output.resize(required - 1);
    else
      output.clear();
    return result;
  }
  Status CreateChunk(uint64_t id) {
    return Invoke([&](auto* e) { return kytestore_chunk_create(client_, id, e); });
  }
  Status CreateChunk(uint64_t id, ChunkCreateOptions options) {
    return Invoke([&](auto* e) {
      return kytestore_chunk_create_with_options(client_, id, options.capacity, options.preallocate, e);
    });
  }
  Status CreateUnit(uint64_t id, uint64_t capacity, ReplicaType type, uint16_t shard, uint64_t& uid,
                    uint64_t creation_tag = 0) {
    return Invoke([&](auto* e) {
      return kytestore_chunk_create_tagged(client_, id, capacity, 0, static_cast<uint16_t>(type), shard, creation_tag,
                                           &uid, e);
    });
  }
  ChunkAppendResult AppendChunk(uint64_t id, uint64_t unique_id, uint64_t expect_offset, std::string_view data) {
    return AppendReceipt([&](auto* info, auto* error) {
      return kytestore_chunk_append_with_result(client_, id, unique_id, expect_offset, data.data(), data.size(), info,
                                                error);
    });
  }
  ChunkAppendResult AppendChunkV(uint64_t id, uint64_t unique_id, uint64_t expect_offset, const iovec* parts,
                                 size_t count) {
    return AppendReceipt([&](auto* info, auto* error) {
      return kytestore_chunk_appendv_with_result(client_, id, unique_id, expect_offset, parts, count, info, error);
    });
  }
  Status MarkChunkReadOnly(const ChunkAppendResult& mismatch) {
    if (mismatch.code != KYTESTORE_OFFSET_MISMATCH || !mismatch.info.server_replied)
      return {KYTESTORE_INVALID_ARGUMENT, "a confirmed offset mismatch is required"};
    return Invoke([&](auto* e) {
      return kytestore_chunk_mark_readonly(client_, mismatch.info.chunk_id, mismatch.info.unique_id,
                                           mismatch.info.observed_eof, e);
    });
  }
  // Both read forms address the current local instance. GetChunkInfo and Read
  // are independent operations if a chunk is replaced or its id is reused.
  Status ReadChunk(uint64_t id, uint64_t offset, size_t length, std::string& output) {
    uint64_t bytes = 0;
    auto result = Invoke([&](auto* e) {
      return kytestore_chunk_read_allocated(
          client_, id, offset, length,
          [](void* context, uint64_t size) noexcept -> void* {
            try {
              auto& buffer = *static_cast<std::string*>(context);
              buffer.resize(size);
              return buffer.data();
            } catch (...) {
              return nullptr;
            }
          },
          &output, &bytes, e);
    });
    if (result.ok())
      output.resize(static_cast<size_t>(bytes));
    else
      output.clear();
    return result;
  }
  // On error, bytes_read=0 and the caller must discard any partial buffer data.
  Status ReadChunkInto(uint64_t id, uint64_t offset, void* buffer, size_t length, uint64_t& bytes_read) {
    bytes_read = 0;
    return Invoke(
        [&](auto* e) { return kytestore_chunk_read_into(client_, id, offset, buffer, length, &bytes_read, e); });
  }
  Status ReadUnitInto(uint64_t id, uint64_t uid, uint64_t offset, void* buffer, size_t length, uint64_t& bytes_read) {
    bytes_read = 0;
    return Invoke(
        [&](auto* e) { return kytestore_chunk_read_unit(client_, id, uid, offset, buffer, length, &bytes_read, e); });
  }
  Status MultiReadChunk(uint64_t id, uint64_t uid, kytestore_chunk_read_range_t* ranges, size_t count) {
    return Invoke([&](auto* e) { return kytestore_chunk_multi_read(client_, id, uid, ranges, count, e); });
  }
  Status ReadUnitIntoV(uint64_t id, uint64_t uid, uint64_t offset, const iovec* buffers, size_t count) {
    return Invoke([&](auto* e) { return kytestore_chunk_read_unitv(client_, id, uid, offset, buffers, count, e); });
  }
  Status InspectCreation(uint64_t id, uint64_t tag, ChunkInfo& info) {
    info = {};
    info.struct_size = sizeof(info);
    info.version = KYTESTORE_CHUNK_INFO_VERSION;
    return Invoke([&](auto* e) { return kytestore_chunk_inspect_creation(client_, id, tag, &info, e); });
  }
  Status GetChunkInfo(uint64_t id, ChunkInfo& info) {
    info = {};
    info.struct_size = sizeof(info);
    info.version = KYTESTORE_CHUNK_INFO_VERSION;
    return Invoke([&](auto* e) { return kytestore_chunk_get_info(client_, id, &info, e); });
  }
  // Recovery control for one bound disk. On success observation contains the
  // durable local EOF, health, readable extent and lifecycle journal sequence.
  Status FreezeChunk(uint64_t id, uint64_t uid, ChunkFreezeToken token, ChunkInfo& observation) {
    observation = {};
    observation.struct_size = sizeof(observation);
    observation.version = KYTESTORE_CHUNK_INFO_VERSION;
    return Invoke([&](auto* e) {
      return kytestore_chunk_freeze(client_, id, uid, token.writer_epoch, token.freeze_operation_id, &observation, e);
    });
  }
  Status SyncChunk(uint64_t id, uint64_t uid, uint64_t end) {
    return Invoke([&](auto* e) { return kytestore_chunk_sync(client_, id, uid, end, e); });
  }
  Status TrimClusters(uint64_t id, uint64_t uid, std::span<const kytestore_page_range_t> ranges) {
    return Invoke(
        [&](auto* e) { return kytestore_chunk_trim_clusters(client_, id, uid, ranges.data(), ranges.size(), e); });
  }
  Status TrimChunk(uint64_t id, uint64_t unique_id, uint64_t offset, uint64_t length) {
    return Invoke([&](auto* e) { return kytestore_chunk_trim(client_, id, unique_id, offset, length, e); });
  }
  Status SealBatch(uint64_t cluster_id, std::span<const kytestore_disk_seal_t> decisions, uint64_t& confirmed) {
    return Invoke([&](auto* e) {
      return kytestore_chunk_seal_batch(client_, cluster_id, decisions.data(), decisions.size(), &confirmed, e);
    });
  }
  // Completes after the local send. MS checks physical completion independently.
  Status NotifySeals(uint64_t cluster_id, std::span<const kytestore_disk_seal_t> decisions) {
    return Invoke([&](auto* e) {
      return kytestore_chunk_seal_batch(client_, cluster_id, decisions.data(), decisions.size(), nullptr, e);
    });
  }
  ChunkSealResult SealChunk(uint64_t id, const ChunkSealOptions& options) {
    ChunkSealResult result;
    kytestore_error_t error{};
    result.code = options.freeze.Empty()
                      ? kytestore_chunk_seal(client_, id, options.final_size, options.revision, options.seal_time,
                                             options.unique_id, &result.info, &error)
                      : kytestore_chunk_seal_frozen(client_, id, options.final_size, options.revision,
                                                    options.seal_time, options.unique_id, options.freeze.writer_epoch,
                                                    options.freeze.freeze_operation_id, &result.info, &error);
    result.cause_code = static_cast<kytestore_status_t>(error.cause_code);
    if (!client_) {
      result.code = KYTESTORE_CLOSED;
      result.message = "Chunk SDK is closed";
    } else
      result.message = error.message;
    return result;
  }
  Status NotifyDelete(uint64_t id, uint64_t uid) {
    return Invoke([&](auto* error) { return kytestore_chunk_notify_delete(client_, id, uid, error); });
  }
  Status DeleteChunk(uint64_t id, uint64_t unique_id) {
    return Invoke([&](auto* e) { return kytestore_chunk_delete(client_, id, unique_id, e); });
  }

 protected:
  template <class OpenTarget>
  Status OpenWith(const ChunkSdkOptions& options, OpenTarget open) {
    if (client_) return {KYTESTORE_INVALID_ARGUMENT, "Chunk SDK already open"};
    kytestore_client_options_v2_t options_v2;
    kytestore_client_options_v2_init(&options_v2);
    auto& config = options_v2.base;
    options_v2.rdma_port = options.rdma_port;
    options_v2.transport_protocol = static_cast<uint16_t>(options.transport_protocol);
    options_v2.max_connections = options.max_connections;
    options_v2.max_append_batch = options.max_append_batch;
    options_v2.metrics_sample_every = options.metrics_sample_every;
    const kytestore_client_target_options_t target{options.target.node_id.c_str(), options.target.disk_id.c_str(),
                                                   options.target_refresh_failures, options.resolve_target,
                                                   options.resolve_context};
    config.host = options.host.c_str();
    config.port = options.port;
    config.timeout_us = options.timeout_us;
    config.max_inflight_requests = options.max_inflight_requests;
    config.max_inflight_bytes = options.max_inflight_bytes;
    kytestore_error_t error{};
    const auto code = open(&options_v2, &target, &client_, &error);
    return {code, error.message, static_cast<kytestore_status_t>(error.cause_code)};
  }

 private:
  template <class Function>
  ChunkAppendResult AppendReceipt(Function&& call) {
    ChunkAppendResult result;
    kytestore_error_t error{};
    result.code = call(&result.info, &error);
    result.cause_code = static_cast<kytestore_status_t>(error.cause_code);
    if (!client_) {
      result.code = KYTESTORE_CLOSED;
      result.message = "Chunk SDK is closed";
    } else
      result.message = error.message;
    return result;
  }
  template <class Function>
  Status Invoke(Function&& function) {
    if (!client_) return {KYTESTORE_CLOSED, "Chunk SDK is closed"};
    kytestore_error_t error{};
    const auto code = function(&error);
    return {code, error.message, static_cast<kytestore_status_t>(error.cause_code)};
  }
  kytestore_client_t* client_ = nullptr;
};
// One owner per task and chunk. Independent tasks may use the same ChunkSdk concurrently.
class ChunkAppendTask {
 public:
  ChunkAppendTask(uint64_t chunk_id, uint64_t unique_id, uint64_t expect_offset)
      : id_(chunk_id), unique_id_(unique_id), offset_(expect_offset) {}
  ChunkAppendTask(const ChunkAppendTask&) = delete;
  ChunkAppendTask& operator=(const ChunkAppendTask&) = delete;
  uint64_t ExpectOffset() const noexcept { return offset_; }
  bool NeedsDecision() const noexcept { return needs_decision_; }
  void ResumeAt(uint64_t authoritative_offset) noexcept {
    offset_ = authoritative_offset;
    needs_decision_ = false;
  }
  ChunkAppendResult Write(ChunkSdk& sdk, std::string_view data) {
    if (needs_decision_) {
      ChunkAppendResult rejected;
      rejected.code = KYTESTORE_CONFLICT;
      rejected.message = "append task awaits an explicit offset decision";
      rejected.info.chunk_id = id_;
      rejected.info.expect_offset = offset_;
      rejected.info.request_length = data.size();
      rejected.info.assigned_offset = rejected.info.observed_eof = rejected.info.rpc_expect_offset = UINT64_MAX;
      return rejected;
    }
    auto result = sdk.AppendChunk(id_, unique_id_, offset_, data);
    if (result.ok())
      offset_ += data.size();
    else if (result.code == KYTESTORE_OFFSET_MISMATCH || result.code == KYTESTORE_OUTCOME_UNKNOWN ||
             result.code == KYTESTORE_CONFLICT)
      needs_decision_ = true;
    return result;
  }

 private:
  const uint64_t id_, unique_id_;
  uint64_t offset_;
  bool needs_decision_ = false;
};
}  // namespace kytestore
