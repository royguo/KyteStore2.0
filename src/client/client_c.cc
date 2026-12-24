#include <sys/uio.h>

#include <cstring>
#include <new>

#include "client/client_core.h"
#include "common/request_context.h"
#include "common/text.h"
#include "kytestore/c/client.h"
#include "protocol/chunk_rpc.h"
#include "protocol/multi_read_chunk.h"
#include "protocol/trim_ranges.h"
#include "sdk_runtime.h"

using kytestore::client::ClientCore;
using kytestore::client::ClientOptions;
using kytestore::client::Code;
using kytestore::client::Result;
struct kytestore_client {
  std::unique_ptr<ClientCore> core;  // Owned implementation of the opaque C Chunk Client.
};

class ClientCUtil {
 public:
  static_assert(static_cast<int>(Code::kBusy) == KYTESTORE_BUSY);
  static_assert(static_cast<int>(Code::kInternal) == KYTESTORE_INTERNAL);
  static kytestore_status_t Report(kytestore_error_t* error, kytestore_status_t code, const char* message,
                                   Code cause = Code::kOk) noexcept {
    if (error) {
      error->cause_code = static_cast<uint32_t>(cause);
      if (code == KYTESTORE_OK)
        error->message[0] = 0;
      else
        kytestore::text::CopyCString(error->message,
                                     {kytestore::client::CodeName(static_cast<Code>(code)), ": ", message});
    }
    return code;
  }
  template <class Function>
  static kytestore_status_t Guard(kytestore_error_t* error, Function&& function) noexcept {
    try {
      const auto result = function();
      return Report(error, static_cast<kytestore_status_t>(result.code), result.message.c_str(), result.cause);
    } catch (const std::bad_alloc&) {
      return Report(error, KYTESTORE_OUT_OF_MEMORY, "client allocation failed");
    } catch (...) {
      return Report(error, KYTESTORE_INTERNAL, "client exception");
    }
  }
  static Result Invalid() { return {Code::kInvalidArgument, "invalid client, options or buffer"}; }

  template <class Read>
  static kytestore_status_t ReadInfo(kytestore_client_t* client, kytestore_chunk_info_t* output,
                                     kytestore_error_t* error, Read read_info) {
    return ClientCUtil::Guard(error, [&]() -> Result {
      if (!client || !output || output->struct_size != sizeof(*output) ||
          output->version != KYTESTORE_CHUNK_INFO_VERSION)
        return ClientCUtil::Invalid();
      *output = {sizeof(*output), KYTESTORE_CHUNK_INFO_VERSION};
      kytestore::client::ChunkInfo info;
      auto result = read_info(*client->core, info);
      if (result.ok()) {
        output->id = info.id;
        output->observed_size = info.length;
        output->capacity = info.capacity;
        output->seal_time = info.seal_time;
        output->lifecycle_chunk_journal_sn = info.chunk_journal_sn;
        output->state = info.Status();
        output->recovery_flags = info.recovery_flags;
        output->preallocate = info.preallocate;
        output->phase = uint32_t(info.disposition.phase);
        output->health = uint32_t(info.disposition.health);
        output->readable_end = info.readable_end;
        output->seal_revision = info.seal_revision;
        output->final_size = info.final_size;
        output->target_seal_time = info.target_seal_time;
        output->unique_id = info.unique_id;
        output->writer_epoch = info.freeze.writer_epoch;
        output->freeze_operation_id = info.freeze.freeze_operation_id;
        output->damage_reasons = info.damage_reasons;
        output->damage_range_count = info.damage_range_count;
        std::copy(info.damaged_pages.begin(), info.damaged_pages.end(), output->damaged_pages);
      }
      return result;
    });
  }

  static kytestore_status_t Write(kytestore_client_t* client, uint64_t id, uint64_t unique_id, uint64_t offset,
                                  const void* data, uint64_t length, kytestore_error_t* error) {
    return Guard(error, [&] {
      if (!client || (length && !data)) return Invalid();
      auto range = kytestore::client::ValidateRange(offset, length);
      if (!range.ok()) return range;
      auto valid = kytestore::client::ValidatePayload(length);
      if (!valid.ok()) return valid;
      return client->core->Append(id, unique_id, offset,
                                  {length ? static_cast<const char*>(data) : "", static_cast<size_t>(length)});
    });
  }
};

extern "C" {
kytestore_status_t kytestore_client_get_metrics(kytestore_client_t* client, kytestore_client_metrics_t* out,
                                                kytestore_error_t* error) {
  return ClientCUtil::Guard(error, [&]() -> Result {
    if (!client || !out || out->struct_size != sizeof(*out) || out->version != KYTESTORE_CLIENT_METRICS_VERSION)
      return ClientCUtil::Invalid();
    *out = client->core->GetMetrics();
    return {};
  });
}
kytestore_status_t kytestore_client_metrics_text(kytestore_client_t* client, char* buffer, uint64_t capacity,
                                                 uint64_t* required, kytestore_error_t* error) {
  if (required) *required = 0;
  return ClientCUtil::Guard(error, [&]() -> Result {
    if (!client || !required || (!buffer && capacity)) return ClientCUtil::Invalid();
    const auto text = kytestore::client::ClientMetrics::OpenMetrics(client->core->GetMetrics());
    *required = text.size() + 1;
    if (!buffer && !capacity) return {};
    if (capacity < *required) return {Code::kInvalidArgument, "client metrics buffer too small"};
    std::memcpy(buffer, text.c_str(), *required);
    return {};
  });
}
const char* kytestore_status_name(kytestore_status_t code) {
  return kytestore::client::CodeName(static_cast<Code>(code));
}
void kytestore_client_options_v2_init(kytestore_client_options_v2_t* options) {
  if (!options) return;
  *options = {};
  kytestore_client_options_init(&options->base);
  options->base.struct_size = sizeof(*options);
  options->base.abi_version = 2;
  options->max_connections = ClientOptions::kDefaultConnections;
  options->max_append_batch = ClientOptions::kDefaultAppendBatch;
  options->metrics_sample_every = ClientOptions::kDefaultMetricsSampleEvery;
}
kytestore_status_t kytestore_client_open_v2(const kytestore_client_options_v2_t* options, kytestore_client_t** output,
                                            kytestore_error_t* error) {
  return kytestore_client_open_target(options, nullptr, output, error);
}
kytestore_status_t kytestore_client_open_target(const kytestore_client_options_v2_t* options,
                                                const kytestore_client_target_options_t* target,
                                                kytestore_client_t** output, kytestore_error_t* error) {
  return kytestore_client_open_pooled(nullptr, options, target, output, error);
}
kytestore_status_t kytestore_client_open_pooled(kytestore_io_pool* pool, const kytestore_client_options_v2_t* options,
                                                const kytestore_client_target_options_t* target,
                                                kytestore_client_t** output, kytestore_error_t* error) {
  return kytestore_client_open_pooled_rdma(pool, {}, nullptr, options, target, output, error);
}
kytestore_status_t kytestore_client_open_target_rdma(kytestore_rdma_params_t params,
                                                     const kytestore_client_options_v2_t* options,
                                                     const kytestore_client_target_options_t* target,
                                                     kytestore_client_t** output, kytestore_error_t* error) {
  return kytestore_client_open_pooled_rdma(nullptr, params, nullptr, options, target, output, error);
}
kytestore_status_t kytestore_client_open_pooled_rdma(kytestore_io_pool* pool, kytestore_rdma_params_t params,
                                                     kytestore_rdma_qp_info_t* applied,
                                                     const kytestore_client_options_v2_t* options,
                                                     const kytestore_client_target_options_t* target,
                                                     kytestore_client_t** output, kytestore_error_t* error) {
  return kytestore_client_open_pooled_on(pool, nullptr, params, applied, options, target, output, error);
}
kytestore_status_t kytestore_client_open_pooled_on(kytestore_io_pool* pool, const kytestore_io_placement* placement,
                                                   kytestore_rdma_params_t params, kytestore_rdma_qp_info_t* applied,
                                                   const kytestore_client_options_v2_t* options,
                                                   const kytestore_client_target_options_t* target,
                                                   kytestore_client_t** output, kytestore_error_t* error) {
  if (output) *output = nullptr;
  if (applied) *applied = {};
  return ClientCUtil::Guard(error, [&]() -> Result {
    if (!options || !output || options->base.struct_size != sizeof(*options) || options->base.abi_version != 2 ||
        options->base.reserved || !options->base.host)
      return ClientCUtil::Invalid();
    ClientOptions config;
    const auto& base = options->base;
    config.host = base.host;
    config.port = base.port;
    if (options->transport_protocol > KYTESTORE_TRANSPORT_RDMA)
      return {Code::kInvalidArgument, "invalid transport protocol"};
    config.rdma_port = options->rdma_port;
    config.rdma_params = params;
    config.transport_protocol = static_cast<kytestore::TransportProtocol>(options->transport_protocol);
    config.timeout_us = base.timeout_us;
    config.max_inflight_requests = base.max_inflight_requests;
    config.max_inflight_bytes = base.max_inflight_bytes;
    config.max_connections = options->max_connections;
    config.max_append_batch = options->max_append_batch;
    config.metrics_sample_every = options->metrics_sample_every;
    if (target) {
      if (target->expect_node_id) config.target.node_id = target->expect_node_id;
      if (target->expect_disk_id) config.target.disk_id = target->expect_disk_id;
      if (target->target_refresh_failures) config.target_refresh_failures = target->target_refresh_failures;
      config.resolve_target = target->resolve_target;
      config.resolve_context = target->resolve_context;
    }
    auto client = std::make_unique<kytestore_client>();
    auto result = ClientCore::Open(config, client->core, pool, placement);
    if (result.ok() && applied) {
      *applied = client->core->OpeningRdmaParams();
      if (!applied->read_depth && !applied->write_depth)
        return {Code::kUnsupported, "disk connection did not negotiate native RDMA placement"};
    }
    if (result.ok()) *output = client.release();
    return result;
  });
}
kytestore_trace_options_t kytestore_client_exchange_trace(kytestore_trace_options_t options) {
  return kytestore::tracing::Context::ExchangeCallerTrace(options);
}
uint64_t kytestore_client_exchange_deadline(uint64_t monotonic_us) {
  return ClientCore::ExchangeCallerDeadline(monotonic_us);
}
uint32_t kytestore_client_abi_version(void) { return KYTESTORE_CLIENT_ABI_VERSION; }
void kytestore_client_options_init(kytestore_client_options_t* options) {
  if (!options) return;
  *options = {};
  options->struct_size = sizeof(*options);
  options->abi_version = KYTESTORE_CLIENT_ABI_VERSION;
  options->host = ClientOptions::kDefaultHost;
  options->port = ClientOptions::kDefaultPort;
  options->timeout_us = ClientOptions::kDefaultTimeoutUs;
  options->max_inflight_requests = ClientOptions::kDefaultInflightRequests;
  options->max_inflight_bytes = KYTESTORE_DEFAULT_INFLIGHT_BYTES;
}
kytestore_status_t kytestore_client_open(const kytestore_client_options_t* options, kytestore_client_t** output,
                                         kytestore_error_t* error) {
  if (output) *output = nullptr;
  return ClientCUtil::Guard(error, [&]() -> Result {
    if (!output || !options || options->struct_size < sizeof(*options) ||
        options->abi_version != KYTESTORE_CLIENT_ABI_VERSION || options->reserved || !options->host)
      return ClientCUtil::Invalid();
    ClientOptions config;
    config.max_connections = 1;
    config.max_append_batch = 1;  // Legacy options preserve one channel.
    config.host = options->host;
    config.port = options->port;
    config.timeout_us = options->timeout_us;
    config.max_inflight_requests = options->max_inflight_requests;
    config.max_inflight_bytes = options->max_inflight_bytes;
    auto client = std::make_unique<kytestore_client>();
    auto result = ClientCore::Open(config, client->core);
    if (result.ok()) *output = client.release();
    return result;
  });
}
kytestore_status_t kytestore_client_shutdown(kytestore_client_t* client, kytestore_error_t* error) {
  return ClientCUtil::Guard(error, [&]() -> Result {
    if (!client) return ClientCUtil::Invalid();
    client->core->Shutdown();
    return {};
  });
}
void kytestore_client_close(kytestore_client_t* client) { delete client; }
kytestore_status_t kytestore_chunk_create(kytestore_client_t* client, uint64_t id, kytestore_error_t* error) {
  return ClientCUtil::Guard(error, [&] { return client ? client->core->Create(id) : ClientCUtil::Invalid(); });
}
kytestore_status_t kytestore_chunk_create_with_options(kytestore_client_t* client, uint64_t id, uint64_t capacity,
                                                       uint32_t preallocate, kytestore_error_t* error) {
  return kytestore_chunk_create_with_profile(client, id, capacity, preallocate, KYTESTORE_REPLICA,
                                             KYTESTORE_NO_EC_SHARD, error);
}
kytestore_status_t kytestore_chunk_create_with_profile(kytestore_client_t* client, uint64_t id, uint64_t capacity,
                                                       uint32_t preallocate, uint16_t replica_type,
                                                       uint16_t ec_shard_index, kytestore_error_t* error) {
  return kytestore_chunk_create_unit(client, id, capacity, preallocate, replica_type, ec_shard_index, nullptr, error);
}
kytestore_status_t kytestore_chunk_create_unit(kytestore_client_t* client, uint64_t id, uint64_t capacity,
                                               uint32_t preallocate, uint16_t replica_type, uint16_t ec_shard_index,
                                               uint64_t* created_uid, kytestore_error_t* error) {
  return kytestore_chunk_create_tagged(client, id, capacity, preallocate, replica_type, ec_shard_index, 0, created_uid,
                                       error);
}
kytestore_status_t kytestore_chunk_create_tagged(kytestore_client_t* client, uint64_t id, uint64_t capacity,
                                                 uint32_t preallocate, uint16_t replica_type, uint16_t ec_shard_index,
                                                 uint64_t creation_tag, uint64_t* created_uid,
                                                 kytestore_error_t* error) {
  if (created_uid) *created_uid = 0;
  return ClientCUtil::Guard(error, [&] {
    const kytestore::client::ChunkCreateProfile options{
        capacity, bool(preallocate), kytestore::ReplicaType(replica_type), ec_shard_index, creation_tag};
    if (!client || !capacity || preallocate > 1 || !options.ValidProfile()) return ClientCUtil::Invalid();
    return client->core->Create(id, options, created_uid);
  });
}
kytestore_status_t kytestore_chunk_append(kytestore_client_t* client, uint64_t id, uint64_t unique_id,
                                          uint64_t expect_offset, const void* data, uint64_t length,
                                          kytestore_error_t* error) {
  return ClientCUtil::Write(client, id, unique_id, expect_offset, data, length, error);
}
kytestore_status_t kytestore_chunk_append_with_result(kytestore_client_t* client, uint64_t id, uint64_t unique_id,
                                                      uint64_t expect_offset, const void* data, uint64_t length,
                                                      kytestore_append_info_t* info, kytestore_error_t* error) {
  if (info) *info = kytestore::client::AppendInfo(id, expect_offset, length);
  return ClientCUtil::Guard(error, [&]() -> Result {
    if (!client || !info || (length && !data)) return ClientCUtil::Invalid();
    auto range = kytestore::client::ValidateRange(expect_offset, length);
    if (!range.ok()) return range;
    auto valid = kytestore::client::ValidatePayload(length);
    if (!valid.ok()) return valid;
    return client->core->AppendWithResult(id, unique_id, expect_offset,
                                          {length ? static_cast<const char*>(data) : "", size_t(length)}, *info);
  });
}
kytestore_status_t kytestore_chunk_appendv_with_result(kytestore_client_t* client, uint64_t id, uint64_t uid,
                                                       uint64_t offset, const struct iovec* buffers, size_t count,
                                                       kytestore_append_info_t* info, kytestore_error_t* error) {
  if (info) *info = kytestore::client::AppendInfo(id, offset, 0);
  return ClientCUtil::Guard(error, [&]() -> Result {
    if (!client || !info || !buffers || count > kytestore::ChunkSdkOptions::kMaxAppendBatch)
      return ClientCUtil::Invalid();
    return client->core->AppendVectorWithResult(id, uid, offset, {buffers, count}, *info);
  });
}
kytestore_status_t kytestore_chunk_mark_readonly(kytestore_client_t* client, uint64_t id, uint64_t unique_id,
                                                 uint64_t observed_eof, kytestore_error_t* error) {
  return ClientCUtil::Guard(error, [&]() -> Result {
    if (!client || !unique_id || observed_eof > uint64_t(INT64_MAX)) return ClientCUtil::Invalid();
    return client->core->MarkReadOnly(id, unique_id, observed_eof);
  });
}
kytestore_status_t kytestore_chunk_read(kytestore_client_t* client, uint64_t id, uint64_t offset, void* buffer,
                                        uint64_t length, uint64_t* bytes_read, kytestore_error_t* error) {
  if (bytes_read) *bytes_read = 0;
  return ClientCUtil::Guard(error, [&] {
    if (!client || !bytes_read || (length && !buffer)) return ClientCUtil::Invalid();
    auto range = kytestore::client::ValidateRange(offset, length);
    if (!range.ok()) return range;
    auto valid = kytestore::client::ValidatePayload(length);
    if (!valid.ok()) return valid;
    std::string output;
    auto result = client->core->Read(id, offset, static_cast<size_t>(length), output);
    if (result.ok()) {
      if (length) std::memcpy(buffer, output.data(), output.size());
      *bytes_read = output.size();
    }
    return result;
  });
}
kytestore_status_t kytestore_chunk_read_into(kytestore_client_t* client, uint64_t id, uint64_t offset, void* buffer,
                                             uint64_t length, uint64_t* bytes_read, kytestore_error_t* error) {
  return kytestore_chunk_read_unit(client, id, 0, offset, buffer, length, bytes_read, error);
}
kytestore_status_t kytestore_chunk_read_unit(kytestore_client_t* client, uint64_t id, uint64_t uid, uint64_t offset,
                                             void* buffer, uint64_t length, uint64_t* bytes_read,
                                             kytestore_error_t* error) {
  if (bytes_read) *bytes_read = 0;
  return ClientCUtil::Guard(error, [&]() -> Result {
    if (!client || !bytes_read || (length && !buffer)) return ClientCUtil::Invalid();
    auto range = kytestore::client::ValidateRange(offset, length);
    if (!range.ok()) return range;
    auto valid = kytestore::client::ValidatePayload(length);
    if (!valid.ok()) return valid;
    auto result = client->core->ReadInto(id, offset, length, buffer, uid);
    if (result.ok()) *bytes_read = length;
    return result;
  });
}
kytestore_status_t kytestore_chunk_multi_read(kytestore_client_t* client, uint64_t id, uint64_t uid,
                                              kytestore_chunk_read_range_t* ranges, size_t count,
                                              kytestore_error_t* error) {
  return ClientCUtil::Guard(error, [&]() -> Result {
    if (!client || !ranges || !kytestore::wire::MultiReadFrame::ValidCount(count)) return ClientCUtil::Invalid();
    return client->core->MultiReadChunk(id, uid, {ranges, count});
  });
}
kytestore_status_t kytestore_chunk_read_unitv(kytestore_client_t* client, uint64_t id, uint64_t uid, uint64_t offset,
                                              const iovec* buffers, size_t count, kytestore_error_t* error) {
  return ClientCUtil::Guard(error, [&]() -> Result {
    if (!client || !uid || (count && !buffers)) return ClientCUtil::Invalid();
    return client->core->ReadUnitIntoV(id, uid, offset, {buffers, count});
  });
}
kytestore_status_t kytestore_chunk_read_allocated(kytestore_client_t* client, uint64_t id, uint64_t offset,
                                                  uint64_t length, kytestore_read_allocator_t allocate, void* context,
                                                  uint64_t* bytes_read, kytestore_error_t* error) {
  if (bytes_read) *bytes_read = 0;
  return ClientCUtil::Guard(error, [&]() -> Result {
    if (!client || !allocate || !bytes_read) return ClientCUtil::Invalid();
    auto result = client->core->ReadAllocated(id, offset, length, allocate, context);
    if (result.ok()) *bytes_read = length;
    return result;
  });
}
kytestore_status_t kytestore_chunk_get_info(kytestore_client_t* client, uint64_t id, kytestore_chunk_info_t* output,
                                            kytestore_error_t* error) {
  return ClientCUtil::ReadInfo(client, output, error,
                               [&](ClientCore& core, auto& info) { return core.GetInfo(id, info); });
}
kytestore_status_t kytestore_chunk_inspect_creation(kytestore_client_t* client, uint64_t id, uint64_t tag,
                                                    kytestore_chunk_info_t* output, kytestore_error_t* error) {
  return ClientCUtil::ReadInfo(client, output, error, [&](ClientCore& core, auto& info) {
    return tag ? core.GetInfo(id, info, tag) : ClientCUtil::Invalid();
  });
}
kytestore_status_t kytestore_chunk_freeze(kytestore_client_t* client, uint64_t id, uint64_t uid, uint64_t epoch,
                                          uint64_t freeze_operation_id, kytestore_chunk_info_t* output,
                                          kytestore_error_t* error) {
  return ClientCUtil::ReadInfo(client, output, error, [&](ClientCore& core, auto& info) {
    return core.FreezeChunk(id, uid, {epoch, freeze_operation_id}, info);
  });
}
kytestore_status_t kytestore_chunk_sync(kytestore_client_t* client, uint64_t id, uint64_t uid, uint64_t end,
                                        kytestore_error_t* error) {
  return ClientCUtil::Guard(error,
                            [&] { return client ? client->core->SyncChunk(id, uid, end) : ClientCUtil::Invalid(); });
}
kytestore_status_t kytestore_chunk_trim_clusters(kytestore_client_t* client, uint64_t id, uint64_t uid,
                                                 const kytestore_page_range_t* pages, size_t count,
                                                 kytestore_error_t* error) {
  return ClientCUtil::Guard(error, [&] {
    using kytestore::wire::TrimFrame;
    if (!client || !pages || !uid || !count || count > TrimFrame::kMaxRanges) return ClientCUtil::Invalid();
    const auto encoded = TrimFrame::Encode({pages, count});
    return client->core->TrimClusters(id, uid,
                                      {reinterpret_cast<const char*>(encoded.data()), count * sizeof(TrimFrame::Pair)});
  });
}
kytestore_status_t kytestore_chunk_trim(kytestore_client_t* client, uint64_t id, uint64_t unique_id, uint64_t offset,
                                        uint64_t length, kytestore_error_t* error) {
  return ClientCUtil::Guard(
      error, [&] { return client ? client->core->Trim(id, unique_id, offset, length) : ClientCUtil::Invalid(); });
}
kytestore_status_t kytestore_chunk_seal(kytestore_client_t* client, uint64_t id, uint64_t size, uint64_t revision,
                                        uint64_t time, uint64_t uid, kytestore_seal_info_t* info,
                                        kytestore_error_t* error) {
  if (info) *info = {size, revision, time, UINT64_MAX, uid, 0};
  return ClientCUtil::Guard(error, [&] {
    return client && info && uid && revision && size <= uint64_t(INT64_MAX) ? client->core->Seal(id, *info)
                                                                            : ClientCUtil::Invalid();
  });
}
kytestore_status_t kytestore_chunk_seal_batch(kytestore_client_t* client, uint64_t cluster_id,
                                              const kytestore_disk_seal_t* seals, size_t count, uint64_t* confirmed,
                                              kytestore_error_t* error) {
  if (confirmed) *confirmed = 0;
  return ClientCUtil::Guard(error, [&] {
    if (!client || !cluster_id || !seals || !count || count > kytestore::protocol::kDiskSealBatch)
      return ClientCUtil::Invalid();
    auto body = kytestore::wire::FrameCodec::EncodeSealBatch({seals, count});
    return client->core->SealBatch(seals[0].chunk, cluster_id, body, confirmed);
  });
}
kytestore_status_t kytestore_chunk_seal_frozen(kytestore_client_t* client, uint64_t id, uint64_t size,
                                               uint64_t revision, uint64_t time, uint64_t uid, uint64_t epoch,
                                               uint64_t freeze_operation_id, kytestore_seal_info_t* info,
                                               kytestore_error_t* error) {
  if (info) *info = {size, revision, time, UINT64_MAX, uid, 0};
  return ClientCUtil::Guard(error, [&] {
    return client && info && uid && revision && epoch && freeze_operation_id && size <= uint64_t(INT64_MAX)
               ? client->core->Seal(id, *info, {epoch, freeze_operation_id})
               : ClientCUtil::Invalid();
  });
}
kytestore_status_t kytestore_chunk_notify_delete(kytestore_client_t* client, uint64_t id, uint64_t uid,
                                                 kytestore_error_t* error) {
  return ClientCUtil::Guard(error,
                            [&] { return client ? client->core->Delete(id, uid, true) : ClientCUtil::Invalid(); });
}
kytestore_status_t kytestore_chunk_delete(kytestore_client_t* client, uint64_t id, uint64_t unique_id,
                                          kytestore_error_t* error) {
  return ClientCUtil::Guard(error,
                            [&] { return client ? client->core->Delete(id, unique_id) : ClientCUtil::Invalid(); });
}
}
