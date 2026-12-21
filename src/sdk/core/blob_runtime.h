#pragma once
#include "blob_connections.h"
#include "blob_read_activity.h"
#include "blob_read_maps.h"
#include "blob_sessions.h"

namespace kytestore::blob {
struct BlobRuntime : std::enable_shared_from_this<BlobRuntime> {
  BlobRuntime(std::vector<ChunkServerEndpoint> coordinators, const kytestore_blob_sdk_options_t& options,
              kytestore_blob_io_options_t io, TransportProtocol transport_protocol, kytestore_rdma_params_t rdma,
              BlobIoPlan::Disk disk)
      : memory(options.max_memory_bytes ? options.max_memory_bytes : KYTESTORE_BLOB_DEFAULT_MEMORY_BYTES),
        base(memory),
        metrics(disk.distribute_reads),
        directory(
            memory, std::move(coordinators),
            options.request_timeout_ms ? options.request_timeout_ms : uint32_t{KYTESTORE_BLOB_DEFAULT_TIMEOUT_MS}),
        read_timeout_ms(io.read_timeout_ms ? io.read_timeout_ms : uint32_t{KYTESTORE_BLOB_DEFAULT_IO_TIMEOUT_MS}),
        write_timeout_ms(io.write_timeout_ms ? io.write_timeout_ms : uint32_t{KYTESTORE_BLOB_DEFAULT_IO_TIMEOUT_MS}),
        max_ec_append_batch_bytes(io.max_ec_append_batch_bytes
                                      ? io.max_ec_append_batch_bytes
                                      : uint32_t{KYTESTORE_BLOB_DEFAULT_EC_APPEND_BATCH_BYTES}),
        read_maps(directory, metrics, memory),
        scheduler(
            memory, options.io_threads ? options.io_threads : uint32_t{KYTESTORE_BLOB_DEFAULT_IO_THREADS},
            options.max_inflight_rpcs ? options.max_inflight_rpcs : uint32_t{KYTESTORE_BLOB_DEFAULT_INFLIGHT_RPCS},
            disk),
        disks(*this, directory, metrics, memory, scheduler,
              options.read_source_timeout_ms ? options.read_source_timeout_ms
                                             : uint32_t{KYTESTORE_BLOB_DEFAULT_READ_SOURCE_TIMEOUT_MS},
              options.read_source_cooldown_ms ? options.read_source_cooldown_ms
                                              : uint32_t{KYTESTORE_BLOB_DEFAULT_READ_SOURCE_COOLDOWN_MS},
              disk, transport_protocol, rdma),
        sessions(directory, memory, scheduler) {
    base.Grow(sizeof(BlobRuntime) + 1024 + 8 * options.coordinator_endpoints.size);
  }
  Status UnlinkByPrefix(uint16_t ns, std::string_view prefix, const kytestore_blob_unlink_options_t& options,
                        kytestore_blob_unlink_result_t& result);
  Status Truncate(BlobId, uint64_t end);
  Status FTruncate(BlobId, uint64_t before, uint64_t& first);
  void DeliverReleased(BlobId, kyte::meta::RangeRelease, BlobDirectory::Lease) noexcept;
  memory::InstanceBudget memory;             // Budget shared by all handles of this SDK.
  memory::InstanceBudget::Lease base;        // Base memory charged to the runtime.
  BlobMetrics metrics;                       // SDK-local counters.
  BlobDirectory directory;                   // Coordinator discovery and MS calls.
  const uint32_t read_timeout_ms;            // Default end-to-end budget per read.
  const uint32_t write_timeout_ms;           // Default send budget per append.
  const uint32_t max_ec_append_batch_bytes;  // Logical byte ceiling across complete stripes per dispatch.
  BlobReadMaps read_maps;                    // Shared read-map refresh coordinator.
  BlobScheduler scheduler;                   // Shared by handle jobs, network lanes, local cache and lease timers.
  BlobConnections disks;                     // Reusable disk clients and source state.
  BlobSessions sessions;                     // Writer-session renewal scheduler.
  BlobReadActivity read_activity;            // Live multi-packet EC scans used to plan reads across this SDK's handles.
};

}  // namespace kytestore::blob
