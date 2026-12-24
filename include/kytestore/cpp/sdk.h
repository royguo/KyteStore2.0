#pragma once
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <new>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "kytestore/c/lease.h"
#include "kytestore/cpp/blob_types.h"
#include "kytestore/cpp/runtime.h"
#include "kytestore/cpp/status.h"

namespace kytestore {
using BlobAppendResult = kytestore_blob_append_result_t;
using BlobReadRange = kytestore_blob_read_range_t;

enum class BlobOpenMode : uint32_t {
  ReadOnly = KYTESTORE_BLOB_READ_ONLY,  // Independent reads complete in ready order.
  Append = KYTESTORE_BLOB_APPEND,
  ReadOnlyOrdered = KYTESTORE_BLOB_READ_ONLY_ORDERED  // Parallel reads with FIFO callbacks.
};

using RdmaParams = kytestore_rdma_params_t;
using RdmaQpInfo = kytestore_rdma_qp_info_t;

enum class ChunkCachePolicy { Lru = KYTESTORE_BLOB_CACHE_LRU };

struct SdkOptions {
  std::string_view coordinator_endpoints{};  // Comma-separated Coordinator seed addresses used for discovery.
  uint32_t request_timeout_ms =
      KYTESTORE_BLOB_DEFAULT_TIMEOUT_MS;  // Deadline for a control-plane call in milliseconds.
  uint32_t read_source_timeout_ms =
      KYTESTORE_BLOB_DEFAULT_READ_SOURCE_TIMEOUT_MS;  // Deadline for one physical read source in milliseconds.
  uint32_t read_source_cooldown_ms =
      KYTESTORE_BLOB_DEFAULT_READ_SOURCE_COOLDOWN_MS;  // Read-source and shared disk retry interval in milliseconds.
  uint64_t max_memory_bytes =
      KYTESTORE_BLOB_DEFAULT_MEMORY_BYTES;  // Managed memory budget shared by this SDK's handles in bytes.
  uint32_t io_threads = 0;                  // Optional Photon worker count within the remaining CPU budget.
  uint32_t max_inflight_rpcs = 0;  // Physical CS RPC budget across all disks. Zero sizes it from workers and memory.
  uint32_t read_timeout_ms = KYTESTORE_BLOB_DEFAULT_IO_TIMEOUT_MS;   // End-to-end read deadline in milliseconds.
  uint32_t write_timeout_ms = KYTESTORE_BLOB_DEFAULT_IO_TIMEOUT_MS;  // Append send deadline in milliseconds.
  // Per-disk RPC lane limit. Zero selects six per network worker up to 24, or eight without a CPU budget.
  uint32_t connections_per_disk = 0;
  // Maximum logical Blob bytes per cross-stripe Append batch. Zero selects 1 MiB. Use 1 to send stripes separately.
  uint32_t max_ec_append_batch_bytes = KYTESTORE_BLOB_DEFAULT_EC_APPEND_BATCH_BYTES;
  std::string_view chunk_cache_dir{};       // Local SSD directory shared by this SDK's handles.
  uint64_t chunk_cache_capacity_bytes = 0;  // Cache data and checksum byte budget. Zero disables caching.
  uint32_t chunk_cache_block_bytes = KYTESTORE_BLOB_DEFAULT_CACHE_BLOCK_BYTES;  // Chunk bytes per eviction file.
  ChunkCachePolicy chunk_cache_policy = ChunkCachePolicy::Lru;     // Eviction order shared by the SDK handles.
  TransportProtocol transport_protocol = TransportProtocol::kTCP;  // First protocol to try for a CS data connection.
  RdmaParams rdma_params{};  // Per-instance requests. Each zero field selects automatic sizing.
  uint32_t cpu_budget = 0;   // CPU budget for shared IO workers. Zero defaults to two.
  // Idle time for data lanes and additional RTC sockets in milliseconds. Zero selects the default.
  uint32_t connection_idle_timeout_ms = KYTESTORE_BLOB_DEFAULT_CONNECTION_IDLE_TIMEOUT_MS;
};

struct UnlinkOptions {
  uint32_t page_size = KYTESTORE_BLOB_NAME_PAGE_MAX;                 // Bindings per page, up to 256. Zero selects 256.
  uint32_t concurrency = KYTESTORE_BLOB_DEFAULT_UNLINK_CONCURRENCY;  // Parallel unlinks, up to 64. Zero selects 8.
  uint32_t max_pages = 0;         // Maximum pages in this call. Zero scans all pages.
  std::string_view after_name{};  // Exclusive cursor under the same prefix, borrowed during this call.
  std::function<Status()>
      check_page{};  // Optional synchronous check after listing, before unlinking each nonempty page.
};

struct UnlinkResult {
  uint64_t unlinked = 0;   // Removed name bindings in this call.
  uint64_t missing = 0;    // Listed bindings confirmed absent during removal.
  uint64_t failed = 0;     // Failed or unconfirmed bindings, excluding listing and admission errors.
  std::string next_after;  // Exclusive resume cursor before the first unresolved name. Empty on completion.
  bool has_more = false;   // True on a page limit or interrupted scan, even if the resume cursor is empty.
};

struct BlobStat {
  uint64_t capacity_bytes = 0;      // Capacity in retained logical bytes.
  uint64_t used_size_bytes = 0;     // Absolute published EOF in bytes.
  uint64_t first_valid_offset = 0;  // Absolute first retained byte.
  ReplicaType replica_type{};       // Protection scheme set at creation.
  uint32_t link_count = 0;          // Current number of names for this Blob.
  EcLayout ec{};                    // Stripe geometry for EC modes.
  uint16_t replica_count = 0;       // Configured copy count, zero for EC.
};

namespace detail {
inline Status BlobStatus(kytestore_blob_status_t result) noexcept {
  Status status{result.code, {}, result.cause_code};
  if (!status.ok()) {
    try {
      status.message = kytestore_status_label(result.code);
    } catch (const std::bad_alloc&) {
      // The original status must reach the caller even during memory pressure.
    }
  }
  return status;
}
inline kytestore_blob_string_view_t BlobView(std::string_view value) noexcept { return {value.data(), value.size()}; }
}  // namespace detail

inline Status FormatBlobId(BlobId id, std::string& text) {
  char buffer[KYTESTORE_BLOB_ID_TEXT_SIZE + 1];
  auto status = kytestore_blob_id_format(id, buffer);
  text.clear();
  if (status.code == KYTESTORE_OK) {
    try {
      text.assign(buffer, KYTESTORE_BLOB_ID_TEXT_SIZE);
    } catch (const std::bad_alloc&) {
      status.code = KYTESTORE_OUT_OF_MEMORY;
    }
  }
  return detail::BlobStatus(status);
}
inline Status ParseBlobId(std::string_view text, BlobId& id) {
  return detail::BlobStatus(kytestore_blob_id_parse(detail::BlobView(text), &id));
}

// The caller owns this object until Done is called. A completion may run inline or on a shared SDK request worker.
// Return promptly. Blocking or long CPU work can delay unrelated handles and SDK instances in this process.
// Hand expensive work to the application's executor and retain any buffers that work will use.
// A rejected submission leaves ownership with the caller immediately.
class BlobCompletion {
 public:
  virtual ~BlobCompletion() = default;
  virtual void Done(Status final_status) noexcept = 0;

 private:
  friend class BlobHandle;
  kytestore_blob_completion_t Native() noexcept {
    return {[](void* self, kytestore_blob_status_t status) {
              static_cast<BlobCompletion*>(self)->Done(detail::BlobStatus(status));
            },
            this};
  }
};

class BlobHandle {
 public:
  BlobHandle() = default;
  BlobHandle(const BlobHandle&) = delete;
  BlobHandle& operator=(const BlobHandle&) = delete;
  BlobHandle(BlobHandle&& other) noexcept : handle_(std::exchange(other.handle_, nullptr)) {}
  BlobHandle& operator=(BlobHandle&& other) noexcept {
    if (this != &other) {
      kytestore_blob_handle_release(handle_);
      handle_ = std::exchange(other.handle_, nullptr);
    }
    return *this;
  }
  ~BlobHandle() { kytestore_blob_handle_release(handle_); }

  // A final OK supplies the appended range. OutcomeUnknown means some or all
  // bytes may already be present, so replaying data can duplicate the append.
  Status Append(std::string_view data, BlobAppendResult& out, uint32_t timeout_ms = 0) {
    return detail::BlobStatus(
        kytestore_blob_append_with_timeout(handle_, data.data(), data.size(), &out, timeout_ms, {}));
  }
  // Async calls borrow buffers, outputs and the completion until Done. A
  // successful submission delivers the final status exactly once, possibly inline.
  Status AppendAsync(std::string_view data, BlobAppendResult& out, BlobCompletion& done, uint32_t timeout_ms = 0) {
    return detail::BlobStatus(
        kytestore_blob_append_with_timeout(handle_, data.data(), data.size(), &out, timeout_ms, done.Native()));
  }
  Status PRead(uint64_t offset, void* buffer, size_t length, size_t& bytes_read, uint32_t timeout_ms = 0) const {
    return detail::BlobStatus(
        kytestore_blob_pread_with_timeout(handle_, offset, buffer, length, &bytes_read, timeout_ms, {}));
  }
  Status PReadAsync(uint64_t offset, void* buffer, size_t length, size_t& bytes_read, BlobCompletion& done,
                    uint32_t timeout_ms = 0) const {
    return detail::BlobStatus(
        kytestore_blob_pread_with_timeout(handle_, offset, buffer, length, &bytes_read, timeout_ms, done.Native()));
  }
  Status MultiPRead(BlobReadRange* ranges, size_t count, uint32_t timeout_ms = 0) const {
    return detail::BlobStatus(kytestore_blob_multipread_with_timeout(handle_, ranges, count, timeout_ms, {}));
  }
  Status MultiPReadAsync(BlobReadRange* ranges, size_t count, BlobCompletion& done, uint32_t timeout_ms = 0) const {
    return detail::BlobStatus(
        kytestore_blob_multipread_with_timeout(handle_, ranges, count, timeout_ms, done.Native()));
  }
  // Publish the acknowledged EOF for other readers and keep the writer and its active tail open.
  Status SyncBlobMeta(uint64_t& published_end) {
    return detail::BlobStatus(kytestore_blob_sync_meta(handle_, &published_end));
  }
  // The output is borrowed until Done. Check every preceding Append result and the published EOF.
  Status SyncBlobMetaAsync(uint64_t& published_end, BlobCompletion& done) {
    return detail::BlobStatus(kytestore_blob_sync_meta_async(handle_, &published_end, done.Native()));
  }
  Status Close() { return detail::BlobStatus(kytestore_blob_close(handle_)); }
  // Admission closes the FIFO to new I/O. Done follows prior callbacks and, for a writer, the MS decision.
  // A failed close can be retried on the same handle. An empty or closed handle completes inline.
  Status CloseAsync(BlobCompletion& done) {
    return detail::BlobStatus(kytestore_blob_close_async(handle_, done.Native()));
  }

 private:
  friend class Sdk;
  kytestore_blob_handle_t* handle_ = nullptr;
};

class Sdk {
 public:
  Sdk() = default;
  Sdk(const Sdk&) = delete;
  Sdk& operator=(const Sdk&) = delete;
  ~Sdk() { kytestore_blob_client_release(client_); }
  kytestore_blob_client_t* NativeHandle() const noexcept { return client_; }

  // Resolve only the worker, memory and RPC limits. Safe before service discovery.
  static Status PlanRuntime(const SdkOptions& options, BlobSdkRuntime::Plan& plan) noexcept {
    return {kytestore_blob_runtime_plan(options.cpu_budget, options.max_memory_bytes, options.io_threads,
                                        options.max_inflight_rpcs, options.connections_per_disk, &plan),
            {}};
  }
  // Acquiring another view never starts a worker or creates another pool.
  Status GetRuntime(BlobSdkRuntime& out) const {
    kytestore_blob_runtime_t* handle = nullptr;
    if (auto code = kytestore_blob_runtime_acquire(client_, &handle)) return {code, {}};
    try {
      out.runtime_.reset(handle, kytestore_blob_runtime_release);
      return {};
    } catch (const std::bad_alloc&) {
      return {KYTESTORE_OUT_OF_MEMORY, {}};
    }
  }

  // Attempts to reserve the SDK operation-ID range at startup. An unreachable cluster allows offline initialization.
  Status Initialize(const SdkOptions& options) {
    return detail::BlobStatus(kytestore_blob_client_init_with_connection_pool(
        {detail::BlobView(options.coordinator_endpoints), options.request_timeout_ms, options.read_source_timeout_ms,
         options.read_source_cooldown_ms, options.max_memory_bytes, options.io_threads, options.max_inflight_rpcs},
        {options.read_timeout_ms, options.write_timeout_ms, options.connections_per_disk,
         options.max_ec_append_batch_bytes},
        {detail::BlobView(options.chunk_cache_dir), options.chunk_cache_capacity_bytes, options.chunk_cache_block_bytes,
         static_cast<kytestore_blob_cache_policy_t>(options.chunk_cache_policy)},
        static_cast<kytestore_transport_protocol_t>(options.transport_protocol), options.rdma_params,
        options.cpu_budget, options.connection_idle_timeout_ms, &client_));
  }
  Status ProbeAndSetParams(RdmaQpInfo* applied = nullptr) const {
    return detail::BlobStatus(kytestore_blob_probe_and_set_params(client_, applied));
  }
  // Load the same SDK options from a per-instance YAML file. Opens no network connection.
  Status InitializeFromFile(std::string_view path) {
    return detail::BlobStatus(kytestore_blob_client_init_from_file(detail::BlobView(path), &client_));
  }
  // Does not start networking or query a server.
  Status GetConfigJson(std::string& text) const {
    text.clear();
    size_t size = 0;
    auto status = detail::BlobStatus(kytestore_blob_config_json(client_, nullptr, 0, &size));
    if (!status.ok()) return status;
    try {
      text.resize(size);
    } catch (const std::bad_alloc&) {
      return {KYTESTORE_OUT_OF_MEMORY, {}};
    }
    status = detail::BlobStatus(kytestore_blob_config_json(client_, text.data(), size, &size));
    text.resize(status.ok() ? size - 1 : 0);
    return status;
  }
  Status GetMetricsText(std::string& text) const {
    char buffer[KYTESTORE_BLOB_METRICS_TEXT_CAPACITY];
    size_t size = 0;
    auto status = detail::BlobStatus(kytestore_blob_metrics_text(client_, buffer, sizeof(buffer), &size));
    text.clear();
    if (status.ok()) {
      try {
        text.assign(buffer, size - 1);
      } catch (const std::bad_alloc&) {
        return {KYTESTORE_OUT_OF_MEMORY, {}};
      }
    }
    return status;
  }
  Status AcquireLease(uint16_t ns, std::string_view name, uint64_t owner, uint32_t ttl_ms,
                      kytestore_lease_state_t& state) const {
    return detail::BlobStatus(kytestore_blob_change_lease(client_, ns, detail::BlobView(name), KYTESTORE_LEASE_ACQUIRE,
                                                          owner, 0, ttl_ms, {}, &state));
  }
  Status RenewLease(uint16_t ns, std::string_view name, uint32_t ttl_ms, kytestore_lease_state_t& state) const {
    kytestore_lease_state_t next{};
    auto s = detail::BlobStatus(kytestore_blob_change_lease(client_, ns, detail::BlobView(name), KYTESTORE_LEASE_RENEW,
                                                            state.owner, state.fence, ttl_ms, {}, &next));
    if (s.ok()) state = next;
    return s;
  }
  // The overall status covers the RPC. Inspect each result for its own fence in request order.
  Status BatchRenewLeases(uint16_t ns, const std::vector<kytestore_lease_renewal_t>& requests, uint32_t ttl_ms,
                          uint32_t timeout_ms, std::vector<kytestore_lease_renewal_result_t>& results) const {
    if (requests.empty() || requests.size() > KYTESTORE_LEASE_RENEW_BATCH_MAX) return {KYTESTORE_INVALID_ARGUMENT, {}};
    std::vector<kytestore_lease_renewal_result_t> next(requests.size());
    auto s = detail::BlobStatus(kytestore_blob_batch_renew_leases(client_, ns, requests.data(), requests.size(), ttl_ms,
                                                                  timeout_ms, next.data()));
    if (s.ok()) results.swap(next);
    return s;
  }
  Status ReleaseLease(uint16_t ns, std::string_view name, const kytestore_lease_state_t& state) const {
    kytestore_lease_state_t out{};
    return detail::BlobStatus(kytestore_blob_change_lease(client_, ns, detail::BlobView(name), KYTESTORE_LEASE_RELEASE,
                                                          state.owner, state.fence, 0, {}, &out));
  }
  Status PublishLeaseHead(uint16_t ns, std::string_view name, const kytestore_lease_state_t& state, BlobId head) const {
    kytestore_lease_state_t out{};
    return detail::BlobStatus(kytestore_blob_change_lease(client_, ns, detail::BlobView(name), KYTESTORE_LEASE_PUBLISH,
                                                          state.owner, state.fence, 0, head, &out));
  }
  // Read published heads in one snapshot without a grant. Pass strictly increasing IDs.
  // A zero pointer denotes an unpublished slot. Files remain subject to reclamation by the publisher.
  Status InspectLeaseHeads(uint16_t ns, std::string_view directory, const std::vector<uint64_t>& ids,
                           std::vector<BlobId>& heads) const try {
    if (ids.empty() || ids.size() > KYTESTORE_LEASE_HEAD_BATCH_MAX) return {KYTESTORE_INVALID_ARGUMENT, {}};
    std::vector<BlobId> next(ids.size());
    auto s = detail::BlobStatus(kytestore_blob_inspect_lease_heads(client_, ns, detail::BlobView(directory), ids.data(),
                                                                   ids.size(), next.data()));
    if (s.ok()) heads.swap(next);
    return s;
  } catch (const std::bad_alloc&) {
    return {KYTESTORE_OUT_OF_MEMORY, {}};
  }
  // Bind all IDs or none. The ordered heads survive grant changes and are independent of the lease's own head.
  Status BindLeaseHeads(uint16_t ns, std::string_view name, const kytestore_lease_state_t& grant,
                        std::string_view directory, const std::vector<uint64_t>& ids, std::vector<BlobId>& heads) const
      try {
    if (ids.empty() || ids.size() > KYTESTORE_LEASE_HEAD_BATCH_MAX) return {KYTESTORE_INVALID_ARGUMENT, {}};
    std::vector<BlobId> next(ids.size());
    auto s = detail::BlobStatus(kytestore_blob_change_lease_heads(client_, ns, detail::BlobView(name), grant.owner,
                                                                  grant.fence, detail::BlobView(directory), ids.data(),
                                                                  ids.size(), {}, next.data()));
    if (s.ok()) heads.swap(next);
    return s;
  } catch (const std::bad_alloc&) {
    return {KYTESTORE_OUT_OF_MEMORY, {}};
  }
  Status PublishBoundHead(uint16_t ns, std::string_view name, const kytestore_lease_state_t& grant,
                          std::string_view directory, uint64_t id, BlobId head) const {
    if (!head.low) return {KYTESTORE_INVALID_ARGUMENT, {}};
    BlobId result{};
    return detail::BlobStatus(kytestore_blob_change_lease_heads(client_, ns, detail::BlobView(name), grant.owner,
                                                                grant.fence, detail::BlobView(directory), &id, 1, head,
                                                                &result));
  }
  Status InspectLease(uint16_t ns, std::string_view name, kytestore_lease_state_t& state) const {
    return detail::BlobStatus(kytestore_blob_inspect_lease(client_, ns, detail::BlobView(name), &state));
  }
  Status CreateNamespace(uint16_t id, std::string_view name, std::string_view description = {}) const {
    return detail::BlobStatus(
        kytestore_blob_namespace_create(client_, id, detail::BlobView(name), detail::BlobView(description)));
  }
  Status RenameNamespace(uint16_t id, std::string_view name) const {
    return detail::BlobStatus(kytestore_blob_namespace_rename(client_, id, detail::BlobView(name)));
  }
  Status SoftDeleteNamespace(uint16_t id) const {
    return detail::BlobStatus(kytestore_blob_namespace_soft_delete(client_, id));
  }
  // Estimate retained bytes and page-rounded storage from a resolved Blob layout without a service call.
  static Status EstimateBlobUsage(const BlobStat& stat, NamespaceUsage& usage) {
    kytestore_blob_stat_t in{stat.capacity_bytes,
                             stat.used_size_bytes,
                             stat.first_valid_offset,
                             stat.link_count,
                             static_cast<uint16_t>(stat.replica_type),
                             stat.ec,
                             stat.replica_count};
    kytestore_namespace_usage_t result{};
    auto s = detail::BlobStatus(kytestore_blob_estimate_usage(&in, &result));
    if (s.ok()) usage = {result.logical_bytes, result.physical_bytes};
    return s;
  }
  // Zero selects the default namespace. An explicit paged catalog query counts each live Blob once.
  // Concurrent changes can span pages. On failure leave usage unchanged.
  Status GetNamespaceUsage(uint16_t namespace_id, NamespaceUsage& usage) const {
    kytestore_namespace_usage_t result{};
    auto s = detail::BlobStatus(kytestore_blob_namespace_usage(client_, ResolveNamespaceId(namespace_id), &result));
    if (s.ok()) usage = {result.logical_bytes, result.physical_bytes};
    return s;
  }
  Status ListNamespaces(uint16_t after_id, uint32_t limit, NamespacePage& page) const {
    page = {};
    if (!limit || limit > KYTESTORE_NAMESPACE_PAGE_MAX) return detail::BlobStatus({KYTESTORE_INVALID_ARGUMENT, 0});
    try {
      auto slots = std::make_unique<kytestore_namespace_t[]>(limit);
      uint32_t count = 0;
      uint8_t more = 0;
      auto s = kytestore_blob_namespace_list(client_, after_id, limit, slots.get(), &count, &more);
      if (s.code != KYTESTORE_OK) return detail::BlobStatus(s);
      page.entries.reserve(count);
      for (uint32_t i = 0; i < count; ++i)
        page.entries.push_back({slots[i].id, slots[i].name, slots[i].description, slots[i].soft_deleted != 0});
      page.has_more = more != 0;
      return {};
    } catch (const std::bad_alloc&) {
      page = {};
      return detail::BlobStatus({KYTESTORE_OUT_OF_MEMORY, 0});
    }
  }
  Status CreateBlob(const BlobCreateOptions& options, BlobId& id) const {
    return detail::BlobStatus(kytestore_blob_create(
        client_,
        {options.capacity_bytes, static_cast<uint16_t>(options.replica_type), detail::BlobView(options.blob_name),
         options.ec, options.replica_count, options.expected_blob_size_bytes, options.namespace_id},
        &id));
  }
  Status LookupBlobId(std::string_view blob_name, BlobId& id,
                      uint16_t namespace_id = KYTESTORE_DEFAULT_NAMESPACE_ID) const {
    return detail::BlobStatus(
        kytestore_blob_lookup_id_in_namespace(client_, namespace_id, detail::BlobView(blob_name), &id));
  }
  Status HardLinkBlob(BlobId id, std::string_view new_name) const {
    return detail::BlobStatus(kytestore_blob_hard_link(client_, id, detail::BlobView(new_name)));
  }
  // Move the name currently bound to id. Replacement preserves all other hard links to either Blob.
  Status RenameBlob(BlobId id, std::string_view old_name, std::string_view new_name,
                    RenameMode mode = RenameMode::NoReplace) const {
    return detail::BlobStatus(kytestore_blob_rename_with_mode(client_, id, detail::BlobView(old_name),
                                                              detail::BlobView(new_name), static_cast<uint32_t>(mode)));
  }
  Status UnlinkBlob(BlobId id, std::string_view name) const {
    return detail::BlobStatus(kytestore_blob_unlink(client_, id, detail::BlobView(name)));
  }
  // Each unlink checks the listed Blob ID and name. Pages are independent snapshots. A full purge
  // requires the caller to exclude writers. Check the status and partial result before resuming.
  Status UnlinkBlobsByPrefix(uint16_t namespace_id, std::string_view prefix, const UnlinkOptions& options,
                             UnlinkResult& result) const {
    kytestore_blob_unlink_options_t request{options.page_size, options.concurrency,
                                            options.max_pages, detail::BlobView(options.after_name),
                                            nullptr,           nullptr};
    auto check = [&] { return options.check_page(); };
    if (options.check_page) {
      request.context = &check;
      request.check_page = [](void* context) -> kytestore_blob_status_t {
        const auto status = (*static_cast<decltype(check)*>(context))();
        return {status.code, status.cause_code};
      };
    }
    // Reserve before any mutation. The input cursor can borrow the previous result's storage.
    UnlinkResult next;
    try {
      next.next_after.reserve(KYTESTORE_BLOB_NAME_MAX_BYTES);
    } catch (const std::bad_alloc&) {
      result = {};
      return detail::BlobStatus({KYTESTORE_OUT_OF_MEMORY, 0});
    }
    kytestore_blob_unlink_result_t raw{};
    auto status = kytestore_blob_unlink_by_prefix(client_, namespace_id, detail::BlobView(prefix), &request, &raw);
    next.unlinked = raw.unlinked;
    next.missing = raw.missing;
    next.failed = raw.failed;
    next.next_after.assign(raw.next_after.data, raw.next_after.size);
    next.has_more = raw.has_more;
    result = std::move(next);
    return detail::BlobStatus(status);
  }
  Status ListBlobNames(BlobId id, std::string_view after_name, uint32_t limit, BlobNamePage& page) const {
    if (!limit || limit > KYTESTORE_BLOB_NAME_PAGE_MAX) {
      page = {};
      return detail::BlobStatus({KYTESTORE_INVALID_ARGUMENT, KYTESTORE_OK});
    }
    try {
      std::unique_ptr<kytestore_blob_name_entry_t[]> slots(new kytestore_blob_name_entry_t[limit]);
      uint32_t count = 0;
      uint8_t more = 0;
      auto status =
          kytestore_blob_list_names(client_, id, detail::BlobView(after_name), limit, slots.get(), &count, &more);
      // after_name may borrow the last name from the caller's previous page.
      page.names.clear();
      page.has_more = false;
      if (status.code == KYTESTORE_OK) {
        page.names.reserve(count);
        for (uint32_t i = 0; i < count; ++i) page.names.emplace_back(slots[i].data, slots[i].size);
        page.has_more = more != 0;
      }
      return detail::BlobStatus(status);
    } catch (const std::bad_alloc&) {
      page = {};
      return detail::BlobStatus({KYTESTORE_OUT_OF_MEMORY, KYTESTORE_OK});
    }
  }
  Status ListBlobs(std::string_view prefix, std::string_view after_name, uint32_t limit, BlobListPage& page,
                   uint16_t namespace_id = KYTESTORE_DEFAULT_NAMESPACE_ID) const {
    if (!limit || limit > KYTESTORE_BLOB_NAME_PAGE_MAX) {
      page = {};
      return detail::BlobStatus({KYTESTORE_INVALID_ARGUMENT, 0});
    }
    try {
      std::unique_ptr<kytestore_blob_binding_t[]> slots(new kytestore_blob_binding_t[limit]);
      uint32_t count = 0;
      uint8_t more = 0;
      auto s = kytestore_blob_list_in_namespace(client_, namespace_id, detail::BlobView(prefix),
                                                detail::BlobView(after_name), limit, slots.get(), &count, &more);
      // The cursor may refer to an entry in the previous page.
      BlobListPage result;
      result.entries.reserve(count);
      for (uint32_t i = 0; i < count; ++i)
        result.entries.push_back({std::string(slots[i].name.data, slots[i].name.size), slots[i].id});
      result.has_more = more != 0;
      page = std::move(result);
      return detail::BlobStatus(s);
    } catch (const std::bad_alloc&) {
      page = {};
      return detail::BlobStatus({KYTESTORE_OUT_OF_MEMORY, 0});
    }
  }
  Status OpenBlob(BlobId id, BlobOpenMode mode, BlobHandle& out) const {
    return detail::BlobStatus(kytestore_blob_open(client_, id, static_cast<uint32_t>(mode), &out.handle_));
  }
  Status StatBlob(BlobId id, BlobStat& out) const {
    kytestore_blob_stat_t stat{};
    auto status = kytestore_blob_stat(client_, id, &stat);
    out = {stat.capacity_bytes,     stat.used_size_bytes,
           stat.first_valid_offset, static_cast<ReplicaType>(stat.replica_type),
           stat.link_count,         stat.ec,
           stat.replica_count};
    return detail::BlobStatus(status);
  }
  // Shorten the tail to an absolute offset at or above first_valid_offset.
  Status TruncateBlob(BlobId id, uint64_t new_length) const {
    return detail::BlobStatus(kytestore_blob_truncate(client_, id, new_length));
  }
  Status FTruncateBlob(BlobId id, uint64_t before_offset, uint64_t& first_valid_offset) const {
    return detail::BlobStatus(kytestore_blob_ftruncate(client_, id, before_offset, &first_valid_offset));
  }
  // Discard keeps the append offset. Reopen readers to observe the new map.
  Status DiscardBlob(BlobId id, uint64_t offset, uint64_t length) const {
    const BlobRange range{offset, length};
    return detail::BlobStatus(kytestore_blob_discard(client_, id, &range, 1));
  }
  Status DiscardBlob(BlobId id, const std::vector<BlobRange>& ranges) const {
    return detail::BlobStatus(kytestore_blob_discard(client_, id, ranges.data(), ranges.size()));
  }
  Status DeleteBlob(BlobId id) const { return detail::BlobStatus(kytestore_blob_delete(client_, id)); }

 private:
  kytestore_blob_client_t* client_ = nullptr;
};
}  // namespace kytestore
