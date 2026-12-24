#include <algorithm>
#include <array>
#include <new>
#include <span>
#include <stdexcept>

#include "common/system_util.h"
#include "coordinator/membership.h"
#include "kytestore/c/blob.h"
#include "kytestore/c/io_limits.h"
#include "kytestore/config/registry.h"
#include "metaserver/blob_usage.h"
#include "sdk/c_api/client_handle.h"
#include "sdk/core/blob_directory.h"
#include "sdk/core/blob_handle.h"

struct kytestore_blob_handle {
  // The close callback can outlive this wrapper. Keep the state slot independent of its caller-owned address.
  std::shared_ptr<kytestore::blob::BlobHandleSlot> slot = std::make_shared<kytestore::blob::BlobHandleSlot>();
};

namespace kytestore::blob {
class BlobClient {
 public:
  static constexpr kytestore_blob_status_t Ok{KYTESTORE_OK, KYTESTORE_OK};
  static constexpr kytestore_blob_status_t Invalid{KYTESTORE_INVALID_ARGUMENT, KYTESTORE_OK};
  static constexpr kytestore_blob_status_t Closed{KYTESTORE_CLOSED, KYTESTORE_OK};

  template <class F>
  static kytestore_blob_status_t Guard(F&& fun) noexcept {
    try {
      return fun();
    } catch (const std::bad_alloc&) {
      return {KYTESTORE_OUT_OF_MEMORY, 0};
    } catch (const kyte::meta::StoreFailure& error) {
      return {error.status.code, error.status.cause_code};
    } catch (...) {
      return {KYTESTORE_INTERNAL, 0};
    }
  }
  static kytestore_blob_status_t Public(const Status& s) noexcept { return {s.code, s.cause_code}; }

  static kytestore_blob_status_t Catalog(kytestore_blob_client_t* client, kyte::protocol::MetaCatalogWire::Op op,
                                         BlobCreateOptions options, BlobId& id) noexcept {
    try {
      const auto status = client->runtime->directory.Catalog(op, options, id);
      return {static_cast<kytestore_status_t>(status.code), static_cast<kytestore_status_t>(status.cause)};
    } catch (const std::bad_alloc&) {
      return {KYTESTORE_OUT_OF_MEMORY, KYTESTORE_OK};
    }
  }
  template <class... Inputs>
  static kytestore_blob_status_t NamespaceMutation(kytestore_blob_client_t* client, kyte::protocol::MetaIoWire::Op op,
                                                   uint16_t id, Inputs... inputs) {
    if (!client) return Closed;
    if (!id) return Invalid;
    return Guard([&] {
      std::monostate out;
      return Public(client->runtime->directory.Request(op, {}, out, id, inputs...));
    });
  }
  template <class Action>
  static kytestore_blob_status_t Metadata(kytestore_blob_client_t* client, BlobId id, Action&& action) {
    if (!client) return Closed;
    if (!kyte::meta::BlobValidation::ValidId(id)) return Invalid;
    if (!client->runtime->directory.Matches(id)) return {KYTESTORE_CLUSTER_MISMATCH, KYTESTORE_OK};
    return Guard([&] { return Public(action(client->runtime->directory)); });
  }
};
}  // namespace kytestore::blob

using kyte::meta::BlobValidation;
using kytestore::blob::BlobClient;

kytestore_blob_status_t kytestore_blob_change_lease(kytestore_blob_client_t* client, uint16_t ns,
                                                    kytestore_blob_string_view_t resource,
                                                    kytestore_lease_action_t action, uint64_t owner, uint64_t fence,
                                                    uint32_t ttl_ms, kytestore_blob_id_t head,
                                                    kytestore_lease_state_t* out) {
  if (!out) return BlobClient::Invalid;
  *out = {};
  if (!client) return BlobClient::Closed;
  if (!BlobValidation::ValidName(resource)) return BlobClient::Invalid;
  return BlobClient::Guard([&] {
    if (action == KYTESTORE_LEASE_RENEW) {
      if (head.high || head.low) return BlobClient::Invalid;
      return BlobClient::Public(client->runtime->directory.Request(
          kyte::protocol::MetaIoWire::Op::RenewNamedLease, {}, *out, kytestore::ResolveNamespaceId(ns),
          std::string_view(resource.data, resource.size), owner, fence, ttl_ms));
    }
    return BlobClient::Public(client->runtime->directory.Request(
        kyte::protocol::MetaIoWire::Op::ChangeLease, {}, *out, kytestore::ResolveNamespaceId(ns),
        std::string_view(resource.data, resource.size), uint32_t(action), owner, fence, ttl_ms, head));
  });
}
kytestore_blob_status_t kytestore_blob_batch_renew_leases(kytestore_blob_client_t* client, uint16_t ns,
                                                          const kytestore_lease_renewal_t* requests, size_t count,
                                                          uint32_t ttl_ms, uint32_t timeout_ms,
                                                          kytestore_lease_renewal_result_t* results) {
  if (!client) return BlobClient::Closed;
  if (!requests || !results || !count || count > KYTESTORE_LEASE_RENEW_BATCH_MAX || !ttl_ms ||
      ttl_ms > KYTESTORE_LEASE_MAX_TTL_MS || !timeout_ms)
    return BlobClient::Invalid;
  for (const auto& item : std::span(requests, count))
    if (!BlobValidation::ValidName(item.resource) || !item.owner || !item.fence) return BlobClient::Invalid;
  return BlobClient::Guard([&]() -> kytestore_blob_status_t {
    using kytestore::blob::BlobDeadline;
    BlobDeadline limit(BlobDeadline::Current().Capped(uint64_t{timeout_ms} * 1000));
    std::vector<kytestore_lease_renewal_result_t> out;
    auto s = client->runtime->directory.Request(kyte::protocol::MetaIoWire::Op::BatchRenewLeases, {}, out,
                                                kytestore::ResolveNamespaceId(ns), ttl_ms,
                                                std::vector<kytestore_lease_renewal_t>(requests, requests + count));
    if (!s.ok()) return BlobClient::Public(s);
    if (out.size() != count) return {KYTESTORE_PROTOCOL_ERROR, 0};
    for (size_t i = 0; i < count; ++i) {
      if (out[i].code == KYTESTORE_CONFLICT) continue;
      const auto& state = out[i].state;
      if (out[i].code || state.owner != requests[i].owner || state.fence != requests[i].fence || !state.expires_us)
        return {KYTESTORE_PROTOCOL_ERROR, 0};
    }
    std::copy(out.begin(), out.end(), results);
    return BlobClient::Ok;
  });
}

kytestore_blob_status_t kytestore_blob_inspect_lease_heads(kytestore_blob_client_t* client, uint16_t ns,
                                                           kytestore_blob_string_view_t directory, const uint64_t* ids,
                                                           size_t count, kytestore_blob_id_t* results) {
  if (!client) return BlobClient::Closed;
  if (!ids || !results || !count || count > KYTESTORE_LEASE_HEAD_BATCH_MAX || !BlobValidation::ValidName(directory))
    return BlobClient::Invalid;
  for (size_t i = 1; i < count; ++i)
    if (ids[i] <= ids[i - 1]) return BlobClient::Invalid;
  return BlobClient::Guard([&]() -> kytestore_blob_status_t {
    std::vector<kytestore_blob_id_t> out;
    auto status = BlobClient::Public(client->runtime->directory.Request(
        kyte::protocol::MetaIoWire::Op::InspectLeaseHeads, {}, out, kytestore::ResolveNamespaceId(ns),
        std::string_view(directory.data, directory.size), std::vector<uint64_t>(ids, ids + count)));
    if (status.code) return status;
    if (out.size() != count) return {KYTESTORE_PROTOCOL_ERROR, KYTESTORE_OK};
    std::copy(out.begin(), out.end(), results);
    return status;
  });
}

kytestore_blob_status_t kytestore_blob_change_lease_heads(kytestore_blob_client_t* client, uint16_t ns,
                                                          kytestore_blob_string_view_t parent, uint64_t owner,
                                                          uint64_t fence, kytestore_blob_string_view_t directory,
                                                          const uint64_t* ids, size_t count, kytestore_blob_id_t head,
                                                          kytestore_blob_id_t* results) {
  if (!client) return BlobClient::Closed;
  if (!ids || !results || !count || count > KYTESTORE_LEASE_HEAD_BATCH_MAX || !owner || !fence ||
      !BlobValidation::ValidName(parent) || !BlobValidation::ValidName(directory))
    return BlobClient::Invalid;
  return BlobClient::Guard([&]() -> kytestore_blob_status_t {
    std::vector<kytestore_blob_id_t> out;
    auto status = BlobClient::Public(client->runtime->directory.Request(
        kyte::protocol::MetaIoWire::Op::ChangeLeaseHeads, {}, out, kytestore::ResolveNamespaceId(ns),
        std::string_view(parent.data, parent.size), owner, fence, std::string_view(directory.data, directory.size),
        std::vector<uint64_t>(ids, ids + count), head));
    if (status.code) return status;
    if (out.size() != count) return {KYTESTORE_PROTOCOL_ERROR, KYTESTORE_OK};
    std::copy(out.begin(), out.end(), results);
    return status;
  });
}
kytestore_blob_status_t kytestore_blob_inspect_lease(kytestore_blob_client_t* client, uint16_t ns,
                                                     kytestore_blob_string_view_t resource,
                                                     kytestore_lease_state_t* out) {
  if (!out) return BlobClient::Invalid;
  *out = {};
  if (!client) return BlobClient::Closed;
  if (!BlobValidation::ValidName(resource)) return BlobClient::Invalid;
  return BlobClient::Guard([&] {
    return BlobClient::Public(client->runtime->directory.Request(kyte::protocol::MetaIoWire::Op::InspectLease, {}, *out,
                                                                 kytestore::ResolveNamespaceId(ns),
                                                                 std::string_view(resource.data, resource.size)));
  });
}

kytestore_blob_status_t kytestore_blob_id_format(kytestore_blob_id_t id, char* text) {
  if (!text) return BlobClient::Invalid;
  if (!BlobValidation::ValidId(id)) {
    text[0] = '\0';
    return BlobClient::Invalid;
  }
  kytestore::SystemUtil::FormatStorageId(id.high, id.low, text);
  text[KYTESTORE_BLOB_ID_TEXT_SIZE] = '\0';
  return BlobClient::Ok;
}

kytestore_blob_status_t kytestore_blob_id_parse(kytestore_blob_string_view_t text, kytestore_blob_id_t* id) {
  if (!id) return BlobClient::Invalid;
  *id = {};
  kytestore_blob_id_t parsed{};
  if (!text.data || !kytestore::SystemUtil::ParseStorageId({text.data, text.size}, parsed.high, parsed.low) ||
      !BlobValidation::ValidId(parsed))
    return BlobClient::Invalid;
  *id = parsed;
  return BlobClient::Ok;
}

kytestore_blob_status_t kytestore_blob_client_init(kytestore_blob_sdk_options_t options,
                                                   kytestore_blob_client_t** client) {
  return kytestore_blob_client_init_with_io_options(options, {}, client);
}
kytestore_blob_status_t kytestore_blob_client_init_with_io_options(kytestore_blob_sdk_options_t options,
                                                                   kytestore_blob_io_options_t io,
                                                                   kytestore_blob_client_t** client) {
  return kytestore_blob_client_init_with_cache_options(options, io, {}, client);
}
kytestore_blob_status_t kytestore_blob_client_init_with_cache_options(kytestore_blob_sdk_options_t options,
                                                                      kytestore_blob_io_options_t io,
                                                                      kytestore_blob_cache_options_t cache,
                                                                      kytestore_blob_client_t** client) {
  return kytestore_blob_client_init_with_transport(options, io, cache, KYTESTORE_TRANSPORT_TCP, client);
}
kytestore_blob_status_t kytestore_blob_client_init_with_transport(kytestore_blob_sdk_options_t options,
                                                                  kytestore_blob_io_options_t io,
                                                                  kytestore_blob_cache_options_t cache,
                                                                  kytestore_transport_protocol_t transport_protocol,
                                                                  kytestore_blob_client_t** client) {
  return kytestore_blob_client_init_with_rdma_params(options, io, cache, transport_protocol, {}, client);
}
kytestore_blob_status_t kytestore::blob::StartClient(kytestore_blob_sdk_options_t options,
                                                     kytestore_blob_io_options_t io,
                                                     kytestore_blob_cache_options_t cache,
                                                     kytestore_transport_protocol_t transport_protocol,
                                                     kytestore_rdma_params_t params, kytestore_blob_client_t** client,
                                                     config::Registry& registered, BlobIoPlan::Disk disk) {
  if (cache.directory.size && (!cache.directory.data || memchr(cache.directory.data, 0, cache.directory.size)))
    return BlobClient::Invalid;
  if (bool(cache.directory.size) != bool(cache.capacity_bytes) ||
      (cache.capacity_bytes && cache.capacity_bytes < 8192) || (cache.block_bytes && cache.block_bytes % 4096))
    return BlobClient::Invalid;
  if (options.io_threads > KYTESTORE_BLOB_MAX_IO_THREADS ||
      options.max_inflight_rpcs > KYTESTORE_BLOB_MAX_INFLIGHT_RPCS)
    return BlobClient::Invalid;
  auto endpoints = options.coordinator_endpoints;
  if (!client || *client || !endpoints.data || !endpoints.size) return BlobClient::Invalid;
  try {
    std::vector<kytestore::ChunkServerEndpoint> parsed;
    if (!kyte::coordinator::MembershipPolicy::ParseEndpoints({endpoints.data, endpoints.size}, parsed).ok())
      return BlobClient::Invalid;
    auto runtime = std::make_shared<kytestore::blob::BlobRuntime>(
        std::move(parsed), options, io, static_cast<kytestore::TransportProtocol>(transport_protocol), params, disk);
    if (cache.capacity_bytes) {
#ifdef KYTE_BLOB_DATA_CLIENT
      const auto status = runtime->disks.InitCache(cache);
      if (status != KYTESTORE_OK) return {status, KYTESTORE_OK};
#else
      return {KYTESTORE_UNSUPPORTED, KYTESTORE_OK};
#endif
    }
    runtime->directory.PrimeOperationIds();
    const auto workers = runtime->disks.WorkersPerDisk();
    registered.Observe("io-workers-per-disk", workers, workers, "runtime", "Maximum CS network workers for one disk.")
        .Source("derived")
        .Default("auto")
        .DependsOn({"cpu-budget", "io-threads", "connections-per-disk", "max-inflight-rpcs"});
    const auto task_limit = runtime->scheduler.Plugins().limit;
    registered
        .Observe("plugin-task-limit", task_limit, task_limit, "runtime",
                 "Maximum queued, running and suspended plugin jobs.")
        .Source("derived")
        .Default("auto")
        .DependsOn({"max-memory-bytes"});
    const auto batches = runtime->disks.ReadBatchLimit();
    registered
        .Observe("read-batch-limit", batches, batches, "runtime",
                 "Maximum concurrent read batches per read-only handle.")
        .Source("derived")
        .Default("auto")
        .DependsOn({"io-threads", "connections-per-disk", "max-inflight-rpcs", "max-memory-bytes"});
    *client = new kytestore_blob_client{config::Json(registered.Rows()), std::move(runtime)};
    return BlobClient::Ok;
  } catch (const std::length_error&) {
    return {KYTESTORE_LENGTH_OVERFLOW, KYTESTORE_OK};
  } catch (const std::bad_alloc&) {
    return {KYTESTORE_OUT_OF_MEMORY, KYTESTORE_OK};
  }
}

kytestore_blob_status_t kytestore_blob_probe_and_set_params(kytestore_blob_client_t* client,
                                                            kytestore_rdma_qp_info_t* applied) {
  if (applied) *applied = {};
  if (!client) return BlobClient::Closed;
#ifdef KYTE_ENABLE_RDMA
  return BlobClient::Guard([&] { return BlobClient::Public(client->runtime->disks.ProbeAndSetParams(applied)); });
#else
  return {KYTESTORE_UNSUPPORTED, KYTESTORE_OK};
#endif
}
kytestore_blob_status_t kytestore_blob_config_json(kytestore_blob_client_t* client, char* output, size_t capacity,
                                                   size_t* required) {
  if (required) *required = 0;
  if (!client) return BlobClient::Closed;
  if (!required || (!output && capacity)) return BlobClient::Invalid;
  *required = client->config_json.size() + 1;
  if (output) {
    if (capacity < *required) return BlobClient::Invalid;
    std::memcpy(output, client->config_json.c_str(), *required);
  }
  return BlobClient::Ok;
}
kytestore_blob_status_t kytestore_blob_metrics_text(kytestore_blob_client_t* client, char* output, size_t capacity,
                                                    size_t* required) {
  if (required) *required = 0;
  if (!client) return BlobClient::Closed;
  if (!required || (!output && capacity)) return BlobClient::Invalid;
  return BlobClient::Guard([&] {
    const auto text = client->runtime->metrics.OpenMetrics(client->runtime->memory, client->runtime->disks.Stats(),
                                                           client->runtime->scheduler.Plugins());
    *required = text.size() + 1;
    if (output) {
      if (capacity < *required) return BlobClient::Invalid;
      std::memcpy(output, text.c_str(), *required);
    }
    return BlobClient::Ok;
  });
}
void kytestore_blob_client_release(kytestore_blob_client_t* client) { delete client; }
void kytestore_blob_handle_release(kytestore_blob_handle_t* handle) { delete handle; }

kytestore_blob_status_t kytestore_blob_create(kytestore_blob_client_t* client, kytestore_blob_create_options_t options,
                                              kytestore_blob_id_t* id) {
  if (!id) return BlobClient::Invalid;
  *id = {};
  if (!client) return BlobClient::Closed;
  const auto code = BlobValidation::ValidateCreate(options);
  if (code != KYTESTORE_OK) return {code, KYTESTORE_OK};
  return BlobClient::Catalog(client, kyte::protocol::MetaCatalogWire::Op::Create,
                             {options.capacity_bytes,
                              static_cast<kytestore::ReplicaType>(options.replica_type),
                              {options.blob_name.data, options.blob_name.size},
                              options.ec,
                              options.replica_count,
                              options.expected_blob_size_bytes,
                              kytestore::ResolveNamespaceId(options.namespace_id)},
                             *id);
}

kytestore_blob_status_t kytestore_blob_lookup_id(kytestore_blob_client_t* client,
                                                 kytestore_blob_string_view_t blob_name, kytestore_blob_id_t* id) {
  return kytestore_blob_lookup_id_in_namespace(client, KYTESTORE_DEFAULT_NAMESPACE_ID, blob_name, id);
}
kytestore_blob_status_t kytestore_blob_lookup_id_in_namespace(kytestore_blob_client_t* client, uint16_t namespace_id,
                                                              kytestore_blob_string_view_t blob_name,
                                                              kytestore_blob_id_t* id) {
  if (!id) return BlobClient::Invalid;
  *id = {};
  if (!client) return BlobClient::Closed;
  if (!BlobValidation::ValidName(blob_name)) return BlobClient::Invalid;
  return BlobClient::Catalog(
      client, kyte::protocol::MetaCatalogWire::Op::Lookup,
      {0, {}, {blob_name.data, blob_name.size}, {}, 0, 0, kytestore::ResolveNamespaceId(namespace_id)}, *id);
}

kytestore_blob_status_t kytestore_blob_rename(kytestore_blob_client_t* client, kytestore_blob_id_t id,
                                              kytestore_blob_string_view_t old_name,
                                              kytestore_blob_string_view_t new_name) {
  return kytestore_blob_rename_with_mode(client, id, old_name, new_name, KYTESTORE_BLOB_RENAME_NO_REPLACE);
}

kytestore_blob_status_t kytestore_blob_rename_with_mode(kytestore_blob_client_t* client, kytestore_blob_id_t id,
                                                        kytestore_blob_string_view_t old_name,
                                                        kytestore_blob_string_view_t new_name, uint32_t mode) {
  const auto policy = static_cast<kytestore::RenameMode>(mode);
  if (!BlobValidation::ValidRenameMode(policy) || !BlobValidation::ValidName(old_name) ||
      !BlobValidation::ValidName(new_name))
    return BlobClient::Invalid;
  return BlobClient::Metadata(client, id, [&](auto& directory) {
    return directory.Rename(id, {old_name.data, old_name.size}, {new_name.data, new_name.size}, policy);
  });
}

kytestore_blob_status_t kytestore_blob_hard_link(kytestore_blob_client_t* client, kytestore_blob_id_t id,
                                                 kytestore_blob_string_view_t new_name) {
  if (!BlobValidation::ValidName(new_name)) return BlobClient::Invalid;
  return BlobClient::Metadata(client, id, [&](auto& directory) {
    std::monostate result;
    kyte::meta::OperationId operation{};
    return directory.RequestWhenReady(operation, kyte::protocol::MetaIoWire::Op::HardLink, id, result, id,
                                      std::string_view(new_name.data, new_name.size));
  });
}

kytestore_blob_status_t kytestore_blob_unlink(kytestore_blob_client_t* client, kytestore_blob_id_t id,
                                              kytestore_blob_string_view_t name) {
  if (!BlobValidation::ValidName(name)) return BlobClient::Invalid;
  return BlobClient::Metadata(
      client, id, [&](auto& directory) { return directory.Remove(id, std::string_view(name.data, name.size)); });
}

kytestore_blob_status_t kytestore_blob_unlink_by_prefix(kytestore_blob_client_t* client, uint16_t ns,
                                                        kytestore_blob_string_view_t prefix,
                                                        const kytestore_blob_unlink_options_t* options,
                                                        kytestore_blob_unlink_result_t* result) {
  if (!result) return BlobClient::Invalid;
  // The input cursor can point into the previous result. Publish progress only after all borrowed views expire.
  kytestore_blob_unlink_result_t progress{};
  const auto status = BlobClient::Guard([&]() -> kytestore_blob_status_t {
    auto opts = options ? *options : kytestore_blob_unlink_options_t{};
    if (!opts.page_size) opts.page_size = KYTESTORE_BLOB_NAME_PAGE_MAX;
    if (!opts.concurrency) opts.concurrency = KYTESTORE_BLOB_DEFAULT_UNLINK_CONCURRENCY;
    if (!ns || !BlobValidation::ValidName(prefix) || opts.concurrency > KYTESTORE_BLOB_MAX_UNLINK_CONCURRENCY ||
        (opts.after_name.size && !BlobValidation::ValidName(opts.after_name)))
      return BlobClient::Invalid;
    const std::string_view p(prefix.data, prefix.size);
    const std::string_view after(opts.after_name.data ? opts.after_name.data : "", opts.after_name.size);
    if (!BlobValidation::ValidListing(p, after, opts.page_size)) return BlobClient::Invalid;
    if (!client) return BlobClient::Closed;
    return BlobClient::Public(client->runtime->UnlinkByPrefix(ns, p, opts, progress));
  });
  *result = progress;
  return status;
}

kytestore_blob_status_t kytestore_blob_list_names(kytestore_blob_client_t* client, kytestore_blob_id_t id,
                                                  kytestore_blob_string_view_t after_name, uint32_t limit,
                                                  kytestore_blob_name_entry_t* names, uint32_t* count,
                                                  uint8_t* has_more) {
  if (count) *count = 0;
  if (has_more) *has_more = 0;
  if (!count || !has_more || !names || !limit || limit > KYTESTORE_BLOB_NAME_PAGE_MAX ||
      (after_name.size && !BlobValidation::ValidName(after_name)))
    return BlobClient::Invalid;
  return BlobClient::Metadata(client, id, [&](auto& directory) -> kytestore::Status {
    const auto cursor = after_name.size ? std::string_view(after_name.data, after_name.size) : std::string_view{};
    kytestore::BlobNamePage page;
    kytestore::memory::InstanceBudget::Lease retained(client->runtime->memory);
    auto s =
        directory.RequestRetained(retained, kyte::protocol::MetaIoWire::Op::ListNames, id, page, id, cursor, limit);
    if (!s.ok()) return s;
    if (page.names.size() > limit || (page.has_more && page.names.size() != limit) ||
        (!page.names.empty() && page.names.front() <= cursor))
      return {KYTESTORE_PROTOCOL_ERROR, "invalid Blob name page"};
    for (size_t i = 0; i < page.names.size(); ++i) {
      const auto& name = page.names[i];
      std::memcpy(names[i].data, name.c_str(), name.size() + 1);
      names[i].size = static_cast<uint16_t>(name.size());
    }
    *count = static_cast<uint32_t>(page.names.size());
    *has_more = page.has_more;
    return {};
  });
}

kytestore_blob_status_t kytestore_blob_list(kytestore_blob_client_t* client, kytestore_blob_string_view_t prefix,
                                            kytestore_blob_string_view_t after, uint32_t limit,
                                            kytestore_blob_binding_t* entries, uint32_t* count, uint8_t* more) {
  return kytestore_blob_list_in_namespace(client, KYTESTORE_DEFAULT_NAMESPACE_ID, prefix, after, limit, entries, count,
                                          more);
}
kytestore_blob_status_t kytestore_blob_list_in_namespace(kytestore_blob_client_t* client, uint16_t namespace_id,
                                                         kytestore_blob_string_view_t prefix,
                                                         kytestore_blob_string_view_t after, uint32_t limit,
                                                         kytestore_blob_binding_t* entries, uint32_t* count,
                                                         uint8_t* more) {
  if (count) *count = 0;
  if (more) *more = 0;
  if (!count || !more || !entries || (!prefix.data && prefix.size) || (!after.data && after.size))
    return BlobClient::Invalid;
  const std::string_view p(prefix.data ? prefix.data : "", prefix.size),
      cursor(after.data ? after.data : "", after.size);
  if (!BlobValidation::ValidListing(p, cursor, limit)) return BlobClient::Invalid;
  if (!client) return BlobClient::Closed;
  return BlobClient::Guard([&]() -> kytestore_blob_status_t {
    kytestore::BlobListPage page;
    kytestore::memory::InstanceBudget::Lease retained(client->runtime->memory);
    auto& directory = client->runtime->directory;
    const auto ns = kytestore::ResolveNamespaceId(namespace_id);
    auto s = directory.ListBindings(ns, p, cursor, limit, page, retained);
    if (!s.ok()) return BlobClient::Public(s);
    for (size_t i = 0; i < page.entries.size(); ++i) {
      const auto& e = page.entries[i];
      entries[i].id = e.id;
      entries[i].name.size = static_cast<uint16_t>(e.name.size());
      std::memcpy(entries[i].name.data, e.name.c_str(), e.name.size() + 1);
    }
    *count = static_cast<uint32_t>(page.entries.size());
    *more = page.has_more;
    return BlobClient::Ok;
  });
}

kytestore_blob_status_t kytestore_blob_namespace_create(kytestore_blob_client_t* client, uint16_t id,
                                                        kytestore_blob_string_view_t name,
                                                        kytestore_blob_string_view_t desc) {
  if (!BlobValidation::ValidName(name) || name.size > KYTESTORE_NAMESPACE_NAME_MAX || (!desc.data && desc.size) ||
      desc.size > KYTESTORE_NAMESPACE_DESCRIPTION_MAX || (desc.size && std::memchr(desc.data, 0, desc.size)))
    return BlobClient::Invalid;
  return BlobClient::NamespaceMutation(client, kyte::protocol::MetaIoWire::Op::CreateNamespace, id,
                                       std::string_view(name.data, name.size),
                                       std::string_view(desc.data ? desc.data : "", desc.size));
}
kytestore_blob_status_t kytestore_blob_namespace_rename(kytestore_blob_client_t* client, uint16_t id,
                                                        kytestore_blob_string_view_t name) {
  if (!BlobValidation::ValidName(name) || name.size > KYTESTORE_NAMESPACE_NAME_MAX) return BlobClient::Invalid;
  return BlobClient::NamespaceMutation(client, kyte::protocol::MetaIoWire::Op::RenameNamespace, id,
                                       std::string_view(name.data, name.size));
}
kytestore_blob_status_t kytestore_blob_namespace_soft_delete(kytestore_blob_client_t* client, uint16_t id) {
  return BlobClient::NamespaceMutation(client, kyte::protocol::MetaIoWire::Op::SoftDeleteNamespace, id);
}
kytestore_blob_status_t kytestore_blob_estimate_usage(const kytestore_blob_stat_t* stat,
                                                      kytestore_namespace_usage_t* usage) {
  if (!stat || !usage) return BlobClient::Invalid;
  kytestore::NamespaceUsage estimate;
  if (!kyte::meta::BlobUsage::Estimate(stat->first_valid_offset, stat->used_size_bytes,
                                       static_cast<kytestore::ReplicaType>(stat->replica_type), stat->replica_count,
                                       stat->ec, estimate))
    return BlobClient::Invalid;
  *usage = {estimate.logical_bytes, estimate.physical_bytes};
  return BlobClient::Ok;
}

kytestore_blob_status_t kytestore_blob_namespace_usage(kytestore_blob_client_t* client, uint16_t id,
                                                       kytestore_namespace_usage_t* usage) {
  if (!usage) return BlobClient::Invalid;
  if (!client) return BlobClient::Closed;
  return BlobClient::Guard([&]() -> kytestore_blob_status_t {
    using namespace kytestore::blob;
    auto& directory = client->runtime->directory;
    BlobDeadline scope(BlobDeadline::Current().Capped(directory.TimeoutUs()));
    const auto ns = kytestore::ResolveNamespaceId(id);
    kytestore::NamespaceUsage total;
    uint64_t after = 0;
    do {
      kyte::meta::NamespaceUsagePage page;
      auto s = directory.Request(kyte::protocol::MetaIoWire::Op::NamespaceUsage, {}, page, ns, after);
      if (!s.ok()) return BlobClient::Public(s);
      if ((page.next && (page.next <= after || page.next >= kytestore::kMaxBlobSequence)) ||
          page.usage.physical_bytes < page.usage.logical_bytes)
        return {KYTESTORE_PROTOCOL_ERROR, 0};
      if (!kyte::meta::BlobUsage::Add(total, page.usage)) return {KYTESTORE_OUT_OF_RANGE, 0};
      after = page.next;
    } while (after);
    // Never expose a partial result after a failed or malformed continuation.
    *usage = {total.logical_bytes, total.physical_bytes};
    return BlobClient::Ok;
  });
}
kytestore_blob_status_t kytestore_blob_namespace_list(kytestore_blob_client_t* client, uint16_t after, uint32_t limit,
                                                      kytestore_namespace_t* entries, uint32_t* count, uint8_t* more) {
  if (count) *count = 0;
  if (more) *more = 0;
  if (!count || !more || !entries || !limit || limit > KYTESTORE_NAMESPACE_PAGE_MAX) return BlobClient::Invalid;
  if (!client) return BlobClient::Closed;
  return BlobClient::Guard([&]() -> kytestore_blob_status_t {
    kytestore::NamespacePage page;
    kytestore::memory::InstanceBudget::Lease retained(client->runtime->memory);
    auto s = client->runtime->directory.RequestRetained(retained, kyte::protocol::MetaIoWire::Op::ListNamespaces, {},
                                                        page, after, limit);
    if (!s.ok()) return BlobClient::Public(s);
    if (page.entries.size() > limit || (page.has_more && page.entries.size() != limit) ||
        (!page.entries.empty() && page.entries.front().id <= after))
      return {KYTESTORE_PROTOCOL_ERROR, 0};
    for (size_t i = 0; i < page.entries.size(); ++i) {
      const auto& e = page.entries[i];
      entries[i].id = e.id;
      entries[i].soft_deleted = e.soft_deleted;
      std::memcpy(entries[i].name, e.name.c_str(), e.name.size() + 1);
      std::memcpy(entries[i].description, e.description.c_str(), e.description.size() + 1);
    }
    *count = static_cast<uint32_t>(page.entries.size());
    *more = page.has_more;
    return BlobClient::Ok;
  });
}

kytestore_blob_status_t kytestore_blob_open(kytestore_blob_client_t* client, kytestore_blob_id_t id, uint32_t mode,
                                            kytestore_blob_handle_t** output) {
  if (!output || *output ||
      (mode != KYTESTORE_BLOB_READ_ONLY && mode != KYTESTORE_BLOB_APPEND && mode != KYTESTORE_BLOB_READ_ONLY_ORDERED))
    return BlobClient::Invalid;
  if (!client) return BlobClient::Closed;
  if (!BlobValidation::ValidId(id)) return BlobClient::Invalid;
  return BlobClient::Guard([&] {
    kytestore::memory::InstanceBudget::Lease charge(client->runtime->memory);
    charge.Grow(sizeof(kytestore::blob::BlobHandleState) + sizeof(kytestore::blob::BlobWriterLease) + 4096);
    auto h = std::make_unique<kytestore_blob_handle>();
    h->slot->state = std::make_shared<kytestore::blob::BlobHandleState>(
        client->runtime, id, mode == KYTESTORE_BLOB_APPEND, std::move(charge),
        mode == KYTESTORE_BLOB_READ_ONLY ? kytestore::scheduling::CompletionOrder::Ready
                                         : kytestore::scheduling::CompletionOrder::Submission);
    auto s = h->slot->state->Open();
    if (s.ok()) *output = h.release();
    // Admission of the local handle is definite. Preserve uncertainty about a
    // remote writer session if its successful reply could not fit locally.
    if (s.code == KYTESTORE_OUTCOME_UNKNOWN && s.cause_code == KYTESTORE_OUT_OF_MEMORY)
      return kytestore_blob_status_t{KYTESTORE_OUT_OF_MEMORY, KYTESTORE_OUTCOME_UNKNOWN};
    return BlobClient::Public(s);
  });
}

kytestore_blob_status_t kytestore_blob_stat(kytestore_blob_client_t* client, kytestore_blob_id_t id,
                                            kytestore_blob_stat_t* stat) {
  if (!stat) return BlobClient::Invalid;
  *stat = {};
  if (!client) return BlobClient::Closed;
  if (!BlobValidation::ValidId(id)) return BlobClient::Invalid;
  return BlobClient::Guard([&] {
    kyte::meta::BlobState v;
    auto s = client->runtime->directory.Request(kyte::protocol::MetaIoWire::Op::Stat, id, v, id);
    if (s.ok())
      *stat = {v.capacity_bytes,
               v.sealed_prefix_end + (v.open_tail ? v.open_tail->checkin_length : 0),
               v.first_valid_offset,
               v.link_count,
               static_cast<uint16_t>(v.replica_type),
               v.ec,
               v.replica_count};
    return BlobClient::Public(s);
  });
}

kytestore_blob_status_t kytestore_blob_discard(kytestore_blob_client_t* client, kytestore_blob_id_t id,
                                               const kytestore_blob_range_t* ranges, size_t count) {
  if (!ranges || !count || count > KYTESTORE_BLOB_DISCARD_MAX_RANGES) return BlobClient::Invalid;
  for (size_t i = 0; i < count; ++i)
    if (!ranges[i].length || ranges[i].length > UINT64_MAX - ranges[i].offset) return BlobClient::Invalid;
  return BlobClient::Metadata(client, id, [&](auto& directory) {
    return directory.Discard(id, {ranges, ranges + count});
  });
}

kytestore_blob_status_t kytestore_blob_truncate(kytestore_blob_client_t* client, kytestore_blob_id_t id, uint64_t end) {
  return BlobClient::Metadata(client, id, [&](auto&) -> kytestore::Status {
    if (auto handle = client->runtime->sessions.Find(id)) {
      auto status =
          handle->Submit({.offset = end, .resize = kytestore::blob::BlobHandleState::Operation::Resize::Tail}, {});
      if (status.code != KYTESTORE_CLOSED) return {status.code, {}, status.cause_code};
      // A concurrent Close may already have retired this handle. Resolve the Blob by ID against MS.
    }
    return client->runtime->Truncate(id, end);
  });
}

kytestore_blob_status_t kytestore_blob_ftruncate(kytestore_blob_client_t* client, kytestore_blob_id_t id,
                                                 uint64_t before, uint64_t* first_valid_offset) {
  if (!first_valid_offset) return BlobClient::Invalid;
  *first_valid_offset = 0;
  return BlobClient::Metadata(client, id, [&](auto& directory) -> kytestore::Status {
    using namespace kytestore::blob;
    BlobDeadline scope(BlobDeadline::Current().Capped(directory.TimeoutUs()));
    auto s = client->runtime->FTruncate(id, before, *first_valid_offset);
    if (s.code != KYTESTORE_OUT_OF_RANGE) return s;
    if (auto handle = client->runtime->sessions.Find(id)) {
      // The owner's acknowledged tail may not have reached MS yet. Only that owner can supply its receipts.
      auto status =
          handle->Submit({.offset = before, .resize = BlobHandleState::Operation::Resize::PublishForFront}, {});
      if (status.code == KYTESTORE_OK) return client->runtime->FTruncate(id, before, *first_valid_offset);
      if (status.code != KYTESTORE_CLOSED) return {status.code, {}, status.cause_code};
    }
    return s;
  });
}

kytestore_blob_status_t kytestore_blob_delete(kytestore_blob_client_t* client, kytestore_blob_id_t id) {
  return BlobClient::Metadata(client, id, [&](auto& directory) { return directory.Remove(id, std::nullopt); });
}

kytestore_blob_status_t kytestore_blob_append(kytestore_blob_handle_t* handle, const void* data, size_t length,
                                              kytestore_blob_append_result_t* result,
                                              kytestore_blob_completion_t completion) {
  return kytestore_blob_append_with_timeout(handle, data, length, result, 0, completion);
}
kytestore_blob_status_t kytestore_blob_append_with_timeout(kytestore_blob_handle_t* handle, const void* data,
                                                           size_t length, kytestore_blob_append_result_t* result,
                                                           uint32_t timeout_ms,
                                                           kytestore_blob_completion_t completion) {
  if (!result) return BlobClient::Invalid;
  *result = {UINT64_MAX, 0};
  if (!handle) return BlobClient::Closed;
  if (length && !data) return BlobClient::Invalid;
  if (length > KYTESTORE_IO_HARD_LIMIT) return {KYTESTORE_REQUEST_TOO_LARGE, KYTESTORE_OK};
  return BlobClient::Guard([&] {
    auto state = handle->slot->Load();
    if (!state) return BlobClient::Closed;
    return state->Submit({length ? static_cast<const char*>(data) : "", nullptr, result, nullptr, 0, length},
                         completion, timeout_ms);
  });
}

kytestore_blob_status_t kytestore_blob_pread(kytestore_blob_handle_t* handle, uint64_t offset, void* buffer,
                                             size_t length, size_t* bytes_read,
                                             kytestore_blob_completion_t completion) {
  return kytestore_blob_pread_with_timeout(handle, offset, buffer, length, bytes_read, 0, completion);
}
kytestore_blob_status_t kytestore_blob_pread_with_timeout(kytestore_blob_handle_t* handle, uint64_t offset,
                                                          void* buffer, size_t length, size_t* bytes_read,
                                                          uint32_t timeout_ms, kytestore_blob_completion_t completion) {
  if (!bytes_read) return BlobClient::Invalid;
  // A previous accepted request may still own this count. Publish it only on completion
  // or a definite admission rejection. An inline callback may already have freed it on success.
  auto status = BlobClient::Guard([&]() -> kytestore_blob_status_t {
    if (!handle) return BlobClient::Closed;
    if (length && !buffer) return BlobClient::Invalid;
    if (length > KYTESTORE_IO_HARD_LIMIT) return {KYTESTORE_REQUEST_TOO_LARGE, KYTESTORE_OK};
    if (length > UINT64_MAX - offset) return {KYTESTORE_OFFSET_OVERFLOW, KYTESTORE_OK};
    auto state = handle->slot->Load();
    if (!state) return BlobClient::Closed;
    return state->Submit({nullptr, static_cast<char*>(buffer), nullptr, bytes_read, offset, length}, completion,
                         timeout_ms);
  });
  if (status.code) *bytes_read = 0;
  return status;
}

kytestore_blob_status_t kytestore_blob_multipread(kytestore_blob_handle_t* handle, kytestore_blob_read_range_t* ranges,
                                                  size_t count, kytestore_blob_completion_t completion) {
  return kytestore_blob_multipread_with_timeout(handle, ranges, count, 0, completion);
}
kytestore_blob_status_t kytestore_blob_multipread_with_timeout(kytestore_blob_handle_t* handle,
                                                               kytestore_blob_read_range_t* ranges, size_t count,
                                                               uint32_t timeout_ms,
                                                               kytestore_blob_completion_t completion) {
  if (!handle) return BlobClient::Closed;
  kytestore::blob::BlobHandleState::Operation op;
  auto status = kytestore::blob::BlobReadPlanner::ValidateRanges(ranges, count, op.bytes);
  if (status.code) return status;
  op.ranges.emplace(ranges, count);
  return BlobClient::Guard([&] {
    auto state = handle->slot->Load();
    return state ? state->Submit(op, completion, timeout_ms) : BlobClient::Closed;
  });
}

static kytestore_blob_status_t SyncBlobMeta(kytestore_blob_handle_t* handle, uint64_t* published_end,
                                            kytestore_blob_completion_t completion) {
  if (!published_end) return BlobClient::Invalid;
  *published_end = 0;
  if (!handle) return BlobClient::Closed;
  return BlobClient::Guard([&] {
    auto state = handle->slot->Load();
    if (!state) return BlobClient::Closed;
    return state->Submit({.published_end = published_end}, completion);
  });
}
kytestore_blob_status_t kytestore_blob_sync_meta(kytestore_blob_handle_t* handle, uint64_t* published_end) {
  return SyncBlobMeta(handle, published_end, {});
}
kytestore_blob_status_t kytestore_blob_sync_meta_async(kytestore_blob_handle_t* handle, uint64_t* published_end,
                                                       kytestore_blob_completion_t completion) {
  if (!completion.done) {
    if (published_end) *published_end = 0;
    return BlobClient::Invalid;
  }
  return SyncBlobMeta(handle, published_end, completion);
}

static kytestore_blob_status_t CloseHandle(kytestore_blob_handle_t* handle, kytestore_blob_completion_t completion) {
  return BlobClient::Guard([&] {
    auto state = handle ? handle->slot->Load() : nullptr;
    if (state) return state->Close(handle->slot, completion);
    if (completion.done) completion.done(completion.context, BlobClient::Ok);
    return BlobClient::Ok;
  });
}
kytestore_blob_status_t kytestore_blob_close(kytestore_blob_handle_t* handle) { return CloseHandle(handle, {}); }
kytestore_blob_status_t kytestore_blob_close_async(kytestore_blob_handle_t* handle,
                                                   kytestore_blob_completion_t completion) {
  if (!completion.done) return BlobClient::Invalid;
  return CloseHandle(handle, completion);
}
