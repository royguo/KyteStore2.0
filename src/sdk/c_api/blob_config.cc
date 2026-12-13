#include <algorithm>
#include <new>

#include "common/settings.h"
#include "common/system_util.h"
#include "kytestore/c/blob.h"

kytestore_blob_status_t kytestore_blob_client_init_from_file(kytestore_blob_string_view_t path,
                                                             kytestore_blob_client_t** client) try {
  constexpr kytestore_blob_status_t invalid{KYTESTORE_INVALID_ARGUMENT, KYTESTORE_OK};
  if (!client || *client || !path.data || !path.size) return invalid;
  kyte::config::Settings::Values file;
  auto status = kyte::config::Settings::ReadYaml({path.data, path.size}, file);
  if (!status.ok()) return {static_cast<kytestore_status_t>(status.code), KYTESTORE_OK};
  kytestore_blob_sdk_options_t options{};
  auto transport_protocol = KYTESTORE_TRANSPORT_TCP;
  kytestore_rdma_params_t rdma{};
  kytestore_blob_io_options_t io{};
  kytestore_blob_cache_options_t cache{};
  const std::pair<std::string_view, uint32_t*> numbers[] = {
      {"request-timeout-ms", &options.request_timeout_ms},
      {"read-source-timeout-ms", &options.read_source_timeout_ms},
      {"read-source-cooldown-ms", &options.read_source_cooldown_ms},
      {"chunk-cache-block-bytes", &cache.block_bytes},
      {"io-threads", &options.io_threads},
      {"max-inflight-rpcs", &options.max_inflight_rpcs},
      {"read-timeout-ms", &io.read_timeout_ms},
      {"write-timeout-ms", &io.write_timeout_ms},
      {"connections-per-disk", &io.connections_per_disk},
      {"max-ec-append-batch-bytes", &io.max_ec_append_batch_bytes}};
  for (const auto& [key, value] : file) {
    if (key == "coordinator-endpoints") {
      options.coordinator_endpoints = {value.data(), value.size()};
    } else if (key == "transport-protocol") {
      if (value == "RDMA")
        transport_protocol = KYTESTORE_TRANSPORT_RDMA;
      else if (value != "TCP")
        return invalid;
    } else if (key == "rdma-max-sge" || key == "rdma-direct-depth") {
      uint64_t n = 0;
      if (value != "auto" && (!kytestore::SystemUtil::ParseUnsigned(value, n) || !n || n > UINT32_MAX)) return invalid;
      (key == "rdma-max-sge" ? rdma.max_sge : rdma.direct_depth) = uint32_t(n);
    } else if (key == "chunk-cache-policy") {
      if (value != "lru") return invalid;
    } else if (key == "chunk-cache-dir") {
      cache.directory = {value.data(), value.size()};
    } else {
      uint64_t n;
      if (!kytestore::SystemUtil::ParseUnsigned(value, n)) return invalid;
      if (key == "chunk-cache-capacity-bytes") {
        cache.capacity_bytes = n;
        continue;
      }
      if (key == "max-memory-bytes") {
        options.max_memory_bytes = n;
        continue;
      }
      auto member =
          std::find_if(std::begin(numbers), std::end(numbers), [&](auto& field) { return field.first == key; });
      if (member == std::end(numbers) || n > UINT32_MAX) return invalid;
      *member->second = n;
    }
  }
  // Both public entry points validate the same options and copy the seeds before returning a live client.
  return kytestore_blob_client_init_with_rdma_params(options, io, cache, transport_protocol, rdma, client);
} catch (const std::bad_alloc&) {
  return {KYTESTORE_OUT_OF_MEMORY, KYTESTORE_OK};
} catch (...) {
  return {KYTESTORE_INTERNAL, KYTESTORE_OK};
}
