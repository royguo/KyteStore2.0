#include "monitoring/openmetrics.h"
#include "sdk/client_impl.h"

namespace neofs::sdk {
Status Client::GetMetricsText(std::string& text) const {
  if (!impl_->info.filesystem_id) return Error(KYTESTORE_CLOSED);
  monitoring::OpenMetrics metrics(impl_->info, false, impl_->ops.PeerId());
  const auto s = GetClientStats();
  metrics.Counter("sdk_peer_rpcs", s.peer_rpcs);
  metrics.Counter("sdk_async_peer_rpcs", s.async_peer_rpcs);
  metrics.Counter("sdk_blob_reads", s.data_blob_reads);
  metrics.Counter("sdk_blob_read_bytes", s.data_blob_bytes);
  metrics.Counter("sdk_blob_read_retries", s.data_blob_retries);
  metrics.Counter("sdk_extent_hits", s.extent_cache_hits);
  metrics.Counter("sdk_extent_misses", s.extent_cache_misses);
  metrics.Counter("sdk_extent_invalidations", s.extent_invalidations);
  metrics.Gauge("sdk_extent_bytes", s.extent_cache_bytes);
  metrics.Counter("sdk_read_groups", s.read_groups);
  metrics.Counter("sdk_write_groups", s.write_groups);
  metrics.Counter("sdk_read_queue_rejections", s.queue_rejected);
  metrics.Counter("sdk_write_queue_rejections", s.write_rejected);
  metrics.Counter("sdk_admission_rejections", s.rejected);
  metrics.Counter("sdk_token_heartbeats", s.token_heartbeats);
  metrics.Counter("sdk_token_failures", s.token_failures);
  metrics.Counter("sdk_direct_appends", s.direct_appends);
  metrics.Counter("sdk_direct_write_bytes", s.direct_write_bytes);
  metrics.Counter("sdk_direct_append_us", s.direct_append_us);
  metrics.Counter("sdk_direct_syncs", s.direct_syncs);
  metrics.Counter("sdk_direct_sync_us", s.direct_sync_us);
  metrics.Counter("sdk_direct_publishes", s.direct_publishes);
  metrics.Counter("sdk_direct_publish_us", s.direct_publish_us);
  metrics.Counter("sdk_direct_errors", s.direct_errors);
  metrics.Counter("sdk_space_queries", s.space_queries);
  metrics.Counter("sdk_space_cache_hits", s.space_cache_hits);
  metrics.Counter("sdk_space_failures", s.space_failures);
  metrics.Counter("sdk_space_incomplete", s.space_incomplete);
  metrics.Finish(text);
  return {};
}
}  // namespace neofs::sdk
