#include <memory>

#include "kytestore/config/peer.h"
#include "protocol/topology/types.h"
#include "sdk/core/blob_runtime.h"
#include "sdk/peer/runtime.h"

struct kytestore_peer {
  kytestore::blob::peer::Runtime runtime;  // Owns the peer loops, connections and registration.
};
namespace kytestore::blob::peer {
template <class F>
static Status Guard(F f) noexcept {
  try {
    return f();
  } catch (const std::bad_alloc&) {
    return {KYTESTORE_OUT_OF_MEMORY, 0};
  } catch (const std::system_error&) {
    return {KYTESTORE_UNAVAILABLE, 0};
  } catch (...) {
    return {KYTESTORE_INTERNAL, 0};
  }
}
}  // namespace kytestore::blob::peer
using namespace kytestore::blob::peer;
kytestore_blob_status_t kytestore_blob_peer_validate_options(Options options) {
  return {Runtime::Configure(options) ? KYTESTORE_OK : KYTESTORE_INVALID_ARGUMENT, 0};
}
static Status OpenPeer(bool shared, kytestore_blob_client_t* client, kytestore_topology_scope_t scope, Options options,
                       kytestore_shard_placement_t placement, uint8_t background, kytestore_peer_handler_t handler,
                       void* context, kytestore_peer_t** out) {
  if (!client) return {KYTESTORE_CLOSED, 0};
  const bool automatic = shared && !options.workers;
  if (!handler || !out || *out || !scope.shard_count || !scope.group.data || !scope.group.size ||
      scope.group.size > 128 || background > 1 ||
      !kyte::coordinator::topology::ValidPlacement(scope.shard_count, options.read_only, placement) ||
      !Runtime::Configure(options, background))
    return {KYTESTORE_INVALID_ARGUMENT, 0};
  if (automatic)
    options.workers = kytestore::config::CooperativePeerLimit(client->runtime->scheduler.Threads(),
                                                              client->runtime->memory.Limit(), options.max_inbound);
  return Guard([&]() -> Status {
    kytestore::TopologyScope group{scope.namespace_id ? scope.namespace_id : uint16_t(KYTESTORE_DEFAULT_NAMESPACE_ID),
                                   std::string(scope.group.data, scope.group.size), scope.shard_count};
    // After a crash the OS may recycle a port while its old Coordinator ticket is still live. Retry only
    // an explicit rejection of an automatically selected endpoint, never an ambiguous registration.
    for (unsigned attempt = 1;; ++attempt) {
      std::unique_ptr<kytestore_peer> peer(new kytestore_peer{{*client, group, options, handler, context}});
      auto s = peer->runtime.Start(background, placement, shared);
      if (!s.code) {
        *out = peer.release();
        return s;
      }
      if (s.code != KYTESTORE_ALREADY_EXISTS || options.port || attempt == 3 || peer->runtime.Info().sdk_id) return s;
    }
  });
}
Status kytestore_blob_peer_open(kytestore_blob_client_t* client, kytestore_topology_scope_t scope, Options options,
                                kytestore_shard_placement_t placement, uint8_t background,
                                kytestore_peer_handler_t handler, void* context, kytestore_peer_t** out) {
  return OpenPeer(false, client, scope, options, placement, background, handler, context, out);
}
Status kytestore_blob_peer_open_on_runtime(kytestore_blob_client_t* client, kytestore_topology_scope_t scope,
                                           Options options, kytestore_shard_placement_t placement,
                                           kytestore_peer_handler_t handler, void* context, kytestore_peer_t** out) {
  return OpenPeer(true, client, scope, options, placement, 1, handler, context, out);
}
Status kytestore_blob_peer_publish_position(kytestore_peer_t* peer, uint16_t shard, uint64_t epoch, uint8_t state) {
  if (!peer) return {KYTESTORE_CLOSED, 0};
  return Guard([&] { return peer->runtime.PublishPosition(shard, epoch, state); });
}
Status kytestore_blob_peer_cached_placement(kytestore_peer_t* peer, uint64_t known,
                                            kytestore_peer_placement_view_t* out) {
  if (!peer) return {KYTESTORE_CLOSED, 0};
  if (!out || out->revision || out->shard_count || out->writers || out->position_count || out->positions)
    return {KYTESTORE_INVALID_ARGUMENT, 0};
  return Guard([&] { return peer->runtime.CachedPlacement(known, *out); });
}
void kytestore_blob_peer_placement_free(kytestore_peer_placement_view_t* view) {
  if (!view) return;
  delete[] view->writers;
  delete[] view->positions;
  *view = {};
}
Status kytestore_blob_peer_cached_topology(kytestore_peer_t* peer, kytestore_topology_snapshot_t* output) {
  if (!peer) return {KYTESTORE_CLOSED, 0};
  if (!output || output->count || output->members || output->shard_masks) return {KYTESTORE_INVALID_ARGUMENT, 0};
  return Guard([&] { return peer->runtime.CachedTopology(output); });
}
Status kytestore_blob_peer_cached_writers(kytestore_peer_t* peer, uint16_t first, uint64_t* ids, size_t count) {
  if (!peer) return {KYTESTORE_CLOSED, 0};
  if (!ids || !count) return {KYTESTORE_INVALID_ARGUMENT, 0};
  return peer->runtime.CachedWriters(first, ids, nullptr, count);
}
Status kytestore_blob_peer_cached_writer_members(kytestore_peer_t* peer, uint16_t first, Member* writers,
                                                 size_t count) {
  if (!peer) return {KYTESTORE_CLOSED, 0};
  if (!writers || !count) return {KYTESTORE_INVALID_ARGUMENT, 0};
  return peer->runtime.CachedWriters(first, nullptr, writers, count);
}
kytestore_blob_status_t kytestore_blob_peer_reply_set(kytestore_peer_reply_t* reply,
                                                      kytestore_blob_string_view_t bytes) {
  if (!reply || (!bytes.data && bytes.size)) return {KYTESTORE_INVALID_ARGUMENT, 0};
  if (bytes.size > reply->limit) return {KYTESTORE_REQUEST_TOO_LARGE, 0};
  return Guard([&]() -> Status {
    reply->owned.assign(bytes.data ? bytes.data : "", bytes.size);
    reply->Reset();
    reply->bytes = reply->owned;
    return {};
  });
}
Status kytestore_blob_peer_reply_take(kytestore_peer_reply_t* reply, kytestore_blob_string_view_t bytes,
                                      void (*release)(void*), void* context) {
  if (!reply || !release || (!bytes.data && bytes.size)) return {KYTESTORE_INVALID_ARGUMENT, 0};
  if (bytes.size > reply->limit) return {KYTESTORE_REQUEST_TOO_LARGE, 0};
  reply->Reset();
  reply->bytes = {bytes.data ? bytes.data : "", bytes.size};
  reply->release = release;
  reply->context = context;
  return {};
}
Status kytestore_blob_peer_call_into(kytestore_peer_t* peer, uint64_t id, kytestore_blob_string_view_t req,
                                     kytestore_peer_sink_t sink) {
  if (!peer) return {KYTESTORE_CLOSED, 0};
  if (!sink.allocate || (!req.data && req.size)) return {KYTESTORE_INVALID_ARGUMENT, 0};
  return Guard([&] { return peer->runtime.Call(id, {req.data ? req.data : "", req.size}, sink); });
}
Status kytestore_blob_peer_call(kytestore_peer_t* peer, uint64_t id, kytestore_blob_string_view_t req,
                                kytestore_peer_bytes_t* out) {
  if (!peer) return {KYTESTORE_CLOSED, 0};
  if (!out || out->data || out->size) return {KYTESTORE_INVALID_ARGUMENT, 0};
  auto allocate = [](void* ctx, size_t n) -> char* {
    auto* bytes = new (std::nothrow) char[n];
    if (bytes) *static_cast<kytestore_peer_bytes_t*>(ctx) = {bytes, n};
    return bytes;
  };
  auto s = kytestore_blob_peer_call_into(peer, id, req, {out, allocate});
  if (s.code) kytestore_blob_peer_bytes_free(out);
  return s;
}
Status kytestore_blob_peer_call_async(kytestore_peer_t* peer, uint64_t id, kytestore_blob_string_view_t req,
                                      kytestore_peer_completion_t completion) {
  if (!peer) return {KYTESTORE_CLOSED, 0};
  if (!completion.done || (!req.data && req.size)) return {KYTESTORE_INVALID_ARGUMENT, 0};
  return Guard([&] { return peer->runtime.CallAsync(id, {req.data ? req.data : "", req.size}, completion); });
}
void kytestore_blob_peer_stop_heartbeat(kytestore_peer_t* peer) {
  if (peer) peer->runtime.StopHeartbeat();
}
kytestore_peer_ingress_t kytestore_blob_peer_ingress(kytestore_peer_t* peer) {
  return peer ? peer->runtime.Ingress() : kytestore_peer_ingress_t{};
}
kytestore_peer_info_t kytestore_blob_peer_info(kytestore_peer_t* peer) {
  return peer ? peer->runtime.Info() : kytestore_peer_info_t{};
}
void kytestore_blob_peer_bytes_free(kytestore_peer_bytes_t* bytes) {
  if (bytes) {
    delete[] bytes->data;
    *bytes = {};
  }
}
void kytestore_blob_peer_close(kytestore_peer_t* peer) { delete peer; }
