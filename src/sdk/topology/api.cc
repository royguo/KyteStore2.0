#include <algorithm>
#include <cstring>

#include "common/system_util.h"
#include "sdk/c_api/client_handle.h"
#include "sdk/core/blob_control_executor.h"
#include "sdk/core/blob_runtime.h"
#include "sdk/topology/renew.h"
#include "sdk/topology/snapshot.h"

namespace kytestore::blob::topology_api {
using namespace kyte::coordinator::topology;
using Scope = kytestore_topology_scope_t;
using Ticket = kytestore_topology_ticket_t;
using Status = kytestore_blob_status_t;
constexpr Status invalid{KYTESTORE_INVALID_ARGUMENT, 0};

template <class Action>
Status WithScope(kytestore_blob_client_t* client, Scope scope, Op op, Action action,
                 uint64_t budget_us = UINT64_MAX) noexcept {
  if (!client) return {KYTESTORE_CLOSED, 0};
  if (!scope.shard_count || !scope.group.data || !scope.group.size || scope.group.size > 128) return invalid;
  try {
    Request req{};
    req.op = op;
    req.ns = kytestore::ResolveNamespaceId(scope.namespace_id);
    req.group.assign(scope.group.data, scope.group.size);
    req.shards = scope.shard_count;
    Reply reply;
    const auto send = [&] {
      auto& directory = client->runtime->directory;
      const BlobDeadline::Deadline deadline(std::min(budget_us, directory.TimeoutUs()));
      auto s = BlobControlExecutor::Call([&]() -> kyte::coordinator::Result {
        if (deadline.Expired()) return {kyte::coordinator::Code::kDeadlineExceeded};
        return directory.Coordinators().PluginTopology(req, reply, deadline.Remaining());
      });
      return Status{static_cast<kytestore_status_t>(s.code), static_cast<kytestore_status_t>(s.cause)};
    };
    return action(req, reply, send);
  } catch (const std::bad_alloc&) {
    return {KYTESTORE_OUT_OF_MEMORY, 0};
  } catch (...) {
    return {KYTESTORE_INTERNAL, 0};
  }
}
bool Identity(Request& r, const Ticket* t) {
  if (!t || strnlen(t->incarnation, sizeof(t->incarnation)) != 32) return false;
  r.incarnation.assign(t->incarnation, 32);
  return true;
}
}  // namespace kytestore::blob::topology_api
using namespace kytestore::blob::topology_api;

Status kytestore_blob_topology_join(kytestore_blob_client_t* client, Scope scope, uint32_t ip, uint16_t port,
                                    uint8_t read_only, uint32_t ttl, kytestore_shard_placement_t placement, Ticket* t) {
  return WithScope(client, scope, Op::Join, [&](Request& r, Reply& out, auto send) {
    if (!t || !ValidPlacement(scope.shard_count, read_only, placement)) return invalid;
    if (!t->incarnation[0]) {
      if (t->sdk_id || t->sequence) return invalid;
      std::string nonce;
      if (!kytestore::SystemUtil::RandomStorageId(nonce)) return Status{KYTESTORE_IO_ERROR, 0};
      std::memcpy(t->incarnation, nonce.c_str(), 33);
    }
    if (!Identity(r, t)) return invalid;
    const auto* ids = placement.shard_ids;
    uint16_t first = *std::min_element(ids, ids + placement.count);
    r.member = {0, ip, port, first, read_only, placement.capabilities};
    if (placement.count > 1) {
      r.mask.assign(MaskBytes(scope.shard_count), 0);
      for (size_t i = 0; i < placement.count; ++i) r.mask[ids[i] / 8] |= 1u << (ids[i] % 8);
    }
    r.ttl_ms = ttl;
    auto s = send();
    if (!s.code) {
      t->sdk_id = out.member.sdk_id;
      t->shard_id = out.member.shard_id;
      t->remaining_ms = out.remaining_ms;
    }
    return s;
  });
}
Status kytestore::blob::topology_api::Renew(kytestore_blob_client_t* client, Scope scope, Ticket* t,
                                            uint64_t known_revision, uint64_t budget_us, Reply& routes) {
  return WithScope(
      client, scope, Op::Renew,
      [&](Request& r, Reply& out, auto send) {
        if (!Identity(r, t) || !t->sdk_id || t->sequence == UINT64_MAX) return invalid;
        r.member.sdk_id = t->sdk_id;
        r.sequence = t->sequence + 1;
        r.known_revision = known_revision;
        auto s = send();
        if (!s.code) {
          t->sequence = r.sequence;
          t->remaining_ms = out.remaining_ms;
          routes = std::move(out);
        }
        return s;
      },
      budget_us);
}
Status kytestore_blob_topology_renew(kytestore_blob_client_t* client, Scope scope, Ticket* t) {
  Reply ignored;
  return Renew(client, scope, t, 0, UINT64_MAX, ignored);
}
Status kytestore_blob_topology_leave(kytestore_blob_client_t* client, Scope scope, const Ticket* t) {
  return WithScope(client, scope, Op::Leave, [&](Request& r, Reply&, auto send) {
    if (!Identity(r, t) || !t->sdk_id) return invalid;
    r.member.sdk_id = t->sdk_id;
    return send();
  });
}
Status kytestore_blob_topology_list(kytestore_blob_client_t* client, Scope scope,
                                    kytestore_topology_snapshot_t* snapshot) {
  if (!snapshot || snapshot->members || snapshot->shard_masks || snapshot->count) return invalid;
  return WithScope(client, scope, Op::List, [&](Request&, Reply& out, auto send) {
    auto s = send();
    if (s.code) return s;
    Export(out.members, out.masks, snapshot);
    return s;
  });
}
void kytestore_blob_topology_snapshot_free(kytestore_topology_snapshot_t* s) {
  if (s) {
    if (s->shard_masks) delete[] s->shard_masks[0].data;
    delete[] s->shard_masks;
    delete[] s->members;
    *s = {};
  }
}
