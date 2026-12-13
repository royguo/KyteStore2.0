#include <algorithm>
#include <map>

#include "protocol/topology/resources.h"
#include "sdk/c_api/client_handle.h"
#include "sdk/core/blob_runtime.h"

namespace kytestore::blob::resource_api {
using namespace kyte::coordinator::resources;
using Status = kytestore_blob_status_t;
constexpr Status invalid{KYTESTORE_INVALID_ARGUMENT, 0};
static bool Copy(kytestore_blob_string_view_t view, std::string& value, size_t max = KYTESTORE_RESOURCE_NAME_MAX) {
  if (view.size > max || (!view.data && view.size)) return false;
  value.assign(view.data ? view.data : "", view.size);
  return ValidName(value, max);
}
template <class Operation>
Status WithMap(kytestore_blob_client_t* client, kytestore_resource_scope_t scope, Operation op) noexcept {
  if (!client) return {KYTESTORE_CLOSED, 0};
  try {
    Request r;
    r.ns = ResolveNamespaceId(scope.namespace_id);
    if (!Copy(scope.directory, r.directory)) return invalid;
    auto& directory = client->runtime->directory;
    kyte::v2::local::IoDeadline deadline(directory.TimeoutUs());
    return op(r, [&](Reply& out) -> Status {
      if (deadline.Expired()) return {KYTESTORE_DEADLINE_EXCEEDED, 0};
      auto s = directory.Coordinators().ResourceTopology(r, out, deadline.Remaining());
      return {static_cast<kytestore_status_t>(s.code), static_cast<kytestore_status_t>(s.cause)};
    });
  } catch (const std::bad_alloc&) {
    return {KYTESTORE_OUT_OF_MEMORY, 0};
  } catch (...) {
    return {KYTESTORE_INTERNAL, 0};
  }
}
}  // namespace kytestore::blob::resource_api
using namespace kytestore::blob::resource_api;

Status kytestore_blob_apply_assignments(kytestore_blob_client_t* client, kytestore_resource_scope_t scope,
                                        uint64_t expected, kytestore_blob_string_view_t id,
                                        const kytestore_resource_change_t* changes, size_t count, uint64_t* revision) {
  if (!changes || !count || count > KYTESTORE_RESOURCE_BATCH_MAX || !revision || !id.size) return invalid;
  return WithMap(client, scope, [&](Request& r, auto send) -> Status {
    if (!Copy(id, r.id, KYTESTORE_RESOURCE_REQUEST_ID_MAX)) return invalid;
    r.revision = expected;
    r.changes.reserve(count);
    for (size_t i = 0; i < count; ++i) {
      auto& c = r.changes.emplace_back();
      c.resource = changes[i].resource_id;
      if (!Copy(changes[i].from_group, c.from) || !Copy(changes[i].to_group, c.to)) return invalid;
    }
    std::sort(r.changes.begin(), r.changes.end(), [](const auto& a, const auto& b) { return a.resource < b.resource; });
    Reply out;
    auto s = send(out);
    if (!s.code) *revision = out.revision;
    return s;
  });
}
struct kytestore_resource_snapshot_storage {
  std::map<std::string, std::vector<uint64_t>, std::less<>>
      groups;                                     // Owns names and resource lists referenced by C views.
  std::vector<kytestore_resource_group_t> views;  // Published after the last page has passed its revision check.
};
Status kytestore_blob_read_assignments(kytestore_blob_client_t* client, kytestore_resource_scope_t scope,
                                       kytestore_resource_snapshot_t* snapshot) {
  if (!snapshot || snapshot->group_count || snapshot->groups || snapshot->storage || snapshot->revision) return invalid;
  return WithMap(client, scope, [&](Request& r, auto send) -> Status {
    auto storage = std::make_unique<kytestore_resource_snapshot_storage>();
    // Pin every continuation to the first committed revision. Keep partial pages private on a conflict.
    for (;;) {
      Reply page;
      auto s = send(page);
      if (s.code) return s;
      r.revision = page.revision;
      if (page.more) r.after = page.Cursor();
      for (auto& group : page.groups) storage->groups.try_emplace(std::move(group));
      for (const auto& row : page.entries) {
        auto owner = storage->groups.find(row.group);
        if (owner == storage->groups.end()) return Status{KYTESTORE_CORRUPTION, 0};
        owner->second.push_back(row.resource);
      }
      if (!page.more) break;
    }
    storage->views.reserve(storage->groups.size());
    for (const auto& [name, ids] : storage->groups)
      storage->views.push_back({{name.data(), name.size()}, ids.size(), ids.data()});
    *snapshot = {r.revision, storage->views.size(), storage->views.data(), storage.release()};
    return {};
  });
}
void kytestore_blob_resource_snapshot_free(kytestore_resource_snapshot_t* s) {
  if (s) {
    delete s->storage;
    *s = {};
  }
}
