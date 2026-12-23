#include <algorithm>
#include <array>
#include <cassert>
#include <chrono>
#include <cstring>
#include <map>
#include <utility>

#include "kytestore/tree/blob.h"

namespace kytestore::tree::test {
using Result = kytestore_blob_status_t;
using Client = kytestore_blob_client_t;
using Handle = kytestore_blob_handle_t;
using View = kytestore_blob_string_view_t;
using Grant = kytestore_lease_state_t;
using Completion = kytestore_blob_completion_t;

// Only the Blob calls are scripted. The real tree adapter and lease coroutine
// share one SDK worker, including when Load follows an uncertain publication.
struct Object {
  BlobId id{};             // Never reused, even when a binding is retired.
  std::string bytes;       // Appends may extend past the MS-confirmed end.
  uint64_t published = 0;  // Prefix visible on reopen.
  bool open = false;       // Retiring an object must close its handle first.
  bool writer = false;     // Only newly created objects may be opened for append.
};
enum class Publish { Success, TimeoutBeforeCommit, TimeoutAfterCommit };
struct Catalog {
  Grant grant{};                          // Durable head and current lease generation.
  std::map<std::string, Object> objects;  // Sorted by the same name cursor as ListBlobs.
  uint64_t sequence = 0;                  // Last allocated Blob sequence.
  Publish publish = Publish::Success;     // Fault on the next lease head change.
  bool fail_sync = false;                 // Leave the next append outside the published prefix.
  Object& Find(BlobId id) {
    auto it = std::find_if(objects.begin(), objects.end(), [&](const auto& entry) {
      return entry.second.id.high == id.high && entry.second.id.low == id.low;
    });
    assert(it != objects.end());
    return it->second;
  }
};
static Catalog catalog;
static std::string_view Text(View v) { return {v.data, v.size}; }
static Object& File(Handle* h) { return *reinterpret_cast<Object*>(h); }

extern "C" Result __wrap_kytestore_blob_change_lease(Client*, uint16_t ns, View name, kytestore_lease_action_t action,
                                                     uint64_t owner, uint64_t fence, uint32_t, BlobId head,
                                                     Grant* out) {
  assert(ns == 1 && Text(name) == "kytetree.recovery");
  auto& lease = catalog.grant;
  if (action == KYTESTORE_LEASE_ACQUIRE) {
    if (lease.owner) return {KYTESTORE_BUSY, 0};
    lease.owner = owner;
    ++lease.fence;
  } else if (owner != lease.owner || fence != lease.fence) {
    return {KYTESTORE_CONFLICT, 0};
  } else if (action == KYTESTORE_LEASE_PUBLISH) {
    const auto result = std::exchange(catalog.publish, Publish::Success);
    auto& file = catalog.Find(head);
    assert(file.published && file.published == file.bytes.size());
    if (result != Publish::TimeoutBeforeCommit) lease.head = head;
    if (result != Publish::Success) return {KYTESTORE_OUTCOME_UNKNOWN, KYTESTORE_IO_TIMEOUT};
  } else if (action == KYTESTORE_LEASE_RELEASE) {
    lease.owner = 0;
  } else {
    assert(action == KYTESTORE_LEASE_RENEW);
  }
  *out = lease;
  return {};
}
extern "C" Result __wrap_kytestore_blob_inspect_lease(Client*, uint16_t ns, View name, Grant* out) {
  assert(ns == 1 && Text(name) == "kytetree.recovery");
  *out = catalog.grant;
  return {};
}
extern "C" Result __wrap_kytestore_blob_create(Client*, kytestore_blob_create_options_t options, BlobId* id) {
  assert(options.namespace_id == 1 && options.replica_count == 3);
  auto [it, inserted] = catalog.objects.try_emplace(std::string(Text(options.blob_name)));
  assert(inserted);
  *id = it->second.id = {7, (1ULL << KYTESTORE_BLOB_SEQUENCE_BITS) | ++catalog.sequence};
  return {};
}
extern "C" Result __wrap_kytestore_blob_list_in_namespace(Client*, uint16_t ns, View prefix, View after, uint32_t limit,
                                                          kytestore_blob_binding_t* rows, uint32_t* count,
                                                          uint8_t* more) {
  assert(ns == 1 && Text(prefix) == "kytetree.recovery." && limit);
  // Force one binding per page so recovery has to follow the exclusive cursor.
  auto it = catalog.objects.upper_bound(std::string(Text(after)));
  *count = it != catalog.objects.end();
  if (*count) {
    auto& [name, obj] = *it++;
    assert(name.starts_with(Text(prefix)) && name.size() < sizeof(rows->name.data));
    rows->id = obj.id;
    rows->name.size = name.size();
    std::memcpy(rows->name.data, name.c_str(), name.size() + 1);
  }
  *more = it != catalog.objects.end();
  return {};
}
extern "C" Result __wrap_kytestore_blob_unlink(Client*, BlobId id, View name) {
  auto it = catalog.objects.find(std::string(Text(name)));
  assert(it != catalog.objects.end() && &it->second == &catalog.Find(id));
  assert(!it->second.open && id.low != catalog.grant.head.low);
  catalog.objects.erase(it);
  return {};
}

extern "C" Result __wrap_kytestore_blob_open(Client*, BlobId id, uint32_t mode, Handle** handle) {
  auto& file = catalog.Find(id);
  assert(!file.open);
  file.open = true;
  file.writer = mode == KYTESTORE_BLOB_APPEND;
  assert(!file.writer || file.bytes.empty());
  *handle = reinterpret_cast<Handle*>(&file);
  return {};
}
extern "C" Result __wrap_kytestore_blob_close(Handle* h) {
  auto& file = File(h);
  assert(file.open);
  file.open = file.writer = false;
  return {};
}
extern "C" void __wrap_kytestore_blob_handle_release(Handle*) {}
extern "C" Result __wrap_kytestore_blob_append_with_timeout(Handle* h, const void* data, size_t size,
                                                            BlobAppendResult* out, uint32_t, Completion) {
  auto& file = File(h);
  assert(file.writer);
  *out = {file.bytes.size(), size};
  file.bytes.append(static_cast<const char*>(data), size);
  return {};
}
extern "C" Result __wrap_kytestore_blob_sync_meta(Handle* h, uint64_t* end) {
  auto& file = File(h);
  assert(file.writer);
  if (std::exchange(catalog.fail_sync, false)) return {KYTESTORE_IO_TIMEOUT, 0};
  *end = file.published = file.bytes.size();
  return {};
}
extern "C" Result __wrap_kytestore_blob_stat(Client*, BlobId id, kytestore_blob_stat_t* out) {
  out->used_size_bytes = catalog.Find(id).published;
  return {};
}
static size_t Read(Handle* h, uint64_t offset, void* data, size_t size) {
  const auto& file = File(h);
  assert(file.open && offset <= file.published);
  size = std::min<size_t>(size, file.published - offset);
  std::memcpy(data, file.bytes.data() + offset, size);
  return size;
}
extern "C" Result __wrap_kytestore_blob_pread_with_timeout(Handle* h, uint64_t offset, void* data, size_t size,
                                                           size_t* bytes, uint32_t, Completion) {
  *bytes = Read(h, offset, data, size);
  return {};
}
extern "C" Result __wrap_kytestore_blob_multipread_with_timeout(Handle* h, BlobReadRange* ranges, size_t count,
                                                                uint32_t, Completion) {
  assert(count && count <= KYTESTORE_BLOB_MAX_READ_RANGES);
  for (auto& r : std::span(ranges, count)) r.bytes_read = Read(h, r.offset, r.buffer, r.length);
  return {};
}

static void Recovery(const std::shared_ptr<Sdk>& sdk) {
  std::shared_ptr<Storage> store, contender;
  std::string manifest, wal;
  std::vector<uint64_t> ids;
  auto load = [&] { return store->Load(manifest, wal, ids); };
  auto reopen = [&] {
    store.reset();
    assert(!catalog.grant.owner);
    assert(OpenBlobStorage(sdk, 1, "recovery", {}, store).ok());
    assert(load().ok());
  };
  reopen();
  assert(manifest.empty() && wal.empty() && ids.empty());
  assert(OpenBlobStorage(sdk, 1, "recovery", {}, contender).code == KYTESTORE_BUSY && !contender);
  assert(store->Publish("base", 0).ok());
  assert(store->Commit("old").ok());
  assert(store->Append(7, "ab", false).ok());
  assert(store->Append(8, "wrong segment", true).code == KYTESTORE_CORRUPTION);
  assert(store->Publish("incomplete", 3).code == KYTESTORE_CORRUPTION);
  assert(store->Commit("tail").ok());
  assert(store->Append(7, "cd", true).ok());

  // A timeout cannot tell the caller which head won. Preserve both until
  // Load has checked the lease head, including across a new lease generation.
  const auto original = catalog.grant.head;
  catalog.publish = Publish::TimeoutBeforeCommit;
  assert(store->Publish("candidate", 3).code == KYTESTORE_OUTCOME_UNKNOWN);
  assert(catalog.objects.size() == 3 && catalog.grant.head.low == original.low);
  assert(load().ok() && catalog.objects.size() == 2);
  assert(manifest == "base" && wal == "oldtail" && ids == std::vector<uint64_t>{7});
  catalog.publish = Publish::TimeoutAfterCommit;
  assert(store->Publish("checkpoint", 3).code == KYTESTORE_OUTCOME_UNKNOWN);
  assert(catalog.objects.size() == 3 && catalog.grant.head.low != original.low);
  const auto confirmed = catalog.grant.head;
  reopen();
  assert(catalog.objects.size() == 2 && manifest == "checkpoint" && wal == "tail");
  assert(ids == std::vector<uint64_t>{7});

  // After a handoff the first commit must fork the published prefix.
  assert(store->Commit("next").ok() && catalog.grant.head.low != confirmed.low);
  catalog.fail_sync = true;
  assert(store->Commit("unpublished").code == KYTESTORE_IO_TIMEOUT);
  reopen();
  assert(manifest == "checkpoint" && wal == "tailnext");
  assert(store->TrimTail(9).code == KYTESTORE_CORRUPTION);
  assert(store->TrimTail(4).ok());
  reopen();
  assert(wal == "tail");
  std::array<Storage::Range, 2> pages{{{7, 2, 2, {}}, {7, 0, 2, {}}}};
  assert(store->Read(pages).ok() && pages[0].data == "cd" && pages[1].data == "ab");
  pages[0].length = 3;
  assert(store->Read(pages).code == KYTESTORE_CORRUPTION);
  assert(store->Remove(7).ok() && store->Remove(7).ok());
  assert(store->Read(pages).code == KYTESTORE_CORRUPTION);

  // Damage or disappearance of the selected head must never manufacture
  // an empty tree. A stale holder cannot clean up a successor's objects.
  catalog.Find(catalog.grant.head).bytes[0] ^= 1;
  assert(load().code == KYTESTORE_CORRUPTION && catalog.objects.size() == 1);
  ++catalog.grant.head.low;
  assert(load().code == KYTESTORE_CORRUPTION && catalog.objects.size() == 1);
  ++catalog.grant.fence;
  assert(load().code == KYTESTORE_UNAVAILABLE && catalog.objects.size() == 1);
  store.reset();
  assert(catalog.grant.owner);
}

static int Run() {
  auto sdk = std::make_shared<Sdk>();
  SdkOptions options{"127.0.0.1:1"};
  options.cpu_budget = 1;
  options.max_memory_bytes = 128ull << 20;
  assert(sdk->Initialize(options).ok());
  BlobSdkRuntime runtime;
  assert(sdk->GetRuntime(runtime).ok());
  BlobSdkEvent done;
  auto posted = runtime.Post([&](kytestore_status_t code) noexcept {
    assert(!code);
    Recovery(sdk);
    done.Signal();
  });
  assert(posted.ok());
  assert(done.WaitFor(std::chrono::seconds(10)).ok());
  return 0;
}
}  // namespace kytestore::tree::test

int main() { return kytestore::tree::test::Run(); }
