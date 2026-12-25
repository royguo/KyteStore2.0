// Exercise the real SDK wrappers with scripted lease races and reply loss.
#include <cstring>

#include "check.h"
#include "format/bootstrap.h"
#include "kytestore/cpp/sdk.h"
#include "peer_bootstrap.h"

namespace neofs::test {
using Result = kytestore_blob_status_t;
using Id = kytestore_blob_id_t;
using Name = kytestore_blob_string_view_t;
using Client = kytestore_blob_client_t;
using Handle = kytestore_blob_handle_t;
static constexpr Id kObject{29, (uint64_t{1} << KYTESTORE_BLOB_SEQUENCE_BITS) | 33};
static constexpr Result kUnknown{KYTESTORE_OUTCOME_UNKNOWN, KYTESTORE_IO_ERROR};
struct State {
  std::string object;               // Actual immutable superblock bytes.
  kytestore_lease_state_t grant{};  // Authoritative lease state returned by Inspect.
  unsigned unavailable = 0;         // Simulated gap between MS readiness and metadata availability.
  unsigned placement_gap = 0;       // MS still sees fewer than three eligible disks.
  bool segments = false;            // Existing segment without a superblock, forbid mkfs.
  bool damaged = false;             // Return the Blob checksum error on PRead.
  bool race = false;                // The competing formatter publishes between Inspect and Acquire.
  bool sync_failed = false;         // Reject durability before publication.
  bool reply_lost = false;          // Commit the head without acknowledging the publisher.
  bool hidden = false;              // A failed publication may later become visible.
  bool release_lost = false;        // Successful publication, no Release acknowledgement.
  unsigned creates = 0;             // Calls to create a candidate after the grant.
  unsigned publishes = 0;           // Attempts to publish a synced candidate.
  unsigned unlinks = 0;             // Candidate names retired before publication.
  unsigned releases = 0;            // Every acquired grant must have exactly one release.
};
static State state;
static std::string_view View(Name name) { return {name.data, name.size}; }

extern "C" Result __wrap_kytestore_blob_inspect_lease(Client*, uint16_t ns, Name name, kytestore_lease_state_t* out) {
  CHECK(ns == 1 && View(name) == "neofs.superblock");
  if (state.unavailable) {
    --state.unavailable;
    return {KYTESTORE_UNAVAILABLE, 0};
  }
  *out = state.grant;
  return {};
}
extern "C" Result __wrap_kytestore_blob_change_lease(Client*, uint16_t ns, Name name, kytestore_lease_action_t action,
                                                     uint64_t owner, uint64_t fence, uint32_t ttl, Id head,
                                                     kytestore_lease_state_t* out) {
  CHECK(ns == 1 && View(name) == "neofs.superblock");
  if (action == KYTESTORE_LEASE_ACQUIRE) {
    CHECK(owner && ttl && !fence && !state.grant.owner);
    state.grant.owner = owner;
    state.grant.fence = 1;
    if (state.race) state.grant.head = kObject;
    *out = state.grant;
    return {};
  }
  CHECK(owner == state.grant.owner && fence == state.grant.fence);
  if (action == KYTESTORE_LEASE_RELEASE) {
    state.grant.owner = 0;
    ++state.releases;
    return state.release_lost ? kUnknown : Result{};
  }
  CHECK(action == KYTESTORE_LEASE_PUBLISH && head.low == kObject.low && !state.sync_failed);
  ++state.publishes;
  if (!state.hidden) state.grant.head = head;
  return state.reply_lost || state.hidden ? kUnknown : Result{};
}
extern "C" Result __wrap_kytestore_blob_list_in_namespace(Client*, uint16_t ns, Name prefix, Name, uint32_t limit,
                                                          kytestore_blob_binding_t*, uint32_t* count, uint8_t* more) {
  CHECK(ns == 1 && View(prefix) == "neofs.shard." && limit == 1);
  *count = 0;
  *more = state.segments;
  return {};
}
extern "C" Result __wrap_kytestore_blob_create(Client*, kytestore_blob_create_options_t opts, Id* out) {
  // The SDK borrows blob_name until this call. Check the complete name including the fence.
  CHECK(View(opts.blob_name) == "neofs.superblock.1" && opts.namespace_id == 1 && opts.replica_count == 3);
  CHECK(opts.capacity_bytes == format::kSuperblockBytes);
  ++state.creates;
  *out = kObject;
  return {};
}
extern "C" Result __wrap_kytestore_blob_unlink(Client*, Id id, Name name) {
  CHECK(id.low == kObject.low && View(name) == "neofs.superblock.1" && !state.publishes);
  ++state.unlinks;
  return {};
}
extern "C" Result __wrap_kytestore_blob_stat(Client*, Id id, kytestore_blob_stat_t* out) {
  CHECK(id.low == kObject.low);
  *out = {};
  out->used_size_bytes = state.object.size();
  out->replica_count = 3;
  return {};
}
extern "C" Result __wrap_kytestore_blob_open(Client*, Id id, uint32_t mode, Handle** out) {
  CHECK(id.low == kObject.low && (mode == KYTESTORE_BLOB_READ_ONLY || mode == KYTESTORE_BLOB_APPEND));
  if (mode == KYTESTORE_BLOB_APPEND && state.placement_gap) {
    --state.placement_gap;
    return {KYTESTORE_UNAVAILABLE, 0};
  }
  *out = reinterpret_cast<Handle*>(&state);
  return {};
}
extern "C" Result __wrap_kytestore_blob_append_with_timeout(Handle*, const void* data, size_t size,
                                                            kytestore_blob_append_result_t* out, uint32_t,
                                                            kytestore_blob_completion_t) {
  CHECK(state.object.empty());
  state.object.assign(static_cast<const char*>(data), size);
  *out = {0, size};
  return {};
}
extern "C" Result __wrap_kytestore_blob_sync_meta(Handle*, uint64_t* out) {
  *out = state.object.size();
  return state.sync_failed ? kUnknown : Result{};
}
extern "C" Result __wrap_kytestore_blob_pread_with_timeout(Handle*, uint64_t offset, void* buffer, size_t len,
                                                           size_t* out, uint32_t, kytestore_blob_completion_t) {
  CHECK(!offset && len == state.object.size());
  if (state.damaged) return {KYTESTORE_CRC_FAILED, 0};
  std::memcpy(buffer, state.object.data(), len);
  *out = len;
  return {};
}
extern "C" Result __wrap_kytestore_blob_close(Handle*) { return {}; }
extern "C" void __wrap_kytestore_blob_handle_release(Handle*) {}

static void VerifyCatalog() {
  kytestore::Sdk sdk;
  Config c;
  FilesystemInfo info;
  CHECK(format::Read(sdk, 1, info).code == KYTESTORE_NOT_FOUND);
  state.segments = true;
  CHECK(format::Initialize(sdk, c, info).code == KYTESTORE_CONFLICT);
  CHECK(!state.creates && state.releases == 1);
  state = {};
  state.placement_gap = 2;
  OK(format::Initialize(sdk, c, info));
  CHECK(!state.placement_gap && state.creates == 1 && state.publishes == 1 && state.releases == 1 && !state.unlinks);
  state = {};
  state.sync_failed = true;
  CHECK(format::Initialize(sdk, c, info).code == KYTESTORE_OUTCOME_UNKNOWN);
  CHECK(state.unlinks == 1 && !state.publishes && state.releases == 1);
  state = {};
  state.hidden = true;
  CHECK(format::Initialize(sdk, c, info).code == KYTESTORE_OUTCOME_UNKNOWN);
  CHECK(!state.unlinks && state.publishes == 1 && state.releases == 1);
  state = {};
  state.reply_lost = true;
  state.release_lost = true;
  OK(format::Initialize(sdk, c, info));
  OK(format::Initialize(sdk, c, info));
  CHECK(state.creates == 1 && state.publishes == 1 && !state.unlinks && state.releases == 1);
  CHECK(info.filesystem_id == kObject.low && info.segment_bytes == c.capacity && info.version == format::kVersion);
  const auto good = info;
  CHECK(good.symbolic_links && good.inode_attributes);
  auto plain = info;
  plain.symbolic_links = false;
  plain.inode_attributes = false;
  FilesystemInfo restored;
  OK(format::Decode(format::Encode(plain), {kObject.high, kObject.low}, 1, restored));
  CHECK(restored == plain);
  Config old = c;
  OK(format::Resolve(old, {}, restored));
  CHECK(!old.symbolic_links && !old.inode_attributes);
  state.object = format::Encode(plain);
  OK(format::Initialize(sdk, c, restored));
  CHECK(restored == plain && state.object == format::Encode(plain));
  state.object = format::Encode(good);
  auto invalid = format::Encode(info);
  invalid[8] |= 4;
  CHECK(format::Decode(invalid, {kObject.high, kObject.low}, 1, restored).code == KYTESTORE_UNSUPPORTED);
  auto legacy = format::Encode(info);
  legacy[6] = 21;  // Previous on-disk NM journal.
  FilesystemInfo mismatch;
  CHECK(format::Decode(legacy, {kObject.high, kObject.low}, 1, mismatch).code == KYTESTORE_UNSUPPORTED);
  ++c.capacity_bytes;
  CHECK(format::Initialize(sdk, c, info).code == KYTESTORE_CONFLICT);
  CHECK(info == good && state.creates == 1 && !state.unlinks);
  --c.capacity_bytes;
  unsigned waited = 0;
  auto wait = [&](auto delay) { waited += delay.count(); };
  state.unavailable = 3;
  OK(format::Discover(
      1, "read_superblock", [&] { return format::Read(sdk, 1, info); }, wait));
  CHECK(waited == 350 && info == good && state.creates == 1);
  state.unavailable = 8;
  waited = 0;
  OK(format::Discover(
      1, "read_superblock", [&] { return format::Read(sdk, 1, info); }, wait));
  CHECK(waited == 7150 && info == good && state.creates == 1);
  state.unavailable = 15;
  waited = 0;
  CHECK(format::Discover(
            1, "read_superblock", [&] { return format::Read(sdk, 1, info); }, wait)
            .code == KYTESTORE_UNAVAILABLE);
  CHECK(waited == 15150 && state.unavailable == 2 && info == good);
  state.unavailable = 0;
  for (auto code : {KYTESTORE_CONFLICT, KYTESTORE_CORRUPTION, KYTESTORE_UNSUPPORTED, KYTESTORE_OUTCOME_UNKNOWN,
                    KYTESTORE_NOT_FOUND}) {
    unsigned calls = 0;
    CHECK(format::Discover(
              1, "initialize",
              [&] {
                ++calls;
                return Status{code, {}};
              },
              wait)
              .code == code);
    CHECK(calls == 1 && waited == 15150);
  }
  // Peer registration has a narrower replay contract than read-only bootstrap.
  auto aborted = Status{KYTESTORE_BUSY, "", KYTESTORE_CONFLICT};
  unsigned joins = 0;
  waited = 0;
  OK(RegisterPeer(
      1, [&] { return ++joins < 3 ? aborted : Status{}; }, wait));
  CHECK(joins == 3 && waited == 30);
  joins = waited = 0;
  CHECK(RegisterPeer(
            1,
            [&] {
              ++joins;
              return aborted;
            },
            wait)
            .cause_code == KYTESTORE_CONFLICT);
  CHECK(joins == 5 && waited == 150);
  for (auto code : {KYTESTORE_BUSY, KYTESTORE_CONFLICT, KYTESTORE_IO_TIMEOUT, KYTESTORE_OUTCOME_UNKNOWN,
                    KYTESTORE_UNAVAILABLE, KYTESTORE_ALREADY_EXISTS}) {
    joins = 0;
    CHECK(RegisterPeer(
              1,
              [&] {
                ++joins;
                return Status{code, {}};
              },
              wait)
              .code == code);
    CHECK(joins == 1 && waited == 150);
  }
  // Unrecognized or damaged filesystems must never be reformatted or swept.
  state.damaged = true;
  CHECK(format::Read(sdk, 1, info).code == KYTESTORE_CRC_FAILED);
  CHECK(format::Initialize(sdk, c, info).code == KYTESTORE_CRC_FAILED);
  CHECK(info == good && state.creates == 1 && !state.unlinks);
  state.damaged = false;
  const auto prior = state.object;
  // A v8 superblock has no capacity field. A new formatter must leave it untouched.
  state.object.resize(60);
  state.object[4] = 8;
  state.object[6] = 20;
  CHECK(!format::Read(sdk, 1, info).ok());
  CHECK(!format::Initialize(sdk, c, info).ok());
  CHECK(info == good && state.creates == 1 && state.publishes == 1 && !state.unlinks);
  state.object = prior;
  // An incompatible version still fails even when its byte length matches.
  state.object[4] = 5;
  state.object[6] = 17;
  CHECK(format::Read(sdk, 1, info).code == KYTESTORE_UNSUPPORTED);
  CHECK(format::Initialize(sdk, c, info).code == KYTESTORE_UNSUPPORTED);
  CHECK(info == good && state.creates == 1 && state.publishes == 1 && !state.unlinks);
  state.object = prior;
  state.object.resize(prior.size() + 8);
  CHECK(format::Read(sdk, 1, info).code == KYTESTORE_UNSUPPORTED);
  CHECK(format::Initialize(sdk, c, info).code == KYTESTORE_UNSUPPORTED);
  CHECK(info == good && state.creates == 1 && state.publishes == 1 && !state.unlinks);
  state.object = prior;
  ++c.segments;
  CHECK(format::Initialize(sdk, c, info).code == KYTESTORE_CONFLICT);
  state.object[4] = 3;
  CHECK(format::Initialize(sdk, c, info).code == KYTESTORE_UNSUPPORTED);
  state.object = prior;
  state.object[0] ^= 1;
  CHECK(format::Initialize(sdk, c, info).code == KYTESTORE_CORRUPTION);
  CHECK(info == good && state.creates == 1 && !state.unlinks);
  state = {};
  state.object = format::Encode(good);
  state.race = true;
  CHECK(format::Initialize(sdk, c, info).code == KYTESTORE_CONFLICT);
  CHECK(state.releases == 1 && !state.creates && !state.publishes && !state.unlinks);
}
}  // namespace neofs::test
int main() {
  neofs::test::VerifyCatalog();
  std::puts("NeoFS mkfs races, orphan safety and ambiguous publish passed");
}
