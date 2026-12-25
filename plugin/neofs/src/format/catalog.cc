#include <unistd.h>

#include <array>
#include <charconv>
#include <chrono>
#include <cstdio>
#include <thread>

#include "format/superblock.h"
#include "kytestore/cpp/sdk.h"
#include "storage/renewal.h"

namespace neofs::format {
using kytestore::BlobId;
using kytestore::Sdk;
static constexpr std::string_view kLease = "neofs.superblock";
static constexpr std::string_view kPrefix = "neofs.superblock.";
static constexpr uint32_t kLeaseMs = 15000;

static Status ReadError(uint16_t ns, const char* op, const Status& s) {
  std::fprintf(stderr, "NeoFS superblock read namespace=%u op=%s status=%d cause=%d\n", ns, op, s.code, s.cause_code);
  return s;
}

static Status Load(const Sdk& sdk, uint16_t ns, BlobId id, FilesystemInfo& out) {
  if (!id.low) return {KYTESTORE_NOT_FOUND, "NeoFS is not formatted, run neofs_metaserver mkfs first"};
  kytestore::BlobStat stat;
  auto s = sdk.StatBlob(id, stat);
  if (!s.ok()) return ReadError(ns, "stat", s);
  if (stat.used_size_bytes < kSuperblockBytes || stat.first_valid_offset || stat.replica_count != kReplicas)
    return {KYTESTORE_CORRUPTION, "check the NeoFS format, superblock length and protection"};
  if (stat.used_size_bytes > kSuperblockBytes)
    return {KYTESTORE_UNSUPPORTED, "unexpected NeoFS superblock size, check the filesystem format version"};
  kytestore::BlobHandle reader;
  s = sdk.OpenBlob(id, kytestore::BlobOpenMode::ReadOnly, reader);
  if (!s.ok()) return ReadError(ns, "open", s);
  std::array<char, kSuperblockBytes> buf;
  size_t n = 0;
  s = reader.PRead(0, buf.data(), buf.size(), n);
  auto closed = reader.Close();
  if (!s.ok()) return ReadError(ns, "pread", s);
  if (!closed.ok()) return ReadError(ns, "close", closed);
  if (n != stat.used_size_bytes) return {KYTESTORE_CORRUPTION, "NeoFS superblock read was short"};
  return Decode({buf.data(), n}, {id.high, id.low}, ns, out);
}

Status Read(const Sdk& sdk, uint16_t ns, FilesystemInfo& out) {
  kytestore_lease_state_t state{};
  auto s = sdk.InspectLease(ns, kLease, state);
  if (!s.ok() && s.code != KYTESTORE_NOT_FOUND) return ReadError(ns, "inspect_lease", s);
  return Load(sdk, ns, state.head, out);
}

static Status Store(const Sdk& sdk, BlobId id, const FilesystemInfo& info) {
  kytestore::BlobHandle writer;
  // MS can be ready before three distinct ChunkServers become eligible.
  // Retry only a rejected open on this private candidate. Never replay an
  // append, an ambiguous open or the fenced publication.
  auto s = sdk.OpenBlob(id, kytestore::BlobOpenMode::Append, writer);
  for (unsigned delay = 50; s.code == KYTESTORE_UNAVAILABLE && !s.cause_code && delay <= 1600; delay *= 2) {
    kytestore::BlobSdkEvent{}.WaitFor(std::chrono::milliseconds(delay));
    s = sdk.OpenBlob(id, kytestore::BlobOpenMode::Append, writer);
  }
  if (!s.ok()) return s;
  const auto bytes = Encode(info);
  kytestore::BlobAppendResult result{};
  s = writer.Append(bytes, result);
  if (s.ok() && (result.offset || result.length != bytes.size()))
    s = {KYTESTORE_CORRUPTION, "unexpected superblock append extent"};
  uint64_t end = 0;
  if (s.ok()) s = writer.SyncBlobMeta(end);
  if (s.ok() && end != bytes.size()) s = {KYTESTORE_CORRUPTION, "unexpected superblock sync extent"};
  auto closed = writer.Close();
  return s.ok() ? closed : s;
}

// Only a later fence and a verified published head prove an abandoned candidate unreachable.
static void Collect(const Sdk& sdk, uint16_t ns, const kytestore_lease_state_t& state) {
  if (state.fence <= 1) return;
  std::string after;
  for (;;) {
    kytestore::BlobListPage page;
    if (!sdk.ListBlobs(kPrefix, after, 64, page, ns).ok()) return;
    for (const auto& e : page.entries) {
      if ((e.id.high == state.head.high && e.id.low == state.head.low) || !e.name.starts_with(kPrefix)) continue;
      auto text = std::string_view(e.name).substr(kPrefix.size());
      uint64_t fence = 0;
      auto [p, ec] = std::from_chars(text.data(), text.data() + text.size(), fence);
      if (ec == std::errc{} && p == text.data() + text.size() && fence && fence < state.fence)
        sdk.UnlinkBlob(e.id, e.name);
    }
    if (!page.has_more || page.entries.empty()) return;
    after = page.entries.back().name;
  }
}
static Status Existing(const Sdk& sdk, const Config& c, const kytestore_lease_state_t& state, FilesystemInfo& out) {
  FilesystemInfo info;
  auto s = Load(sdk, c.options.namespace_id, state.head, info);
  if (!s.ok()) return s;
  // Repeating mkfs validates caller-selected geometry. It must neither
  // upgrade an old feature mask nor reject an otherwise identical volume.
  auto requested = Describe(c, {state.head.high, state.head.low});
  requested.symbolic_links = info.symbolic_links;
  requested.inode_attributes = info.inode_attributes;
  if (requested != info) return {KYTESTORE_CONFLICT, "mkfs cannot replace an existing NeoFS geometry"};
  Collect(sdk, c.options.namespace_id, state);
  out = info;
  return {};
}
static Status Create(const Sdk& sdk, const Config& c, const kytestore_lease_state_t& grant, FilesystemInfo& out) {
  const auto ns = c.options.namespace_id;
  // Acquire and head lookup are atomic. A parallel mkfs may have finished since Inspect.
  if (grant.head.low) return Existing(sdk, c, grant, out);
  kytestore::BlobListPage page;
  auto s = sdk.ListBlobs("neofs.shard.", "", 1, page, ns);
  if (!s.ok()) return s;
  if (!page.entries.empty() || page.has_more)
    return {KYTESTORE_CONFLICT, "refusing to format a namespace with existing NeoFS segments"};
  kytestore::BlobCreateOptions opts;
  opts.namespace_id = ns;
  opts.replica_count = kReplicas;
  opts.capacity_bytes = kSuperblockBytes;
  opts.expected_blob_size_bytes = kSuperblockBytes;
  const auto name = std::string(kPrefix) + std::to_string(grant.fence);
  opts.blob_name = name;
  BlobId id{};
  s = sdk.CreateBlob(opts, id);
  if (!s.ok()) return s;
  auto info = Describe(c, {id.high, id.low});
  s = Store(sdk, id, info);
  if (!s.ok()) {
    sdk.UnlinkBlob(id, opts.blob_name);
    return s;
  }
  // The head is the sole publication point. Never unlink on an ambiguous reply.
  s = sdk.PublishLeaseHead(ns, kLease, grant, id);
  if (!s.ok()) {
    kytestore_lease_state_t observed{};
    if (sdk.InspectLease(ns, kLease, observed).ok() && observed.head.low) return Existing(sdk, c, observed, out);
    return s;
  }
  auto published = grant;
  published.head = id;
  Collect(sdk, ns, published);
  out = info;
  return {};
}

Status Initialize(const Sdk& sdk, const Config& c, FilesystemInfo& out) {
  if (!ValidRpcMergeFileSizeUpperLimit(c.rpc_merge_filesize_upper_limit))
    return {KYTESTORE_INVALID_ARGUMENT, "invalid rpc_merge_filesize_upper_limit"};
  const auto ns = c.options.namespace_id;
  const auto until = std::chrono::steady_clock::now() + std::chrono::milliseconds(2 * kLeaseMs);
  uint64_t owner = 0;
  if (getentropy(&owner, sizeof(owner)) || !owner) return {KYTESTORE_IO_ERROR, "cannot allocate mkfs identity"};
  auto wait = [](unsigned ms) { kytestore::BlobSdkEvent{}.WaitFor(std::chrono::milliseconds(ms)); };
  for (unsigned delay = 5; std::chrono::steady_clock::now() < until; delay = std::min(delay * 2, 100u)) {
    kytestore_lease_state_t state{};
    auto s = sdk.InspectLease(ns, kLease, state);
    if (!s.ok() && s.code != KYTESTORE_NOT_FOUND) return s;
    if (state.head.low) return Existing(sdk, c, state, out);
    if (!state.owner || state.owner == owner) {
      if (!state.owner) s = sdk.AcquireLease(ns, kLease, owner, kLeaseMs, state);
      if (s.ok()) {
        auto result = Create(sdk, c, state, out);
        RetryLeaseTransaction(owner, wait, [&] { return sdk.ReleaseLease(ns, kLease, state); });
        return result;
      }
      if (s.code != KYTESTORE_BUSY && s.code != KYTESTORE_OUTCOME_UNKNOWN && s.code != KYTESTORE_CONFLICT) return s;
    }
    wait(delay);
  }
  return {KYTESTORE_DEADLINE_EXCEEDED, "timed out waiting for NeoFS mkfs"};
}
}  // namespace neofs::format
