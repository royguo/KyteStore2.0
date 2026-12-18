#include <arpa/inet.h>
#include <pthread.h>

#include <charconv>
#include <csignal>
#include <cstdio>
#include <thread>

#include "format/bootstrap.h"
#include "gc/report.h"
#include "resources.h"
#include "server/service.h"
#include "server/sizing.h"
#include "storage/blob.h"

namespace neofs {
static volatile std::sig_atomic_t stopped = 0;
static void Stop(int) { stopped = 1; }
template <typename T>
static bool Number(std::string_view str, T& dest) {
  auto [end, ec] = std::from_chars(str.data(), str.data() + str.size(), dest);
  return ec == std::errc{} && end == str.data() + str.size();
}
static bool Positive(std::string_view value, uint32_t& limit) { return Number(value, limit) && limit; }
static bool Parse(int argc, char** argv, Config& c, bool mkfs, format::Overrides& requested, ServerTuning& tuning) {
  auto& conn = c.options.connections;
  for (int i = mkfs ? 2 : 1; i < argc; ++i) {
    std::string_view arg = argv[i];
    auto eq = arg.find('=');
    if (eq == arg.npos || eq + 1 == arg.size()) return false;
    auto k = arg.substr(0, eq), v = arg.substr(eq + 1);
    if (k == "--coordinator")
      c.options.coordinator_endpoints = v;
    else if (k == "--ip") {
      in_addr ip{};
      if (inet_pton(AF_INET, v.data(), &ip) != 1) return false;
      c.options.ipv4 = ntohl(ip.s_addr);
    } else if (k == "--namespace") {
      if (!Number(v, c.options.namespace_id)) return false;
    } else if (k == "--port") {
      if (!Number(v, c.options.port)) return false;
    } else if (k == "--shards") {
      if (!Number(v, c.options.shard_count) || !c.options.shard_count) return false;
      requested.shards = true;
    } else if (k == "--shard") {
      if (mkfs || !Number(v, c.shard)) return false;
    } else if (k == "--cpus") {
      if (!Number(v, c.options.resources.cpu_cores) || !c.options.resources.cpu_cores) return false;
    } else if (k == "--memory-mib") {
      uint32_t mib = 0;
      if (!Number(v, mib) || !mib) return false;
      c.options.resources.memory_bytes = mib * kMiB;
    } else if (k == "--peer-workers") {
      if (!Positive(v, conn.peer_workers)) return false;
    } else if (k == "--connections-per-peer") {
      if (!Positive(v, conn.per_peer)) return false;
    } else if (k == "--peer-max-outbound") {
      if (!Positive(v, conn.max_outbound)) return false;
    } else if (k == "--peer-max-inbound") {
      if (!Positive(v, conn.max_inbound)) return false;
    } else if (k == "--blob-io-threads") {
      if (!Positive(v, conn.blob_io_threads)) return false;
    } else if (k == "--blob-max-inflight-rpcs") {
      if (!Positive(v, conn.blob_max_inflight_rpcs)) return false;
    } else if (k == "--blob-connections-per-disk") {
      if (!Positive(v, conn.blob_connections_per_disk)) return false;
    } else if (k == "--read-parallelism") {
      if (!Number(v, tuning.read_parallelism.emplace())) return false;
    } else if (k == "--cache-pages") {
      if (!Number(v, tuning.cache_pages.emplace())) return false;
    } else if (k == "--commit-bytes") {
      if (!Number(v, tuning.commit_bytes.emplace()) || *tuning.commit_bytes < kMaxRangeBytes ||
          *tuning.commit_bytes > kMaxIngestRpcBytes)
        return false;
    } else if (k == "--commit-items") {
      if (!Number(v, tuning.commit_items.emplace()) || *tuning.commit_items < kMaxBatch ||
          *tuning.commit_items > kMaxCommitItems)
        return false;
    } else if (k == "--commit-wait-us") {
      if (!Number(v, c.commit_wait_us) || c.commit_wait_us > 5000) return false;
    } else if (k == "--read-window") {
      if (!Number(v, tuning.read_window.emplace()) || !*tuning.read_window || *tuning.read_window > kMaxBatch)
        return false;
    } else if (k == "--read-group-items") {
      if (mkfs || !Number(v, tuning.read_group_items.emplace()) || !*tuning.read_group_items ||
          *tuning.read_group_items > kMaxReadGroupItems)
        return false;
    } else if (k == "--rpc-merge-filesize-upper-limit" || k == "--rpc_merge_filesize_upper_limit") {
      if (!Number(v, c.rpc_merge_filesize_upper_limit) ||
          !format::ValidRpcMergeFileSizeUpperLimit(c.rpc_merge_filesize_upper_limit))
        return false;
      requested.rpc_merge_filesize_upper_limit = true;
    } else if (k == "--inlined-filesize-upper-limit" || k == "--inlined_filesize_upper_limit") {
      if (!Number(v, c.inlined_filesize_upper_limit) || c.inlined_filesize_upper_limit > kMaxInlinedFileSize)
        return false;
    } else if (k == "--gc-ms") {
      if (!Number(v, c.gc_ms) || c.gc_ms > 600000) return false;
    } else if (k == "--deltas") {
      if (v != "on" && v != "off") return false;
      c.deltas = v == "on";
    } else if (k == "--verify-on-open") {
      if (v != "on" && v != "off") return false;
      c.verify_on_open = v == "on";
    } else if (k == "--pack-on-open") {
      if (v != "on" && v != "off") return false;
      c.pack_on_open = v == "on";
    } else if (k == "--segments") {
      requested.segments = true;
      if (!Number(v, c.segments) || !c.segments || c.segments > kMaxSegments) return false;
    } else if (k == "--segment-bytes") {
      requested.capacity = true;
      if (!Number(v, c.capacity)) return false;
    } else if (k == "--lease-ms") {
      if (!Number(v, c.lease_ms)) return false;
    } else
      return false;
  }
  return !c.options.coordinator_endpoints.empty() && c.options.namespace_id && c.options.ipv4 &&
         (!requested.shards || c.shard < c.options.shard_count) && c.capacity >= 32768 &&
         c.capacity <= kytestore::BlobCreateOptions::kMaxCapacityBytes && c.lease_ms >= 3000 &&
         c.lease_ms <= KYTESTORE_LEASE_MAX_TTL_MS;
}
// The SDK process may also contain application threads with unknown stack needs.
// Only the dedicated server can tune the default before starting its own workers.
static Status SizeWorkerStacks() {
#if defined(__GLIBC__)
  pthread_attr_t attr;
  if (pthread_getattr_default_np(&attr)) return Error(KYTESTORE_INTERNAL);
  size_t stack = 0;
  int code = pthread_attr_getstacksize(&attr, &stack);
  if (!code && stack > 2 * kMiB) {
    code = pthread_attr_setstacksize(&attr, 2 * kMiB);
    if (!code) code = pthread_setattr_default_np(&attr);
  }
  pthread_attr_destroy(&attr);
  if (code) return {KYTESTORE_INTERNAL, "cannot provision server worker stacks"};
#endif
  return {};
}

static Status ConfirmDirectory(const kytestore::PeerConnection& peer, Inode id) {
  uint64_t owner = 0;
  auto s = peer.CachedWriter(static_cast<uint16_t>(id), owner);
  if (!s.ok()) return Error(KYTESTORE_UNAVAILABLE);
  std::string response;
  s = peer.Call(owner, EncodeRequest({Op::CheckDirectory, id}), response);
  if (!s.ok()) return Error(KYTESTORE_UNAVAILABLE);
  Reply reply;
  return DecodeReply(response, reply);
}

static Status Serve(Config& c, bool mkfs, const format::Overrides& requested, const ServerTuning& tuning) {
  Resources r;
  if (auto plan = SizeServer(c, tuning, AvailableResources(), r); !plan.ok()) return plan;
  if (auto applied = SetProcessLimits({r.cores, r.bytes}); !applied.ok()) return applied;
  if (auto stacks = SizeWorkerStacks(); !stacks.ok()) return stacks;
  std::fprintf(stderr, "NeoFS requested process limits cpus=%u address_space_mib=%llu\n", c.options.resources.cpu_cores,
               static_cast<unsigned long long>(c.options.resources.memory_bytes / kMiB));
  const auto& conn = r.connections;
  std::fprintf(stderr,
               "NeoFS resources cpus=%u managed_mib=%llu blob_mib=%llu cache_pages=%u peer_workers=%u "
               "read_parallelism=%u read_window=%u read_group_items=%u commit_items=%u commit_bytes=%u "
               "connections_per_peer=%u peer_max_outbound=%u peer_max_inbound=%u "
               "blob_io_threads=%u blob_max_inflight_rpcs=%u blob_connections_per_disk=%u\n",
               r.cores, static_cast<unsigned long long>(r.bytes / kMiB),
               static_cast<unsigned long long>(r.bytes / (4 * kMiB)), c.cache_pages, conn.peer_workers,
               c.read_parallelism, c.read_window, c.read_group_items, c.commit_items, c.commit_bytes, conn.per_peer,
               conn.max_outbound, conn.max_inbound, conn.blob_io_threads, conn.blob_max_inflight_rpcs,
               conn.blob_connections_per_disk);
  std::unique_ptr<kytestore::Sdk> client;
  kytestore::SdkOptions options;
  options.coordinator_endpoints = c.options.coordinator_endpoints;
  r.ConfigureBlob(options);
  // A durable group may span several physical writes. Keep these bounded inside the peer timeout,
  // leaving time to fail closed on an ambiguous append rather than resubmitting it.
  options.write_timeout_ms = 3000;
  FilesystemInfo fs_info;
  auto s = format::Connect(options, c.options.namespace_id, client, mkfs ? nullptr : &fs_info);
  if (!s.ok()) return s;
  auto& sdk = *client;
  if (mkfs) s = format::Initialize(sdk, c, fs_info);
  if (!s.ok()) return s;
  s = format::Resolve(c, requested, fs_info);
  if (!s.ok()) return s;
  std::printf(
      "NeoFS superblock id=%lu/%lu version=%u namespace=%u shards=%u segments=%u segment_bytes=%lu "
      "rpc_merge_filesize_upper_limit=%u\n",
      fs_info.cluster_id, fs_info.filesystem_id, fs_info.version, fs_info.namespace_id, fs_info.shard_count,
      fs_info.segments, fs_info.segment_bytes, fs_info.rpc_merge_filesize_upper_limit);
  if (mkfs) return {};
  BlobBackend backend(sdk, c);
  Service service(c, backend);
  kytestore::PeerConnection peer;
  // Reserve the Coordinator slot first. Requests are refused until ownership and recovery both succeed.
  s = peer.OpenWithBackgroundRoutes(
      sdk, Scope(c.options), r.MakePeerOptions(c.options),
      [&service, &peer](uint64_t sender, std::string_view req, std::string& reply) {
        uint64_t coordinator = 0;
        bool trusted = IsParticipantCommand(req) && peer.CachedWriter(0, coordinator).ok() && sender == coordinator;
        return service.Handle(req, reply, trusted);
      },
      kytestore::ShardPlacement{{c.shard}, kHandleRangesV1 | kLargeUpload | kReadExtentsV1 | kReaderTokensV1});
  if (!s.ok()) return s;
  auto info = peer.Info();
  s = service.Start(
      info.sdk_id, [&peer](Inode id) { return ConfirmDirectory(peer, id); },
      [&peer](uint16_t shard, const Request& r, Reply& reply) {
        uint64_t owner = 0;
        auto s = peer.CachedWriter(shard, owner);
        if (!s.ok()) return s.code == KYTESTORE_NOT_FOUND ? Error(KYTESTORE_UNAVAILABLE) : s;
        std::string response;
        s = peer.Call(owner, EncodeRequest(r), response);
        return s.ok() ? DecodeReply(response, reply) : s;
      });
  if (!s.ok()) return s;
  std::printf(
      "NeoFS ready namespace=%u shard=%u/%u peer=%llu port=%u segment_bytes=%llu "
      "inlined_filesize_upper_limit=%u\n",
      c.options.namespace_id, c.shard, c.options.shard_count, static_cast<unsigned long long>(info.sdk_id), info.port,
      static_cast<unsigned long long>(c.capacity), c.inlined_filesize_upper_limit);
  std::fflush(stdout);
  auto sample = [&] {
    Stats stats;
    auto s = service.Snapshot(stats);
    if (s.ok())
      std::fprintf(stderr, "%s\n", gc::Report(c.options.namespace_id, c.shard, stats).c_str());
    else
      std::fprintf(stderr, "NeoFS gc_snapshot namespace=%u shard=%u status=%d\n", c.options.namespace_id, c.shard,
                   s.code);
  };
  sample();
  auto last = std::chrono::steady_clock::now();
  auto report = last;
  auto last_error = last - std::chrono::minutes(1);
  bool cleaning = false, contended = false;
  while (!stopped && service.Healthy()) {
    // The previous turn saw jobs ahead of or behind it. Preserve the
    // foreground yield under load but drain an idle backlog faster.
    std::this_thread::sleep_for(std::chrono::milliseconds(cleaning ? (contended ? 20 : 2) : 100));
    if (cleaning || std::chrono::steady_clock::now() - last >= std::chrono::milliseconds(c.gc_ms ? c.gc_ms : 1000)) {
      cleaning = false;
      auto step = service.Maintain(&cleaning, &contended);
      last = std::chrono::steady_clock::now();
      if (!step.ok() && last - last_error >= std::chrono::seconds(5)) {
        std::fprintf(stderr, "NeoFS maintenance namespace=%u shard=%u status=%d cause=%d\n", c.options.namespace_id,
                     c.shard, step.code, step.cause_code);
        last_error = last;
      }
    }
    // One local sample per minute independent of the cleaning cadence.
    if (std::chrono::steady_clock::now() - report >= std::chrono::minutes(1)) {
      sample();
      report = std::chrono::steady_clock::now();
    }
    uint64_t writer = 0;
    auto status = peer.CachedWriter(c.shard, writer);
    if (status.code == KYTESTORE_CLOSED || (status.ok() && writer != info.sdk_id)) {
      std::fprintf(stderr, "NeoFS ownership lost shard=%u peer=%lu writer=%lu status=%d\n", c.shard, info.sdk_id,
                   writer, status.code);
      service.Stop();
      return Error(KYTESTORE_UNAVAILABLE);
    }
  }
  // Destruction drains the peer before closing the writer and releasing the lease.
  auto healthy = service.Healthy();
  if (!backend.Live()) std::fprintf(stderr, "NeoFS lease expired shard=%u\n", c.shard);
  service.Stop();
  return healthy ? Status{} : Error(KYTESTORE_UNAVAILABLE);
}
}  // namespace neofs

int main(int argc, char** argv) {
  neofs::Config config;
  const bool mkfs = argc >= 2 && std::string_view(argv[1]) == "mkfs";
  neofs::format::Overrides requested;
  neofs::ServerTuning tuning;
  if (!neofs::Parse(argc, argv, config, mkfs, requested, tuning)) {
    std::fprintf(stderr,
                 "Usage: neofs_metaserver [mkfs] --coordinator=HOST:PORT --cpus=N --memory-mib=N [--namespace=1] "
                 "[--ip=127.0.0.1] "
                 "[--port=0] [--shards=1] [--shard=0] [--read-window=N] [--read-group-items=N] "
                 "[--deltas=on] [--segments=8] "
                 "[--commit-wait-us=250] [--commit-items=N] [--commit-bytes=N] [--pack-on-open=off] "
                 "[--segment-bytes=4294967296] "
                 "[--rpc-merge-filesize-upper-limit=262144] [--inlined-filesize-upper-limit=1024] "
                 "[--gc-ms=1000] [--verify-on-open=off] "
                 "[--cache-pages=N] [--peer-workers=N] [--read-parallelism=N] "
                 "[--connections-per-peer=N] [--peer-max-outbound=N] [--peer-max-inbound=N] "
                 "[--blob-io-threads=N] [--blob-max-inflight-rpcs=N] [--blob-connections-per-disk=N] "
                 "[--lease-ms=15000]\n");
    return argc == 2 && std::string_view(argv[1]) == "--help" ? 0 : 2;
  }
  std::signal(SIGINT, neofs::Stop);
  std::signal(SIGTERM, neofs::Stop);
  auto s = neofs::Serve(config, mkfs, requested, tuning);
  if (!s.ok())
    std::fprintf(stderr, "NeoFS stopped shard=%u status=%d cause=%d %s\n", config.shard, s.code, s.cause_code,
                 s.message.c_str());
  return s.ok() ? 0 : 1;
}
