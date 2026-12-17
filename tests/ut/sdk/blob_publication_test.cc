#include <condition_variable>
#include <filesystem>
#include <source_location>

#include "coordinator/coordinator.h"
#include "kytestore/cpp/sdk.h"
#include "metaserver/blob_rpc.h"
#include "metaserver/chunk_control.h"
#include "metaserver/metaserver.h"
#include "ut/common/blob_assertions.h"
#include "ut/common/embedded_chunk.h"
#include "ut/common/metaserver_fixture.h"

namespace kytestore::tests::blob_queue_contract {
void Run(Sdk&, std::string_view);
}
namespace kytestore::tests::physical_disk_contract {
void Run(kyte::meta::ChunkControl&, const kyte::coordinator::LiveDisk&);
}
namespace kytestore::tests::blob_publication {
using namespace std::chrono_literals;
namespace coordinator = kyte::coordinator;
namespace meta = kyte::meta;
// Only membership and transactional state live in these fixtures. The SDK must discover disk routes,
// receive the actual unit receipts, and publish through the ordinary metadata protocol.
class Directory final : public coordinator::CoordinatorStore {
 public:
  explicit Directory(meta_fixture::CoordinatorClient& placements) : CoordinatorStore(7), placements_(placements) {}
  coordinator::Result Schema(SchemaAction) override { return {}; }
  coordinator::Result PublishService(std::string_view role, const coordinator::ControlServiceReport& report) override {
    if (role == "ms") {
      std::lock_guard lock(mutex_);
      meta_ = report.endpoint;
      published_.notify_all();
    }
    return {};
  }
  void WaitForMeta() {
    std::unique_lock lock(mutex_);
    assert(published_.wait_for(lock, 5s, [&] { return meta_.port != 0; }));
  }
  coordinator::Result ListMeta(const ChunkServerEndpoint& after, uint64_t limit,
                               std::vector<ChunkServerEndpoint>& out) const override {
    std::lock_guard lock(mutex_);
    out.clear();
    if (limit && after.ip.empty() && meta_.port) out = {meta_};
    return {};
  }
  coordinator::Result ListDisks(const coordinator::DiskPage& page, std::vector<coordinator::LiveDisk>& out,
                                uint64_t timeout) const override {
    return placements_.ListDisks(page, out, timeout);
  }
  coordinator::Result Resolve(std::string_view node, std::string_view disk, ChunkServerEndpoint& endpoint,
                              uint64_t timeout, uint64_t* session) const override {
    return placements_.Resolve(node, disk, endpoint, timeout, session);
  }
  coordinator::CoordinatorHeartbeatReply Report(const coordinator::ChunkServerReport&, uint64_t) override {
    std::abort();
  }
  coordinator::CoordinatorHeartbeatReply ManageDisk(const coordinator::DiskPolicyRequest&) override { std::abort(); }
  coordinator::Result Inventory(const coordinator::InventoryPage&,
                                std::vector<coordinator::InventoryEntry>&) const override {
    std::abort();
  }

 private:
  meta_fixture::CoordinatorClient& placements_;
  mutable std::mutex mutex_;
  std::condition_variable published_;
  ChunkServerEndpoint meta_;
};
static void Ok(const auto& s, std::source_location where = std::source_location::current()) {
  if (!s.ok()) {
    std::fprintf(stderr, "publication failed at %u: %s\n", where.line(), s.message.c_str());
    std::abort();
  }
}
static void Publish(Sdk& sdk, ReplicaType type, std::string name) {
  BlobCreateOptions options{1U << 20, type, name};
  const bool ec = type != ReplicaType::Replica;
  if (ec)
    options.ec = {2, 1, 8192};
  else
    options.replica_count = 2;
  BlobId blob;
  Ok(sdk.CreateBlob(options, blob));
  BlobHandle writer, reader;
  Ok(sdk.OpenBlob(blob, BlobOpenMode::Append, writer));
  const size_t group = ec ? 32768 : 16384;
  const size_t suffix = type == ReplicaType::EcAw ? 8192 : 301;
  const size_t prefix = ec ? group : 2 * group;
  std::string bytes(prefix + suffix, '\0');
  for (size_t i = 0; i < bytes.size(); ++i) bytes[i] = char(i * 31 + 19);
  BlobAppendResult append{};
  if (type == ReplicaType::EcAw) {
    assert(!writer.Append("x", append).ok() && append.offset == UINT64_MAX);
  }
  Ok(writer.Append(std::string_view(bytes).substr(0, group), append));
  assert(append.offset == 0 && append.length == group);
  if (!ec) {
    Ok(writer.Append(std::string_view(bytes).substr(group, group), append));
    assert(append.offset == group && append.length == group);
  }
  Ok(writer.Append(std::string_view(bytes).substr(prefix), append));
  assert(append.offset == prefix && append.length == suffix);
  auto verify_writer_read = [&](BlobHandle& handle) {
    std::array<char, 20> previous{}, tail{};
    BlobReadRange slices[] = {{group - 7, previous.data(), previous.size()}, {prefix + 5, tail.data(), tail.size()}};
    Ok(handle.MultiPRead(slices, 2));
    assert(slices[0].bytes_read == previous.size() && std::string_view(previous.data(), previous.size()) ==
                                                          std::string_view(bytes).substr(group - 7, previous.size()));
    assert(slices[1].bytes_read == tail.size() &&
           std::string_view(tail.data(), tail.size()) == std::string_view(bytes).substr(prefix + 5, tail.size()));
    size_t got = 1;
    assert(handle.PRead(bytes.size(), tail.data(), 1, got).ok() && !got);
    assert(handle.PRead(bytes.size() + 1, tail.data(), 1, got).code == KYTESTORE_OUT_OF_RANGE && !got);
  };
  verify_writer_read(writer);
  uint64_t end = 0;
  blob_assertions::Completion publish, close;
  Ok(writer.SyncBlobMetaAsync(end, publish));
  Ok(publish.Wait());
  assert(end == bytes.size());
  // An independent reader must see the committed map before the writer gives up its lease.
  BlobHandle visible;
  Ok(sdk.OpenBlob(blob, BlobOpenMode::ReadOnly, visible));
  blob_assertions::ReadExactly(visible, prefix, std::string_view(bytes).substr(prefix), false);
  Ok(visible.Close());
  Ok(writer.SyncBlobMeta(end));
  Ok(writer.CloseAsync(close));
  Ok(close.Wait());
  BlobStat state;
  Ok(sdk.StatBlob(blob, state));
  assert(state.used_size_bytes == end && state.replica_type == type);
  Ok(sdk.OpenBlob(blob, BlobOpenMode::ReadOnly, reader));
  std::string actual(end, '?');
  size_t got = 0;
  Ok(reader.PRead(0, actual.data(), actual.size(), got));
  assert(got == end && actual == bytes);
  std::array<char, 12> a{}, b{};
  BlobReadRange ranges[] = {{group - 5, a.data(), a.size()}, {1, b.data(), b.size()}};
  Ok(reader.MultiPRead(ranges, 2));
  assert(ranges[0].bytes_read == a.size() && ranges[1].bytes_read == b.size());
  assert(std::string_view(a.data(), a.size()) == std::string_view(bytes).substr(group - 5, a.size()));
  assert(std::string_view(b.data(), b.size()) == std::string_view(bytes).substr(1, b.size()));
  Ok(reader.Close());
  if (!ec) {
    BlobHandle reopened;
    Ok(sdk.OpenBlob(blob, BlobOpenMode::Append, reopened));
    verify_writer_read(reopened);
    Ok(reopened.Close());
    uint64_t first = 0;
    Ok(sdk.FTruncateBlob(blob, prefix, first));
    assert(first == group);
    Ok(sdk.StatBlob(blob, state));
    assert(state.first_valid_offset == group && state.used_size_bytes == end);
    BlobHandle retained;
    Ok(sdk.OpenBlob(blob, BlobOpenMode::ReadOnly, retained));
    assert(!retained.PRead(0, a.data(), 1, got).ok() && !got);
    Ok(retained.PRead(group, a.data(), a.size(), got));
    assert(got == a.size() && std::string_view(a.data(), got) == std::string_view(bytes).substr(group, got));
    Ok(retained.Close());
  }
  Ok(sdk.DeleteBlob(blob));
  assert(sdk.LookupBlobId(name, blob).code == KYTESTORE_NOT_FOUND);
}
int Entry(int argc, char** argv) {
  assert(argc == 2);
  meta_fixture::Faults faults;
  meta_fixture::MemoryStore catalog(faults);
  meta_fixture::CoordinatorClient placements(faults);
  placements.disks.clear();
  std::vector<std::unique_ptr<EmbeddedChunk>> disks;
  for (unsigned i = 0; i < 4; ++i) {
    auto path = std::filesystem::path(argv[1]) / std::to_string(i);
    std::filesystem::create_directory(path);
    auto& disk = disks.emplace_back(std::make_unique<EmbeddedChunk>(path, std::string(32, char('a' + i))));
    placements.disks.push_back({disk->target().node_id, disk->target().disk_id, {"127.0.0.1", disk->port()}, i + 1});
  }
  std::ranges::sort(placements.disks, {}, &coordinator::LiveDisk::disk_id);
  kyte::v2::CoordinatorOptions coordinator;
  coordinator.metastore.cluster_file = "mock.cluster";
  coordinator.cluster_id = 7;
  coordinator.port = 0;
  coordinator.dashboard.port = 0;
  kyte::v2::Coordinator coordinator_host;
  Ok(coordinator_host.Initialize(coordinator));
  auto store = std::make_unique<Directory>(placements);
  auto& directory = *store;
  Ok(coordinator_host.Start(std::move(store)));
  kyte::v2::MetaServerNetworkOptions net;
  net.port = 0;
  net.workers = 4;
  net.coordinator_endpoints = {{"127.0.0.1", coordinator_host.port()}};
  const auto address = "127.0.0.1:" + std::to_string(coordinator_host.port());
  coordinator::CoordinatorClient coordinators(net.coordinator_endpoints);
  meta::ChunkControl chunks(coordinators, address, 8);
  kyte::v2::MetaServer host;
  auto policy = meta_fixture::Fixture::Options();
  policy.inventory_interval_seconds = 1;
  policy.physical_max_inflight = 4;
  physical_disk_contract::Run(chunks, placements.disks.front());
  std::vector<coordinator::LiveDisk> live;
  assert(host.ListLiveDisks({}, live).code == client::Code::kUnavailable);
  for (const auto& invalid : {0U, kyte::v2::MetaServerNetworkOptions::kMaxRpcWorkers + 1}) {
    auto bad = net;
    bad.workers = invalid;
    assert(!host.Initialize(coordinator.metastore, bad, chunks, policy, &catalog).ok());
  }
  auto bad = net;
  bad.metrics_log_interval_seconds = kyte::v2::MetaServerNetworkOptions::kMaxMetricsLogIntervalSeconds + 1;
  assert(!host.Initialize(coordinator.metastore, bad, chunks, policy, &catalog).ok());
  Ok(host.Initialize(coordinator.metastore, net, chunks, policy, &catalog));
  kyte::dashboard::Sample counters;
  std::string phase, snapshot;
  host.Observe(counters, phase, snapshot);
  assert(phase == "waiting for Coordinator or metastore schema" &&
         snapshot.find("kytestore_metaserver_ready 0") != snapshot.npos);
  Ok(host.Start());
  directory.WaitForMeta();
  std::string metrics;
  Ok(meta::BlobRpc::ReadWorkMetrics(7, {"127.0.0.1", host.port()}, metrics));
  assert(metrics.find("# EOF") != metrics.npos);
  assert(meta::BlobRpc::ReadWorkMetrics(8, {"127.0.0.1", host.port()}, metrics).code == KYTESTORE_CLUSTER_MISMATCH);
  Ok(host.ListLiveDisks({}, live));
  assert(live.size() == 4 && live.front().disk_id == placements.disks.front().disk_id);
  {
    Sdk sdk;
    SdkOptions options{address};
    options.request_timeout_ms = 3000;
    Ok(sdk.Initialize(options));
    Publish(sdk, ReplicaType::Replica, "replicated");
    Publish(sdk, ReplicaType::EcAw, "aligned");
    Publish(sdk, ReplicaType::EcUaw, "unaligned");
    blob_queue_contract::Run(sdk, address);
  }
  // Inspect the background worker's completed inventory pages. A heartbeat alone cannot satisfy this check.
  const auto until = std::chrono::steady_clock::now() + 6s;
  uint64_t pages = 0;
  do {
    host.Observe(counters, phase, snapshot);
    const std::string metric = "kytestore_metaserver_inventory_pages_total ";
    const auto offset = snapshot.find(metric);
    assert(phase == "serving" && offset != snapshot.npos);
    pages = std::stoull(snapshot.substr(offset + metric.size()));
    if (!pages) std::this_thread::sleep_for(10ms);
  } while (!pages && std::chrono::steady_clock::now() < until);
  assert(pages && counters.queues[2].name && counters.queues[2].limit);
  host.Close();
  assert(!host.Api() && host.ListLiveDisks({}, live).code == client::Code::kUnavailable);
  coordinator_host.Close();
  return 0;
}
}  // namespace kytestore::tests::blob_publication
