#include <photon/thread/thread.h>

#include <cassert>
#include <future>

#include "transport/photon_chunk.h"
#include "ut/common/blob_peer_fixture.h"
#include "ut/common/memory_chunk_fs.h"

namespace kytestore::tests::chunk_transport {
using namespace kyte::v2::local;
using blob_peer::BlobPeers;
using kyte::coordinator::LiveDisk;

static void ExpectQp(const RdmaQpInfo& qp, unsigned read_sge, unsigned write_sge, unsigned read_depth,
                     unsigned write_depth) {
  assert(qp.read_sge == read_sge && qp.write_sge == write_sge && qp.read_depth == read_depth &&
         qp.write_depth == write_depth);
}

static void ReadPublished(Sdk& sdk, const std::string& expected) {
  BlobHandle reader;
  assert(sdk.OpenBlob(BlobPeers::kId, BlobOpenMode::ReadOnly, reader).ok());
  std::string actual(expected.size(), '?');
  size_t received = 0;
  assert(reader.PRead(0, actual.data(), actual.size(), received).ok());
  assert(received == expected.size() && actual == expected && reader.Close().ok());
  std::string metrics;
  assert(sdk.GetMetricsText(metrics).ok() &&
         metrics.find("kytestore_sdk_blob_disk_connections_total 1\n") != metrics.npos);
}

void SdkQueuePairCases() {
  for (auto [key, value] :
       {std::pair{"KYTE_TEST_READ_SGE", "8"}, {"KYTE_TEST_WRITE_SGE", "32"}, {"KYTE_TEST_READ_DEPTH", "32"}})
    assert(setenv(key, value, 1) == 0);
  storage_fixture::MemoryFS fs;
  MemoryLocalKV kv;
  LocalChunkStore store(kv, fs);
  PhotonChunkServerOptions config;
  config.node_id = std::string(32, 'a');
  config.disk_id = std::string(32, 'd');
  config.listen_mode = ChunkListenerMode::Both;
  config.admission.read.mib_per_second = config.admission.write.mib_per_second = 0;
  PhotonChunkServer server(store, config);
  assert(server.Start().ok());
  const LiveDisk disk{config.node_id, config.disk_id, {"127.0.0.1", server.port(), server.rdma_port()}, 1};
  storage_fixture::MemoryFS other_fs;
  MemoryLocalKV other_kv;
  LocalChunkStore other_store(other_kv, other_fs);
  config.disk_id = std::string(32, 'e');
  config.rdma_qp = {6, 4};
  PhotonChunkServer other(other_store, config);
  assert(other.Start().ok());
  const LiveDisk second{config.node_id, config.disk_id, {"127.0.0.1", other.port(), other.rdma_port()}, 1};
  PhotonChunkClient writer;
  uint64_t uid = 0;
  const std::string payload(65536, 'r');
  assert(writer.Connect(disk.endpoint, TransportProtocol::kTCP, 1'000'000, {disk.node_id, disk.disk_id}).ok());
  assert(writer.Create(1, {}, &uid).ok() && uid && writer.Append(1, uid, 0, payload).ok());
  BlobPeers peers(blob_peer::Fault::Healthy, std::string(payload.size(), 'm'));
  peers.SetReadDisk(disk, uid);
  auto users = std::async(std::launch::async, [&] {
    // A full first Coordinator page has only TCP endpoints. The probe must continue the exclusive cursor.
    std::vector<LiveDisk> directory;
    for (unsigned i = 0; i < kyte::coordinator::DiskPage::kDefaultEntries; ++i) {
      const auto suffix = std::to_string(i + 100);
      directory.push_back({disk.node_id, std::string(32 - suffix.size(), '0') + suffix, {"127.0.0.1", 1}, 1});
    }
    directory.push_back(disk);
    peers.SetDiskListing(std::move(directory));
    const auto seeds = peers.CoordinatorAddress();
    SdkOptions options{seeds};
    options.request_timeout_ms = 3000;
    options.read_source_timeout_ms = 500;
    options.io_threads = options.connections_per_disk = 1;
    RdmaQpInfo effective{1, 1, 1, 1};
    Sdk automatic, capped;
    assert(automatic.ProbeAndSetParams(&effective).code == KYTESTORE_CLOSED);
    ExpectQp(effective, 0, 0, 0, 0);
    {
      Sdk tcp;
      assert(tcp.Initialize(options).ok());
      assert(tcp.ProbeAndSetParams().code == KYTESTORE_INVALID_ARGUMENT);
      auto rdma_only = disk;
      rdma_only.endpoint.port = 0;
      peers.SetReadDisk(rdma_only, uid);
      ReadPublished(tcp, payload);
    }
    options.transport_protocol = TransportProtocol::kRDMA;
    {
      Sdk rdma;
      assert(rdma.Initialize(options).ok());
      auto tcp_only = disk;
      tcp_only.endpoint.rdma_port = 0;
      peers.SetReadDisk(tcp_only, uid);
      ReadPublished(rdma, payload);
    }
    peers.SetReadDisk(disk, uid);
    assert(automatic.Initialize(options).ok());
    options.rdma_params = {4, 2};
    assert(capped.Initialize(options).ok());
    assert(automatic.ProbeAndSetParams(&effective).ok());
    ExpectQp(effective, 8, 32, 8, 2);
    peers.SetDiskListing({second});
    assert(automatic.ProbeAndSetParams(&effective).ok());
    ExpectQp(effective, 6, 6, 4, 4);
    peers.SetDiskListing({disk});
    assert(capped.ProbeAndSetParams(&effective).ok());
    ExpectQp(effective, 4, 4, 2, 2);
    ReadPublished(capped, payload);
    // Failed re-probes must preserve the previously verified dispatcher even on TCP fallback or an older peer.
    peers.SetDiskListing({});
    assert(capped.ProbeAndSetParams(&effective).code == KYTESTORE_UNAVAILABLE);
    ExpectQp(effective, 0, 0, 0, 0);
    auto fallback = disk;
    fallback.endpoint.rdma_port = disk.endpoint.rdma_port == 1 ? 2 : 1;
    peers.SetDiskListing({fallback});
    assert(capped.ProbeAndSetParams(&effective).code == KYTESTORE_UNSUPPORTED);
    ExpectQp(effective, 0, 0, 0, 0);
    peers.SetDiskListing({disk});
    for (const char* words : {"3", "5"}) {
      assert(setenv("KYTE_TEST_VERBS_HELLO_WORDS", words, 1) == 0);
      assert(capped.ProbeAndSetParams(&effective).code == KYTESTORE_UNSUPPORTED);
      ExpectQp(effective, 0, 0, 0, 0);
      // A legacy connection remains a usable business lane for an SDK with explicit requests.
      Sdk legacy;
      assert(legacy.Initialize(options).ok());
      ReadPublished(legacy, payload);
      unsetenv("KYTE_TEST_VERBS_HELLO_WORDS");
    }
    ReadPublished(capped, payload);
    assert(!peers.DiskReads());
    // No preflight is required for ordinary opens; a freshly probed replacement keeps the same per-SDK policy.
    Sdk lazy;
    options.rdma_params = {0, 3};
    assert(lazy.Initialize(options).ok());
    const auto coordinator_calls = peers.CoordinatorRequests();
    ReadPublished(lazy, payload);
    assert(peers.CoordinatorRequests() == coordinator_calls);
    assert(lazy.ProbeAndSetParams(&effective).ok());
    ExpectQp(effective, 8, 32, 3, 3);
    assert(automatic.ProbeAndSetParams(&effective).ok());
    ExpectQp(effective, 8, 32, 8, 2);
  });
  while (users.wait_for(std::chrono::milliseconds(0)) != std::future_status::ready) photon::thread_usleep(1000);
  users.get();
  for (const auto* key : {"KYTE_TEST_READ_SGE", "KYTE_TEST_WRITE_SGE", "KYTE_TEST_READ_DEPTH"}) unsetenv(key);
}
}  // namespace kytestore::tests::chunk_transport
