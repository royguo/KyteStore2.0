#include <photon/net/socket.h>
#include <photon/photon.h>
#include <photon/thread/thread11.h>
#include <sys/socket.h>

#include <cassert>
#include <cstring>
#include <iostream>

#include "chunkserver/spdk_chunk.h"
#include "common/fault_injection.h"
#include "common/memory_budget.h"
#include "protocol/multi_read_chunk.h"
#include "transport/photon_wire.h"
#include "ut/common/chunk_instance.h"

namespace kytestore::tests::dma_request {
using namespace kyte::v2::local;
using namespace kytestore::wire;
class DmaRequestTest {
 public:
  class Lifecycle : public ChunkLifecycle {
    uint64_t chunk_journal_sn = 0;
    Result Persist(uint64_t, ChunkState& state) override {
      state.chunk_journal_sn = ++chunk_journal_sn;
      return {};
    }
  };
  static void Check(const Result& result) {
    if (!result.ok()) {
      std::cerr << int(result.code) << ": " << result.message << '\n';
      std::abort();
    }
  }
  static void Idle(PhotonChunkServer& server, PhotonSpdkChunkFS& fs) {
    for (size_t i = 0; i < 20000 && server.GetAdmissionSnapshot().inflight; ++i) photon::thread_usleep(100);
    assert(server.GetAdmissionSnapshot().inflight == 0);
    assert(server.GetAdmissionSnapshot().inflight_bytes == 0);
    assert(fs.GetIoResources().request_dma_bytes == 0);
  }
  static std::unique_ptr<photon::net::ISocketStream> Connect(uint16_t port, bool slow = false) {
    std::unique_ptr<photon::net::ISocketClient> client(photon::net::new_tcp_socket_client());
    auto* stream = client->connect(photon::net::EndPoint(photon::net::IPAddr("127.0.0.1"), port));
    assert(stream);
    stream->timeout(2000000);
    if (slow) {
      int bytes = 1024;
      assert(stream->setsockopt(SOL_SOCKET, SO_RCVBUF, &bytes, sizeof(bytes)) == 0);
    }
    kytestore::ChunkServerTarget actual;
    assert(PhotonWireIO::BindTarget(stream, RpcRequestSource::Sdk, {}, actual, PhotonWireIO::Deadline(500000)).ok());
    return std::unique_ptr<photon::net::ISocketStream>(stream);
  }
  static void Request(photon::net::ISocketStream* socket, Operation op, uint64_t id, uint64_t offset, size_t length,
                      std::string_view payload = {}, uint64_t uid = 0) {
    Header header{};
    FrameCodec::Encode(header, HeaderSlot::Magic, kMagic);
    FrameCodec::Encode(header, HeaderSlot::UniqueId, uid);
    FrameCodec::Encode(header, HeaderSlot::OperationOrStatus, static_cast<uint64_t>(op));
    FrameCodec::Encode(header, HeaderSlot::ChunkId, id);
    FrameCodec::Encode(header, HeaderSlot::Offset, offset);
    FrameCodec::Encode(header, HeaderSlot::Length, length);
    FrameCodec::Encode(header, HeaderSlot::Tag, 17);
    PhotonWireIO::Deadline deadline(2000000);
    assert(PhotonWireIO::ChecksumRequest(header, {&payload, 1}, deadline));
    assert(PhotonWireIO::Send(socket, header.data(), header.size(), deadline));
  }
  static Code Response(photon::net::ISocketStream* socket) {
    Header header{};
    PhotonWireIO::Deadline deadline(2000000);
    assert(PhotonWireIO::ReceiveHeader(socket, header, deadline));
    std::string body(FrameCodec::Decode(header, HeaderSlot::Length), '\0');
    auto crc = FrameCodec::HeaderCrc(header);
    assert(PhotonWireIO::Receive(socket, body.data(), body.size(), deadline, &crc));
    assert(FrameCodec::Decode(header, HeaderSlot::Crc) == crc);
    return static_cast<Code>(FrameCodec::Decode(header, HeaderSlot::OperationOrStatus));
  }
  static void Allocation(PhotonSpdkChunkFS& fs, bool cached) {
    ChunkBuffer buffer;
    assert(fs.AcquireBuffer(UINT64_MAX, 1, buffer).code == Code::kOffsetOverflow);
    assert(fs.AcquireBuffer(0, KYTESTORE_IO_HARD_LIMIT + 1, buffer).code == Code::kRequestTooLarge);
    const auto budget = memory::GetBudgetSnapshot();
    assert(memory::SetBudgetLimit(budget.used));
    auto failed = fs.AcquireBuffer(0, 1, buffer);
    assert(memory::SetBudgetLimit(0));
    assert(failed.code == Code::kOutOfMemory && buffer.blocks.empty());
#ifdef KYTE_ENABLE_FAULT_INJECTION
    // Fail after a block has already been loaned/allocated. Every partial loan
    // must roll back; retaining idle cached pages is permitted and bounded.
    ChunkBuffer warmed;
    if (cached)
      Check(fs.AcquireBuffer(0, fs.GetIoResources().request_dma_resident_bytes / kPageBytes * kPayloadBytes, warmed));
    const auto held = fs.GetIoResources().request_dma_bytes;
    fault::Configure(9, {{"memory.dma", 1000000, 1, 1, Code::kOutOfMemory}});
    failed = fs.AcquireBuffer(0, 3 * 64 * kPayloadBytes, buffer);
    assert(failed.code == Code::kOutOfMemory && buffer.blocks.empty());
    assert(fs.GetIoResources().request_dma_bytes == held && fault::Snapshot()[0].hits == 1);
    fault::Reset();
    warmed.Reset();
#endif
    Check(fs.AcquireBuffer(kPayloadBytes - 1, KYTESTORE_IO_HARD_LIMIT, buffer));
    assert(buffer.page_count == ChunkBuffer::Pages(kPayloadBytes - 1, KYTESTORE_IO_HARD_LIMIT));
    buffer.Reset();
    Check(fs.AcquireBuffer(7, 3 * kPayloadBytes, buffer));
    assert(buffer.page_count == 4 && buffer.Payload(0).size() == kPayloadBytes - 7 && buffer.Payload(3).size() == 7);
    ChunkBuffer moved = std::move(buffer);
    assert(buffer.blocks.empty() && buffer.length == 0 && moved.length == 3 * kPayloadBytes);
    assert(fs.Close().code == Code::kConflict);
    moved.Reset();
    if (!cached) assert(fs.GetIoResources().request_dma_resident_bytes == 0);
  }
  static void Capacity(PhotonSpdkChunkFS& fs, LocalChunkStore& store, PhotonChunkServer& server,
                       PhotonChunkClient& client, const std::string& data) {
    ChunkBuffer first, second, rejected;
    const auto pages_per_block = fs.BatchPages();
    const auto capacity = fs.GetIoResources().request_dma_capacity_bytes / (pages_per_block * kPageBytes);
    const auto half = capacity / 2;
    Check(fs.AcquireBuffer(0, half * pages_per_block * kPayloadBytes, first));
    Check(fs.AcquireBuffer(0, (capacity - half - 1) * pages_per_block * kPayloadBytes, second));
    const auto before = fs.GetIoResources().request_dma_bytes;
    assert(fs.AcquireBuffer(0, 65 * kPayloadBytes, rejected).code == Code::kBusy);
    assert(rejected.blocks.empty() && fs.GetIoResources().request_dma_bytes == before);
    const auto oversized = std::string(65 * kPayloadBytes, 'q');
    assert(client.Append(1, ObservedUid(store, 1), data.size(), oversized).code == Code::kBusy);
    std::string out;
    // Read requires two blocks; admission and DMA rejection release independent credits.
    assert(client.Read(1, 0, data.size(), out).code == Code::kBusy && out.empty());
    ChunkState state;
    Check(store.Stat(1, state));
    assert(state.length == data.size() && state.status == ChunkStatus::Writable);
    assert(server.GetAdmissionSnapshot().inflight_bytes == 0);
    assert(fs.GetIoResources().request_dma_bytes == before);
    // Exactly one request DMA block remains. Sixty-four sparse one-page reads must fit together,
    // keep all replies pinned until send completes, and avoid bouncing interior pages into staging.
    std::array<kytestore_chunk_read_range_t, 64> items{};
    std::array<iovec, 64> destinations;
    std::array<char, 64> chars{};
    for (size_t i = 0; i < items.size(); ++i) {
      destinations[i] = {chars.data() + i, 1};
      items[i] = {i * kPayloadBytes + 3, 1, &destinations[i], 1, 0};
    }
    const auto copies = server.GetMetricsSnapshot().io[1].counters[size_t(IoCounter::StagingCopyBytes)];
    const auto initial = fs.stats();
    const auto saved = server.GetMetricsSnapshot().multi_read_saved_ios;
    Check(client.MultiReadChunk(1, ObservedUid(client, 1), items));
    assert(fs.stats().submissions == initial.submissions + 1 && fs.stats().pages == initial.pages + 64);
    assert(server.GetMetricsSnapshot().multi_read_saved_ios == saved + 63);
    for (size_t i = 0; i < items.size(); ++i) assert(!items[i].status && chars[i] == data[items[i].offset]);
    assert(server.GetMetricsSnapshot().io[1].counters[size_t(IoCounter::StagingCopyBytes)] == copies);
    assert(fs.GetIoResources().request_dma_bytes == before);
    first.Reset();
    second.Reset();
    Check(client.Read(1, 0, data.size(), out));
    assert(out == data);
    // One logical range crosses the physical command boundary. Both DMA blocks remain pinned
    // through send, including the final range that straddles two physical pages.
    const auto start = 67 * kPayloadBytes - 1;
    std::string large(65 * kPayloadBytes, '?');
    char last[2]{};
    iovec spans[] = {{chars.data(), 1}, {large.data(), large.size()}, {last, 2}};
    kytestore_chunk_read_range_t mixed[] = {
        {0, 1, spans, 1, 0}, {kPayloadBytes, large.size(), spans + 1, 1, 0}, {start, 2, spans + 2, 1, 0}};
    const auto before_mixed = fs.stats();
    Check(client.MultiReadChunk(1, ObservedUid(client, 1), mixed));
    assert(fs.stats().submissions == before_mixed.submissions + 2 && fs.stats().pages == before_mixed.pages + 68);
    for (const auto& item : mixed) assert(!item.status);
    assert(chars[0] == data[0] && large == data.substr(kPayloadBytes, large.size()) &&
           std::string_view(last, 2) == data.substr(start, 2));
    assert(!fs.GetIoResources().request_dma_bytes);
    assert(server.GetMetricsSnapshot().io[1].counters[size_t(IoCounter::StagingCopyBytes)] == copies);
    assert(fs.GetIoResources().request_dma_rejected >= 3);
    assert(fs.GetIoResources().request_dma_peak_bytes <= fs.GetIoResources().request_dma_capacity_bytes);
  }
  static void CrcAndDisconnect(PhotonSpdkChunkFS& fs, LocalChunkStore& store, PhotonChunkServer& server,
                               const std::string& data) {
    Check(store.Create(3));
    const auto uid = ObservedUid(store, 3);
    // Corrupt the table on the wire, then send a valid CRC over two overlapping intervals. Neither
    // request may submit even the first interval to storage.
    for (bool corrupt : {true, false}) {
      auto socket = Connect(server.port());
      const auto bound = ObservedUid(store, 1);
      MultiReadFrame::Request table;
      FrameCodec::Encode(table, 0, 0);
      FrameCodec::Encode(table, 1, 2);
      FrameCodec::Encode(table, 2, corrupt ? 5 : 1);
      FrameCodec::Encode(table, 3, 1);
      std::string_view body(reinterpret_cast<const char*>(table.data()), MultiReadFrame::RequestBytes(2));
      const auto submissions = fs.stats().submissions;
      Request(socket.get(), Operation::MultiReadChunk, 1, 2, 3, body, bound);
      if (corrupt) table[0] ^= 1;
      assert(socket->write(body.data(), body.size()) == ssize_t(body.size()));
      assert(Response(socket.get()) == (corrupt ? Code::kCrcFailed : Code::kInvalidArgument));
      socket.reset();
      Idle(server, fs);
      assert(fs.stats().submissions == submissions);
    }
    for (bool corrupt : {true, false}) {
      auto socket = Connect(server.port());
      Request(socket.get(), Operation::Append, 3, 0, data.size(), data, uid);
      std::string packet = data;
      if (corrupt) packet.back() ^= 1;
      const auto submissions = fs.stats().submissions;
      PhotonWireIO::Deadline deadline(2000000);
      for (size_t i = 0; i < packet.size(); i += 997) {
        const auto n = std::min<size_t>(997, packet.size() - i);
        assert(PhotonWireIO::Send(socket.get(), packet.data() + i, n, deadline));
        if (i == 0) photon::thread_usleep(1000);
      }
      assert(Response(socket.get()) == (corrupt ? Code::kCrcFailed : Code::kOk));
      if (corrupt) assert(fs.stats().submissions == submissions);
      socket.reset();
      Idle(server, fs);
      ChunkState state;
      Check(store.Stat(3, state));
      assert(state.length == (corrupt ? 0 : data.size()));
    }
    {
      auto socket = Connect(server.port());
      Request(socket.get(), Operation::Append, 3, data.size(), data.size(), data, uid);
      assert(socket->write(data.data(), 17) == 17);
      photon::thread_usleep(1000);
      assert(fs.GetIoResources().request_dma_bytes > 0);
      socket.reset();
      Idle(server, fs);
      ChunkState state;
      Check(store.Stat(3, state));
      assert(state.length == data.size());
    }
    {
      auto socket = Connect(server.port());
      Request(socket.get(), Operation::Append, 3, data.size(), data.size(), data, uid);
      photon::thread_usleep(1000);
      assert(fs.GetIoResources().request_dma_bytes > 0);
      Idle(server, fs);  // Peer sends no body: the request deadline releases all pages.
      ChunkState state;
      Check(store.Stat(3, state));
      assert(state.length == data.size());
    }
  }
  static void SnapshotAndReadError(PhotonSpdkChunkFS& fs, LocalChunkStore& store, PhotonChunkClient& client,
                                   const std::string& data) {
    Check(client.Create(2));
    Check(client.Append(2, kytestore::tests::ObservedUid(client, 2), 0, data));
    Check(client.Append(2, kytestore::tests::ObservedUid(client, 2), data.size(), "old-tail"));
    ChunkBuffer snapshot;
    Check(store.Read(2, data.size() - 13, 21, snapshot));
    Check(client.Append(2, kytestore::tests::ObservedUid(client, 2), data.size() + 8, "new-tail"));
    Check(client.Delete(2, ObservedUid(client, 2)));
    std::string saved;
    for (size_t i = 0; i < snapshot.page_count; ++i) saved.append(snapshot.Payload(i));
    assert(saved == data.substr(data.size() - 13) + "old-tail");
    snapshot.Reset();
    Check(client.Create(4));
    Check(client.Append(4, kytestore::tests::ObservedUid(client, 4), 0, data));
    Page page;
    Check(fs.ReadPage(4, 65, page));
    page[10] ^= std::byte{1};
    Check(fs.WritePage(4, 65, page));
    std::string destination(data.size(), '?');
    assert(client.ReadInto(4, 0, data.size(), destination.data()).code == Code::kCrcFailed);
    assert(destination == std::string(data.size(), '?'));  // No success header/partial body before full validation.
    assert(fs.GetIoResources().request_dma_bytes == 0);
  }
  static void SparsePageError(PhotonSpdkChunkFS& fs, PhotonChunkClient& client, const std::string& data) {
    // Corrupt the second range on disk. The first crosses a page and the third is a partial tail.
    Check(client.Create(6));
    const auto uid = ObservedUid(client, 6);
    Check(client.Append(6, uid, 0, data));
    Check(client.Append(6, uid, data.size(), "tail"));
    Page page;
    Check(fs.ReadPage(6, 65, page));
    page[kHeaderBytes + 1] ^= std::byte{1};
    Check(fs.WritePage(6, 65, page));
    char good[5]{}, bad[2]{'?', '?'}, tail[4]{};
    iovec buffers[] = {{good, sizeof(good)}, {bad, sizeof(bad)}, {tail, sizeof(tail)}};
    kytestore_chunk_read_range_t items[] = {{kPayloadBytes - 1, sizeof(good), buffers, 1, 0},
                                            {65 * kPayloadBytes, sizeof(bad), buffers + 1, 1, 0},
                                            {data.size(), sizeof(tail), buffers + 2, 1, 0}};
    Check(client.MultiReadChunk(6, uid, items));
    assert(!items[0].status && std::string_view(good, sizeof(good)) == data.substr(kPayloadBytes - 1, sizeof(good)));
    assert(items[1].status == KYTESTORE_CRC_FAILED && std::string_view(bad, sizeof(bad)) == "??");
    assert(!items[2].status && std::string_view(tail, sizeof(tail)) == "tail");
    assert(!fs.GetIoResources().request_dma_bytes);
  }
  static void SlowReadAndStop(PhotonSpdkChunkFS& fs, LocalChunkStore& store, PhotonChunkServer& server,
                              PhotonChunkClient& client) {
    Check(client.Create(5));
    std::string data(4ULL << 20, 's');
    Check(client.Append(5, kytestore::tests::ObservedUid(client, 5), 0, data));
    auto socket = Connect(server.port(), true);
    Request(socket.get(), Operation::Read, 5, 0, data.size());
    photon::thread_usleep(100000);
    assert(server.GetAdmissionSnapshot().inflight == 1 && fs.GetIoResources().request_dma_bytes > 0);
    assert(fs.Close().code == Code::kConflict);
    Idle(server, fs);
    socket.reset();  // Slow receiver eventually times out; no pinned DMA leak.
    ChunkState state;
    Check(store.Stat(5, state));
    assert(state.status == ChunkStatus::Writable);
    client.Close();
    Check(client.Connect("127.0.0.1", server.port()));  // Idle peers share the short fixture deadline.
    std::string output;
    Check(client.Read(1, 0, 17, output));
    socket = Connect(server.port());
    Request(socket.get(), Operation::Append, 5, data.size(), data.size(), data, ObservedUid(store, 5));
    photon::thread_usleep(1000);
    assert(fs.GetIoResources().request_dma_bytes > 0);
    server.Stop();
    assert(fs.GetIoResources().request_dma_bytes == 0);
  }
#ifdef KYTE_ENABLE_FAULT_INJECTION
  static void IoDepth(PhotonSpdkChunkFS& fs, LocalChunkStore& store) {
    fault::Configure(4, {{"spdk.resume", 1000000, 0, 1, Code::kIoError, 30000}});
    Result a, b;
    ChunkBuffer first, second;
    IoOperationMetrics first_metrics, second_metrics;
    auto* one = photon::thread_enable_join(photon::thread_create11([&] {
      IoTrace trace(&first_metrics, true);
      a = store.Read(1, 0, kPayloadBytes, first, &trace);
    }));
    photon::thread_usleep(3000);
    auto* two = photon::thread_enable_join(photon::thread_create11([&] {
      IoTrace trace(&second_metrics, true);
      b = store.Read(3, 0, kPayloadBytes, second, &trace);
    }));
    photon::thread_usleep(3000);
    const auto metrics = fs.GetIoResources();
    assert(metrics.io_wait.depth == 1 && metrics.io_wait.bytes == kPageBytes);
    photon::thread_join(one);
    photon::thread_join(two);
    fault::Reset();
    Check(a);
    Check(b);
    assert(fs.GetIoResources().io_wait.depth == 0 && fs.GetIoResources().io_pending.peak == 1);
  }
#endif
  static int Run(bool cached) {
    assert(photon::init(photon::INIT_EVENT_EPOLL, photon::INIT_IO_NONE) == 0);
    {
      PhotonSpdkChunkFS fs;
      SpdkChunkOptions options;
      options.chunk_bytes = 8ULL << 20;  // Several preallocated units share the small memory test device.
      options.device_bytes = 64ULL << 20;
      options.request_dma_mib = 65;
      options.max_inflight_io = 1;
      options.cache_dma_buffers = cached;
      Check(fs.Initialize(options));
      Allocation(fs, cached);
      MemoryLocalKV kv;
      LocalChunkStore store(kv, fs, fs.LogicalCapacity());
      Lifecycle lifecycle;
      store.SetLifecycle(&lifecycle);
      PhotonChunkServerOptions rpc;
      rpc.metrics_sample_every = 1;
      rpc.request_timeout_us = 1000000;
      PhotonChunkServer server(store, rpc);
      Check(server.Start());
      PhotonChunkClient client;
      Check(client.Connect("127.0.0.1", server.port()));
      std::string data(70 * kPayloadBytes, '\0');
      for (size_t i = 0; i < data.size(); ++i) data[i] = char((i * 31 + i / kPayloadBytes) % 251);
      Check(client.Create(1));
      Check(client.Append(1, kytestore::tests::ObservedUid(client, 1), 0, data));
      std::string output;
      Check(client.Read(1, 0, data.size(), output));
      assert(output == data);
      const auto metrics = server.GetMetricsSnapshot();
      for (const auto& io : metrics.io) {
        assert(io.counters[size_t(IoCounter::PageCopyBytes)] == 0);
        assert(io.counters[size_t(IoCounter::StagingCopyBytes)] == 0);
      }
      Check(client.Read(1, 5, data.size() - 12, output));
      assert(output == data.substr(5, data.size() - 12));
      Capacity(fs, store, server, client, data);
      CrcAndDisconnect(fs, store, server, data);
      client.Close();
      Check(client.Connect("127.0.0.1", server.port()));
      SparsePageError(fs, client, data);
      SnapshotAndReadError(fs, store, client, data);
#ifdef KYTE_ENABLE_FAULT_INJECTION
      IoDepth(fs, store);
#endif
      SlowReadAndStop(fs, store, server, client);
      client.Close();
      Check(fs.Close());
    }
    photon::fini();
    std::cout
        << "PASS DMA payload loans, capacity/rollback, CRC, partial transfers, snapshots, deadlines and shutdown\n";
    return 0;
  }
};
int Entry(int, char**) { return DmaRequestTest::Run(true); }
}  // namespace kytestore::tests::dma_request
namespace kytestore::tests::dma_request_uncached {
int Entry(int, char**) { return dma_request::DmaRequestTest::Run(false); }
}  // namespace kytestore::tests::dma_request_uncached
