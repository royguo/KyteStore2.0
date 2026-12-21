#include <photon/net/socket.h>
#include <photon/photon.h>
#include <photon/thread/thread.h>
#include <photon/thread/thread11.h>

#include <algorithm>
#include <cassert>
#include <future>

#include "client/client_core.h"
#include "common/fault_injection.h"
#include "protocol/chunk_pages.h"
#include "protocol/multi_read_chunk.h"
#include "transport/chunk_wire_trace.h"
#ifdef KYTE_ENABLE_RDMA
#include "transport/rdma/direct.h"
#endif
#include "transport/photon_chunk.h"
#include "ut/common/chunk_instance.h"
#include "ut/common/memory_chunk_fs.h"
#include "ut/common/stderr_capture.h"

namespace kytestore::tests::chunk_transport {
using namespace kyte::v2::local;
static constexpr uint64_t kTimeout = 1'000'000;
static const ChunkServerTarget target{"node", "disk"};

static std::string_view WireRow(std::string_view logs, std::string_view key) {
  const auto pos = logs.find(key);
  assert(pos != logs.npos && logs.find(key, pos + 1) == logs.npos);
  logs.remove_prefix(pos);
  return logs.substr(0, logs.find('\n'));
}

static uint64_t Number(std::string_view row, std::string_view field) {
  const auto pos = row.find(field);
  assert(pos != row.npos);
  row.remove_prefix(pos + field.size());
  uint64_t n;
  assert(SystemUtil::ParseUnsigned(row.substr(0, row.find(' ')), n));
  return n;
}

static void CheckConnect(PhotonChunkClient& lane, const ChunkServerEndpoint& endpoint, TransportProtocol requested,
                         const ChunkServerTarget& disk, const char* attempted, std::string_view reason = {},
                         bool succeeds = true) {
  StderrCapture capture;
  const auto result = lane.Connect(endpoint, requested, kTimeout, disk);
  const auto log = capture.Finish();
  assert(result.ok() == succeeds);
  if (reason.empty()) {
    assert(log.find("chunk_transport_fallback ") == log.npos);
  } else {
    const auto row = WireRow(log, "chunk_transport_fallback ");
    const auto start = log.rfind('\n', log.find("chunk_transport_fallback "));
    assert(log.compare(start == log.npos ? 0 : start + 1, 9, "[WARNING ") == 0);
    const auto from = requested == TransportProtocol::kRDMA ? "RDMA" : "TCP";
    assert(row.starts_with(std::string("chunk_transport_fallback from=") + from + " to=" + attempted + " "));
    assert(row.find(" host=" + endpoint.ip + " ") != row.npos);
    assert(Number(row, " port=") == (std::string_view(attempted) == "TCP" ? endpoint.port : endpoint.rdma_port));
    assert(row.find(std::string(" status=") + client::CodeName(result.code) + " reason=" + std::string(reason)) !=
           row.npos);
  }
  if (succeeds) {
    assert(WireRow(log, "chunk_transport_connected ")
               .starts_with(std::string("chunk_transport_connected transport=") + attempted + " "));
  } else {
    assert(log.find("chunk_transport_connected ") == log.npos);
  }
}

static void TraceData(PhotonChunkClient& lane, bool loopback, const wire::rdma::QueuePairPlan* expected = nullptr) {
  constexpr size_t bytes = 1U << 20;
  assert(lane.Create(2).ok());
  const auto uid = ObservedUid(lane, 2);
  std::string payload(bytes, 'a'), read(bytes, '?');
  for (size_t i = 0; i < bytes; i += protocol::kPayloadBytes) payload[i] = char(i);
  StderrCapture capture;
  const auto prior = tracing::Context::ExchangeCallerTrace({1001, 0, 1});
  assert(lane.Append(2, uid, 0, payload).ok());
  tracing::Context::ExchangeCallerTrace({1002, 0, 1});
  assert(lane.ReadInto(2, 0, bytes, read.data()).ok() && read == payload);
  tracing::Context::ExchangeCallerTrace({1003, UINT64_MAX, 0});
  assert(lane.ReadInto(2, 0, 1, read.data()).ok());
  tracing::Context::ExchangeCallerTrace({1004, 0, 0});
  assert(lane.ReadInto(2, 0, 1, read.data()).ok());
  tracing::Context::ExchangeCallerTrace({1005, 0, 1});
  assert(lane.Append(2, uid, bytes, std::string_view(payload).substr(0, 4096)).ok());
  tracing::Context::ExchangeCallerTrace({1006, 0, 1});
  assert(lane.ReadInto(2, bytes, 4096, read.data()).ok());
  // The largest sparse reply requires multiple SendV windows, including a partial last page.
  tracing::Context::ExchangeCallerTrace({1007, 0, 1});
  read.assign(bytes, '?');
  iovec targets[] = {{read.data(), bytes / 2}, {read.data() + bytes / 2, bytes / 2}};
  kytestore_chunk_read_range_t runs[] = {{0, bytes / 2, targets, 1, 0},
                                         {bytes / 2 + 4096, bytes / 2, targets + 1, 1, 0}};
  assert(lane.MultiReadChunk(2, uid, runs).ok() && !runs[0].status && !runs[1].status);
  assert(read == payload.substr(0, bytes / 2) + payload.substr(bytes / 2 + 4096) + payload.substr(0, 4096));
  tracing::Context::ExchangeCallerTrace(prior);
  const auto log = capture.Finish();
  if (loopback) {
    for (auto id : {"rpc_wire wire_id=1005 side=cs ", "rpc_wire wire_id=1006 side=cs "}) {
      auto row = WireRow(log, id);
      assert(Number(row, " verbs_direct_bytes=") == 0);
      assert(Number(row, " verbs_staged_tx_bytes=") + Number(row, " verbs_staged_rx_bytes=") >= 4096);
    }
    if (std::getenv("KYTE_TEST_REPORT_DIRECT")) std::fputs(log.c_str(), stdout);
  }
  for (auto key : {"rpc_wire wire_id=1007 side=cs ", "rpc_wire wire_id=1007 side=client "}) {
    const auto row = WireRow(log, key);
    assert(row.find(" operation=multi_read_chunk ") != row.npos && Number(row, " frame_complete=") == 1);
  }
  const auto write_cs = WireRow(log, "rpc_wire wire_id=1001 side=cs ");
  const auto read_cs = WireRow(log, "rpc_wire wire_id=1002 side=cs ");
  const auto write_client = WireRow(log, "rpc_wire wire_id=1001 side=client ");
  const auto read_client = WireRow(log, "rpc_wire wire_id=1002 side=client ");
  for (auto row : {write_cs, read_cs, write_client, read_client}) {
    assert(row.find(loopback ? " transport=RDMA " : " transport=TCP ") != row.npos);
    assert(Number(row, " frame_complete=") == 1 && Number(row, " io_errno=") == 0);
    assert(Number(row, " sndbuf_bytes=") > 0 && Number(row, " rcvbuf_bytes=") > 0);
  }
  assert(log.find("wire_id=1003 ") == log.npos && log.find("wire_id=1004 ") == log.npos);
  assert(Number(write_cs, " tag=") == Number(write_client, " tag="));
  assert(Number(read_cs, " tag=") == Number(read_client, " tag="));
  if (loopback && !std::getenv("KYTE_TEST_LEGACY_VERBS")) {
    assert(Number(write_cs, " verbs_direct_bytes=") == bytes && Number(read_cs, " verbs_direct_bytes=") == bytes);
    constexpr auto pages = (bytes + protocol::kPayloadBytes - 1) / protocol::kPayloadBytes;
    const auto read_sge = Number(write_cs, " qp_read_sge="), write_sge = Number(read_cs, " qp_write_sge=");
    const auto write_wr = Number(write_cs, " verbs_read_wr="), read_wr = Number(read_cs, " verbs_write_wr=");
    const auto posts = [](size_t width) {
      constexpr auto batch = wire::rdma::kPlacementPages;
      return (pages / batch) * ((batch + width - 1) / width) + (pages % batch + width - 1) / width;
    };
    assert(write_wr == posts(read_sge) && read_wr == posts(write_sge));
    if (expected) {
      assert(read_sge == expected->read_sge && write_sge == expected->write_sge);
      assert(Number(write_cs, " qp_read_depth=") == expected->read_depth);
      assert(Number(read_cs, " qp_write_depth=") == expected->write_depth);
    }
    for (auto row : {write_cs, read_cs, write_client, read_client}) {
      assert(Number(row, " verbs_staged_tx_bytes=") < 256 && Number(row, " verbs_staged_rx_bytes=") < 256);
      assert(Number(row, " verbs_data_tx=") <= 1);
    }
    return;
  }
  assert(Number(write_cs, " rx_bytes=") == bytes && Number(write_cs, " rx_max_iov=") == 64);
  assert(Number(write_client, " tx_bytes=") == bytes + wire::Header{}.size());
  assert(Number(write_client, " rx_bytes=") == Number(write_cs, " tx_bytes="));
  assert(Number(read_cs, " rx_bytes=") == 0 && Number(read_cs, " tx_bytes=") == bytes + wire::Header{}.size());
  assert(Number(read_client, " rx_bytes=") == Number(read_cs, " tx_bytes=") &&
         Number(read_client, " rx_max_iov=") == 1);
  assert(Number(read_client, " rx_max_offer_bytes=") == 256U << 10);
  assert(Number(read_client, " rx_header_us=") > 0);
  assert(Number(read_client, " rx_header_us=") <= Number(read_client, " rx_us="));
  assert(Number(write_cs, " tag=") == Number(write_client, " tag="));
  assert(Number(read_cs, " tag=") == Number(read_client, " tag="));
  if (loopback) {
    const size_t frame = std::getenv("KYTE_TEST_VERBS_8K") ? 8192 : wire::rdma::kPayload;
    const auto posts = (bytes + wire::Header{}.size() + frame - 1) / frame;
    assert(Number(write_client, " verbs_data_tx=") == posts);
    assert(Number(read_cs, " verbs_data_tx=") >= posts && Number(read_cs, " verbs_data_tx=") <= posts + 4);
    assert(Number(write_cs, " rx_max_done_bytes=") >= std::min<size_t>(frame - wire::Header{}.size(), 65536));
    assert(Number(write_cs, " rx_calls=") < (bytes + protocol::kPayloadBytes - 1) / protocol::kPayloadBytes);
    if (frame == 8192) assert(Number(write_cs, " verbs_credit_tx=") > 0);
  } else {
    assert(read_cs.find(" verbs_") == read_cs.npos);
  }
}

static void TraceSampling() {
  using wire::Operation;
  constexpr auto sdk = client::RequestOrigin::Sdk;
  assert(setenv("KYTE_CHUNK_WIRE_TRACE_EVERY", "2", 1) == 0);
  wire::ChunkWireTrace::Sampler sampler;
  assert(!sampler.Select({}, Operation::Info, sdk).trace_id);
  assert(!sampler.Select({}, Operation::Read, client::RequestOrigin::Internal).trace_id);
  assert(sampler.Select({9, 0, 0}, Operation::Read, sdk).force_log == 0);
  const auto first = sampler.Select({}, Operation::Append, sdk);
  assert(first.force_log && first.trace_id);
  assert(!sampler.Select({}, Operation::Read, sdk).trace_id);
  const auto next = sampler.Select({}, Operation::Read, sdk);
  assert(next.force_log && next.trace_id != first.trace_id);
  assert(setenv("KYTE_CHUNK_WIRE_TRACE_EVERY", "-1", 1) == 0);
  assert(!wire::ChunkWireTrace::Sampler{}.Select({}, Operation::Append, sdk).trace_id);
  assert(unsetenv("KYTE_CHUNK_WIRE_TRACE_EVERY") == 0);
}

static void ConcurrentIO(const ChunkServerEndpoint& route) {
  // One caller per Blob/Chunk lane keeps eight physical RPCs eligible for admission on the shared storage owner.
  std::array<photon::join_handle*, 8> joins;
  for (size_t i = 0; i < joins.size(); ++i) {
    auto* thread = photon::thread_create11([&, i] {
      PhotonChunkClient lane;
      const uint64_t id = 100 + i;
      assert(lane.Connect({route.ip, 0, route.rdma_port}, TransportProtocol::kRDMA, kTimeout, target).ok());
      assert(lane.Create(id).ok());
      const auto uid = ObservedUid(lane, id);
      size_t offset = 0;
      for (size_t bytes : {4096, 1 << 20}) {
        std::string value(bytes, char(i + 1)), observed(bytes, '?');
        value.back() ^= 0x55;
        const auto appended = lane.Append(id, uid, offset, value);
        if (!appended.ok())
          std::fprintf(stderr, "concurrent append chunk=%llu bytes=%zu status=%s message=%s\n", (unsigned long long)id,
                       bytes, client::CodeName(appended.code), appended.message.c_str());
        assert(appended.ok());
        assert(lane.ReadInto(id, offset, bytes, observed.data()).ok() && observed == value);
        offset += bytes;
      }
    });
    joins[i] = photon::thread_enable_join(thread);
  }
  for (auto* join : joins) photon::thread_join(join);
}

static void AppendAtDisconnect(const ChunkServerEndpoint& route, PhotonChunkClient& observer, uint64_t id,
                               size_t reply_segment = 0, bool corrupt = false) {
  assert(observer.Create(id).ok());
  const auto uid = ObservedUid(observer, id);
  // Limit the first reply SEND to a real fragment for the truncated cases. Every successful CQE carries a whole SEND.
  if (reply_segment) assert(setenv("KYTE_TEST_VERBS_REPLY_SEGMENT", std::to_string(reply_segment).c_str(), 1) == 0);
  const ChunkServerEndpoint rdma{route.ip, 0, route.rdma_port};
  PhotonChunkClient writer;
  assert(writer.Connect(rdma, TransportProtocol::kRDMA, kTimeout, target).ok());
  assert(unsetenv("KYTE_TEST_VERBS_REPLY_SEGMENT") == 0);
  const std::string value = "verify";
  assert(setenv("KYTE_TEST_VERBS_CLOSE_AFTER_REPLY", corrupt ? "corrupt" : "close", 1) == 0);
  const auto result = writer.Append(id, uid, 0, value);
  assert(unsetenv("KYTE_TEST_VERBS_CLOSE_AFTER_REPLY") == 0);
  if (reply_segment || corrupt) {
    assert(result.code == Code::kOutcomeUnknown);
    if (corrupt) assert(result.cause == Code::kCrcFailed);
  } else {
    assert(result.ok());
  }
  client::ChunkInfo info;
  std::string output;
  assert(observer.GetInfo(id, info).ok() && info.length == value.size());
  assert(observer.Read(id, 0, value.size(), output).ok() && output == value);
  assert(writer.Connect(rdma, TransportProtocol::kRDMA, kTimeout, target).ok());
  assert(writer.Read(id, 0, value.size(), output).ok() && output == value);
}

#ifdef KYTE_ENABLE_RDMA
void DirectPayloadCases(const ChunkServerEndpoint&, PhotonChunkClient&);
void DirectSpdkCases();
void SdkQueuePairCases();
static void QueuePairCases() {
  using namespace wire::rdma;
  const auto exercise = [](QueuePairOptions options, QueuePairPlan expected,
                           std::initializer_list<std::pair<const char*, const char*>> device,
                           kytestore_rdma_params_t sdk = {}) {
    for (auto [key, value] : device) assert(setenv(key, value, 1) == 0);
    {
      storage_fixture::MemoryFS fs;
      MemoryLocalKV kv;
      LocalChunkStore store(kv, fs);
      PhotonChunkServerOptions config;
      config.node_id = target.node_id;
      config.disk_id = target.disk_id;
      config.listen_mode = ChunkListenerMode::Rdma;
      config.rdma_qp = options;
      config.admission.read.mib_per_second = config.admission.write.mib_per_second = 0;
      PhotonChunkServer server(store, config);
      assert(server.Start().ok());
      PhotonChunkClient lane;
      StderrCapture capture;
      assert(
          lane.Connect({"127.0.0.1", 0, server.rdma_port()}, TransportProtocol::kRDMA, kTimeout, target, nullptr, sdk)
              .ok());
      const auto applied = lane.RdmaParams();
      assert(applied.read_sge == expected.read_sge && applied.write_sge == expected.write_sge &&
             applied.read_depth == expected.read_depth && applied.write_depth == expected.write_depth);
      const auto log = capture.Finish();
      auto config_row = WireRow(log, "rdma_qp_config ");
      assert(Number(config_row, " configured_max_sge=") == options.max_sge);
      assert(Number(config_row, " configured_direct_depth=") == options.direct_depth);
      assert(Number(config_row, " sdk_max_sge=") == sdk.max_sge &&
             Number(config_row, " sdk_direct_depth=") == sdk.direct_depth);
      assert(Number(config_row, " qp_read_depth=") == expected.read_depth);
      if (std::getenv("KYTE_TEST_REPORT_DIRECT")) std::fputs(log.c_str(), stdout);
      TraceData(lane, true, &expected);
    }
    for (auto [key, value] : device) unsetenv(key);
  };
  // On a wide NIC, one WR covers the whole block. A READ-limited NIC or peer gets independent direction limits.
  exercise({}, {64, 64, 1, 1}, {{"KYTE_TEST_WRITE_SGE", "128"}, {"KYTE_TEST_READ_SGE", "128"}});
  exercise({}, {8, 32, 8, 2},
           {{"KYTE_TEST_WRITE_SGE", "32"}, {"KYTE_TEST_READ_SGE", "8"}, {"KYTE_TEST_READ_DEPTH", "64"}});
  exercise({}, {1, 16, 12, 4},
           {{"KYTE_TEST_READ_SGE", "1"}, {"KYTE_TEST_READ_DEPTH", "32"}, {"KYTE_TEST_RESPONDER_DEPTH", "12"}});
  exercise({}, {1, 16, 3, 4},
           {{"KYTE_TEST_READ_SGE", "1"}, {"KYTE_TEST_READ_DEPTH", "64"}, {"KYTE_TEST_RTS_DEPTH", "3"}});
  exercise({}, {1, 16, 6, 4}, {{"KYTE_TEST_READ_SGE", "1"}, {"KYTE_TEST_READ_DEPTH", "64"}, {"KYTE_TEST_CQE", "20"}});
  exercise({}, {1, 16, 2, 2}, {{"KYTE_TEST_READ_SGE", "1"}, {"KYTE_TEST_READ_DEPTH", "64"}, {"KYTE_TEST_SQ_WR", "7"}});
  // An entry rejected at allocation can be retried at a smaller capacity and still complete direct I/O.
  exercise({}, {8, 8, 2, 2}, {{"KYTE_TEST_CREATE_SGE", "8"}});
  exercise({}, {1, 16, 4, 4},
           {{"KYTE_TEST_READ_SGE", "1"}, {"KYTE_TEST_READ_DEPTH", "64"}, {"KYTE_TEST_CREATE_CQE", "18"}});
  // Overrides can lower or raise the automatic target. Drive slot 63 through post and completion.
  exercise({7, 0}, {7, 7, 4, 10}, {});
  exercise({0, 2}, {16, 16, 2, 2}, {});
  exercise({8, 6}, {4, 4, 3, 6}, {{"KYTE_TEST_READ_DEPTH", "16"}, {"KYTE_TEST_RTS_DEPTH", "3"}}, {4, 12});
  exercise({7, 0}, {7, 7, 2, 2}, {}, {UINT32_MAX, 2});
  exercise({128, 128}, {1, 16, 64, 64}, {{"KYTE_TEST_READ_SGE", "1"}, {"KYTE_TEST_READ_DEPTH", "128"}});
}
#endif
static void SparseWire() {
  using Frame = wire::MultiReadFrame;
  using Codec = wire::FrameCodec;
  using Op = wire::Operation;
  const auto op = Codec::OperationWord(Op::MultiReadChunk, client::RequestOrigin::Sdk);
  assert(Codec::ValidOperation(op) && !Codec::ValidOperation(op | Codec::kGroupedAppend));
  assert(!Codec::ValidOperation(Codec::OperationWord(Op::MultiReadChunk, client::RequestOrigin::Internal)));
  assert(!Codec::ValidOperation(uint64_t(Op::BindTarget)));
  assert(!Frame::ValidHeader(0, 2, 5) && !Frame::ValidHeader(1, 1, 5) && !Frame::ValidHeader(1, 65, 100));
  assert(!Frame::ValidHeader(1, 2, 1) && !Frame::ValidHeader(1, 2, Frame::kMaxBytes + 1));
  assert(Frame::ValidHeader(1, 64, Frame::kMaxBytes));
  char data[5];
  iovec buffers[] = {{data, 2}, {data + 2, 3}};
  kytestore_chunk_read_range_t items[] = {{0, 2, buffers, 1, 0}, {4096, 3, buffers + 1, 1, 0}};
  Frame::Request body;
  Frame::Encode(body, items);
  std::array<Frame::Range, 2> ranges;
  assert(Frame::Decode(body, ranges, 5) && ranges[1].offset == 4096 && ranges[0].length == 2);
  assert(!Frame::Decode(body, ranges, 4) && !Frame::Decode(body, {}, 0));
  for (uint64_t offset : std::array<uint64_t, 3>{1, INT64_MAX, UINT64_MAX}) {
    Codec::Encode(body, 2, offset);
    assert(!Frame::Decode(body, ranges, 5));
  }
  size_t size;
  auto valid = [&] { return Frame::Validate(1, items, size).ok(); };
  assert(valid() && size == 5);
  items[1].length = 0;
  assert(!valid());
  items[1].length = 4;
  assert(!valid());
  items[1].length = 2;
  assert(!valid());
  items[1].length = 3;
  items[1].count = 64;
  assert(!valid());
  items[1].count = 1;
  buffers[1].iov_base = nullptr;
  assert(!valid());
}

static void SparseRead(PhotonChunkServer& server, PhotonChunkClient& reader, uint64_t uid) {
  auto before = server.GetMetricsSnapshot();
  char data[8]{};
  iovec dst[] = {{data, 3}, {data + 3, 4}, {data + 7, 1}};
  kytestore_chunk_read_range_t items[] = {{0, 3, dst, 1, 0}, {7, 4, dst + 1, 1, 0}, {15, 1, dst + 2, 1, 0}};
  assert(reader.MultiReadChunk(1, uid, items).ok());
  assert(std::string_view(data, 7) == "shadisk" && !data[7]);
  assert(!items[0].status && !items[1].status && items[2].status == KYTESTORE_READ_PAST_END);
  auto after = server.GetMetricsSnapshot();
  const auto read = size_t(wire::Operation::Read);
  assert(after.operations[read].requests == before.operations[read].requests + 1);
  assert(after.operations[read].bytes == before.operations[read].bytes + 7);
  assert(after.multi_read_requests == before.multi_read_requests + 1 &&
         after.multi_read_ranges == before.multi_read_ranges + 3);
  assert(after.multi_read_failed_ranges == before.multi_read_failed_ranges + 1);
  for (auto stage : {IoSize::Request, IoSize::MultiReadRange}) {
    const auto& a = after.io[1].sizes[size_t(stage)];
    const auto& b = before.io[1].sizes[size_t(stage)];
    assert(a.sum_bytes - b.sum_bytes == 7 && a.count - b.count == (stage == IoSize::Request ? 1 : 2));
  }
  // Refuse the entire table before IO and drain its exact wire size. The next frame must remain aligned.
  auto config = server.GetAdmissionConfig();
  auto limited = config;
  limited.max_inflight_bytes = 8192;
  assert(server.UpdateAdmissionConfig(limited).ok());
  assert(reader.MultiReadChunk(1, uid, items).code == Code::kRequestTooLarge);
  assert(server.UpdateAdmissionConfig(config).ok());
  assert(reader.MultiReadChunk(1, uid == 1 ? 2 : 1, items).ok());
  for (auto& item : items) assert(item.status == KYTESTORE_CONFLICT);
  assert(reader.MultiReadChunk(1, uid, std::span(items).first(2)).ok() && !items[0].status && !items[1].status);
}

class BatchTestFS final : public storage_fixture::MemoryFS {
 public:
  bool fail_next_read = false;
  Result ReadPage(ChunkObjectKey object, uint64_t index, Page& page, IoTrace* trace) override {
    if (fail_next_read) {
      fail_next_read = false;
      return {Code::kUnavailable, "injected read failure"};
    }
    return MemoryFS::ReadPage(object, index, page, trace);
  }
};
static void ReadBatch(PhotonChunkServer& server, PhotonChunkClient& tcp, uint64_t uid, BatchTestFS& fs) {
  using Frame = wire::BatchReadFrame;
  using Op = wire::Operation;
  using Codec = wire::FrameCodec;
  assert(Codec::ValidOperation(Codec::OperationWord(Op::BatchRead, client::RequestOrigin::Sdk)));
  assert(!Codec::ValidOperation(Codec::OperationWord(Op::BatchRead, client::RequestOrigin::Internal)));
  assert(!Codec::ValidOperation(Codec::OperationWord(Op::BatchRead, client::RequestOrigin::Sdk, true)));
  assert(!Frame::ValidHeader(uid, 1, 3) && !Frame::ValidHeader(uid, 17, 17) && !Frame::ValidHeader(0, 2, 4));
  Frame::Request body;
  wire::RtcRoute route{2, 0, 24};
  route.index = route.Owner(Op::Read, 1);
  uint64_t foreign = 2;
  while (route.Owner(Op::Read, foreign) == route.index) ++foreign;
  Frame::Encode(body, 0, {{1, uid}, 4, 2});
  Frame::Encode(body, 1, {{foreign, 1}, 0, 2});
  std::array<Frame::Item, 2> decoded;
  assert(Frame::Decode(body, decoded, {1, uid}, 4, route).code == Code::kConflict);
  assert(Frame::Decode(body, decoded, {1, uid}, 4, {}).ok());
  assert(!Frame::Decode(body, decoded, {foreign, uid}, 4, {}).ok());
  assert(!Frame::Decode(body, decoded, {1, uid}, 3, {}).ok());
  Frame::Encode(body, 1, {{foreign, 1}, INT64_MAX, 2});
  assert(!Frame::Decode(body, decoded, {1, uid}, 4, {}).ok());
  assert(tcp.BatchRoute());
  uint64_t second = 0;
  assert(tcp.Create(999, {}, &second).ok());
  assert(tcp.Append(999, second, 0, "xyz").ok());
  char data[10] = ".........";
  iovec vec[] = {{data, 1}, {data + 1, 2}, {data + 3, 1}, {data + 4, 1}, {data + 5, 3}, {data + 8, 1}};
  kytestore_chunk_read_range_t items[] = {
      {0, 3, vec, 2, 0}, {0, 1, vec + 2, 1, 0}, {0, 1, vec + 3, 1, 0}, {0, 3, vec + 4, 1, 0}, {100, 1, vec + 5, 1, 0}};
  Frame::Key keys[] = {{1, uid}, {999, second + 1}, {1000, 1}, {999, second}, {1, uid}};
  const auto before = server.GetMetricsSnapshot();
  assert(tcp.BatchRead(keys, items).ok());
  assert(items[0].status == 0 && items[1].status == KYTESTORE_CONFLICT && items[2].status == KYTESTORE_NOT_FOUND &&
         items[3].status == 0 && items[4].status == KYTESTORE_READ_PAST_END);
  assert(std::string_view(data) == "sha..xyz.");
  const auto after = server.GetMetricsSnapshot();
  assert(after.batch_read_requests == before.batch_read_requests + 1 &&
         after.batch_read_items == before.batch_read_items + 5 &&
         after.batch_read_failed_items == before.batch_read_failed_items + 3 &&
         after.batch_read_size[4] == before.batch_read_size[4] + 1);
  keys[2].uid = 0;
  assert(tcp.BatchRead(keys, items).code == Code::kInvalidArgument);
  keys[2].uid = 1;
  auto config = server.GetAdmissionConfig(), limited = config;
  limited.max_inflight_bytes = 8192;
  assert(server.UpdateAdmissionConfig(limited).ok());
  assert(tcp.BatchRead(keys, items).code == Code::kRequestTooLarge);
  assert(server.UpdateAdmissionConfig(config).ok());
  assert(tcp.BatchRead(keys, items).ok());
#ifdef KYTE_ENABLE_FAULT_INJECTION
  // Lose the whole RPC after the CS reads the children. No per-item result is committed
  // until the caller receives the response CRC. A fresh binding must not reuse that frame.
  for (auto& item : items) item.status = KYTESTORE_INTERNAL;
  std::fill_n(data, 9, '.');
  fault::Configure(1, {{"rpc.send_error", 1000000, 1, 1, Code::kIoError}});
  auto lost = tcp.BatchRead(keys, items);
  fault::Reset();
  assert(!lost.ok() && lost.transport_failure);
  for (auto& item : items) assert(item.status == KYTESTORE_INTERNAL);
  assert(std::string_view(data) == ".........");
  CheckConnect(tcp, {"127.0.0.1", server.port(), 0}, TransportProtocol::kTCP, target, "TCP");
  assert(tcp.BatchRead(keys, items).ok() && items[1].status == KYTESTORE_CONFLICT);
  assert(std::string_view(data) == "sha..xyz.");
#endif
  // Fill a complete page so the injected errors reach storage rather than the tail cache.
  assert(tcp.Append(999, second, 3, std::string(protocol::kPayloadBytes - 3, 'z')).ok());
  const auto before_queue = server.GetMetricsSnapshot().batch_read_requests;
  // Keep the server owner out of the event loop until all requests are admitted. The first
  // exchange occupies the only lane. Its release must collect the other ready reads immediately.
  std::unique_ptr<client::ClientCore> core;
  client::ClientOptions opts;
  opts.target = target;
  opts.port = server.port();
  opts.max_connections = 1;
  opts.target_refresh_failures = 2;
  // Any spurious lookup will fail the probe below. A valid batch resets the failure
  // streak even when some of its individual items were missing.
  opts.resolve_target = [](void*, const char*, const char*, uint64_t, kytestore_target_endpoint_t*,
                           kytestore_error_t*) -> kytestore_status_t { return KYTESTORE_UNAVAILABLE; };
  auto open = std::async(std::launch::async, [&] { return client::ClientCore::Open(opts, core); });
  auto pump = [](auto& f) {
    while (f.wait_for(std::chrono::seconds(0)) != std::future_status::ready) photon::thread_usleep(100);
  };
  pump(open);
  assert(open.get().ok());
  auto wait_for_admission = [&](auto admitted) {
    const auto end = std::chrono::steady_clock::now() + std::chrono::seconds(2);
    while (!admitted()) {
      assert(std::chrono::steady_clock::now() < end);
      std::this_thread::yield();
    }
  };
  fs.fail_next_read = true;
  std::array<std::future<void>, 6> jobs;
  for (size_t i = 0; i < jobs.size(); ++i) {
    jobs[i] = std::async(std::launch::async, [&, i] {
      char result = '.';
      auto status = core->ReadInto(i == 0 ? 999 : i == 1 ? 1 : 2000 + i, 0, 1, &result, i == 1 ? uid : second);
      if (!i)
        assert(status.code == Code::kUnavailable && result == '.');
      else if (i == 1)
        assert(status.ok() && result == 's');
      else
        assert(status.code == Code::kNotFound && result == '.');
    });
    // Establish a single outstanding request before the burst. Otherwise the first RPC can
    // already include several reads and the remaining queue may never reach five.
    if (!i) wait_for_admission([&] { return core->GetMetrics().executing == 1; });
  }
  wait_for_admission([&] { return core->GetStats().queued == jobs.size() - 1; });
  for (auto& job : jobs) {
    pump(job);
    job.get();
  }
  assert(server.GetMetricsSnapshot().batch_read_requests == before_queue + 1);
  fs.fail_next_read = true;
  auto probe = std::async(std::launch::async, [&] {
    char value = '.';
    assert(core->ReadInto(999, 0, 1, &value, second).code == Code::kUnavailable);
    assert(core->ReadInto(1, 0, 1, &value, uid).ok() && value == 's');
  });
  pump(probe);
  probe.get();
  core.reset();
}

static void Exercise(bool loopback) {
  BatchTestFS fs;
  MemoryLocalKV kv;
  LocalChunkStore store(kv, fs);
  PhotonChunkServerOptions options;
  options.node_id = target.node_id;
  options.disk_id = target.disk_id;
  if (loopback) {
    options.listen_mode = ChunkListenerMode::Both;
    options.admission.read.mib_per_second = options.admission.write.mib_per_second = 0;
  }
  PhotonChunkServer server(store, options);
  assert(server.Start().ok() && server.port());
  assert((server.rdma_port() != 0) == loopback);
  const ChunkServerEndpoint route{"127.0.0.1", server.port(), server.rdma_port()};
  PhotonChunkClient tcp, reader;
  CheckConnect(tcp, route, TransportProtocol::kTCP, target, "TCP");
  if (loopback)
    CheckConnect(reader, route, TransportProtocol::kRDMA, target, "RDMA");
  else
    CheckConnect(reader, route, TransportProtocol::kRDMA, target, "TCP", "RDMA port is not advertised");
  assert(server.GetConnectionStats().active == 2 && server.GetConnectionStats().rdma_active == unsigned(loopback));
  TraceData(reader, loopback);
#ifdef KYTE_ENABLE_RDMA
  if (loopback && !std::getenv("KYTE_TEST_LEGACY_VERBS")) DirectPayloadCases(route, tcp);
#endif
  assert(tcp.Create(1).ok());
  const auto uid = ObservedUid(tcp, 1);
  assert(tcp.Append(1, uid, 0, "shared").ok());
  std::string output;
  assert(reader.Read(1, 0, 6, output).ok() && output == "shared");
  assert(reader.Append(1, uid, 6, " disk").ok());
  assert(tcp.Read(1, 0, 11, output).ok() && output == "shared disk");

  SparseWire();
  SparseRead(server, reader, uid);
  if (!loopback)
    ReadBatch(server, tcp, uid, fs);
  else
    assert(!reader.BatchRoute());
  // Hold an unused port without listening. Both an absent route and a failed advertised route must work.
  std::unique_ptr<photon::net::ISocketServer> reserved(photon::net::new_tcp_socket_server());
  assert(reserved->bind(0, photon::net::IPAddr("127.0.0.1")) == 0);
  photon::net::EndPoint unused;
  assert(reserved->getsockname(unused) == 0);
  PhotonChunkClient fallback;
  CheckConnect(fallback, {route.ip, route.port, unused.port}, TransportProtocol::kRDMA, target, "TCP", "transport: ");
  assert(fallback.Read(1, 0, 11, output).ok() && output == "shared disk");
  assert(server.GetConnectionStats().rdma_active == unsigned(loopback));
  assert(!fallback.Connect({route.ip, 0, unused.port}, TransportProtocol::kRDMA, kTimeout, target).ok());
  assert(!fallback.Connect({}, TransportProtocol::kTCP, kTimeout, target).ok());
  CheckConnect(fallback, {route.ip, unused.port, unused.port}, TransportProtocol::kRDMA, target, "TCP",
               "transport: ", false);
  if (loopback) {
    CheckConnect(fallback, {route.ip, unused.port, route.rdma_port}, TransportProtocol::kTCP, target, "RDMA",
                 "transport: ");
    assert(fallback.Read(1, 0, 11, output).ok() && output == "shared disk");
    options.listen_mode = ChunkListenerMode::Rdma;
    options.disk_id = "second";
    options.connections.rdma_buffer_budget_bytes = wire::rdma::kRegisteredBytes;
    PhotonChunkServer only(store, options);
    assert(only.Start().ok() && !only.port() && only.rdma_port());
    const ChunkServerTarget second{options.node_id, options.disk_id};
    CheckConnect(fallback, {route.ip, 0, only.rdma_port()}, TransportProtocol::kTCP, second, "RDMA",
                 "TCP port is not advertised");
    assert(only.GetConnectionStats().rdma_active == 1);
    PhotonChunkClient excess;
    assert(!excess.Connect({route.ip, 0, only.rdma_port()}, TransportProtocol::kRDMA, kTimeout, second).ok());
    assert(only.GetConnectionStats().memory_rejections == 1);
    // A reachable RDMA port bound to a different disk must never receive the application request.
    assert(fallback.Connect({route.ip, route.port, only.rdma_port()}, TransportProtocol::kRDMA, kTimeout, target).ok());
    assert(fallback.Read(1, 0, 6, output).ok() && output == "shared");
    assert(!fallback.Connect({route.ip, 0, only.rdma_port()}, TransportProtocol::kRDMA, kTimeout, target).ok());
    only.Stop();
    options.listen_mode = ChunkListenerMode::Both;
    options.rdma_port = unused.port;
    PhotonChunkServer conflicting(store, options);
    assert(!conflicting.Start().ok() && !conflicting.port() && !conflicting.rdma_port());
  }
#ifdef KYTE_ENABLE_FAULT_INJECTION
  // Drop the reply after an append was sent and committed. Confirm the bytes through an independent connection.
  fault::Configure(1, {{"rpc.send_error", 1000000, 1, 1, Code::kIoError}});
  StderrCapture failed_trace;
  const auto prior = tracing::Context::ExchangeCallerTrace({1005, 0, 1});
  auto lost = reader.Append(1, uid, 11, "!");
  tracing::Context::ExchangeCallerTrace(prior);
  const auto failure = failed_trace.Finish();
  const auto failed_client = WireRow(failure, "rpc_wire wire_id=1005 side=client ");
  assert(Number(failed_client, " frame_complete=") == 0 && Number(failed_client, " io_errno=") != 0);
  assert(Number(WireRow(failure, "rpc_wire wire_id=1005 side=cs "), " frame_complete=") == 0);
  fault::Reset();
  assert(lost.code == Code::kOutcomeUnknown);
  if (loopback) {
    const auto before = server.GetConnectionStats().rdma_accepted;
    assert(reader.FailedRdmaStream());
    CheckConnect(reader, route, TransportProtocol::kRDMA, target, "TCP", "previous RDMA data stream failed");
    assert(!reader.FailedRdmaStream() && server.GetConnectionStats().rdma_accepted == before);
    const auto prior = server.GetConnectionStats();
    auto recovered_read = std::async(std::launch::async, [route, uid] {
      client::ClientOptions options;
      options.target = target;
      options.host = route.ip;
      options.port = route.port;
      options.rdma_port = route.rdma_port;
      options.transport_protocol = TransportProtocol::kRDMA;
      options.max_connections = 1;
      std::unique_ptr<client::ClientCore> core;
      assert(client::ClientCore::Open(options, core).ok());
      char bytes[12];
      assert(core->ReadInto(1, 0, sizeof(bytes), bytes, uid).ok());
      // Drop the RDMA reply after the request is sent. The same public read completes on TCP.
      fault::Configure(1, {{"rpc.send_error", 1000000, 1, 1, Code::kIoError}});
      std::fill(std::begin(bytes), std::end(bytes), '?');
      auto result = core->ReadInto(1, 0, sizeof(bytes), bytes, uid);
      fault::Reset();
      assert(result.ok() && std::string_view(bytes, sizeof(bytes)) == "shared disk!");
    });
    while (recovered_read.wait_for(std::chrono::seconds(0)) != std::future_status::ready) photon::thread_usleep(1000);
    recovered_read.get();
    const auto now = server.GetConnectionStats();
    assert(now.rdma_accepted == prior.rdma_accepted + 1);
    assert(now.created + now.reused == prior.created + prior.reused + 2);
  }
  assert(tcp.Read(1, 0, 12, output).ok() && output == "shared disk!");
#endif
  if (loopback) {
    ConcurrentIO(route);
    AppendAtDisconnect(route, tcp, 30);
    AppendAtDisconnect(route, tcp, 31, wire::Header{}.size() - 1);
    AppendAtDisconnect(route, tcp, 32, wire::Header{}.size() + 1);
    AppendAtDisconnect(route, tcp, 33, 0, true);
    assert(setenv("KYTE_TEST_VERBS_SEPARATE_FLUSH", "1", 1) == 0);
    AppendAtDisconnect(route, tcp, 34);
    assert(unsetenv("KYTE_TEST_VERBS_SEPARATE_FLUSH") == 0);
  }
  reader.Close();
  tcp.Close();
  server.Stop();
  assert(!server.port() && !server.rdma_port() && !server.GetConnectionStats().active);
}
#ifdef KYTE_ENABLE_RDMA
// Exercise the production CM/verbs adapters against the test provider before the business RPC tests.
static void HandshakeFailures() {
  using namespace wire::rdma;
  for (bool bad_request : {true, false}) {
    std::unique_ptr<photon::net::ISocketServer> listener(NewServer());
    assert(listener->bind(0, photon::net::IPAddr("127.0.0.1")) == 0);
    const auto ep = listener->getsockname();
    std::unique_ptr<photon::net::ISocketClient> dialer(NewClient());
    dialer->timeout(kTimeout);
    // The retry following a transient source port collision must report the final refusal.
    assert(setenv("KYTE_TEST_VERBS_DIAL_ONCE", std::to_string(EADDRINUSE).c_str(), 1) == 0);
    assert(!dialer->connect(ep) && errno == ECONNREFUSED);
    assert(listener->listen() == 0);
    listener->timeout(0);
    assert(!listener->accept() && errno == ETIMEDOUT);
    listener->timeout(kTimeout);
    assert(setenv("KYTE_TEST_VERBS_BAD_HELLO", bad_request ? "request" : "reply", 1) == 0);
    int dial_error = 0;
    auto* worker = photon::thread_create11([&] {
      assert(!dialer->connect(ep));
      dial_error = errno;
    });
    auto* wait = photon::thread_enable_join(worker);
    std::unique_ptr<photon::net::ISocketStream> server(listener->accept());
    if (bad_request)
      assert(!server && errno == EPROTO);
    else
      assert(server);
    photon::thread_join(wait);
    assert(dial_error == (bad_request ? ECONNREFUSED : EPROTO));
    assert(unsetenv("KYTE_TEST_VERBS_BAD_HELLO") == 0);
  }
}

static void NativeEdges() {
  using namespace wire::rdma;
  Peer peer;
  auto hello = Handshake(kPush | kPull, {7, 3});
  auto bytes = std::span(reinterpret_cast<const unsigned char*>(hello.data()), sizeof(hello));
  assert(peer.Decode(bytes) && peer.modes == (kPush | kPull) && peer.tuning && peer.params.max_sge == 7 &&
         peer.params.direct_depth == 3);
  assert(peer.Decode(bytes.first(20)) && peer.modes == (kPush | kPull) && !peer.tuning && !peer.params.max_sge);
  hello[5] = 0;
  assert(peer.Decode(bytes) && !peer.tuning && !peer.params.direct_depth && peer.modes == (kPush | kPull));
  kytestore_rdma_qp_info_t qp{};
  assert(UnpackPlan(PackPlan({0, 64, 0, 64}), qp) && !qp.read_depth && qp.write_sge == 64 && qp.write_depth == 64);
  assert(!UnpackPlan(0, qp) && !UnpackPlan(PackPlan({2, 3, 0, 3}), qp) && !UnpackPlan(PackPlan({0, 3, 0, 65}), qp));
  auto merged = QueuePairOptions{16, 4}.ForPeer({32, 2});
  assert(merged.max_sge == 16 && merged.direct_depth == 2);
  assert(peer.Decode(bytes.first(12)) && !peer.modes && !peer.Decode(bytes.first(4)));
  hello[0] = 0;
  assert(!peer.Decode(bytes));
  HandshakeFailures();
  enum class Edge { HeldDma, BadGrant, QueuedReceives, SendTimeout };
  for (auto edge : {Edge::HeldDma, Edge::BadGrant, Edge::QueuedReceives, Edge::SendTimeout}) {
    std::unique_ptr<photon::net::ISocketServer> listener(NewServer());
    assert(listener->bind(0, photon::net::IPAddr("127.0.0.1")) == 0 && listener->listen() == 0);
    photon::net::EndPoint ep;
    assert(listener->getsockname(ep) == 0);
    std::unique_ptr<photon::net::ISocketClient> dialer(NewClient());
    std::unique_ptr<photon::net::ISocketStream> client;
    const auto injected = edge == Edge::BadGrant ? ETIMEDOUT : EADDRINUSE;
    assert(setenv("KYTE_TEST_VERBS_DIAL_ONCE", std::to_string(injected).c_str(), 1) == 0);
    std::unique_ptr<photon::net::ISocketStream> stalled_client, stalled_server;
    if (edge == Edge::HeldDma) {
      assert(setenv("KYTE_TEST_VERBS_STALL_ACCEPT", "1", 1) == 0);
      auto* th = photon::thread_create11([&] { stalled_client.reset(dialer->connect(ep)); });
      auto* wait = photon::thread_enable_join(th);
      stalled_server.reset(listener->accept());
      photon::thread_join(wait);
      assert(stalled_client && stalled_server);
    }
    auto* connect = photon::thread_create11([&] { client.reset(dialer->connect(ep)); });
    auto* join = photon::thread_enable_join(connect);
    std::unique_ptr<photon::net::ISocketStream> server(listener->accept());
    photon::thread_join(join);
    assert(client && server);
    if (stalled_server) {
      char byte;
      stalled_server->timeout(2000);
      assert(stalled_server->recv(&byte, 1) == -1 && errno == ETIMEDOUT);
    }
    iovec records[] = {{const_cast<char*>("first"), 5}, {const_cast<char*>("next"), 4}};
    assert(client->writev(records, 2) == 9);
    char buf[10]{};
    assert(server->read(buf, 3) == 3);
    iovec rest[] = {{buf + 3, 2}, {buf + 5, 4}};
    assert(server->readv(rest, 2) == 6 && std::string_view(buf, 9) == "firstnext");
    assert(!Disconnected(client.get()) && !Disconnected(server.get()));
    if (edge == Edge::QueuedReceives) {
      // SQ and RQ report independently. Put a failed outgoing SEND ahead of three completed incoming SENDs.
      assert(setenv("KYTE_TEST_VERBS_SEND_ERROR", "flush", 1) == 0);
      assert(server->send("?", 1) == 1);
      assert(unsetenv("KYTE_TEST_VERBS_SEND_ERROR") == 0);
      assert(client->write("abc", 3) == 3 && client->write("def", 3) == 3 && client->write("ghi", 3) == 3);
      client.reset();
      // The idle probe may see the CM disconnect before the parser polls the CQ.
      assert(Disconnected(server.get()));
      assert(server->recv(buf, 2) == 2 && std::string_view(buf, 2) == "ab");
      assert(server->recv(buf, 5) == 5 && std::string_view(buf, 5) == "cdefg");
      assert(server->recv(buf, sizeof(buf)) == 2 && std::string_view(buf, 2) == "hi");
      assert(server->recv(buf, 1) == -1 && errno == ECONNRESET);
      assert(server->send("?", 1) == -1 && errno == ECONNRESET);
    } else if (edge == Edge::SendTimeout) {
      assert(setenv("KYTE_TEST_VERBS_SEND_ERROR", "timeout", 1) == 0);
      assert(server->send("?", 1) == 1);
      assert(unsetenv("KYTE_TEST_VERBS_SEND_ERROR") == 0);
      assert(server->recv(buf, 1) == -1 && errno == ETIMEDOUT);
      assert(Disconnected(server.get()) && server->send("?", 1) == -1 && errno == ETIMEDOUT);
    } else if (edge == Edge::BadGrant) {
      assert(setenv("KYTE_TEST_VERBS_BAD_GRANT", "1", 1) == 0);
      assert(client->send("?", 1) == 1);
      assert(server->recv(buf, 1) == -1 && errno == EPROTO);
      unsetenv("KYTE_TEST_VERBS_BAD_GRANT");
    } else {
      assert(setenv("KYTE_TEST_VERBS_HOLD_DMA", "1", 1) == 0);
      client->timeout(5000);
      for (unsigned i = 0; i < kSends; ++i) {
        buf[0] = char('a' + i);
        assert(client->send(buf, 1) == 1);
      }
      buf[0] = '?';
      assert(client->send(buf, 1) == -1 && errno == ETIMEDOUT);
      client.reset();  // The provider validates all still-owned source slots while destroying the QP.
      unsetenv("KYTE_TEST_VERBS_HOLD_DMA");
      assert(server->recv(buf, 1) == -1 && errno == ECONNRESET);
    }
  }
}
#endif
int Entry(int argc, char** argv) {
#ifdef KYTE_ENABLE_RDMA
  if (argc == 2 && (std::string_view(argv[1]) == "qp-auto" || std::string_view(argv[1]) == "sdk-probe")) {
    assert(photon::init(photon::INIT_EVENT_EPOLL, photon::INIT_IO_NONE) == 0);
    if (std::string_view(argv[1]) == "qp-auto")
      QueuePairCases();
    else
      SdkQueuePairCases();
    return photon::fini();
  }
#endif
#if defined(KYTE_ENABLE_RDMA) && defined(KYTE_HAS_SPDK)
  if (argc == 2 && std::string_view(argv[1]) == "spdk-direct") {
    assert(photon::init(photon::INIT_EVENT_EPOLL, photon::INIT_IO_NONE) == 0);
    DirectSpdkCases();
    return photon::fini();
  }
#endif
  if (argc > 2 || (argc == 2 && std::string_view(argv[1]) != "loopback")) return 2;
  assert(photon::init(photon::INIT_EVENT_EPOLL, photon::INIT_IO_NONE) == 0);
#ifdef KYTE_ENABLE_RDMA
  if (argc == 2) NativeEdges();
#endif
  TraceSampling();
  Exercise(argc == 2);
  return photon::fini();
}
}  // namespace kytestore::tests::chunk_transport
