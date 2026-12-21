#include <array>
#include <cassert>
#include <chrono>
#include <condition_variable>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <future>
#include <mutex>
#include <stdexcept>
#include <thread>

#include "ut/common/blob_disk_contract.h"
#include "ut/common/blob_namespace_contract.h"
#include "ut/common/ec_repair_oracle.h"

namespace kytestore::tests::blob_io_fault {
using blob_peer::BlobPeers;
using blob_peer::Fault;
using namespace std::chrono_literals;

class Callback final : public BlobCompletion {
 public:
  void Done(Status status) noexcept override {
    // A second delivery fails the test even if it arrives after the waiter returned.
    assert(calls.fetch_add(1) == 0);
    completed_.set_value(std::move(status));
  }
  Status Wait() {
    auto result = completed_.get_future();
    assert(result.wait_for(10s) == std::future_status::ready);
    return result.get();
  }
  std::atomic<unsigned> calls{0};

 private:
  std::promise<Status> completed_;
};

static BlobHandle Open(Sdk& sdk, BlobPeers& peers, BlobOpenMode mode,
                       uint32_t depth = KYTESTORE_BLOB_DEFAULT_INFLIGHT_RPCS) {
  const auto address = peers.CoordinatorAddress();
  SdkOptions options{address};
  options.cpu_budget = 2;
  options.max_inflight_rpcs = depth;
  options.request_timeout_ms = 2000;
  // Map refresh and quorum recovery must finish on instrumented builds before checking their exact outcome.
  options.read_timeout_ms = 3000;
  options.write_timeout_ms = 3000;
  assert(sdk.Initialize(options).ok());
  BlobHandle handle;
  assert(sdk.OpenBlob(BlobPeers::kId, mode, handle).ok());
  return handle;
}

class ReadCompletion final : public BlobCompletion {
 public:
  ReadCompletion(std::atomic<unsigned>& sequence, const char& byte, char expected)
      : sequence_(sequence), byte_(byte), expected_(expected) {}
  void Done(Status status) noexcept override {
    assert(status.ok() && byte_ == expected_);
    position.set_value(++sequence_);
  }
  std::promise<unsigned> position;  // Position of this callback in the handle's delivery order.
 private:
  std::atomic<unsigned>& sequence_;  // Number of callbacks observed by this test.
  const char& byte_;                 // First byte in this operation's borrowed output.
  char expected_;                    // Byte visible through the end of this callback.
};

// Each pending request pins a lane. A disk shared by four handles can grow
// to three dispatchers, but its fourth request must still wait for a lane.
static void SharedDiskWorkers() {
  std::mutex mutex;
  std::condition_variable gate;
  unsigned entered = 0;
  bool release = false;
  BlobPeers peers(Fault::Healthy, std::string(1024, 'k'));
  peers.SetReadHook([&](uint64_t) {
    std::unique_lock lock(mutex);
    ++entered;
    gate.notify_all();
    assert(gate.wait_for(lock, 8s, [&] { return release; }));
  });
  Sdk sdk;
  const auto address = peers.CoordinatorAddress();
  SdkOptions options{address};
  options.cpu_budget = 5;
  options.connections_per_disk = 3;
  options.max_inflight_rpcs = 8;
  options.read_timeout_ms = 10000;
  options.read_source_timeout_ms = 9000;
  assert(sdk.Initialize(options).ok());
  std::array<BlobHandle, 4> handles;
  std::array<Callback, 4> done, closed;
  std::array<char, 4> out{};
  std::array<size_t, 4> got{};
  for (size_t i = 0; i < handles.size(); ++i) {
    assert(sdk.OpenBlob(BlobPeers::kId, BlobOpenMode::ReadOnly, handles[i]).ok());
    assert(handles[i].PReadAsync(8 * i, &out[i], 1, got[i], done[i]).ok());
    std::unique_lock lock(mutex);
    if (i < 3) {
      assert(gate.wait_for(lock, 2s, [&] { return entered == i + 1; }));
    } else {
      assert(!gate.wait_for(lock, 50ms, [&] { return entered > 3; }));
    }
  }
  std::string metrics;
  assert(sdk.GetMetricsText(metrics).ok());
  for (auto expected :
       {"kytestore_sdk_blob_io_threads 4\n", "kytestore_sdk_blob_worker_threads 5\n",
        "kytestore_sdk_blob_control_threads 1\n", "kytestore_sdk_blob_disk_connections_total 1\n",
        "kytestore_sdk_blob_dispatchers_per_disk_peak 3\n", "kytestore_sdk_blob_disk_stream_handlers 3\n"})
    assert(metrics.find(expected) != metrics.npos);
  for (size_t i = 0; i < handles.size(); ++i) {
    assert(handles[i].CloseAsync(closed[i]).ok());
    assert(!closed[i].calls && !done[i].calls);
  }
  {
    std::lock_guard lock(mutex);
    release = true;
  }
  gate.notify_all();
  for (size_t i = 0; i < handles.size(); ++i) {
    assert(done[i].Wait().ok() && got[i] == 1 && out[i] == 'k');
    assert(closed[i].Wait().ok());
  }
  assert(sdk.GetMetricsText(metrics).ok());
  assert(metrics.find("kytestore_sdk_blob_inflight_rpcs 0\n") != metrics.npos);
}

// A disk with an open handle can release all data streams between bursts.
// The next read must reconnect without reopening the handle or changing the configured limit.
static void IdleReadHandle() {
  BlobPeers peers(Fault::Healthy, "ab");
  const auto address = peers.CoordinatorAddress();
  SdkOptions options{address};
  options.cpu_budget = 2;
  options.connection_idle_timeout_ms = 30;
  options.read_timeout_ms = 3000;
  options.read_source_timeout_ms = 2000;
  Sdk sdk;
  assert(sdk.Initialize(options).ok());
  BlobHandle reader;
  assert(sdk.OpenBlob(BlobPeers::kId, BlobOpenMode::ReadOnly, reader).ok());
  for (unsigned i = 0; i < 2; ++i) {
    char byte = 0;
    size_t got = 0;
    assert(reader.PRead(i, &byte, 1, got).ok() && got == 1 && byte == "ab"[i]);
    const auto deadline = std::chrono::steady_clock::now() + 5s;
    std::string metrics;
    do {
      assert(std::chrono::steady_clock::now() < deadline);
      std::this_thread::sleep_for(5ms);
      assert(sdk.GetMetricsText(metrics).ok());
    } while (metrics.find("kytestore_sdk_blob_disk_stream_idle_closes_total " + std::to_string(i + 1) + "\n") ==
             metrics.npos);
    assert(metrics.find("kytestore_sdk_blob_disk_stream_handlers 0\n") != metrics.npos);
    assert(metrics.find("kytestore_sdk_blob_disk_stream_stack_reserved_bytes 0\n") != metrics.npos);
    assert(metrics.find("kytestore_sdk_blob_connections_per_disk_limit 6\n") != metrics.npos);
  }
  assert(reader.Close().ok());
}

static void ConcurrentReads(BlobOpenMode mode, bool overlap) {
  std::promise<void> blocked, release, second_arrived;
  auto slow = blocked.get_future(), fast = second_arrived.get_future();
  auto resume = release.get_future().share();
  BlobPeers peers(Fault::Healthy, "abcdefgh");
  peers.SetReadHook([&](uint64_t offset) {
    if (!offset) {
      blocked.set_value();
      assert(resume.wait_for(5s) == std::future_status::ready);
    } else if (offset == 2) {
      second_arrived.set_value();
    }
  });
  Sdk sdk;
  const auto address = peers.CoordinatorAddress();
  SdkOptions options{address};
  options.read_timeout_ms = 10000;
  options.read_source_timeout_ms = 5000;
  assert(sdk.Initialize(options).ok());
  BlobHandle reader;
  assert(sdk.OpenBlob(BlobPeers::kId, mode, reader).ok());
  std::atomic<unsigned> sequence{0};
  std::array<char, 4> data{};
  auto& target = data[overlap ? 1 : 2];
  ReadCompletion a(sequence, data[1], 'b'), b(sequence, target, 'c');
  auto first = a.position.get_future(), second = b.position.get_future();
  size_t got = 0;
  BlobReadRange ranges[] = {{2, &target, 1}, {6, &data[3], 1}};
  assert(reader.PReadAsync(0, data.data(), 2, got, a).ok());
  assert(slow.wait_for(3s) == std::future_status::ready);
  assert(reader.MultiPReadAsync(ranges, 2, b).ok());
  Callback close, rejected;
  assert(reader.CloseAsync(close).ok());
  size_t n = 1;
  assert(reader.PReadAsync(1, nullptr, 0, n, rejected).code == KYTESTORE_CLOSED && !n && !rejected.calls);
  auto observed = [&](std::string event) {
    std::string text;
    assert(sdk.GetMetricsText(text).ok());
    return text.find("kytestore_sdk_blob_read_scheduler_events_total{event=\"" + event + "\"} 1\n") !=
           std::string::npos;
  };
  if (!overlap) {
    // A distinct RPC must reach the peer even in ordered mode. Only callback delivery waits.
    assert(fast.wait_for(3s) == std::future_status::ready);
    if (mode == BlobOpenMode::ReadOnly) {
      assert(second.wait_for(3s) == std::future_status::ready);
    } else {
      // Prove that the second batch already finished IO before releasing the first.
      const auto end = std::chrono::steady_clock::now() + 3s;
      while (!observed("callback_wait") && std::chrono::steady_clock::now() < end) std::this_thread::sleep_for(1ms);
      assert(observed("callback_wait"));
    }
  }
  const bool early = mode == BlobOpenMode::ReadOnly && !overlap;
  assert(!close.calls && sequence == unsigned(early));
  reader = {};
  release.set_value();
  assert(close.Wait().ok());
  assert(first.get() == (early ? 2 : 1) && second.get() == (early ? 1 : 2));
  assert(observed("parallel_batch") == !overlap);
  assert(got == 2 && data[0] == 'a' && target == 'c' && data[3] == 'g' && ranges[0].bytes_read == 1 &&
         ranges[1].bytes_read == 1);
  assert(peers.ReadMapRequests() == 1);
}

static void LostReceiptCancelsQueuedAppends() {
  const std::string payload(8192, 'a');
  std::promise<void> received, release;
  auto arrived = received.get_future();
  auto resume = release.get_future().share();
  BlobPeers peers(Fault::Healthy, payload, [&](size_t disk) {
    if (!disk) return true;
    received.set_value();
    assert(resume.wait_for(10s) == std::future_status::ready);
    return false;
  });
  Callback first, second, third, invalid;
  Sdk sdk;
  auto writer = Open(sdk, peers, BlobOpenMode::Append);
  std::array<BlobAppendResult, 3> range{};
  assert(writer.AppendAsync(payload, range[0], first).ok());
  assert(arrived.wait_for(10s) == std::future_status::ready);
  assert(writer.AppendAsync("queued one", range[1], second).ok());
  assert(writer.AppendAsync("queued two", range[2], third).ok());
  size_t bytes = 99;
  assert(writer.PReadAsync(0, nullptr, 1, bytes, invalid).code == KYTESTORE_INVALID_ARGUMENT);
  assert(bytes == 0 && invalid.calls == 0);
  release.set_value();
  const auto ambiguous = first.Wait();
  assert(ambiguous.code == KYTESTORE_OUTCOME_UNKNOWN);
  for (auto* callback : {&second, &third}) {
    const auto dependent = callback->Wait();
    assert(dependent.code == KYTESTORE_CANCELLED && dependent.cause_code == ambiguous.code);
  }
  for (const auto& r : range) assert(r.offset == UINT64_MAX && r.length == 0);
  uint64_t end = 99;
  Callback publish;
  assert(writer.SyncBlobMetaAsync(end, publish).ok());
  assert(publish.Wait().code == KYTESTORE_OUTCOME_UNKNOWN && end == 0);
  const auto retry = writer.Append(payload, range[0]);
  assert(retry.code == ambiguous.code && retry.cause_code == ambiguous.cause_code);
  assert(range[0].offset == UINT64_MAX && range[0].length == 0);
  assert(peers.AppendCalls(0) == 1 && peers.AppendCalls(1) == 1 && peers.ReadMapRequests() == 1);
  assert(first.calls == 1 && second.calls == 1 && third.calls == 1 && invalid.calls == 0);
}

static void ExplicitRejectionAndPartialSuccess() {
  for (const auto fault : {Fault::RejectedWrite, Fault::MixedWriteRejection, Fault::CorruptWriteReceipt}) {
    const std::string payload(8192, 'b');
    BlobPeers peers(fault, payload);
    Callback done;
    Sdk sdk;
    auto writer = Open(sdk, peers, BlobOpenMode::Append);
    BlobAppendResult r{11, 12};
    assert(writer.AppendAsync(payload, r, done).ok());
    const auto failure = done.Wait();
    assert(r.offset == UINT64_MAX && !r.length && done.calls == 1);
    peers.Recover();
    if (fault == Fault::RejectedWrite) {
      assert(failure.code == KYTESTORE_BUSY);
      assert(writer.Append(payload, r).ok() && r.offset == 0 && r.length == payload.size());
      assert(peers.AppendCalls(0) == 2 && peers.AppendCalls(1) == 2);
    } else {
      assert(failure.code == KYTESTORE_OUTCOME_UNKNOWN);
      assert(failure.cause_code == (fault == Fault::CorruptWriteReceipt ? KYTESTORE_CRC_FAILED : KYTESTORE_BUSY));
      const auto retry = writer.Append(payload, r);
      assert(retry.code == failure.code && retry.cause_code == failure.cause_code);
      assert(r.offset == UINT64_MAX && !r.length && peers.AppendCalls(0) == 1 && peers.AppendCalls(1) == 1);
    }
  }
}

static void SparseReadWindow() {
  constexpr size_t group = 1024;
  std::string image(40 * group, 'x');
  for (size_t i = 0; i < image.size(); ++i) image[i] = char((i / group * 7 + i % group) % 127);
  BlobPeers::PrivateGroups layout{group, [](const auto&, const auto&, auto&, auto&) { return false; }};
  BlobPeers peers(Fault::Healthy, image, {}, {}, layout);
  Sdk sdk;
  auto reader = Open(sdk, peers, BlobOpenMode::ReadOnly);
  const auto maps = peers.ReadMapRequests();
  auto pass = [&](size_t count, size_t prefix) {
    std::vector<char> data(count * 4, '#');
    std::vector<BlobReadRange> ranges(count);
    // Cross a group boundary in reverse order. Each destination must
    // receive the right prefix even when it spans two planner windows.
    for (size_t i = 0; i < count; ++i) ranges[i] = {(count - i) * group - prefix, data.data() + i * 4, 4, 0, {}};
    Callback done;
    assert(reader.MultiPReadAsync(ranges.data(), ranges.size(), done).ok() && done.Wait().ok() && done.calls == 1);
    assert(peers.ReadMapRequests() == maps);
    for (const auto& r : ranges) {
      assert(!r.status.code && r.bytes_read == 4);
      assert(std::string_view(static_cast<char*>(r.buffer), 4) == std::string_view(image).substr(r.offset, 4));
    }
  };
  // With four slots per planning window, the ninth group used to run
  // alone. All nine should now be eligible for the same worker pool.
  peers.SetReplicaReplies(0, KYTESTORE_OK, KYTESTORE_OK, group);
  pass(9, 0);
  assert(peers.ReadSlots() == 3);
  std::string metrics;
  assert(sdk.GetMetricsText(metrics).ok());
  assert(metrics.find("kytestore_sdk_blob_parallel_read_groups_total 9\n") != std::string::npos);
  for (size_t count : {15, 16, 17, 31, 32, 33, 39}) pass(count, 2);
  assert(reader.Close().ok());
  std::array<char, 39> bytes{};
  std::array<BlobReadRange, 39> ranges{};
  for (size_t i = 0; i < ranges.size(); ++i) ranges[i] = {i * group + i, &bytes[i], 1, 0, {}};
  // A wide plan still has to work with a single physical slot. A second
  // peer avoids reusing connections belonging to the previous SDK.
  {
    BlobPeers serial(Fault::Healthy, image, {}, {}, layout);
    Sdk client;
    auto handle = Open(client, serial, BlobOpenMode::ReadOnly, 1);
    assert(handle.MultiPRead(ranges.data(), ranges.size()).ok());
    for (size_t i = 0; i < ranges.size(); ++i)
      assert(!ranges[i].status.code && ranges[i].bytes_read == 1 && bytes[i] == image[ranges[i].offset]);
    std::string stats;
    assert(client.GetMetricsText(stats).ok());
    assert(stats.find("kytestore_sdk_blob_inflight_rpcs_peak 1\n") != std::string::npos);
    assert(handle.Close().ok());
  }
  // Damage just one local offset in a later group. Even with both
  // replicas damaged, the next window must still return its good ranges.
  for (auto alternate : {KYTESTORE_OK, KYTESTORE_CRC_FAILED}) {
    BlobPeers damaged(Fault::Healthy, image, {}, {}, layout);
    damaged.SetReplicaReplies(30, KYTESTORE_CRC_FAILED, alternate);
    Sdk client;
    auto handle = Open(client, damaged, BlobOpenMode::ReadOnly);
    bytes.fill('#');
    assert(handle.MultiPRead(ranges.data(), ranges.size()).code == alternate);
    assert(damaged.ReadSlots() == 3);
    for (size_t i = 0; i < ranges.size(); ++i) {
      const bool failed = i == 30 && alternate != KYTESTORE_OK;
      assert(ranges[i].status.code == (failed ? alternate : KYTESTORE_OK));
      assert(failed ? !ranges[i].bytes_read : ranges[i].bytes_read == 1 && bytes[i] == image[ranges[i].offset]);
    }
    assert(handle.Close().ok());
  }
}

static void SparseChunkRead() {
  std::string data(32768, 'x');
  for (size_t i = 0; i < data.size(); ++i) data[i] = char(i % 127);
  {
    BlobPeers peers(Fault::Healthy, data);
    Sdk sdk;
    auto reader = Open(sdk, peers, BlobOpenMode::ReadOnly);
    std::array<char, 128> bytes{};
    std::array<BlobReadRange, 128> ranges{};
    for (size_t i = 0; i < ranges.size(); ++i) ranges[i] = {2 * (127 - i), &bytes[i], 1};
    const auto maps = peers.ReadMapRequests();
    assert(reader.MultiPRead(ranges.data(), ranges.size()).ok());
    assert(peers.SparseReads() == 2 && peers.DiskReads() == 2 && peers.ReadMapRequests() == maps);
    for (size_t i = 0; i < ranges.size(); ++i)
      assert(!ranges[i].status.code && ranges[i].bytes_read == 1 && bytes[i] == data[ranges[i].offset]);
    // Preserve overlap, duplicate, EOF, and empty range semantics while gathering the three distinct runs.
    BlobReadRange mixed[] = {{500, bytes.data(), 8},
                             {3, bytes.data() + 8, 6},
                             {5, bytes.data() + 14, 6},
                             {500, bytes.data() + 20, 8},
                             {data.size() - 3, bytes.data() + 28, 6},
                             {81, nullptr, 0}};
    Callback done;
    assert(reader.MultiPReadAsync(mixed, std::size(mixed), done).ok() && done.Wait().ok() && done.calls == 1);
    assert(peers.SparseReads() == 3 && peers.DiskReads() == 3 && !mixed[5].bytes_read);
    for (size_t i = 0; i < 5; ++i) {
      auto& r = mixed[i];
      assert(!r.status.code && r.bytes_read == (i == 4 ? 3 : r.length));
      assert(std::string_view(static_cast<char*>(r.buffer), r.bytes_read) == data.substr(r.offset, r.length));
    }
    assert(reader.Close().ok());
  }
  for (auto alternate : {KYTESTORE_OK, KYTESTORE_CRC_FAILED}) {
    BlobPeers peers(Fault::Healthy, data);
    peers.SetReplicaReplies(4096, KYTESTORE_CRC_FAILED, alternate);
    Sdk sdk;
    auto reader = Open(sdk, peers, BlobOpenMode::ReadOnly);
    char bytes[3] = {'#', '#', '#'};
    BlobReadRange ranges[] = {{8192, bytes, 1}, {4096, bytes + 1, 1}, {0, bytes + 2, 1}};
    auto status = reader.MultiPRead(ranges, 3);
    assert(status.code == alternate && ranges[1].status.code == alternate);
    assert(!ranges[0].status.code && !ranges[2].status.code && ranges[0].bytes_read == 1 && ranges[2].bytes_read == 1);
    assert(bytes[0] == data[8192] && bytes[2] == data[0]);
    if (alternate == KYTESTORE_OK) {
      assert(bytes[1] == data[4096] && ranges[1].bytes_read == 1);
      assert(peers.SparseReads() == 1 && peers.DiskReads() == 2 && peers.ReadSlots() == 3);
    } else
      assert(!ranges[1].bytes_read);
    assert(reader.Close().ok());
  }
  {
    // A disk timeout affects the entire source. Once it is cooling, the next batch should reach
    // the healthy replica as a single sparse RPC, without issuing a retry per interval.
    BlobPeers peers(Fault::Healthy, data);
    peers.SetReplicaReplies(4096, KYTESTORE_IO_TIMEOUT, KYTESTORE_OK);
    Sdk sdk;
    auto reader = Open(sdk, peers, BlobOpenMode::ReadOnly);
    char bytes[3]{};
    BlobReadRange ranges[] = {{8192, bytes, 1}, {4096, bytes + 1, 1}, {0, bytes + 2, 1}};
    assert(reader.MultiPRead(ranges, 3).ok());
    assert(peers.SparseReads() == 1 && peers.DiskReads() == 2);
    const auto maps = peers.ReadMapRequests();
    std::memset(bytes, 0, sizeof(bytes));
    assert(reader.MultiPRead(ranges, 3).ok());
    assert(peers.SparseReads() == 2 && peers.DiskReads() == 3 && peers.ReadMapRequests() == maps);
    for (size_t i = 0; i < 3; ++i)
      assert(ranges[i].bytes_read == 1 && !ranges[i].status.code && bytes[i] == data[ranges[i].offset]);
    assert(reader.Close().ok());
  }
  for (auto fault : {Fault::SparseFrameCrc, Fault::SparseBadStatus, Fault::SparseBadSize}) {
    BlobPeers peers(fault, data);
    Sdk sdk;
    auto reader = Open(sdk, peers, BlobOpenMode::ReadOnly);
    char bytes[2]{};
    BlobReadRange ranges[] = {{1, bytes, 1}, {99, bytes + 1, 1}};
    auto result = reader.MultiPRead(ranges, 2);
    assert(peers.SparseReads() == 1);
    if (fault == Fault::SparseFrameCrc) {
      assert(result.ok() && peers.DiskReads() == 3);
    } else {
      assert(result.code == KYTESTORE_PROTOCOL_ERROR && !ranges[0].bytes_read && !ranges[1].bytes_read);
      peers.Recover();
      assert(reader.MultiPRead(ranges, 2).ok());
    }
    assert(bytes[0] == data[1] && bytes[1] == data[99]);
    assert(reader.Close().ok());
  }
}

static void SparseReplicaFailover() {
  std::string data(32768, 'x');
  for (size_t i = 0; i < data.size(); ++i) data[i] = char(i % 127);
  for (bool twice : {false, true}) {
    // A full 64-run frame used to fan out into 64 scalar reads after the first timeout.
    BlobPeers peers(twice ? Fault::SparseTwoStalls : Fault::Healthy, data);
    if (!twice) peers.SetReplicaReplies(0, KYTESTORE_IO_TIMEOUT, KYTESTORE_OK, data.size());
    Sdk sdk;
    auto reader = Open(sdk, peers, BlobOpenMode::ReadOnly);
    const auto maps = peers.ReadMapRequests();
    std::array<char, 64> bytes{};
    std::array<BlobReadRange, 64> ranges{};
    for (size_t i = 0; i < ranges.size(); ++i) ranges[i] = {64 * (63 - i), &bytes[i], 1};
    Callback done;
    assert(reader.MultiPReadAsync(ranges.data(), ranges.size(), done).ok());
    assert(done.Wait().ok() && done.calls == 1);
    const unsigned frames = twice ? 3 : 2;
    assert(peers.DiskReads() == frames && peers.SparseReads() == frames);
    assert(peers.SparseRanges() == 64 * frames && peers.ReadSlots() == (twice ? 7 : 3));
    std::string metrics;
    assert(sdk.GetMetricsText(metrics).ok());
    assert(metrics.find(R"(kytestore_sdk_blob_read_extents_total{route="alternate"} 64)"
                        "\n") != std::string::npos);
    assert(metrics.find(R"(kytestore_sdk_blob_read_extents_total{route="direct"} 0)"
                        "\n") != std::string::npos);
    assert(peers.ReadMapRequests() == maps);
    for (size_t i = 0; i < ranges.size(); ++i)
      assert(!ranges[i].status.code && ranges[i].bytes_read == 1 && bytes[i] == data[ranges[i].offset]);
    assert(reader.Close().ok());
  }
  for (auto alternate : {KYTESTORE_OK, KYTESTORE_CRC_FAILED, KYTESTORE_IO_TIMEOUT}) {
    // A valid mixed response keeps both good neighbors. The retry includes only the two middle runs.
    BlobPeers peers(Fault::Healthy, data);
    peers.SetReplicaReplies(4096, KYTESTORE_IO_TIMEOUT, alternate, 4097);
    Sdk sdk;
    auto reader = Open(sdk, peers, BlobOpenMode::ReadOnly);
    char bytes[4]{};
    BlobReadRange ranges[] = {{8192, bytes, 1}, {0, bytes + 1, 1}, {12288, bytes + 2, 1}, {4096, bytes + 3, 1}};
    const auto maps = peers.ReadMapRequests();
    const auto result = reader.MultiPRead(ranges, 4);
    assert(peers.SparseReads() == 2 && peers.SparseRanges() == 6 && peers.ReadSlots() == 3);
    assert(peers.DiskReads() == 2);
    const auto expected = alternate == KYTESTORE_CRC_FAILED ? KYTESTORE_UNAVAILABLE : alternate;
    assert(result.code == expected && peers.ReadMapRequests() == maps + (expected != KYTESTORE_OK));
    for (size_t i = 0; i < std::size(ranges); ++i) {
      const auto& r = ranges[i];
      if (expected && (i == 0 || i == 3)) {
        assert(!r.bytes_read && r.status.code == expected);
        if (alternate == KYTESTORE_CRC_FAILED) assert(r.status.cause_code == KYTESTORE_IO_TIMEOUT);
      } else
        assert(!r.status.code && r.bytes_read == 1 && bytes[i] == data[r.offset]);
    }
    assert(reader.Close().ok());
  }
}

static void SparseLateReply() {
  // Hold the first server inside a real RPC until the callback has consumed the other replica's data.
  std::promise<void> release;
  auto gate = release.get_future().share();
  std::atomic<bool> held{false};
  Callback done;
  char bytes[12]{};
  {
    BlobPeers peers(Fault::Healthy, "0123456789abcdef");
    peers.SetReadHook([&](uint64_t) {
      if (!held.exchange(true)) assert(gate.wait_for(5s) == std::future_status::ready);
    });
    Sdk sdk;
    auto reader = Open(sdk, peers, BlobOpenMode::ReadOnly);
    const auto maps = peers.ReadMapRequests();
    BlobReadRange ranges[] = {{9, bytes, 3}, {0, bytes + 3, 3}, {9, bytes + 6, 3}, {1, bytes + 9, 3}};
    assert(reader.MultiPReadAsync(ranges, 4, done).ok());
    assert(done.Wait().ok());
    assert(held && peers.SparseReads() == 2 && peers.DiskReads() == 2 && peers.SparseRanges() == 4);
    assert(peers.ReadMapRequests() == maps && std::string_view(bytes, sizeof(bytes)) == "9ab0129ab123");
    for (const auto& r : ranges) assert(!r.status.code && r.bytes_read == r.length);
    std::memset(bytes, '#', sizeof(bytes));
    release.set_value();
    assert(reader.Close().ok());
  }
  assert(done.calls == 1 && std::string_view(bytes, sizeof(bytes)) == "############");
}

// Exercise both a gathered frame and a contiguous vector. A response after
// half the deadline is still usable when there is only one possible source.
static void SingleReplicaReadBudget(bool sparse) {
  std::atomic<bool> delayed{false};
  BlobPeers peers(Fault::SlowDisk, "0123456789abcdef");
  peers.SetReadHook([&](uint64_t) {
    if (!delayed.exchange(true)) std::this_thread::sleep_for(600ms);
  });
  const auto address = peers.CoordinatorAddress();
  SdkOptions options{address};
  options.read_timeout_ms = 1000;
  options.read_source_timeout_ms = 1000;
  Sdk sdk;
  assert(sdk.Initialize(options).ok());
  BlobHandle reader;
  assert(sdk.OpenBlob(BlobPeers::kId, BlobOpenMode::ReadOnly, reader).ok());
  const auto maps = peers.ReadMapRequests();
  char data[4]{};
  BlobReadRange ranges[] = {{0, data, 2}, {sparse ? 8U : 2U, data + 2, 2}};
  Callback done;
  assert(reader.MultiPReadAsync(ranges, 2, done).ok() && done.Wait().ok());
  assert(delayed && peers.DiskReads() == 1 && peers.SparseReads() == unsigned(sparse));
  assert(peers.ReadMapRequests() == maps && std::string_view(data, 4) == (sparse ? "0189" : "0123"));
  for (auto& range : ranges) assert(!range.status.code && range.bytes_read == 2);
  assert(reader.Close().ok());
}

static void RefreshDuringRead() {
  std::promise<void> entered, release;
  auto blocked = entered.get_future(), resume = release.get_future();
  std::atomic<bool> held{false};
  BlobPeers peers(Fault::MultiReadNewMap, std::string(8192, 'x'));
  peers.SetReadHook([&](uint64_t offset) {
    if (!offset && !held.exchange(true)) {
      entered.set_value();
      assert(resume.wait_for(5s) == std::future_status::ready);
    }
  });
  constexpr auto start = KYTESTORE_BLOB_MAX_CAPACITY_BYTES;
  Sdk sdk;
  auto reader = Open(sdk, peers, BlobOpenMode::ReadOnly);
  size_t old_count = 0, current_count = 0;
  char old_byte = 0, current = 0;
  Callback done;
  assert(reader.PReadAsync(start, &old_byte, 1, old_count, done).ok());
  assert(blocked.wait_for(3s) == std::future_status::ready);
  // A stale source on a different page replaces the map while the original slice is borrowed.
  assert(reader.PRead(start + 4096, &current, 1, current_count).ok());
  assert(current_count == 1 && current == ('x' ^ 0x55) && !done.calls);
  release.set_value();
  assert(done.Wait().ok() && old_count == 1 && old_byte == 'x');
  assert(reader.PRead(start, &current, 1, current_count).ok() && current_count == 1 && current == ('x' ^ 0x55));
  assert(peers.ReadMapRequests() == 2 && reader.Close().ok());
}

static void ScatterReadAcrossMapRefresh() {
  std::string data(8192, '\0');
  for (size_t i = 0; i < data.size(); ++i) data[i] = static_cast<char>(i % 127);
  for (auto fault : {Fault::MultiReadCrc, Fault::MultiReadNewMap}) {
    BlobPeers peers(fault, data);
    Callback done, rejected;
    Sdk sdk;
    auto reader = Open(sdk, peers, BlobOpenMode::ReadOnly);
    const bool replace = fault == Fault::MultiReadNewMap;
    const uint64_t start = replace ? KYTESTORE_BLOB_MAX_CAPACITY_BYTES : 0;
    char byte = 0;
    size_t got = 0;
    assert(reader.PRead(start + 7, &byte, 1, got).ok() && got == 1 && byte == data[7]);
    assert(reader.PReadAsync(UINT64_MAX, &byte, 1, got, rejected).code == KYTESTORE_OFFSET_OVERFLOW);
    assert(!got && rejected.calls == 0);
    std::array<std::array<char, 18>, 3> buffers;
    for (auto& buffer : buffers) buffer.fill('#');
    const std::array<size_t, 3> offsets{4112, 4096, 4080};
    std::array<BlobReadRange, 3> ranges{};
    for (size_t i = 0; i < ranges.size(); ++i) ranges[i] = {start + offsets[i], buffers[i].data() + 1, 16};
    const auto before = peers.ReadMapRequests();
    assert(reader.MultiPReadAsync(ranges.data(), ranges.size(), done).ok());
    const auto result = done.Wait();
    assert(result.code == (replace ? KYTESTORE_OK : KYTESTORE_CRC_FAILED));
    assert(peers.Hits() > 0 && peers.ReadMapRequests() == before + 1);
    for (size_t i = 0; i < ranges.size(); ++i) {
      assert(buffers[i].front() == '#' && buffers[i].back() == '#');
      if (!replace && i == 1) {
        assert(ranges[i].status.code == KYTESTORE_CRC_FAILED && ranges[i].bytes_read == 0);
        continue;
      }
      auto expected = data.substr(offsets[i], 16);
      if (replace)
        for (auto& b : expected) b ^= 0x55;
      assert(ranges[i].status.code == KYTESTORE_OK && ranges[i].bytes_read == expected.size());
      assert(std::string_view(buffers[i].data() + 1, 16) == expected);
    }
    assert(reader.Close().ok() && done.calls == 1 && rejected.calls == 0);
  }
}
static constexpr size_t kPacket = 512;
static constexpr EcLayout kGeometry{6, 3, 6 * kPacket};
struct StripeFixture {
  std::string logical;                         // Three full stripes in application byte order.
  BlobPeers::CodedImage image{kGeometry, {}};  // Expected bytes on each of the nine disk endpoints.
  StripeFixture() {
    std::array<std::string, 9> units;
    ec_repair::Encode(units, 3 * kPacket);
    for (size_t stripe = 0; stripe != 3; ++stripe)
      for (size_t row = 0; row < kGeometry.data_units; ++row) logical.append(units[row], stripe * kPacket, kPacket);
    image.units.assign(units.begin(), units.end());
  }
};

static void ErasureReadAtAndBelowQuorum() {
  StripeFixture stripes;
  // Row zero is the requested data source. Remove its two parity siblings as well to leave
  // exactly six independently verified rows, then corrupt the last parity row to lose quorum.
  for (uint64_t lost : {0xc1U, 0x1c1U}) {
    stripes.image.bad_crc = lost;
    BlobPeers peers(Fault::Healthy, stripes.logical, {}, stripes.image);
    Callback done;
    Sdk sdk;
    auto handle = Open(sdk, peers, BlobOpenMode::ReadOnly);
    std::array<char, 36> buf;
    buf.fill('#');
    size_t actual = 99;
    assert(handle.PReadAsync(kPacket - 17, buf.data() + 1, 34, actual, done).ok());
    auto status = done.Wait();
    assert(done.calls == 1 && buf.front() == '#' && buf.back() == '#');
    assert(peers.Hits() > 0 && (peers.ReadSlots() & 1));
    if (lost == 0xc1) {
      assert(status.ok() && actual == 34 &&
             std::string_view(buf.data() + 1, actual) == stripes.logical.substr(kPacket - 17, 34));
      assert((peers.ReadSlots() & 0x100) && peers.ReadMapRequests() == 1);
    } else {
      assert(status.code == KYTESTORE_CRC_FAILED && actual == 0 && peers.ReadMapRequests() == 2);
      // An unrelated data column remains readable on the same handle after the failed decode.
      assert(handle.PRead(2 * kPacket + 7, buf.data() + 1, 34, actual).ok());
      assert(actual == 34 && std::string_view(buf.data() + 1, actual) == stripes.logical.substr(2 * kPacket + 7, 34));
    }
    assert(handle.Close().ok());
  }
}

static void AlignedErasureAppendReceipts() {
  StripeFixture stripes;
  const std::string_view data = stripes.logical;
  const auto stripe = kGeometry.stripe_size_bytes;
  for (const bool lose_parity : {false, true}) {
    std::atomic<bool> drop{false};
    BlobPeers peers(
        Fault::Healthy, stripes.logical, [&](size_t row) { return row != 8 || !drop; }, stripes.image);
    Sdk sdk;
    auto handle = Open(sdk, peers, BlobOpenMode::Append);
    BlobAppendResult result{11, 12};
    assert(handle.Append(data.substr(0, stripe - 1), result).code == KYTESTORE_INVALID_ARGUMENT);
    assert(result.offset == UINT64_MAX && !result.length);
    for (size_t row = 0; row < stripes.image.units.size(); ++row) assert(!peers.AppendCalls(row));
    assert(handle.Append(data.substr(0, stripe), result).ok() && !result.offset && result.length == stripe);

    // Both subsequent stripes share a single write per column at a nonzero disk offset.
    // Every peer checks the encoded bytes against the independent parity oracle before acknowledging.
    drop = lose_parity;
    const auto status = handle.Append(data.substr(stripe), result);
    if (lose_parity) {
      assert(status.code == KYTESTORE_OUTCOME_UNKNOWN && result.offset == UINT64_MAX && !result.length);
      const auto retry = handle.Append(data.substr(stripe), result);
      assert(retry.code == status.code && retry.cause_code == status.cause_code && result.offset == UINT64_MAX &&
             !result.length);
    } else {
      assert(status.ok() && result.offset == stripe && result.length == 2 * stripe);
    }
    assert(peers.Hits() == 2 * stripes.image.units.size());
    for (size_t row = 0; row < stripes.image.units.size(); ++row) assert(peers.AppendCalls(row) == 2);
  }
}

static void CheckRetiredWriterReads(BlobHandle& writer, const BlobPeers& peers) {
  // A retired writer still holds the old physical plan. Neither side of the cut may use it, even in a batch.
  const auto reads = peers.DiskReads();
  const auto maps = peers.ReadMapRequests();
  char prefix = '#', suffix = '#';
  size_t got = 99;
  assert(writer.PRead(6, &suffix, 1, got).code == KYTESTORE_CLOSED && !got);
  for (bool async : {false, true}) {
    BlobReadRange ranges[] = {{0, &prefix, 1, 99, {}}, {6, &suffix, 1, 99, {}}};
    if (async) {
      Callback done;
      assert(writer.MultiPReadAsync(ranges, 2, done).ok());
      assert(done.Wait().code == KYTESTORE_CLOSED && done.calls == 1);
    } else {
      assert(writer.MultiPRead(ranges, 2).code == KYTESTORE_CLOSED);
    }
    for (const auto& r : ranges) assert(r.status.code == KYTESTORE_CLOSED && !r.bytes_read);
    assert(prefix == '#' && suffix == '#' && peers.DiskReads() == reads && peers.ReadMapRequests() == maps);
  }
}

static void ConfirmedCutRetiresWriter() {
  const std::string payload(8192, 'm');
  BlobPeers peers(Fault::ResizeReplyLost, payload);
  peers.Recover();  // Return the first Truncate decision without dropping its reply.
  Sdk sdk;
  auto writer = Open(sdk, peers, BlobOpenMode::Append);
  BlobAppendResult range{};
  assert(writer.Append(payload, range).ok() && range.length == payload.size());
  assert(sdk.TruncateBlob(BlobPeers::kId, 5).ok());
  CheckRetiredWriterReads(writer, peers);
  assert(writer.Close().ok() && !peers.OperationChanged());
}

static void RetryMetadataReceipt() {
  const std::string payload(8192, 'm');
  for (const auto fault : {Fault::SyncReply, Fault::ResizeReplyLost}) {
    BlobPeers peers(fault, payload);
    Sdk sdk;
    auto writer = Open(sdk, peers, BlobOpenMode::Append);
    if (fault == Fault::SyncReply) {
      uint64_t end = UINT64_MAX;
      Callback lost;
      assert(writer.SyncBlobMetaAsync(end, lost).ok());
      assert(lost.Wait().code == KYTESTORE_OUTCOME_UNKNOWN && !end && peers.Hits());
      assert(!peers.AppendCalls(0) && !peers.AppendCalls(1));
      peers.Recover();
      end = UINT64_MAX;
      assert(writer.SyncBlobMeta(end).ok() && !end);
      BlobAppendResult range{};
      assert(writer.Append(payload, range).ok() && !range.offset && range.length == payload.size());
      assert(writer.Close().ok());
    } else {
      BlobAppendResult range{};
      assert(writer.Append(payload, range).ok() && range.length == payload.size());
      assert(sdk.TruncateBlob(BlobPeers::kId, 5).code == KYTESTORE_OUTCOME_UNKNOWN);
      CheckRetiredWriterReads(writer, peers);
      const auto transmissions = peers.Hits();
      assert(sdk.TruncateBlob(BlobPeers::kId, 4).code == KYTESTORE_BUSY && peers.Hits() == transmissions);
      assert(!writer.Append("stale", range).ok() && range.offset == UINT64_MAX && !range.length);
      assert(writer.Close().code == KYTESTORE_OUTCOME_UNKNOWN);
      peers.Recover();
      assert(writer.Close().ok());
    }
    assert(peers.AppendCalls(0) == 1 && peers.AppendCalls(1) == 1 && !peers.OperationChanged());
  }
}

static void LostCloseReceipt() {
  const std::string data(8192, 'c');
  for (bool retry_async : {false, true}) {
    BlobPeers peers(Fault::CloseReply, data);
    Sdk sdk;
    auto writer = Open(sdk, peers, BlobOpenMode::Append);
    BlobAppendResult range{};
    Callback append, publish, close, rejected;
    uint64_t end = UINT64_MAX;
    assert(writer.AppendAsync(data, range, append).ok());
    assert(writer.SyncBlobMetaAsync(end, publish).ok());
    assert(writer.CloseAsync(close).ok());
    assert(close.Wait().code == KYTESTORE_OUTCOME_UNKNOWN && peers.Hits() > 2);
    assert(append.Wait().ok() && !range.offset && range.length == data.size());
    assert(publish.Wait().ok() && end == data.size());
    assert(writer.SyncBlobMetaAsync(end, rejected).code == KYTESTORE_CLOSED && !end);
    assert(writer.AppendAsync("stale", range, rejected).code == KYTESTORE_CLOSED && !rejected.calls);
    peers.Recover();
    if (retry_async) {
      Callback retry;
      assert(writer.CloseAsync(retry).ok() && retry.Wait().ok());
    } else {
      assert(writer.Close().ok());
    }
    assert(writer.Close().ok());
    assert(peers.AppendCalls(0) == 1 && peers.AppendCalls(1) == 1 && !peers.OperationChanged());
  }
}

static void InstanceBudgetIsolation() {
  const std::string payload(8192, 'i');
  BlobPeers peers(Fault::Healthy, payload);
  Sdk small, other;
  const auto address = peers.CoordinatorAddress();
  SdkOptions options{address};
  options.max_memory_bytes = 256U << 10;
  assert(small.Initialize(options).ok());
  BlobHandle reader;
  assert(small.OpenBlob(BlobPeers::kId, BlobOpenMode::ReadOnly, reader).ok());
  const auto maps = peers.ReadMapRequests();
  // A rejected dispatch must neither deliver a callback nor transition the reader into closing.
  Callback rejected;
  uint64_t end = 88;
  assert(reader.CloseAsync(rejected).code == KYTESTORE_OUT_OF_MEMORY);
  assert(reader.SyncBlobMetaAsync(end, rejected).code == KYTESTORE_OUT_OF_MEMORY && !end && !rejected.calls);
  assert(reader.SyncBlobMeta(end).code == KYTESTORE_INVALID_ARGUMENT && !end);
  char buffer = '#';
  size_t count = 123;
  assert(reader.PRead(1, &buffer, 1, count).code == KYTESTORE_OUT_OF_MEMORY && !count && buffer == '#');
  BlobReadRange ranges[] = {{4, &buffer, 1}, {4096, nullptr, 0}};
  assert(reader.MultiPRead(ranges, 2).code == KYTESTORE_OUT_OF_MEMORY);
  assert(ranges[0].status.code == KYTESTORE_OUT_OF_MEMORY && !ranges[0].bytes_read && peers.ReadMapRequests() == maps);

  std::vector<BlobHandle> held;
  for (unsigned i = 0; i < 256; ++i) {
    BlobHandle next;
    const auto opened = small.OpenBlob(BlobPeers::kId, BlobOpenMode::ReadOnly, next);
    if (!opened.ok()) {
      assert(opened.code == KYTESTORE_OUT_OF_MEMORY);
      break;
    }
    held.push_back(std::move(next));
  }
  assert(!held.empty() && held.size() < 256);
  auto independent = Open(other, peers, BlobOpenMode::ReadOnly);
  assert(independent.PRead(1, &buffer, 1, count).ok() && count == 1 && buffer == payload[1]);
  held.clear();
  BlobHandle recovered;
  assert(small.OpenBlob(BlobPeers::kId, BlobOpenMode::ReadOnly, recovered).ok());
  assert(recovered.Close().ok() && independent.Close().ok() && reader.Close().ok());
}

static void ConditionalEof() {
  BlobPeers peers(Fault::Healthy, "abcd");
  Sdk sdk;
  auto reader = Open(sdk, peers, BlobOpenMode::ReadOnly);
  std::array<char, 2> data{'#', '#'};
  size_t count = 99;
  assert(reader.PRead(4, data.data(), 1, count).ok() && !count);
  assert(reader.PRead(5, data.data(), 1, count).code == KYTESTORE_OUT_OF_RANGE && !count);
  BlobReadRange past[] = {{4, &data[0], 1}, {5, &data[1], 1}};
  assert(reader.MultiPRead(past, 2).code == KYTESTORE_OUT_OF_RANGE);
  assert(past[0].status.code == KYTESTORE_OK && !past[0].bytes_read && past[1].status.code == KYTESTORE_OUT_OF_RANGE);
  assert(!peers.DiskReads() && data[0] == '#' && data[1] == '#');
  assert(peers.ReadMapRequests() == 4 && peers.ConditionalMapRequests() == 3);

  // A partial read and a batch containing even one readable byte still reload all routes.
  assert(reader.PRead(3, data.data(), 2, count).ok() && count == 1 && data[0] == 'd');
  BlobReadRange mixed[] = {{4, &data[0], 1}, {1, &data[1], 1}};
  assert(reader.MultiPRead(mixed, 2).ok() && !mixed[0].bytes_read && mixed[1].bytes_read == 1 && data[1] == 'b');
  assert(peers.ReadMapRequests() == 6 && peers.ConditionalMapRequests() == 3 && !peers.ForcedMapRequests());
  assert(reader.Close().ok());

  // A failed comparison cannot acknowledge EOF. The last verified map is still usable for its prefix.
  BlobPeers bad(Fault::BadMapRefresh, "abcd");
  Sdk other;
  auto stale = Open(other, bad, BlobOpenMode::ReadOnly);
  assert(stale.PRead(4, data.data(), 1, count).code == KYTESTORE_CORRUPTION && !count);
  assert(bad.ConditionalMapRequests() == 1 && !bad.DiskReads());
  assert(stale.PRead(0, data.data(), 1, count).ok() && count == 1 && data[0] == 'a');
  assert(stale.Close().ok());
}

static void ExhaustedReadRoutes() {
  const std::string image = "0123456789abcdef";
  for (auto fault : {Fault::AllReadCrc, Fault::CrcAndBusy}) {
    BlobPeers peers(fault, image);
    Sdk sdk;
    auto reader = Open(sdk, peers, BlobOpenMode::ReadOnly);
    std::array<char, 5> data{};
    size_t count = 91;
    Callback complete;
    auto before = peers.ReadMapRequests();
    assert(reader.PReadAsync(4, data.data(), data.size(), count, complete).ok());
    auto result = complete.Wait();
    assert(!count && complete.calls == 1 && peers.Hits() >= 2);
    assert(!peers.ConditionalMapRequests());
    assert(peers.ForcedMapRequests() == (fault == Fault::AllReadCrc ? 1U : 0U));
    if (fault == Fault::AllReadCrc) {
      assert(result.code == KYTESTORE_CRC_FAILED && peers.ReadMapRequests() == before + 1);
    } else {
      assert(result.code == KYTESTORE_UNAVAILABLE && result.cause_code == KYTESTORE_BUSY &&
             peers.ReadMapRequests() == before);
    }
    assert(reader.Close().ok());
    peers.Recover();
    Sdk next;
    auto clean = Open(next, peers, BlobOpenMode::ReadOnly);
    assert(clean.PRead(4, data.data(), data.size(), count).ok() && count == data.size());
    assert(std::string_view(data.data(), count) == std::string_view(image).substr(4, count));
    assert(clean.Close().ok());
  }
}

static void ReplicaReadPair(kytestore_status_t first, kytestore_status_t alternate, Fault fault = Fault::Healthy) {
  const std::string image = "0123456789abcdef";
  const auto temporary = first == KYTESTORE_CRC_FAILED ? alternate : first;
  // Fresh SDKs keep a previous range failure or disk cooldown from changing the order under test.
  for (bool scatter : {false, true}) {
    for (bool async : {false, true}) {
      BlobPeers peers(fault, image);
      peers.SetReplicaReplies(4, first, alternate);
      Sdk sdk;
      auto reader = Open(sdk, peers, BlobOpenMode::ReadOnly);
      const auto before = peers.ReadMapRequests();
      Callback done;
      char data[3]{}, sibling[2]{};
      BlobReadRange ranges[] = {{4, data, sizeof(data)}, {12, sibling, sizeof(sibling)}};
      size_t count = 99;
      Status result;
      if (scatter)
        result = async ? reader.MultiPReadAsync(ranges, 2, done) : reader.MultiPRead(ranges, 2);
      else
        result =
            async ? reader.PReadAsync(4, data, sizeof(data), count, done) : reader.PRead(4, data, sizeof(data), count);
      if (async) {
        assert(result.ok());
        result = done.Wait();
        assert(done.calls == 1);
      }
      if (scatter) {
        assert(ranges[0].status.code == result.code && ranges[0].status.cause_code == result.cause_code);
        count = ranges[0].bytes_read;
        assert(ranges[1].status.code == KYTESTORE_OK && ranges[1].status.cause_code == KYTESTORE_OK);
        assert(ranges[1].bytes_read == sizeof(sibling) && std::string_view(sibling, sizeof(sibling)) == "cd");
      }
      assert(peers.ReadSlots() == 3);
      if (alternate == KYTESTORE_OK) {
        assert(result.ok() && count == sizeof(data) && std::string_view(data, sizeof(data)) == "456");
        assert(peers.ReadMapRequests() == before);
      } else {
        assert(result.code == KYTESTORE_UNAVAILABLE && result.cause_code == temporary && count == 0);
        // Admission pressure needs no lookup. A stalled route may refresh once, even for a scatter read.
        assert(peers.ReadMapRequests() == before + (temporary != KYTESTORE_BUSY));
      }
      assert(reader.Close().ok());
    }
  }
}

static void ReplicaBindingFailures() {
  const std::string image = "abcdefgh";
  for (bool scatter : {false, true}) {
    for (auto fault : {Fault::MissingDiskRoute, Fault::MultiReadNewMap}) {
      BlobPeers peers(fault, image);
      const bool replaced = fault == Fault::MultiReadNewMap;
      peers.SetReplicaReplies(0, KYTESTORE_CRC_FAILED, replaced ? KYTESTORE_IO_TIMEOUT : KYTESTORE_CRC_FAILED);
      Sdk sdk;
      auto reader = Open(sdk, peers, BlobOpenMode::ReadOnly);
      const auto before = peers.ReadMapRequests();
      char byte = 0;
      size_t count = 1;
      const uint64_t start = replaced ? KYTESTORE_BLOB_MAX_CAPACITY_BYTES : 0;
      BlobReadRange range{start, &byte, 1};
      const auto s = scatter ? reader.MultiPRead(&range, 1) : reader.PRead(start, &byte, 1, count);
      if (scatter) count = range.bytes_read;
      assert(peers.ReadMapRequests() == before + 1);
      if (replaced) {
        // The new UIDs on both disks are independent of the old CRC error and timeout.
        assert(s.ok() && count == 1 && byte == (image[0] ^ 0x55));
      } else {
        // The missing Coordinator entry says nothing about the bytes on the first disk.
        assert(peers.Hits() && peers.ReadSlots() == 2 && !count);
        assert(s.code == KYTESTORE_UNAVAILABLE && s.cause_code == KYTESTORE_UNAVAILABLE);
      }
      assert(reader.Close().ok());
    }
  }
}

static void DiskFaultIsolation() {
  const std::string bytes(8192, 'd');
  {
    blob_peer::DiskContract peers(Fault::DiskRetryStorm, bytes);
    const auto address = peers.CoordinatorAddress();
    Sdk sdk;
    SdkOptions options{address, 2000, 500, peers.CooldownMs()};
    assert(sdk.Initialize(options).ok());
    peers.DiskRetryStorm(sdk);
  }
  blob_peer::DiskContract slow(Fault::SlowDisk, bytes);
  slow.SlowDiskTrial(slow.CoordinatorAddress(), 4, 2);
  slow.SlowDiskTrial(slow.CoordinatorAddress(), 2);
  slow.SlowDiskTrial(slow.CoordinatorAddress(), 1);
}
static void StartupIssuersAndCreateReplay() {
  const BlobCreateOptions spec{65536, ReplicaType::Replica, "create-replay", {}, 2};
  for (const auto fault : {Fault::Healthy, Fault::CreateReply, Fault::CreateBeforeCommit, Fault::NameCollision,
                           Fault::CreateAndReceiptUnavailable, Fault::IssuerReplyLost, Fault::UnknownCreateCommit}) {
    BlobPeers peers(fault, "data");
    const auto address = peers.CoordinatorAddress();
    Sdk sdk, peer;
    SdkOptions options{address, 1500};
    assert(sdk.Initialize(options).ok() && peers.Issuers() == (fault == Fault::IssuerReplyLost ? 2 : 1));
    BlobId id;
    const auto result = sdk.CreateBlob(spec, id);
    if (fault == Fault::CreateAndReceiptUnavailable) {
      assert(result.code == KYTESTORE_OUTCOME_UNKNOWN && !id.low && peers.ReceiptQueries() &&
             peers.CreateAttempts() == 1);
      continue;
    }
    if (fault == Fault::NameCollision) {
      assert(result.code == KYTESTORE_ALREADY_EXISTS && !id.low && peers.ReceiptQueries() == 1);
      continue;
    }
    assert(result.ok() && id.high == BlobPeers::kId.high && id.low == BlobPeers::kId.low);
    const auto ids = peers.CatalogIds();
    assert(ids.front().high == peers.Issuers() && ids.front().low == 1);
    if (fault == Fault::CreateBeforeCommit) {
      assert(ids.size() == 2 && ids.front() == ids.back() && peers.ReceiptQueries() == 1);
    } else if (fault == Fault::CreateReply || fault == Fault::UnknownCreateCommit) {
      assert(ids.size() == 1 && peers.ReceiptQueries() == 1);
    } else {
      assert(ids.size() == 1 && peers.ReceiptQueries() == 0);
    }
    if (fault != Fault::Healthy) continue;
    assert(peer.Initialize(options).ok() && peers.Issuers() == 2);
    assert(peer.CreateBlob(spec, id).ok());
    std::vector<std::thread> workers;
    for (unsigned i = 0; i < 8; ++i)
      workers.emplace_back([&] {
        BlobId other;
        assert(sdk.CreateBlob(spec, other).ok());
      });
    for (auto& worker : workers) worker.join();
    const auto observations = peers.CatalogIds();
    assert(observations.size() == 10 && observations[1].high == 2 && observations[1].low == 1);
    std::array<bool, 10> seen{};
    for (size_t i = 2; i < observations.size(); ++i) {
      auto [issuer, sequence] = observations[i];
      assert(issuer == 1 && sequence >= 2 && sequence <= 9 && !seen[sequence]);
      seen[sequence] = true;
    }
    assert(peers.ReceiptQueries() == 0 && peers.Issuers() == 2);
  }
}
static void CatalogIdentity() {
  const std::string bytes(4096, 'k');
  for (const uint16_t ns : {uint16_t{KYTESTORE_DEFAULT_NAMESPACE_ID}, uint16_t{42}}) {
    BlobPeers peers(Fault::Healthy, bytes, {}, {}, {}, ns);
    Sdk sdk;
    const auto coordinators = peers.CoordinatorAddress();
    assert(sdk.Initialize({coordinators}).ok());
    const auto startup = peers.MetaRequests();
    assert(startup == 1 && peers.Issuers() == 1 && peers.CoordinatorRequests() == 1);
    BlobId id{};
    assert(sdk.LookupBlobId("seeded", id, ns).code == KYTESTORE_NOT_FOUND && !id.low);
    assert(sdk.CreateBlob({65536, ReplicaType::Replica, "seeded", {}, 2, 0, ns}, id).ok());
    const auto created = id;
    assert(id.high == BlobPeers::kId.high && kytestore_blob_namespace_id(id) == ns);
    assert(sdk.LookupBlobId("seeded", id, ns).ok() && id.low == created.low);
    assert(sdk.LookupBlobId("seeded", id, 8).code == KYTESTORE_NAMESPACE_NOT_FOUND && !id.low);
    assert(peers.MetaRequests() == startup + 4 && peers.CoordinatorRequests() == 1);
    BlobHandle reader;
    assert(sdk.OpenBlob(created, BlobOpenMode::ReadOnly, reader).ok());
    assert(peers.MetaRequests() == startup + 5 && peers.ReadMapRequests() == 1);
    char byte{};
    size_t got = 0;
    for (size_t i = 0; i < 64; ++i) assert(reader.PRead(i, &byte, 1, got).ok() && got == 1 && byte == 'k');
    assert(peers.MetaRequests() == startup + 5 && peers.CoordinatorRequests() == 1);
    assert(reader.Close().ok());
  }
}
static void MixedNamespacePage() {
  constexpr uint16_t tenant = 42;
  BlobPeers peers(Fault::NamePage, {}, {}, {}, {}, tenant);
  Sdk sdk;
  const auto coordinators = peers.CoordinatorAddress();
  assert(sdk.Initialize({coordinators}).ok());
  BlobListPage page{{{"stale", BlobPeers::kId}}, true};
  assert(sdk.ListBlobs({}, {}, 2, page, tenant).code == KYTESTORE_PROTOCOL_ERROR);
  assert(page.entries.empty() && !page.has_more && peers.Hits() == 1);

  const auto caller = std::this_thread::get_id();
  for (const auto expected :
       {KYTESTORE_PROTOCOL_ERROR, KYTESTORE_CANCELLED, KYTESTORE_OUT_OF_MEMORY, KYTESTORE_INTERNAL}) {
    unsigned checks = 0;
    UnlinkOptions options;
    options.page_size = 2;
    options.after_name = "a/0";
    options.check_page = [&]() -> Status {
      assert(std::this_thread::get_id() == caller);
      ++checks;
      if (expected == KYTESTORE_OUT_OF_MEMORY) throw std::bad_alloc{};
      if (expected == KYTESTORE_INTERNAL) throw std::runtime_error("lease check failed");
      return {KYTESTORE_CANCELLED, "lease expired", KYTESTORE_DEADLINE_EXCEEDED};
    };
    UnlinkResult result{1, 2, 3, "stale", false};
    const auto status = sdk.UnlinkBlobsByPrefix(tenant, "a/", options, result);
    assert(status.code == expected);
    if (expected == KYTESTORE_CANCELLED) assert(status.cause_code == KYTESTORE_DEADLINE_EXCEEDED);
    assert(checks == (expected != KYTESTORE_PROTOCOL_ERROR) && !peers.RemovalCalls());
    assert(!result.unlinked && !result.missing && !result.failed && result.has_more && result.next_after == "a/0");
    peers.Recover();
  }
  assert(sdk.ListBlobs({}, {}, 2, page, tenant).ok());
  assert(page.entries.size() == 1 && page.entries[0].name == "a/1" &&
         kytestore_blob_namespace_id(page.entries[0].id) == tenant && !page.has_more);
}

static void PrefixUnlinkDeadline() {
  constexpr uint16_t tenant = 42;
  BlobPeers peers(Fault::NamePage, {}, {}, {}, {}, tenant);
  peers.Recover();
  Sdk sdk;
  const auto coordinators = peers.CoordinatorAddress();
  constexpr uint32_t timeout_ms = 250;
  assert(sdk.Initialize({coordinators, timeout_ms}).ok());
  UnlinkOptions options;
  options.page_size = 2;
  bool admitted = false;
  options.check_page = [&]() -> Status {
    admitted = true;
    std::this_thread::sleep_for(std::chrono::milliseconds(timeout_ms + 1));
    return {};
  };
  UnlinkResult result;
  assert(sdk.UnlinkBlobsByPrefix(tenant, "a/", options, result).code == KYTESTORE_DEADLINE_EXCEEDED);
  assert(admitted && !peers.RemovalCalls() && result.has_more && result.next_after.empty());
  assert(!result.failed && !result.unlinked && !result.missing);
}

static void PrefixUnlinkRace() {
  constexpr uint16_t tenant = 42;
  BlobPeers peers(Fault::UnlinkRace, {}, {}, {}, {}, tenant);
  Sdk sdk;
  const auto coordinators = peers.CoordinatorAddress();
  assert(sdk.Initialize({coordinators}).ok());
  UnlinkOptions options;
  options.page_size = 4;
  options.concurrency = 2;
  UnlinkResult result;
  // The first two aliases disappear. A new Blob takes the third name. The fourth unlink still completes.
  const auto before = peers.MetaRequests();
  assert(sdk.UnlinkBlobsByPrefix(tenant, "batch/", options, result).code == KYTESTORE_CONFLICT);
  assert(result.unlinked == 1 && result.missing == 2 && result.failed == 1);
  assert(result.has_more && result.next_after == "batch/b");
  assert(peers.RemovalCalls() == 4 && peers.Hits() == 3 && !peers.OperationChanged());
  assert(peers.MetaRequests() == before + 8);  // One list, four unlinks, three lookups. No second page.

  // Explicitly resume with a new snapshot and let the cursor borrow the output object.
  peers.Recover();
  options.after_name = result.next_after;
  assert(sdk.UnlinkBlobsByPrefix(tenant, "batch/", options, result).ok());
  assert(result.unlinked == 2 && !result.missing && !result.failed && !result.has_more && result.next_after.empty());
  assert(peers.RemovalCalls() == 6 && peers.Hits() == 3 && !peers.OperationChanged());
}
// Include the lease timer and a deferred Close in the thread census. A
// callback on a single-core SDK can be the last owner of its own event loop.
static unsigned WorkerCount() {
  unsigned count = 0;
  for (auto& task : std::filesystem::directory_iterator("/proc/self/task")) {
    std::string name;
    if (std::ifstream(task.path() / "comm") >> name && (name == "kyte-blob-io" || name == "kyte-control")) ++count;
  }
  return count;
}
static void ExpectWorkers(unsigned expected) {
  const auto end = std::chrono::steady_clock::now() + 5s;
  while (WorkerCount() != expected) {
    assert(std::chrono::steady_clock::now() < end);
    std::this_thread::sleep_for(1ms);
  }
}
static void DeferredDestruction() {
  const unsigned baseline = WorkerCount();
  BlobPeers peers(Fault::Healthy, "value");
  const auto address = peers.CoordinatorAddress();
  std::promise<void> entered, release;
  auto gate = release.get_future();
  peers.SetReadHook([&](uint64_t) {
    entered.set_value();
    assert(gate.wait_for(8s) == std::future_status::ready);
  });
  Callback read, closed;
  char byte;
  size_t count = 0;
  {
    Sdk sdk;
    SdkOptions opts{address};
    opts.cpu_budget = 1;
    opts.read_timeout_ms = 10000;
    opts.read_source_timeout_ms = 9000;
    assert(sdk.Initialize(opts).ok());
    BlobHandle handle;
    assert(sdk.OpenBlob(BlobPeers::kId, BlobOpenMode::ReadOnly, handle).ok());
    assert(handle.PReadAsync(0, &byte, 1, count, read).ok());
    assert(entered.get_future().wait_for(5s) == std::future_status::ready);
    assert(handle.CloseAsync(closed).ok());
  }
  // Only the job on the retiring worker owns the SDK now.
  ExpectWorkers(baseline + 1);
  assert(!closed.calls);
  release.set_value();
  assert(read.Wait().ok() && count == 1 && byte == 'v');
  assert(closed.Wait().ok());
  ExpectWorkers(baseline);
}

static void BudgetedSessions() {
  const unsigned baseline = WorkerCount();
  BlobPeers readers(Fault::Healthy, std::string(4096, 'r'));
  const auto address = readers.CoordinatorAddress();
  {
    Sdk sdk;
    SdkOptions options{address};
    options.cpu_budget = 4;
    assert(sdk.Initialize(options).ok());
    ExpectWorkers(baseline);
    BlobHandle reader;
    assert(sdk.OpenBlob(BlobPeers::kId, BlobOpenMode::ReadOnly, reader).ok());
    char value;
    size_t count;
    assert(reader.PRead(0, &value, 1, count).ok() && count == 1 && value == 'r');
    ExpectWorkers(baseline + 4);
    for (unsigned budget : {1u, 2u, 5u}) {
      const std::string payload(4096, 'w');
      BlobPeers writers(Fault::CloseReply, payload);
      writers.Recover();  // This fixture acknowledges a close with a complete published tail.
      const auto other = writers.CoordinatorAddress();
      Callback closed;
      {
        Sdk independent;
        SdkOptions opts{other};
        opts.cpu_budget = budget;
        assert(independent.Initialize(opts).ok());
        BlobHandle writer;
        assert(independent.OpenBlob(BlobPeers::kId, BlobOpenMode::Append, writer).ok());
        ExpectWorkers(baseline + 4 + budget);
        std::string metrics;
        assert(independent.GetMetricsText(metrics).ok());
        assert(metrics.find("kytestore_sdk_blob_worker_threads " + std::to_string(budget) + "\n") != metrics.npos);
        assert(metrics.find("kytestore_sdk_blob_control_threads " + std::to_string(budget > 1) + "\n") != metrics.npos);
        BlobAppendResult written{};
        uint64_t end = 0;
        assert(writer.Append(payload, written).ok());
        assert(writer.SyncBlobMeta(end).ok() && end == payload.size());
        assert(writer.CloseAsync(closed).ok());
      }
      assert(closed.Wait().ok());
      ExpectWorkers(baseline + 4);
      assert(reader.PRead(1, &value, 1, count).ok() && value == 'r');
    }
    assert(reader.Close().ok());
  }
  ExpectWorkers(baseline);
}

int Entry(int, char**) {
  DeferredDestruction();
  BudgetedSessions();
  StartupIssuersAndCreateReplay();
  CatalogIdentity();
  MixedNamespacePage();
  PrefixUnlinkDeadline();
  PrefixUnlinkRace();
  LostReceiptCancelsQueuedAppends();
  ExplicitRejectionAndPartialSuccess();
  SparseReadWindow();
  SparseChunkRead();
  SparseReplicaFailover();
  SparseLateReply();
  SingleReplicaReadBudget(false);
  SingleReplicaReadBudget(true);
  ScatterReadAcrossMapRefresh();
  RefreshDuringRead();
  ErasureReadAtAndBelowQuorum();
  AlignedErasureAppendReceipts();
  ConfirmedCutRetiresWriter();
  RetryMetadataReceipt();
  LostCloseReceipt();
  InstanceBudgetIsolation();
  SharedDiskWorkers();
  IdleReadHandle();
  ConcurrentReads(BlobOpenMode::ReadOnly, false);
  ConcurrentReads(BlobOpenMode::ReadOnlyOrdered, false);
  ConcurrentReads(BlobOpenMode::ReadOnly, true);
  ConditionalEof();
  ExhaustedReadRoutes();
  for (const auto temporary : {KYTESTORE_BUSY, KYTESTORE_IO_TIMEOUT, KYTESTORE_CONFLICT}) {
    ReplicaReadPair(KYTESTORE_CRC_FAILED, temporary);
    ReplicaReadPair(temporary, KYTESTORE_CRC_FAILED);
  }
  ReplicaReadPair(KYTESTORE_CRC_FAILED, KYTESTORE_OK);
  ReplicaReadPair(KYTESTORE_BUSY, KYTESTORE_OK);
  ReplicaReadPair(KYTESTORE_CRC_FAILED, KYTESTORE_IO_TIMEOUT, Fault::BadMapRefresh);
  ReplicaBindingFailures();
  DiskFaultIsolation();
  for (auto fault : {Fault::PendingRemoval, Fault::NamePage}) {
    BlobPeers peers(fault, "payload");
    Sdk sdk;
    const auto address = peers.CoordinatorAddress();
    SdkOptions options{address, 300};
    assert(sdk.Initialize(options).ok());
    if (fault == Fault::PendingRemoval)
      blob_peer::PendingNamespaceDecisions(sdk, peers, BlobPeers::kId);
    else
      blob_peer::ExclusiveNameCursor(sdk, BlobPeers::kId);
    assert(peers.Hits() && !peers.OperationChanged());
  }
  return 0;
}
}  // namespace kytestore::tests::blob_io_fault
