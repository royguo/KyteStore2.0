#include <algorithm>
#include <array>
#include <cassert>
#include <chrono>
#include <cstdlib>
#include <iostream>
#include <thread>
#include <type_traits>
#include <vector>

#include "kytestore/chunk_sdk.h"
namespace kytestore::tests::sdk {
static_assert(!std::is_invocable_v<decltype(&ChunkSdk::AppendChunk), ChunkSdk&, uint64_t, std::string_view>);
inline constexpr size_t kPagePayload = 4082;

void Check(const kytestore::Status& result) {
  if (!result.ok()) {
    std::cerr << result.code << ": " << result.message << '\n';
    std::abort();
  }
}
// Load tests must honor definite, pre-execution backpressure; never replay an
// ambiguous mutation or storage error. Assertions below still check exact codes.
template <class Function>
void Accepted(Function fn) {
  const auto end = std::chrono::steady_clock::now() + std::chrono::seconds(12);
  for (;;) {
    auto result = fn();
    if (result.code != KYTESTORE_BUSY || std::chrono::steady_clock::now() >= end) {
      Check(result);
      return;
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(2));
  }
}
uint64_t ObservedUid(ChunkSdk& sdk, uint64_t id) {
  ChunkInfo info;
  Accepted([&] { return sdk.GetChunkInfo(id, info); });
  return info.unique_id;
}
// A logical Delete is acknowledged before the periodic reclaimer releases the old ID. Observe that
// specific incarnation until removal, then issue exactly one Create in this single-writer fixture.
static void AwaitReclaim(ChunkSdk& sdk, uint64_t id, uint64_t uid) {
  const auto end = std::chrono::steady_clock::now() + std::chrono::seconds(60);
  for (;;) {
    ChunkInfo current{};
    const auto s = sdk.GetChunkInfo(id, current);
    if (s.code == KYTESTORE_NOT_FOUND) return;
    if (s.code != KYTESTORE_BUSY) {
      Check(s);
      assert(current.unique_id == uid && current.phase == KYTESTORE_PHASE_LOGICAL_DELETED);
    }
    if (std::chrono::steady_clock::now() >= end) {
      std::cerr << "physical reclamation timed out for chunk=" << id << " unique_id=" << uid << '\n';
      std::abort();
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
  }
}
std::string CData() {
  std::string data(2 * kPagePayload + 123, '\0');
  for (size_t i = 0; i < data.size(); ++i) data[i] = static_cast<char>(i * 17 % 251);
  data.replace(kPagePayload, kPagePayload, kPagePayload, '\0');
  return data;
}
std::string SdkData() {
  std::string data(3 * kPagePayload + 17, '\0');
  for (size_t i = 0; i < data.size(); ++i) data[i] = static_cast<char>(i * 31 % 251);
  return data;
}
void AppendReceipt(kytestore::ChunkSdk& sdk, bool reopen) {
  constexpr uint64_t id = 594;
  std::string data;
  if (!reopen) {
    auto absent = sdk.AppendChunk(id, 1, 0, "x");
    assert(absent.code == KYTESTORE_NOT_FOUND && absent.info.server_replied && absent.info.node_id[0] &&
           absent.info.disk_id[0] && !absent.info.unique_id && absent.info.observed_eof == UINT64_MAX);
    Check(sdk.CreateChunk(id, {8192, false}));
    Check(sdk.AppendChunk(id, ObservedUid(sdk, id), 0, "old"));
    Check(sdk.ReadChunk(id, 0, 3, data));
    assert(data == "old");
    auto old = sdk.AppendChunk(id, ObservedUid(sdk, id), 1, "x");
    assert(old.code == KYTESTORE_OFFSET_MISMATCH);
    kytestore::ChunkAppendTask delayed(id, old.info.unique_id, old.info.observed_eof);
    Check(sdk.DeleteChunk(id, old.info.unique_id));
    AwaitReclaim(sdk, id, old.info.unique_id);
    Check(sdk.CreateChunk(id, {8192, false}));
    assert(sdk.DeleteChunk(id, old.info.unique_id).code == KYTESTORE_CONFLICT);
    assert(sdk.DeleteChunk(id, 0).code == KYTESTORE_INVALID_ARGUMENT);
    assert(sdk.TrimChunk(id, 0, 0, kPagePayload).code == KYTESTORE_INVALID_ARGUMENT);
    auto a = sdk.AppendChunk(id, ObservedUid(sdk, id), 0, "abc");
    Check(a);
    Check(sdk.ReadChunk(id, 0, 3, data));
    assert(data == "abc");
    if (const char* node = std::getenv("KYTE_TEST_RECEIPT_NODE")) assert(std::string_view(a.info.node_id) == node);
    if (const char* disk = std::getenv("KYTE_TEST_RECEIPT_DISK")) assert(std::string_view(a.info.disk_id) == disk);
    assert(a.info.unique_id != old.info.unique_id && a.info.observed_eof == old.info.observed_eof &&
           sdk.MarkChunkReadOnly(old).code == KYTESTORE_CONFLICT);
    assert(a.info.server_replied && a.info.node_id[0] && std::string_view(a.info.disk_id).size() == 32 &&
           a.info.request_tag && a.info.unique_id && a.info.observed_eof == 3 && a.info.assigned_offset == 0);
    // Both instances have the same EOF. Only the cached UID distinguishes the delayed write.
    const auto stale = delayed.Write(sdk, "d");
    assert(stale.code == KYTESTORE_CONFLICT && stale.info.server_replied && stale.info.chunk_id == id &&
           stale.info.unique_id == a.info.unique_id && stale.info.expect_offset == 3 && stale.info.observed_eof == 3 &&
           stale.info.assigned_offset == UINT64_MAX && std::string_view(stale.info.node_id) == a.info.node_id &&
           std::string_view(stale.info.disk_id) == a.info.disk_id && delayed.NeedsDecision() &&
           delayed.ExpectOffset() == 3);
    const auto held = delayed.Write(sdk, "d");
    assert(held.code == KYTESTORE_CONFLICT && !held.info.server_replied);
    kytestore::ChunkInfo refreshed;
    Check(sdk.GetChunkInfo(id, refreshed));
    assert(refreshed.state == KYTESTORE_CHUNK_WRITABLE && refreshed.unique_id == stale.info.unique_id &&
           refreshed.observed_size == 3);
    auto mismatch = sdk.AppendChunk(id, ObservedUid(sdk, id), 1, "x");
    assert(mismatch.code == KYTESTORE_OFFSET_MISMATCH && mismatch.info.chunk_id == id &&
           mismatch.info.expect_offset == 1 && mismatch.info.request_length == 1 &&
           mismatch.info.rpc_expect_offset == 1 && mismatch.info.rpc_length == 1 && mismatch.info.observed_eof == 3 &&
           mismatch.info.assigned_offset == UINT64_MAX && mismatch.info.unique_id == a.info.unique_id &&
           std::string_view(mismatch.info.disk_id) == a.info.disk_id);
    kytestore::ChunkAppendTask task(id, refreshed.unique_id, 1);
    assert(task.Write(sdk, "d").code == KYTESTORE_OFFSET_MISMATCH && task.NeedsDecision() && task.ExpectOffset() == 1);
    assert(task.Write(sdk, "d").code == KYTESTORE_CONFLICT);
    task.ResumeAt(refreshed.observed_size);
    Check(task.Write(sdk, "d"));
    assert(task.ExpectOffset() == 4);
    assert(sdk.MarkChunkReadOnly(mismatch).code == KYTESTORE_CONFLICT);
    mismatch = sdk.AppendChunk(id, ObservedUid(sdk, id), 3, "x");
    Check(sdk.MarkChunkReadOnly(mismatch));
    Check(sdk.MarkChunkReadOnly(mismatch));
    auto rejected = sdk.AppendChunk(id, ObservedUid(sdk, id), UINT64_MAX, "x");
    assert(rejected.code == KYTESTORE_OFFSET_OVERFLOW && !rejected.info.server_replied && !rejected.info.node_id[0] &&
           rejected.info.observed_eof == UINT64_MAX);
  }
  kytestore::ChunkInfo info;
  Check(sdk.GetChunkInfo(id, info));
  assert(info.state == KYTESTORE_CHUNK_BROKEN_READONLY);
  Check(sdk.ReadChunk(id, 0, 4, data));
  assert(data == "abcd");
  auto stopped = sdk.AppendChunk(id, ObservedUid(sdk, id), 4, "e");
  assert(stopped.code == KYTESTORE_CHUNK_BROKEN && stopped.info.server_replied && stopped.info.observed_eof == 4);
}
void AppendCapacity(kytestore::ChunkSdk& sdk, bool reopen) {
  const std::string expected = std::string(95, 'a') + std::string(20, 'b');
  for (const bool reserve : {false, true}) {
    const uint64_t id = 510 + reserve;
    if (!reopen) {
      Check(sdk.CreateChunk(id, {100, reserve}));
      kytestore::ChunkAppendTask task(id, ObservedUid(sdk, id), 0);
      Check(task.Write(sdk, std::string_view(expected).substr(0, 95)));
      assert(task.ExpectOffset() == 95);
      Check(task.Write(sdk, std::string_view(expected).substr(95)));
      assert(task.ExpectOffset() == 115);
    }
    kytestore::ChunkInfo info;
    Check(sdk.GetChunkInfo(id, info));
    assert(info.capacity == 100 && info.observed_size == 115 && info.preallocate == reserve);
    assert(info.state == KYTESTORE_CHUNK_WRITABLE);
    std::string data;
    Check(sdk.ReadChunk(id, 0, 115, data));
    assert(data == expected);
    assert(sdk.AppendChunk(id, ObservedUid(sdk, id), 115, "x").code == KYTESTORE_CHUNK_CAPACITY_EXCEEDED);
    if (reopen) {
      Check(sdk.SealChunk(id, {115, 1, 123, info.unique_id}));
      Check(sdk.DeleteChunk(id, info.unique_id));
    }
  }
}
void ManagedDiscard(ChunkSdk& disk, bool reopened) {
  constexpr uint64_t id = 597;
  constexpr size_t n = (1U << 20) / 4096, bytes = (4 * n + 1) * kPagePayload;
  const kytestore_page_range_t batch[] = {{n - 1, n}, {3 * n - 1, n}};
  if (!reopened) Check(disk.CreateChunk(id, {bytes, false}));
  const auto uid = ObservedUid(disk, id);
  std::string output;
  if (!reopened) {
    const std::string payload(bytes, 'm');
    Check(disk.AppendChunk(id, uid, 0, payload));
    assert(disk.TrimClusters(id, uid, batch).code == KYTESTORE_CONFLICT);
    Check(disk.SealChunk(id, {bytes, 1, 833, uid}));
    assert(disk.TrimClusters(id, uid + 1, batch).code == KYTESTORE_CONFLICT);
    const kytestore_page_range_t partial[] = {{n - 1, n}, {3 * n - 1, n - 1}};
    assert(disk.TrimClusters(id, uid, partial).code == KYTESTORE_INVALID_ARGUMENT);
    const kytestore_page_range_t overlap[] = {{n - 1, n}, {n - 1, n}};
    assert(disk.TrimClusters(id, uid, overlap).code == KYTESTORE_OUT_OF_RANGE);
    // Reject the entire request before punching even the first, otherwise valid run.
    Check(disk.ReadChunk(id, 0, bytes, output));
    assert(output == payload);
  }
  auto verify = [&] {
    for (size_t i : {size_t(0), n - 2, 2 * n - 1, 3 * n - 2, 4 * n - 1, 4 * n}) {
      Check(disk.ReadChunk(id, i * kPagePayload, kPagePayload, output));
      assert(output == std::string(kPagePayload, 'm'));
    }
    ChunkInfo info;
    Check(disk.GetChunkInfo(id, info));
    assert(info.observed_size == bytes && info.health == KYTESTORE_HEALTH_HEALTHY);
  };
  if (reopened) verify();
  Check(disk.TrimClusters(id, uid, batch));
  Check(disk.TrimClusters(id, uid, batch));
  verify();
  if (reopened) Check(disk.DeleteChunk(id, uid));
}
void FrozenLifecycle(ChunkSdk& sdk, ChunkSdkOptions options, bool reopened) {
  constexpr uint64_t id = 596;
  constexpr ChunkFreezeToken token{11, 73};
  const std::string bytes = "a committed prefix and a tail";
  if (!reopened) Check(sdk.CreateChunk(id, {4096, false}));
  const auto uid = ObservedUid(sdk, id);
  const auto append =
      sdk.AppendChunk(id, uid, reopened ? bytes.size() : 0, reopened ? std::string_view{} : std::string_view(bytes));
  if (reopened)
    assert(append.code == KYTESTORE_CHUNK_FROZEN);
  else
    Check(append);
  assert(append.info.server_replied);
  ChunkInfo info;
  assert(sdk.FreezeChunk(id, uid, token, info).code == KYTESTORE_INVALID_ARGUMENT);
  options.target = {append.info.node_id, append.info.disk_id};
  ChunkSdk recovery;
  Check(recovery.Open(options));
  ManagedDiscard(recovery, reopened);
  assert(recovery.FreezeChunk(id, uid, {11, 0}, info).code == KYTESTORE_INVALID_ARGUMENT);
  Check(recovery.FreezeChunk(id, uid, token, info));
  assert(info.phase == KYTESTORE_PHASE_FROZEN && info.state == KYTESTORE_CHUNK_FROZEN_STATE &&
         info.health == KYTESTORE_HEALTH_HEALTHY && info.unique_id == uid && !info.seal_revision &&
         info.observed_size == bytes.size() && info.readable_end == bytes.size() &&
         info.writer_epoch == token.writer_epoch && info.freeze_operation_id == token.freeze_operation_id);
  const auto sn = info.lifecycle_chunk_journal_sn;
  Check(recovery.FreezeChunk(id, uid, token, info));
  assert(sn && info.lifecycle_chunk_journal_sn == sn);
  assert(recovery.FreezeChunk(id, uid, {12, 73}, info).code == KYTESTORE_CONFLICT);
  assert(recovery.FreezeChunk(id, uid + 1, token, info).code == KYTESTORE_CONFLICT);
  assert(sdk.AppendChunk(id, uid, bytes.size(), "late").code == KYTESTORE_CHUNK_FROZEN);
  std::string data;
  Check(sdk.ReadChunk(id, 0, bytes.size(), data));
  assert(data == bytes);
  if (!reopened) return;
  const ChunkSealOptions final{7, 4, 931, uid, token};
  assert(recovery.SealChunk(id, {7, 4, 931, uid}).code == KYTESTORE_CONFLICT);
  assert(recovery.SealChunk(id, {7, 4, 931, uid, {11, 74}}).code == KYTESTORE_CONFLICT);
  Check(recovery.SealChunk(id, final));
  Check(recovery.SealChunk(id, final));
  assert(recovery.SealChunk(id, {6, 5, 932, uid, token}).code == KYTESTORE_CONFLICT);
  assert(recovery.FreezeChunk(id, uid, token, info).code == KYTESTORE_CHUNK_SEALED);
  Check(recovery.GetChunkInfo(id, info));
  assert(info.phase == KYTESTORE_PHASE_SEALED && info.observed_size == 7 && info.writer_epoch == 11 &&
         info.freeze_operation_id == 73);
  Check(sdk.ReadChunk(id, 0, 7, data));
  assert(data == bytes.substr(0, 7));
  assert(sdk.ReadChunk(id, 7, 1, data).code == KYTESTORE_READ_PAST_END);
}
void PayloadLimit(kytestore::ChunkSdk& sdk, const std::string& data) {
  constexpr size_t limit = 4u * 1024u * 1024u, hard = KYTESTORE_IO_HARD_LIMIT;
  static_assert(limit == 4 * 1024 * 1024);
  std::string output;
  auto too_large = [](const kytestore::Status& status) {
    assert(status.code == KYTESTORE_REQUEST_TOO_LARGE);
    assert(status.message.find("67108864") != std::string::npos);
  };
  Check(sdk.CreateChunk(501));
  too_large(sdk.AppendChunk(501, ObservedUid(sdk, 501), 0, data));
  kytestore::ChunkAppendTask task(501, ObservedUid(sdk, 501), 0);
  too_large(task.Write(sdk, data));
  assert(task.ExpectOffset() == 0);
  Check(task.Write(sdk, std::string_view(data).substr(0, limit)));
  assert(task.ExpectOffset() == limit);
  Check(sdk.ReadChunk(501, 0, limit, output));
  assert(output == data.substr(0, limit));
  Check(sdk.ReadChunk(501, 0, limit - 1, output));
  assert(output == data.substr(0, limit - 1));
  too_large(sdk.ReadChunk(501, 0, hard + 1, output));
  assert(output.empty());
  output.assign(hard + 1, '?');
  uint64_t bytes = 99;
  too_large(sdk.ReadChunkInto(501, 0, output.data(), hard + 1, bytes));
  assert(bytes == 0 && output == std::string(hard + 1, '?'));
  Check(sdk.ReadChunkInto(501, 0, output.data(), limit, bytes));
  assert(bytes == limit && output.substr(0, limit) == data.substr(0, limit) && output.back() == '?');
  kytestore::ChunkInfo info;
  Check(sdk.GetChunkInfo(501, info));
  assert(info.observed_size == limit);
  Check(sdk.DeleteChunk(501, info.unique_id));
}
int Entry(int argc, char** argv) {
  assert(argc == 3);
  // Generate the CPU-heavy 64 MiB fixture before connecting. Coverage builds
  // can otherwise exceed the server's five-second connection idle timeout.
  std::string large_data;
  if (std::string_view(argv[1]) == "exercise") {
    large_data.resize(KYTESTORE_IO_HARD_LIMIT + 1);
    for (size_t i = 0; i < large_data.size(); ++i) large_data[i] = static_cast<char>(i * 31 % 251);
  }
  kytestore::ChunkSdkOptions options;
  kytestore_client_options_v2_t c_options;
  kytestore_client_options_v2_init(&c_options);
  assert(options.host == c_options.base.host && options.port == c_options.base.port &&
         options.timeout_us == c_options.base.timeout_us &&
         options.max_inflight_requests == c_options.base.max_inflight_requests &&
         options.max_inflight_bytes == c_options.base.max_inflight_bytes &&
         options.max_connections == c_options.max_connections &&
         options.max_append_batch == c_options.max_append_batch &&
         options.metrics_sample_every == c_options.metrics_sample_every);
  options.port = static_cast<uint16_t>(std::stoul(argv[2]));
  kytestore::ChunkSdk sdk;
  if (std::string_view(argv[1]) == "awaiting-membership") {
    auto opened = sdk.Open(options);
    if (opened.ok()) {
      kytestore::ChunkInfo info;
      assert(sdk.GetChunkInfo(1, info).code == KYTESTORE_UNAVAILABLE);
    } else
      assert(opened.code == KYTESTORE_UNAVAILABLE);
    return 0;
  }
  Check(sdk.Open(options));
  assert(sdk.Open(options).code == KYTESTORE_INVALID_ARGUMENT);
  FrozenLifecycle(sdk, options, std::string_view(argv[1]) == "verify");
  std::string output;
  // Exercise all negotiated connections on the multi-RTC process fixture
  // without consuming storage or depending on the placement of its live objects.
  for (uint64_t id = 9001; id <= 9032; ++id) assert(sdk.ReadChunk(id, 0, 1, output).code == KYTESTORE_NOT_FOUND);
  auto trimmed = sdk.ReadChunk(101, 0, CData().size(), output);
  assert(trimmed.ok() || trimmed.code == KYTESTORE_CRC_FAILED);
  assert(trimmed.ok() ? output == CData() : output.empty());
  Check(sdk.ReadChunk(101, 0, kPagePayload, output));
  assert(output == CData().substr(0, kPagePayload));
  Check(sdk.ReadChunk(101, 2 * kPagePayload, CData().size() - 2 * kPagePayload, output));
  assert(output == CData().substr(2 * kPagePayload));
  assert(sdk.AppendChunk(101, ObservedUid(sdk, 101), CData().size(), "x").code == KYTESTORE_CHUNK_SEALED);
  if (std::string_view(argv[1]) == "verify") {
    AppendCapacity(sdk, true);
    AppendReceipt(sdk, true);
    Check(sdk.AppendChunk(701, ObservedUid(sdk, 701), 0, "after recovery"));
    kytestore::ChunkInfo info;
    Check(sdk.GetChunkInfo(201, info));
    assert(info.observed_size == SdkData().size() && info.state == KYTESTORE_CHUNK_WRITABLE &&
           (info.recovery_flags & KYTESTORE_RECOVERED));
    assert(sdk.ReadChunk(201, info.observed_size, 1, output).code == KYTESTORE_READ_PAST_END);
    Check(sdk.ReadChunk(201, 0, SdkData().size(), output));
    assert(output == SdkData());
    Check(sdk.AppendChunk(201, ObservedUid(sdk, 201), output.size(), "after restart"));
    Check(sdk.ReadChunk(201, 0, SdkData().size() + 13, output));
    assert(output == SdkData() + "after restart");
    Check(sdk.DeleteChunk(201, info.unique_id));
    Check(sdk.GetChunkInfo(101, info));
    Check(sdk.DeleteChunk(101, info.unique_id));
    AwaitReclaim(sdk, 101, info.unique_id);
    Check(sdk.CreateChunk(101));
    Check(sdk.AppendChunk(101, ObservedUid(sdk, 101), 0, "new"));
    Check(sdk.ReadChunk(101, 0, 3, output));
    assert(output == "new");
    std::cout << "PASS SDK: restart observed-length recovery, C/SDK interoperation, tombstone\n";
  } else {
    assert(std::string_view(argv[1]) == "exercise");
    // Reuse both clusters released by ManagedDiscard before the forced process crash.
    // An uncleared bdev would leave a nonzero suffix after these short writable tails.
    AppendCapacity(sdk, false);
    AppendReceipt(sdk, false);
    Check(sdk.CreateChunk(201));
    Check(sdk.AppendChunk(201, ObservedUid(sdk, 201), 0, SdkData()));
    Check(sdk.ReadChunk(201, 0, SdkData().size(), output));
    assert(output == SdkData());
    std::vector<std::thread> callers;
    for (uint64_t i = 0; i < 12; ++i)
      callers.emplace_back([&, i] {
        const auto id = 300 + i;
        const std::string data(3 * kPagePayload + (i == 0 ? 0 : 9), static_cast<char>('a' + i));
        Accepted([&] { return sdk.CreateChunk(id, {data.size(), false}); });
        const auto uid = ObservedUid(sdk, id);
        Accepted([&] { return sdk.AppendChunk(id, uid, 0, data); });
        std::string read;
        Accepted([&] { return sdk.ReadChunk(id, 0, data.size(), read); });
        assert(read == data);
        kytestore::ChunkInfo local;
        Accepted([&] { return sdk.GetChunkInfo(id, local); });
        Accepted([&] { return sdk.SealChunk(id, {data.size(), 1, 100 + i, local.unique_id}); });
        Accepted([&] { return sdk.TrimChunk(id, local.unique_id, kPagePayload - 1, kPagePayload + 2); });
        if (i == 0) {
          // A final page with a full payload is still the seal's length anchor.
          Accepted([&] { return sdk.TrimChunk(id, local.unique_id, 2 * kPagePayload, kPagePayload); });
        }
        Accepted([&] {
          auto status = sdk.ReadChunk(id, 0, data.size(), read);
          if (status.code == KYTESTORE_CRC_FAILED) {
            assert(read.empty());
            return kytestore::Status{};
          }
          if (status.ok())
            assert(read ==
                   data.substr(0, kPagePayload) + std::string(kPagePayload, '\0') + data.substr(2 * kPagePayload));
          return status;
        });
        Accepted([&] { return sdk.ReadChunk(id, 2 * kPagePayload, data.size() - 2 * kPagePayload, read); });
        assert(read == data.substr(2 * kPagePayload));
        Accepted([&] { return sdk.DeleteChunk(id, local.unique_id); });
      });
    for (auto& caller : callers) caller.join();
    Check(sdk.CreateChunk(401));
    constexpr size_t producers = 16, bytes = 65536;
    std::array<uint64_t, producers> offsets{};
    kytestore::ChunkAppendTask task(401, ObservedUid(sdk, 401), 0);
    for (size_t i = 0; i < producers; ++i) {
      const std::string data(bytes, char('a' + i));
      auto written = task.Write(sdk, data);
      Check(written);
      offsets[i] = written.info.assigned_offset;
    }
    Check(sdk.ReadChunk(401, 0, producers * bytes, output));
    for (size_t i = 0; i < producers; ++i)
      assert(output.substr(offsets[i], bytes) == std::string(bytes, char('a' + i)));
    auto sorted = offsets;
    std::sort(sorted.begin(), sorted.end());
    for (size_t i = 0; i < producers; ++i) assert(sorted[i] == i * bytes);
    kytestore::ChunkInfo info;
    Check(sdk.GetChunkInfo(401, info));
    assert(info.observed_size == producers * bytes && info.state == KYTESTORE_CHUNK_WRITABLE);
    assert(sdk.ReadChunk(401, UINT64_MAX, 1, output).code == KYTESTORE_OFFSET_OVERFLOW && output.empty());
    assert(sdk.ReadChunk(401, INT64_MAX, 1, output).code == KYTESTORE_LENGTH_OVERFLOW);
    assert(sdk.ReadChunk(401, 0, 1048577, output).code == KYTESTORE_READ_PAST_END);
    Check(sdk.SealChunk(401, {producers * bytes, 1, 1234, info.unique_id}));
    Check(sdk.GetChunkInfo(401, info));
    assert(info.state == KYTESTORE_CHUNK_SEALED_STATE && info.seal_time == 1234);
    assert(task.Write(sdk, "x").code == KYTESTORE_CHUNK_SEALED);
    const auto retired = info.unique_id;
    Check(sdk.DeleteChunk(401, retired));
    const auto after_delete = sdk.GetChunkInfo(401, info);
    assert(after_delete.code == KYTESTORE_NOT_FOUND ||
           (after_delete.ok() && info.unique_id == retired && info.state == KYTESTORE_CHUNK_LOGICAL_DELETED));
    PayloadLimit(sdk, large_data);
    // Independent SDK runtimes can coexist and close without invalidating peers.
    kytestore::ChunkSdk second;
    Check(second.Open(options));
    Check(second.ReadChunk(201, 0, SdkData().size(), output));
    assert(output == SdkData());
    second.Close();
    kytestore::ChunkSdk moved(std::move(sdk));
    assert(sdk.CreateChunk(999).code == KYTESTORE_CLOSED);
    const auto closed = sdk.SealChunk(999, {42, 1, 7, 5});
    assert(closed.code == KYTESTORE_CLOSED && !closed.info.server_replied && closed.info.final_size == 42 &&
           closed.info.observed_eof == UINT64_MAX);
    Check(moved.ReadChunk(201, 0, 17, output));
    assert(output == SdkData().substr(0, 17));
    sdk = std::move(moved);
    std::cout
        << "PASS C++ Sdk: six operations, 12 ordinary caller threads, 4 MiB boundary, two owners, move ownership\n";
  }
  kytestore::ChunkSdkMetrics metrics;
  Check(sdk.GetMetrics(metrics));
  assert(metrics.sample_every == options.metrics_sample_every && !metrics.inflight && !metrics.queued);
  std::string exposition;
  Check(sdk.GetMetricsText(exposition));
  assert(exposition.find("kytestore_client_queued_requests") != std::string::npos);
  Check(sdk.Shutdown());
  assert(sdk.CreateChunk(999).code == KYTESTORE_CLOSED);
  sdk.Close();
  sdk.Close();
  return 0;
}
}  // namespace kytestore::tests::sdk
