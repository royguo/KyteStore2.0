#include <algorithm>
#include <cassert>
#include <string>
#include <thread>
#include <type_traits>

#include "kytestore/cpp/sdk.h"
#include "sdk/core/blob_completion.h"
#include "sdk/core/blob_disk_health.h"
#include "sdk/core/blob_read_health.h"
#include "sdk/runtime/blob_io_plan.h"
#include "ut/common/blob_test_client.h"

namespace kytestore::tests::blob_sdk {
class Recorder final : public BlobCompletion {
 public:
  void Done(Status) noexcept override { ++count; }
  size_t count = 0;
};

void InstanceAdmissionAndAffinity() {
  memory::InstanceBudget memory(1000), other(1000);
  memory::InstanceBudget::Lease a(memory), b(memory), independent(other);
  assert(a.TryGrow(700) && independent.TryGrow(1000));
  assert(!b.TryGrow(301) && memory.Rejections() == 1 && b.TryGrow(300));
  auto moved = std::move(a);
  moved.Reset();
  assert(memory.Used() == 300 && b.TryGrow(700));
  std::array<unsigned, 3> wins{};
  constexpr std::array disks{"disk-a", "disk-b", "disk-c"};
  for (uint64_t sdk = 1; sdk <= 600; ++sdk) {
    const auto winner = std::max_element(disks.begin(), disks.end(), [sdk](auto a, auto b) {
      return kyte::protocol::ReadSources::Rank(sdk, a) < kyte::protocol::ReadSources::Rank(sdk, b);
    });
    ++wins[winner - disks.begin()];
  }
  for (auto n : wins) assert(n > 120 && n < 280);
}

void ReadSourceHealth() {
  static_assert(SdkOptions{}.read_source_timeout_ms == 500);
  static_assert(SdkOptions{}.read_source_cooldown_ms == 5000);
  blob::BlobReadHealth health(100);
  ChunkServerTarget disk{"node", "disk"}, other{"node", "second-disk"};
  ChunkServerEndpoint address{"127.0.0.1", 1};
  kyte::meta::ReadSlice::Unit first{disk, address, 1, 10}, next{disk, address, 1, 11}, second{other, address, 1, 10};
  health.Finish({}, first, 0, 4096, KYTESTORE_BUSY, 1);
  health.Finish({}, first, 0, 4096, KYTESTORE_DEADLINE_EXCEEDED, 1);
  assert(!health.Begin(first, 0, 1, false, 2).skip);
  health.Finish({}, first, 0, 4096, KYTESTORE_CRC_FAILED, 3);
  assert(health.Begin(first, 1, 1, false, 4).skip == KYTESTORE_CRC_FAILED);
  assert(!health.Begin(next, 1, 1, false, 4).skip);
  assert(!health.Begin(first, 4096, 1, false, 4).skip);
  auto early = health.Begin(first, 0, 1, true, 5);
  assert(early.id && !early.skip && health.Begin(first, 0, 1, true, 5).skip);
  health.Finish(early, first, 0, 1, KYTESTORE_OK, 6);
  assert(health.Begin(first, 128, 1, false, 7).skip == KYTESTORE_CRC_FAILED);
  health.Finish({}, first, 0, 1, KYTESTORE_IO_TIMEOUT, 10);
  assert(health.Begin(next, 9000, 2, false, 15).skip == KYTESTORE_IO_TIMEOUT);
  assert(!health.Begin(second, 0, 1, false, 15).skip);
  auto probe = health.Begin(next, 9000, 2, false, 110);
  assert(probe.id && !probe.skip && health.Begin(first, 0, 2, false, 110).skip);
  health.Finish(probe, next, 9000, 2, KYTESTORE_OK, 111);
  assert(!health.Begin(first, 0, 1, false, 112).skip);
  for (auto code : {KYTESTORE_INVALID_PAGE, KYTESTORE_CORRUPTION, KYTESTORE_IO_ERROR}) {
    blob::BlobReadHealth ranges(100);
    ranges.Finish({}, first, 4096, 4096, code, 1);
    assert(ranges.Begin(first, 5000, 1, false, 2).skip == code);
    assert(!ranges.Begin(first, 0, 4096, false, 2).skip && !ranges.Begin(next, 5000, 1, false, 2).skip);
  }
}

void SharedDiskHealth() {
  using Policy = blob::BlobDiskHealth;
  using A = Policy::Admission;
  memory::InstanceBudget memory(1U << 20);
  Policy health(100, memory);
  ChunkServerTarget target{"node1", "disk"}, other{"node2", "disk"};
  const uint64_t t = Policy::kWindowUs + 30;
  assert(!health.Failed(target, 1) && !health.Failed(target, t - 1) && !health.Failed(target, t));
  assert(!health.Cooling() && health.Failed(target, t + 1));
  assert(health.Begin(other, t + 2) == A::Allow && health.Begin(target, t + 100) == A::Cooling);
  assert(!health.Failed(target, t + 99));
  std::atomic<unsigned> probes{0};
  std::array<std::thread, 16> threads;
  for (auto& thread : threads) thread = std::thread([&] { probes += health.Begin(target, t + 101) == A::Probe; });
  for (auto& thread : threads) thread.join();
  assert(probes == 1 && health.Begin(target, t + 400) == A::Cooling);
  health.FinishProbe(target, false, t + 450);
  assert(health.Begin(target, t + 549) == A::Cooling && health.Begin(target, t + 550) == A::Probe);
  health.FinishProbe(target, true, t + 551);
  assert(!health.Cooling() && health.Begin(target, t + 552) == A::Allow && memory.Used() == 0);
  // The last surviving read quorum gets one early probe. A persistent outage still bounds all later attempts.
  for (unsigned i = 0; i < Policy::kThreshold; ++i) health.Failed(target, t + 560 + i);
  assert(health.Begin(target, t + 563, true) == A::Probe && health.Begin(target, t + 563, true) == A::Cooling);
  health.FinishProbe(target, false, t + 564);
  assert(health.Begin(target, t + 663, true) == A::Cooling && health.Begin(target, t + 664) == A::Probe);
  health.FinishProbe(target, true, t + 665);
  // Evidence for unrelated disks cannot evict an active cooldown or grow beyond the SDK budget.
  for (unsigned i = 0; i < Policy::kThreshold; ++i) health.Failed(target, t + 700 + i);
  for (unsigned i = 0; i < Policy::kCapacity * 2; ++i) health.Failed({"n", std::to_string(i)}, t + 704);
  assert(health.Begin(target, t + 705) == A::Cooling && memory.Used() < 128 * 1024);
  memory::InstanceBudget small(1);
  Policy uncharged(100, small);
  for (unsigned i = 0; i < Policy::kThreshold + 1; ++i) assert(!uncharged.Failed(target, i));
  assert(!uncharged.Cooling() && small.Used() == 0);
  Policy rotated(100, memory);
  for (size_t i = 0; i < Policy::kCapacity; ++i) {
    ChunkServerTarget retired{"old", std::to_string(i)};
    for (unsigned j = 0; j < Policy::kThreshold; ++j) rotated.Failed(retired, j);
  }
  for (unsigned i = 0; i < Policy::kThreshold; ++i) assert(!rotated.Failed(other, 30 + i));
  for (unsigned i = 0; i < Policy::kThreshold; ++i) rotated.Failed(other, 200 + i);
  assert(rotated.Begin(other, 205) == A::Cooling);
}

void CompletionSemantics() {
  using blob::CompletionWait;
  std::thread backend;
  const auto final = CompletionWait::Run({}, [&](kytestore_blob_completion_t done) {
    backend = std::thread([done] { done.done(done.context, {KYTESTORE_OUTCOME_UNKNOWN, KYTESTORE_IO_TIMEOUT}); });
    return kytestore_blob_status_t{};
  });
  backend.join();
  assert(final.code == KYTESTORE_OUTCOME_UNKNOWN && final.cause_code == KYTESTORE_IO_TIMEOUT);

  kytestore_blob_completion_t pending{};
  struct Observation {
    unsigned calls = 0;                // Number of completion deliveries observed.
    kytestore_blob_status_t status{};  // Final status received by the callback.
  } observed;
  const kytestore_blob_completion_t callback{[](void* ptr, kytestore_blob_status_t status) {
                                               auto& result = *static_cast<Observation*>(ptr);
                                               result.status = status;
                                               ++result.calls;
                                             },
                                             &observed};
  auto admitted = CompletionWait::Run(callback, [&](kytestore_blob_completion_t done) {
    pending = done;
    return kytestore_blob_status_t{};
  });
  assert(admitted.code == KYTESTORE_OK && observed.calls == 0);
  pending.done(pending.context, {KYTESTORE_OUTCOME_UNKNOWN, KYTESTORE_IO_TIMEOUT});
  assert(observed.calls == 1 && observed.status.code == KYTESTORE_OUTCOME_UNKNOWN);
  assert(observed.status.cause_code == KYTESTORE_IO_TIMEOUT);
  const auto inline_result = CompletionWait::Run(callback, [](kytestore_blob_completion_t done) {
    done.done(done.context, {KYTESTORE_CRC_FAILED, KYTESTORE_OK});
    return kytestore_blob_status_t{};
  });
  assert(inline_result.code == KYTESTORE_OK && observed.calls == 2);
  assert(observed.status.code == KYTESTORE_CRC_FAILED && observed.status.cause_code == KYTESTORE_OK);
  const auto reject = [](kytestore_blob_completion_t) { return kytestore_blob_status_t{KYTESTORE_BUSY, KYTESTORE_OK}; };
  assert(CompletionWait::Run({}, reject).code == KYTESTORE_BUSY);
  assert(CompletionWait::Run(callback, reject).code == KYTESTORE_BUSY && observed.calls == 2);
}

void PrefixUnlinkValidation(Sdk& sdk, std::string_view longest, std::string_view oversized, std::string_view binary) {
  UnlinkOptions opts;
  UnlinkResult result;
  const auto invalid = [&](uint16_t ns, std::string_view prefix) {
    result = {1, 2, 3, "old", true};
    assert(sdk.UnlinkBlobsByPrefix(ns, prefix, opts, result).code == KYTESTORE_INVALID_ARGUMENT);
    assert(!result.unlinked && !result.missing && !result.failed && result.next_after.empty() && !result.has_more);
  };
  invalid(0, "p/");
  for (auto name : {std::string_view{}, oversized, binary}) invalid(1, name);
  for (auto cursor : {oversized, binary, std::string_view("ab")}) {
    opts.after_name = cursor;
    invalid(1, "a/");
  }
  opts = {};
  opts.page_size = KYTESTORE_BLOB_NAME_PAGE_MAX + 1;
  invalid(1, "p/");
  opts.page_size = 0;
  opts.concurrency = KYTESTORE_BLOB_MAX_UNLINK_CONCURRENCY + 1;
  invalid(1, "p/");

  opts.concurrency = KYTESTORE_BLOB_MAX_UNLINK_CONCURRENCY;
  opts.check_page = []() -> Status {
    assert(false && "list failure must not admit a page");
    return {};
  };
  result.next_after = longest;
  opts.after_name = result.next_after;
  assert(sdk.UnlinkBlobsByPrefix(UINT16_MAX, longest, opts, result).code == KYTESTORE_UNAVAILABLE);
  assert(result.has_more && result.next_after == longest && !result.failed && !result.unlinked && !result.missing);
}

void BlobNames() {
  Sdk sdk;
  const BlobId original{1, 2};
  BlobId found = original;
  assert(sdk.LookupBlobId("log/current", found).code == KYTESTORE_CLOSED);
  assert(!found.high && !found.low);
  assert(sdk.RenameBlob(original, "log/current", "log/old").code == KYTESTORE_CLOSED);
  assert(sdk.Initialize({"127.0.0.1:1,127.0.0.1:2"}).ok());

  const std::string long_name(KYTESTORE_BLOB_NAME_MAX_BYTES + 1, 'x');
  const std::string_view longest(long_name.data(), KYTESTORE_BLOB_NAME_MAX_BYTES);
  const std::string_view with_nul("a\0b", 3);
  PrefixUnlinkValidation(sdk, longest, long_name, with_nul);
  BlobCreateOptions options{4096, ReplicaType::Replica, longest};
  assert(sdk.CreateBlob(options, found).code == KYTESTORE_UNAVAILABLE);
  assert(sdk.LookupBlobId(longest, found).code == KYTESTORE_UNAVAILABLE);
  assert(sdk.RenameBlob(original, "log/current", longest).code == KYTESTORE_UNAVAILABLE);
  assert(sdk.HardLinkBlob(original, longest).code == KYTESTORE_UNAVAILABLE);
  assert(sdk.UnlinkBlob(original, longest).code == KYTESTORE_UNAVAILABLE);
  BlobNamePage page{{"previous"}, true};
  assert(sdk.ListBlobNames(original, page.names.back(), 1, page).code == KYTESTORE_UNAVAILABLE);
  assert(page.names.empty() && !page.has_more);
  assert(sdk.ListBlobNames(original, {}, KYTESTORE_BLOB_NAME_PAGE_MAX, page).code == KYTESTORE_UNAVAILABLE);
  for (auto limit : {0u, 257u, UINT32_MAX}) {
    assert(sdk.ListBlobNames(original, {}, limit, page).code == KYTESTORE_INVALID_ARGUMENT);
  }
  for (auto invalid : {std::string_view{}, std::string_view(long_name), with_nul}) {
    options.blob_name = invalid;
    found = original;
    assert(sdk.CreateBlob(options, found).code == KYTESTORE_INVALID_ARGUMENT);
    assert(!found.high && !found.low);
    found = original;
    assert(sdk.LookupBlobId(invalid, found).code == KYTESTORE_INVALID_ARGUMENT);
    assert(!found.high && !found.low);
    assert(sdk.RenameBlob(original, invalid, "log/old").code == KYTESTORE_INVALID_ARGUMENT);
    assert(sdk.RenameBlob(original, "log/current", invalid).code == KYTESTORE_INVALID_ARGUMENT);
    assert(sdk.HardLinkBlob(original, invalid).code == KYTESTORE_INVALID_ARGUMENT);
    assert(sdk.UnlinkBlob(original, invalid).code == KYTESTORE_INVALID_ARGUMENT);
    if (!invalid.empty()) assert(sdk.ListBlobNames(original, invalid, 1, page).code == KYTESTORE_INVALID_ARGUMENT);
  }
  assert(sdk.RenameBlob({}, "log/current", "log/old").code == KYTESTORE_INVALID_ARGUMENT);
  assert(sdk.RenameBlob(original, "log/current", "log/old", static_cast<RenameMode>(UINT32_MAX)).code ==
         KYTESTORE_INVALID_ARGUMENT);
  assert(sdk.RenameBlob(original, "log/current", "log/current").code == KYTESTORE_UNAVAILABLE);
  BlobStat stat{};
  stat.first_valid_offset = stat.used_size_bytes = stat.link_count = 4;
  assert(sdk.StatBlob(original, stat).code == KYTESTORE_UNAVAILABLE);
  assert(!stat.first_valid_offset && !stat.used_size_bytes && !stat.link_count);
}

void BlobIds() {
  static_assert(sizeof(BlobId) == 16);
  std::string text;
  BlobId id{};
  assert(FormatBlobId({1, 42}, text).ok() && text == "0000000000000001000000000000002a");
  assert(ParseBlobId(text, id).ok() && id.high == 1 && id.low == 42);
  assert(FormatBlobId({UINT64_MAX, UINT64_MAX}, text).ok() && text == std::string(32, 'f'));
  assert(ParseBlobId(text, id).ok() && id.high == UINT64_MAX && id.low == UINT64_MAX);
  for (auto invalid : {"", "1", "00000000000000000000000000000001", "00000000000000010000000000000000",
                       "0000000000000001000000000000000A", "00000000000000010000000000000010f"}) {
    id = {3, 4};
    assert(ParseBlobId(invalid, id).code == KYTESTORE_INVALID_ARGUMENT && !id.high && !id.low);
  }
  constexpr std::string_view digits = "0123456789abcdef";
  for (const size_t pos : {0, 15, 16, 31}) {
    std::string sample(32, '1');
    for (unsigned byte = 0; byte < 256; ++byte) {
      sample[pos] = static_cast<char>(byte);
      const bool canonical = digits.find(sample[pos]) != std::string_view::npos;
      assert(ParseBlobId(sample, id).ok() == canonical);
      if (canonical)
        assert(FormatBlobId(id, text).ok() && text == sample);
      else
        assert(!id.high && !id.low);
    }
  }
  for (auto invalid : {BlobId{0, 1}, BlobId{1, 0}}) {
    text = "old";
    assert(FormatBlobId(invalid, text).code == KYTESTORE_INVALID_ARGUMENT && text.empty());
  }
}

static void WriterOpenDuringDiskReturn() {
  // A lease can become free while creation of its successor still sees a transient disk error. The next Open
  // can acquire the writer without duplicating data. Definitive results and an exhausted caller budget escape.
  const kytestore_status_t answers[] = {KYTESTORE_BUSY, KYTESTORE_UNAVAILABLE, KYTESTORE_IO_TIMEOUT,
                                        KYTESTORE_DEADLINE_EXCEEDED, KYTESTORE_OK};
  size_t next = 0;
  assert(
      kytestore::tests::AwaitControlReady([&] { return Status{answers[next++]}; }, [](const Status&) { return true; })
          .ok());
  assert(next == std::size(answers));
  // Only opening a new handle can retry an expired grant or an uncertain grant with a fresh session.
  const kytestore_status_t grants[] = {KYTESTORE_CONFLICT, KYTESTORE_OUTCOME_UNKNOWN, KYTESTORE_OK};
  next = 0;
  assert(kytestore::tests::AwaitControlReady([&] { return Status{grants[next++]}; }, [](const Status&) { return true; },
                                             kytestore::tests::ControlAttempt::FreshWriter)
             .ok());
  assert(next == std::size(grants));
  assert(kytestore::tests::AwaitControlReady([] { return Status{KYTESTORE_CONFLICT}; },
                                             [](const Status&) { return false; },
                                             kytestore::tests::ControlAttempt::FreshWriter)
             .code == KYTESTORE_CONFLICT);
  // Open can lose the reply to a physical Create while the disk is returning. The application has issued no Append.
  unsigned attempts = 0;
  auto acquired = kytestore::tests::AwaitControlReady(
      [&] {
        return attempts++ ? Status{} : Status{KYTESTORE_OUTCOME_UNKNOWN, {}, KYTESTORE_IO_TIMEOUT};
      },
      [](const Status&) { return true; });
  assert(acquired.ok() && attempts == 2);
  for (auto code : {KYTESTORE_CORRUPTION, KYTESTORE_OUTCOME_UNKNOWN, KYTESTORE_CONFLICT}) {
    bool waited = false;
    auto result = kytestore::tests::AwaitControlReady([&] { return Status{code}; },
                                                      [&](const Status&) {
                                                        waited = true;
                                                        return false;
                                                      });
    assert(result.code == code && !waited);
  }
  assert(kytestore::tests::AwaitControlReady([] { return Status{KYTESTORE_UNAVAILABLE}; },
                                             [](const Status&) { return false; })
             .code == KYTESTORE_UNAVAILABLE);
}

static void TransientReadback() {
  unsigned reads = 0;
  const auto readback = [&](std::string_view content, size_t length) {
    reads = 0;
    return kytestore::tests::AwaitControlReady(
        [&] {
          const Status response{reads++ ? KYTESTORE_OK : KYTESTORE_IO_TIMEOUT};
          return kytestore::tests::CheckReadback(response, content, response.ok() ? length : 0, "new");
        },
        [](const Status&) { return true; });
  };
  // A fresh read-only Open can see an unavailable MS before any data reads. Only a successful Open admits PRead.
  unsigned opens = 0;
  const auto open =
      kytestore::tests::AwaitControlReady([&] { return Status{opens++ ? KYTESTORE_OK : KYTESTORE_UNAVAILABLE}; },
                                          [&](const Status&) { return reads == 0 && opens == 1; });
  assert(open.ok() && opens == 2 && !reads);
  assert(readback("new", 3).ok() && reads == 2);
  assert(readback("old", 3).code == KYTESTORE_CORRUPTION && reads == 2);
  assert(readback("new", 2).code == KYTESTORE_CORRUPTION && reads == 2);
  assert(kytestore::tests::CheckReadback({KYTESTORE_IO_TIMEOUT}, "new", 1, "new").code == KYTESTORE_CORRUPTION);
}

static void ConflictedTailCut() {
  const auto observe = [](kytestore_status_t rejection, uint64_t published, unsigned expected_cuts) {
    unsigned cuts = 0, reads = 0;
    auto s = kytestore::tests::ReconcileTailCut(
        100, 60, [&] { return Status{cuts++ ? KYTESTORE_OK : rejection}; },
        [&](uint64_t& end) {
          end = published;
          return Status{reads++ ? KYTESTORE_OK : KYTESTORE_IO_TIMEOUT};
        },
        [](const Status&) { return true; });
    assert(cuts == expected_cuts && reads == 2);
    return s.code;
  };
  // Even the first public call can encounter a changed guard. Only a fresh observation can authorize a retry.
  assert(observe(KYTESTORE_CONFLICT, 100, 2) == KYTESTORE_OK);
  assert(observe(KYTESTORE_OUTCOME_UNKNOWN, 60, 1) == KYTESTORE_OK);
  assert(observe(KYTESTORE_CONFLICT, 77, 1) == KYTESTORE_CORRUPTION);
}

static void UsageEstimates() {
  NamespaceUsage usage{5, 7};
  BlobStat stat;
  stat.replica_type = ReplicaType::Replica;
  stat.replica_count = 10;
  stat.capacity_bytes = 1ull << 32;
  stat.first_valid_offset = 9;
  stat.used_size_bytes = 8;
  assert(Sdk::EstimateBlobUsage(stat, usage).code == KYTESTORE_INVALID_ARGUMENT);
  assert(usage.logical_bytes == 5 && usage.physical_bytes == 7);
  stat.used_size_bytes = 9;
  assert(Sdk::EstimateBlobUsage(stat, usage).ok() && !usage.logical_bytes && !usage.physical_bytes);
  stat.used_size_bytes = 9 + 4082;
  assert(Sdk::EstimateBlobUsage(stat, usage).ok() && usage.logical_bytes == 4082 && usage.physical_bytes == 40960);
  ++stat.used_size_bytes;
  assert(Sdk::EstimateBlobUsage(stat, usage).ok() && usage.physical_bytes == 81920);
  stat.replica_count = 0;
  assert(Sdk::EstimateBlobUsage(stat, usage).code == KYTESTORE_INVALID_ARGUMENT);
  stat.replica_type = ReplicaType::EcAw;
  stat.ec = {2, 1, 8192};
  stat.used_size_bytes = 9 + 8192;
  assert(Sdk::EstimateBlobUsage(stat, usage).ok() && usage.logical_bytes == 8192 && usage.physical_bytes == 24576);
  stat.replica_type = ReplicaType::EcUaw;
  stat.used_size_bytes = 10;
  assert(Sdk::EstimateBlobUsage(stat, usage).ok() && usage.logical_bytes == 1 && usage.physical_bytes == 8192);
  stat.ec.stripe_size_bytes = 0;
  assert(Sdk::EstimateBlobUsage(stat, usage).code == KYTESTORE_INVALID_ARGUMENT);
  assert(usage.logical_bytes == 1 && usage.physical_bytes == 8192);
}

static void NamespaceApiValidation() {
  UsageEstimates();
  kytestore_blob_string_view_t name{"orders", 6}, malformed{nullptr, 1};
  assert(kytestore_blob_namespace_create(nullptr, 7, name, {}).code == KYTESTORE_CLOSED);
  assert(kytestore_blob_namespace_create(nullptr, 7, name, malformed).code == KYTESTORE_INVALID_ARGUMENT);
  assert(kytestore_blob_namespace_create(nullptr, 7, name, {"a\0b", 3}).code == KYTESTORE_INVALID_ARGUMENT);
  assert(kytestore_blob_namespace_rename(nullptr, 7, {}).code == KYTESTORE_INVALID_ARGUMENT);
  assert(kytestore_blob_namespace_rename(nullptr, 7, name).code == KYTESTORE_CLOSED);
  assert(kytestore_blob_namespace_soft_delete(nullptr, 7).code == KYTESTORE_CLOSED);
  uint32_t count = 9;
  uint8_t more = 1;
  kytestore_namespace_t entry{};
  assert(kytestore_blob_namespace_list(nullptr, 0, 1, &entry, &count, &more).code == KYTESTORE_CLOSED);
  assert(!count && !more);
  assert(kytestore_blob_namespace_list(nullptr, 0, 65, &entry, nullptr, &more).code == KYTESTORE_INVALID_ARGUMENT);
  assert(kytestore_blob_lookup_id_in_namespace(nullptr, 7, name, nullptr).code == KYTESTORE_INVALID_ARGUMENT);
  Sdk sdk;
  NamespacePage page{{{7, "leftover", {}, false}}, true};
  assert(sdk.ListNamespaces(0, 0, page).code == KYTESTORE_INVALID_ARGUMENT && page.entries.empty() && !page.has_more);
  assert(sdk.ListNamespaces(0, 1, page).code == KYTESTORE_CLOSED && page.entries.empty());
  NamespaceUsage usage{31, 97};
  assert(sdk.GetNamespaceUsage(7, usage).code == KYTESTORE_CLOSED);
  assert(sdk.Initialize({"127.0.0.1:1", 100}).ok());
  for (uint16_t ns : {0, 1, 65535}) assert(sdk.GetNamespaceUsage(ns, usage).code == KYTESTORE_UNAVAILABLE);
  assert(usage.logical_bytes == 31 && usage.physical_bytes == 97);
}
int Entry(int, char**) {
  NamespaceApiValidation();
  TransientReadback();
  ConflictedTailCut();
  WriterOpenDuringDiskReturn();
  using Plan = blob::BlobIoPlan;
  static_assert(Plan::ReadBatches(24, 768, 24, 8ULL << 30) == 32);
  static_assert(Plan::ReadBatches(32, 1024, 11, 8ULL << 30) == 22);
  static_assert(Plan::ReadBatches(32, 1024, 64, UINT64_MAX) == Plan::kReadWindowCapacity);
  static_assert(Plan::ReadBatches(32, 1, 24, 8ULL << 30) == 1);
  static_assert(Plan::ReadBatches(32, 512, 24, 24ULL << 20) == 12);
  static_assert(Plan::ReadBatches(32, 512, 24, 1) == 1);
  static_assert(Plan::ReadBatches(1, 128, 24, 1ULL << 30) == 2);
  static_assert(Plan::Resolve(0, 0, 0, 0, 0).threads == 2);
  constexpr auto constrained = Plan::Resolve(8, 64ULL << 20, 8ULL << 20, 128, 0);
  static_assert(constrained.threads == 3);
  // A minimal client can share a single loop with an ordinary Linux thread stack.
  constexpr auto tiny = Plan::Resolve(1, 16ULL << 20, 8ULL << 20, 32, 0);
  static_assert(tiny.threads == 1);
  static_assert(Plan::Resolve(2, 16ULL << 20, 8ULL << 20, 32, 0).threads == 1);
  static_assert(!Plan::Resolve(1, 16ULL << 20, 8ULL << 20, 32, 2).threads);
  static_assert(!Plan::Resolve(1, 12ULL << 20, 8ULL << 20, 32, 1).threads);
  static_assert(!Plan::Resolve(1, UINT64_MAX, UINT64_MAX, 32, 1).threads);
  static_assert(constrained.PerDisk(true, 128, 0, 0).lanes == 18);
  static_assert(constrained.PerDisk(true, 128, 0, 0).idle_us == 1000000);
  static_assert(constrained.PerDisk(true, 128, 0, UINT32_MAX).idle_us == 1000ULL * UINT32_MAX);
  static_assert(Plan::Resolve(24, 0, 8ULL << 20, 128, 0).threads == 24);
  static_assert(Plan::Resolve(24, 0, 8ULL << 20, 128, 25).threads == 0);
  static_assert(Plan::Resolve(2, 0, 0, 0, 0).threads == 2);
  static_assert(Plan::Resolve(1, 0, 0, 0, 0).threads == 1);
  static_assert(Plan::Workers(23, 128, 24) == 8);
  static_assert(Plan::Workers(23, 128, 25) == 9);
  static_assert(Plan::Workers(23, 3, 3) == 2);
  static_assert(Plan::Workers(23, 1, 1) == 1);
  static_assert(Plan::Workers(4, 8, 3) == 3);
  constexpr auto many = Plan::Resolve(8, 0, 0, 0, 0);
  static_assert(many.Inflight(0, true, 128ULL << 20) == 64);
  static_assert(many.Inflight(0, true, UINT64_MAX) == 256);
  static_assert(many.Inflight(0, false, 0) == 128);
  static_assert(many.Inflight(32768, true, 64ULL << 20) == 32768);
  static_assert(many.PerDisk(true, 0, 0, 0).lanes == 24);
  static_assert(many.PerDisk(true, 13, 0, 0).lanes == 13);
  static_assert(many.PerDisk(true, 128, 36, 37).lanes == 36);
  static_assert(many.PerDisk(true, 128, 36, 37).idle_us == 37000);
  static_assert(Plan::Resolve(8, 0, 0, 0, 1).PerDisk(true, 128, 0, 0).lanes == 6);
  static_assert(Plan::Resolve(0, 0, 0, 0, 4).PerDisk(false, 128, 0, 0).lanes == 8);
  static_assert(Plan::Resolve(8, 64ULL << 20, 8ULL << 20, 128, 4).threads == 0);
  static_assert(Plan::Resolve(8, 0, UINT64_MAX, 0, 0).threads == 0);
  static_assert(Plan::Resolve(8, 0, 8ULL << 20, 1, 0).threads == 1);
  static_assert(Plan::Resolve(UINT32_MAX, UINT64_MAX, 0, 0, 0).threads == KYTESTORE_BLOB_MAX_IO_THREADS);
  for (uint32_t lanes = 1; lanes <= 129; ++lanes) {
    for (uint32_t workers = 1; workers <= std::min(lanes, 64u); ++workers) {
      uint32_t total = 0;
      for (uint32_t i = 0; i < workers; ++i) {
        const auto assigned = Plan::Lanes(lanes, workers, i);
        assert(assigned && assigned >= lanes / workers && assigned <= (lanes + workers - 1) / workers);
        total += assigned;
      }
      assert(total == lanes);
    }
  }
  static_assert(!std::is_copy_constructible_v<BlobHandle>);
  static_assert(std::is_nothrow_move_constructible_v<BlobHandle>);
  static_assert(std::is_same_v<decltype(&BlobHandle::Append),
                               Status (BlobHandle::*)(std::string_view, BlobAppendResult&, uint32_t)>);
  static_assert(std::is_same_v<decltype(&BlobHandle::AppendAsync),
                               Status (BlobHandle::*)(std::string_view, BlobAppendResult&, BlobCompletion&, uint32_t)>);
  static_assert(std::is_same_v<decltype(&Sdk::CreateBlob), Status (Sdk::*)(const BlobCreateOptions&, BlobId&) const>);
  static_assert(SdkOptions{}.request_timeout_ms == 30000);
  static_assert(SdkOptions{}.read_timeout_ms == 300 && SdkOptions{}.write_timeout_ms == 300);
  Sdk sdk;
  BlobCreateOptions options;
  options.capacity_bytes = 128ull << 20;
  options.blob_name = "logs/test";
  assert(options.replica_type == ReplicaType::Replica);
  BlobId created{3, 4};
  BlobHandle handle;
  BlobStat stat{};
  BlobAppendResult append{12, 4};
  const BlobId id{1, 2};
  Recorder done;
  assert(sdk.StatBlob(id, stat).code == KYTESTORE_CLOSED);
  assert(sdk.TruncateBlob(id, 0).code == KYTESTORE_CLOSED);
  assert(sdk.Initialize({}).code == KYTESTORE_INVALID_ARGUMENT);
  SdkOptions bad_limit{"127.0.0.1:1"};
  static_assert(SdkOptions{}.max_inflight_rpcs == 0 && SdkOptions{}.connections_per_disk == 0);
  static_assert(SdkOptions{}.connection_idle_timeout_ms == 1000);
  for (auto lanes : {0U, 8U, 36U, UINT32_MAX}) {
    Sdk bounded;
    auto pool = bad_limit;
    pool.cpu_budget = 8;
    pool.max_memory_bytes = 512ULL << 20;
    pool.connections_per_disk = lanes;
    pool.connection_idle_timeout_ms = 37;
    BlobSdkRuntime::Plan preview{};
    assert(Sdk::PlanRuntime(pool, preview).ok());
    assert(bounded.Initialize(pool).ok());
    BlobSdkRuntime runtime;
    BlobSdkRuntime::Stats snapshot{};
    assert(bounded.GetRuntime(runtime).ok() && runtime.GetStats(snapshot).ok());
    assert(snapshot.plan.io_threads == preview.io_threads && snapshot.plan.control_threads == preview.control_threads);
    assert(snapshot.plan.workers_per_disk == preview.workers_per_disk &&
           snapshot.plan.connections_per_disk == preview.connections_per_disk);
    assert(!snapshot.io_threads && !snapshot.control_threads && !snapshot.plugin_tasks);
    std::string text;
    assert(bounded.GetConfigJson(text).ok());
    assert(text.find(R"("name":"connection-idle-timeout-ms","value":"37")") != text.npos);
    assert(bounded.GetMetricsText(text).ok());
    assert(snapshot.plan.max_inflight_rpcs == 256 && preview.max_inflight_rpcs == 256);
    const auto limit = lanes ? std::min(256U, lanes) : 24U;
    assert(text.find("kytestore_sdk_blob_connections_per_disk_limit " + std::to_string(limit) + "\n") != text.npos);
    assert(text.find("kytestore_sdk_blob_disk_stream_stack_reserved_bytes 0\n") != text.npos);
  }
  // The offline planner, the live transport and the configuration snapshot
  // must agree before a single CS connection is opened.
  for (auto [cores, mib, threads, requested, expected] : std::initializer_list<std::array<uint32_t, 5>>{
           {24, 4096, 0, 0, 768}, {8, 512, 3, 0, 96}, {4, 128, 1, 0, 32}, {8, 512, 0, 2, 2}, {2, 512, 0, 512, 512}}) {
    auto opts = bad_limit;
    opts.cpu_budget = cores;
    opts.max_memory_bytes = uint64_t{mib} << 20;
    opts.io_threads = threads;
    opts.max_inflight_rpcs = requested;
    BlobSdkRuntime::Plan preview{};
    assert(Sdk::PlanRuntime(opts, preview).ok() && preview.max_inflight_rpcs == expected);
    Sdk instance;
    BlobSdkRuntime runtime;
    BlobSdkRuntime::Stats live{};
    assert(instance.Initialize(opts).ok() && instance.GetRuntime(runtime).ok());
    assert(runtime.GetStats(live).ok() && live.plan.max_inflight_rpcs == expected);
    std::string json;
    assert(instance.GetConfigJson(json).ok());
    assert(json.find(R"("name":"max-inflight-rpcs","value":")" + std::to_string(expected) + "\"") != json.npos);
  }
  // Zero is what a zero-initialized C client and the default Java binding pass to the native runtime.
  for (auto depth : {0U, 128U, 7U}) {
    Sdk bounded;
    auto options = bad_limit;
    options.max_inflight_rpcs = depth;
    assert(bounded.Initialize(options).ok());
    std::string text;
    assert(bounded.GetMetricsText(text).ok());
    const auto effective = depth ? depth : 128U;
    assert(text.find("kytestore_sdk_blob_inflight_rpcs_limit " + std::to_string(effective) + "\n") != text.npos);
    assert(text.find("kytestore_sdk_blob_connections_per_disk_limit " + std::to_string(std::min(8U, effective)) +
                     "\n") != text.npos);
  }
  for (uint32_t streams : {0U, 1U, 8U, 16U, 1024U, UINT32_MAX}) {
    Sdk bounded;
    bad_limit.connections_per_disk = streams;
    bad_limit.max_inflight_rpcs = 32;
    assert(bounded.Initialize(bad_limit).ok());
    std::string text;
    assert(bounded.GetMetricsText(text).ok());
    const auto limit = std::min(32U, streams ? streams : 8U);
    assert(text.find("kytestore_sdk_blob_connections_per_disk_limit " + std::to_string(limit) + "\n") != text.npos);
    assert(text.find("kytestore_sdk_blob_disk_stream_stack_reserved_bytes 0\n") != text.npos);
  }
  bad_limit = SdkOptions{"127.0.0.1:1"};
  bad_limit.io_threads = KYTESTORE_BLOB_MAX_IO_THREADS + 1;
  assert(sdk.Initialize(bad_limit).code == KYTESTORE_INVALID_ARGUMENT);
  bad_limit.io_threads = 0;
  bad_limit.max_inflight_rpcs = KYTESTORE_BLOB_MAX_INFLIGHT_RPCS + 1;
  assert(sdk.Initialize(bad_limit).code == KYTESTORE_INVALID_ARGUMENT);
  for (auto bad : {"example", ":80", "bad:0", "bad:65536", "ok:80,", "a:80,,b:90", "bad host:42"})
    assert(sdk.Initialize({bad}).code == KYTESTORE_INVALID_ARGUMENT);
  assert(sdk.Initialize({std::string_view("a:123\0,b:456", 12)}).code == KYTESTORE_INVALID_ARGUMENT);
  assert(sdk.Initialize({"127.0.0.1:1,127.0.0.1:2"}).ok());
  assert(sdk.Initialize({"127.0.0.1:2"}).code == KYTESTORE_INVALID_ARGUMENT);
  assert(sdk.CreateBlob(options, created).code == KYTESTORE_UNAVAILABLE);
  assert(!created.high && !created.low);
#ifdef KYTE_HAS_PHOTON
  constexpr auto open_failure = KYTESTORE_UNAVAILABLE;
#else
  constexpr auto open_failure = KYTESTORE_UNSUPPORTED;
#endif
  assert(sdk.OpenBlob(id, BlobOpenMode::Append, handle).code == open_failure);
  assert(sdk.StatBlob(id, stat).code == KYTESTORE_UNAVAILABLE);
  assert(sdk.TruncateBlob(id, 0).code == KYTESTORE_UNAVAILABLE);
  assert(sdk.TruncateBlob(id, 17).code == KYTESTORE_UNAVAILABLE);
  assert(sdk.TruncateBlob(id, UINT64_MAX).code == KYTESTORE_UNAVAILABLE);
  assert(sdk.DeleteBlob(id).code == KYTESTORE_UNAVAILABLE);
  assert(sdk.CreateBlob({BlobCreateOptions::kMaxCapacityBytes + 1, ReplicaType::Replica, "too-large", {}, 1}, created)
                 .code == KYTESTORE_OUT_OF_RANGE &&
         !created.low);
  assert(sdk.CreateBlob({0, ReplicaType::Replica, "logs/test"}, created).code == KYTESTORE_INVALID_ARGUMENT);
  assert(sdk.OpenBlob(id, BlobOpenMode::ReadOnly, handle).code == open_failure);
  assert(sdk.StatBlob({}, stat).code == KYTESTORE_INVALID_ARGUMENT);
  assert(sdk.TruncateBlob({}, 17).code == KYTESTORE_INVALID_ARGUMENT);
  uint64_t first = 88;
  assert(sdk.FTruncateBlob(id, UINT64_MAX, first).code == KYTESTORE_UNAVAILABLE && first == 0);
  for (auto partial : {BlobId{0, 2}, BlobId{1, 0}}) {
    first = 88;
    assert(sdk.FTruncateBlob(partial, 0, first).code == KYTESTORE_INVALID_ARGUMENT && first == 0);
    assert(sdk.DeleteBlob(partial).code == KYTESTORE_INVALID_ARGUMENT);
  }
  uint64_t synced_end = 12;
  assert(handle.SyncBlobMeta(synced_end).code == KYTESTORE_CLOSED && synced_end == 0);
  assert(handle.Append("data", append).code == KYTESTORE_CLOSED);
  assert(append.offset == UINT64_MAX && append.length == 0);
  append = {24, 8};
  assert(handle.AppendAsync("data", append, done).code == KYTESTORE_CLOSED);
  assert(append.offset == UINT64_MAX && append.length == 0 && done.count == 0);
  char byte = 'x';
  size_t count = 1;
  assert(handle.PRead(0, &byte, 1, count).code == KYTESTORE_CLOSED && count == 0 && byte == 'x');
  assert(handle.PReadAsync(0, &byte, 1, count, done).code == KYTESTORE_CLOSED);
  assert(done.count == 0);
  synced_end = 17;
  assert(handle.SyncBlobMetaAsync(synced_end, done).code == KYTESTORE_CLOSED && !synced_end && !done.count);
  assert(handle.Close().ok());
  assert(handle.CloseAsync(done).ok() && done.count == 1);
  assert(handle.Close().ok());
  InstanceAdmissionAndAffinity();
  ReadSourceHealth();
  SharedDiskHealth();
  CompletionSemantics();
  BlobNames();
  BlobIds();
  return 0;
}
}  // namespace kytestore::tests::blob_sdk
