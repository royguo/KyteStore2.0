#include <array>
#include <atomic>
#include <cassert>
#include <chrono>
#include <thread>

#include "kytestore/cpp/runtime.h"
#include "ut/common/blob_peer_fixture.h"

namespace kytestore::tests::blob_runtime {
using namespace std::chrono_literals;

// Wait for callback return, which can be slightly later than its application-level notification.
static BlobSdkRuntime::Stats Drain(const BlobSdkRuntime& runtime, uint64_t count) {
  BlobSdkRuntime::Stats stats{};
  const auto end = std::chrono::steady_clock::now() + 10s;
  for (;;) {
    assert(runtime.GetStats(stats).ok());
    if (stats.plugin_tasks == 0 && stats.plugin_completed == count) return stats;
    assert(std::chrono::steady_clock::now() < end);
    std::this_thread::sleep_for(1ms);
  }
}

static void Invalid() {
  BlobSdkRuntime runtime;
  Sdk sdk;
  BlobSdkRuntime::Stats stats{};
  assert(sdk.GetRuntime(runtime).code == KYTESTORE_CLOSED);
  assert(runtime.GetStats(stats).code == KYTESTORE_CLOSED);
  assert(runtime.CurrentWorker() == BlobSdkRuntime::kAnyWorker);
  assert(runtime.Post([](auto) noexcept { assert(false); }).code == KYTESTORE_CLOSED);
  assert(kytestore_blob_runtime_post(nullptr, 0, {}) == KYTESTORE_CLOSED);
  assert(kytestore_blob_event_wait(nullptr, 0) == KYTESTORE_INVALID_ARGUMENT);
  assert(kytestore_blob_runtime_plan(1, 0, 0, 0, 0, nullptr) == KYTESTORE_INVALID_ARGUMENT);
  SdkOptions o;
  o.cpu_budget = 2;
  o.io_threads = 3;
  assert(Sdk::PlanRuntime(o, stats.plan).code == KYTESTORE_INVALID_ARGUMENT);
  o.io_threads = 1;
  o.max_inflight_rpcs = KYTESTORE_BLOB_MAX_INFLIGHT_RPCS + 1;
  assert(Sdk::PlanRuntime(o, stats.plan).code == KYTESTORE_INVALID_ARGUMENT);
  BlobSdkEvent event;
  assert(event.WaitFor(-1us).code == KYTESTORE_INVALID_ARGUMENT);
  assert(event.WaitFor(0us).code == KYTESTORE_DEADLINE_EXCEEDED);
  assert(event.WaitFor(std::chrono::microseconds::max()).code == KYTESTORE_INVALID_ARGUMENT);
  event.Signal();
  event.Signal();
  assert(event.WaitFor(0us).ok() && event.Wait().ok());
}

// An active parent parks while its children run on the same Photon loop. A
// native thread blocking the worker here would deadlock even on a larger host.
static void LocalChildren() {
  Sdk sdk;
  SdkOptions o{"127.0.0.1:1"};
  o.cpu_budget = 2;
  o.max_memory_bytes = 256ull << 20;
  assert(sdk.Initialize(o).ok());
  BlobSdkRuntime first, second;
  assert(sdk.GetRuntime(first).ok() && sdk.GetRuntime(second).ok());
  const auto idle = Drain(first, 0);
  assert(!idle.io_threads && !idle.control_threads && idle.plan.io_threads == 2 && idle.plan.control_threads == 0);
  auto never = [](auto) noexcept { assert(false); };
  assert(first.Post(never, 2).code == KYTESTORE_INVALID_ARGUMENT);
  BlobSdkEvent cancel, finished;
  assert(first.PostAfter(-1us, cancel, never).code == KYTESTORE_INVALID_ARGUMENT);
  assert(first.PostAfter(std::chrono::microseconds::max(), cancel, never).code == KYTESTORE_INVALID_ARGUMENT);
  auto parent = [=](auto code) noexcept {
    assert(code == KYTESTORE_OK && first.CurrentWorker() == 1 && second.CurrentWorker() == 1);
    assert(second.Post(never, 0).code == KYTESTORE_INVALID_ARGUMENT);
    BlobSdkEvent expired, cancelled;
    auto on_cancel = [=](auto result) noexcept {
      assert(result == KYTESTORE_CANCELLED && first.CurrentWorker() == 1);
      cancelled.Signal();
    };
    auto on_timeout = [=](auto result) noexcept {
      assert(result == KYTESTORE_OK && second.CurrentWorker() == 1);
      cancel.Signal();
      expired.Signal();
    };
    assert(second.PostAfter(1min, cancel, on_cancel).ok());
    assert(second.PostAfter(1ms, {}, on_timeout, 1).ok());
    assert(expired.WaitFor(4s).ok() && cancelled.WaitFor(4s).ok());
    assert(first.CurrentWorker() == 1);
    finished.Signal();
  };
  assert(first.Post(parent, 1).ok());
  assert(finished.WaitFor(10s).ok());
  const auto stats = Drain(second, 3);
  assert(stats.io_threads == 2 && stats.control_threads == 0 && !stats.plugin_rejected);
  assert(stats.memory_reserved_bytes > idle.memory_reserved_bytes);
  assert(stats.memory_reserved_bytes <= stats.plan.max_memory_bytes);
}

static void Admission() {
  Sdk sdk;
  SdkOptions o{"127.0.0.1:1"};
  o.cpu_budget = 1;
  o.max_memory_bytes = 32ull << 20;
  assert(sdk.Initialize(o).ok());
  BlobSdkRuntime runtime;
  assert(sdk.GetRuntime(runtime).ok());
  BlobSdkEvent release;
  const auto limit = Drain(runtime, 0).plan.plugin_task_limit;
  assert(limit && limit < 256);
  std::atomic<unsigned> calls{0};
  for (unsigned i = 0; i < limit; ++i) {
    auto accepted = runtime.Post([release, &calls](auto code) noexcept {
      assert(code == KYTESTORE_OK && release.WaitFor(8s).ok());
      ++calls;
    });
    assert(accepted.ok());
  }
  BlobSdkRuntime other;
  assert(sdk.GetRuntime(other).ok());
  assert(other.Post([](auto) noexcept { assert(false); }).code == KYTESTORE_BUSY);
  BlobSdkRuntime::Stats full{};
  assert(other.GetStats(full).ok() && full.plugin_tasks == limit && full.plugin_rejected == 1);
  assert(full.io_threads == 1 && !full.control_threads && !full.inflight_rpcs);
  std::string text;
  assert(sdk.GetMetricsText(text).ok());
  assert(text.find("kytestore_sdk_blob_plugin_tasks " + std::to_string(limit) + "\n") != text.npos);
  release.Signal();
  Drain(runtime, limit);
  assert(calls == limit);
  auto accepted = runtime.Post([&calls](auto code) noexcept {
    assert(code == KYTESTORE_OK);
    ++calls;
  });
  assert(accepted.ok());
  Drain(other, limit + 1);
  assert(calls == limit + 1);
}

// Race lazy pool creation and capacity checks. All views of one SDK must
// consume the same slots even if every producer asks for a different loop.
static void ConcurrentAdmission() {
  Sdk sdk;
  SdkOptions o{"127.0.0.1:1"};
  o.cpu_budget = 2;
  o.max_memory_bytes = 128ull << 20;
  assert(sdk.Initialize(o).ok());
  BlobSdkRuntime runtime;
  assert(sdk.GetRuntime(runtime).ok());
  const auto limit = Drain(runtime, 0).plan.plugin_task_limit;
  BlobSdkEvent start, release;
  std::atomic<unsigned> accepted{}, delivered{};
  std::array<std::thread, 6> producers;
  for (uint32_t i = 0; i < producers.size(); ++i) {
    producers[i] = std::thread([&, worker = i % 2] {
      BlobSdkRuntime view;
      assert(sdk.GetRuntime(view).ok());
      assert(start.WaitFor(5s).ok());
      for (uint32_t n = 0; n < limit; ++n) {
        const auto result = view.Post(
            [&, worker, view](auto code) noexcept {
              assert(code == KYTESTORE_OK && view.CurrentWorker() == worker);
              assert(release.WaitFor(8s).ok());
              assert(view.CurrentWorker() == worker);
              ++delivered;
            },
            worker);
        if (result.ok())
          ++accepted;
        else
          assert(result.code == KYTESTORE_BUSY);
      }
    });
  }
  start.Signal();
  for (auto& thread : producers) thread.join();
  assert(accepted == limit && !delivered);
  release.Signal();
  auto stats = Drain(runtime, limit);
  assert(stats.io_threads == 2 && stats.control_threads == 0 && delivered == limit);
  assert(stats.plugin_rejected == (producers.size() - 1) * limit);
  assert(!stats.inflight_rpcs && !stats.peak_inflight_rpcs);
}

// One scatter range crosses EOF. A stalled MS lookup must leave enough
// deadline for the cached range, even when both share the only IO worker.
static void PartialReadDuringControlOutage() {
  BlobSdkEvent lookup, release, done;
  blob_peer::BlobPeers peers(blob_peer::Fault::Healthy, "shared");
  const auto address = peers.CoordinatorAddress();
  Sdk sdk;
  SdkOptions options{address};
  options.cpu_budget = options.max_inflight_rpcs = 1;
  options.read_timeout_ms = 800;
  assert(sdk.Initialize(options).ok());
  BlobHandle reader;
  assert(sdk.OpenBlob(blob_peer::BlobPeers::kId, BlobOpenMode::ReadOnly, reader).ok());
  BlobSdkRuntime runtime;
  assert(sdk.GetRuntime(runtime).ok());
  peers.SetMapHook([lookup, release] {
    lookup.Signal();
    assert(release.WaitFor(5s).ok());
  });
  assert(runtime
             .Post([&reader, release, done](auto code) noexcept {
               assert(!code);
               char missing[2]{}, present = 0;
               BlobReadRange ranges[] = {{5, missing, 2}, {1, &present, 1}};
               auto result = reader.MultiPRead(ranges, 2);
               release.Signal();
               assert(!result.ok() && ranges[0].status.code && !ranges[0].bytes_read);
               assert(!ranges[1].status.code && ranges[1].bytes_read == 1 && present == 'h');
               done.Signal();
             })
             .ok());
  assert(lookup.WaitFor(3s).ok() && done.WaitFor(3s).ok());
  assert(reader.Close().ok());
}

// A missing MS response must not stall the only worker, even with a single
// physical RPC slot. Release it from a sibling, never from a timeout.
static void ParkControl() {
  BlobSdkEvent waiting, release, done;
  blob_peer::BlobPeers peers(blob_peer::Fault::Healthy, "control");
  const auto address = peers.CoordinatorAddress();
  Sdk sdk;
  SdkOptions options{address};
  options.cpu_budget = options.max_inflight_rpcs = 1;
  options.read_timeout_ms = 8000;
  assert(sdk.Initialize(options).ok());
  BlobSdkRuntime runtime;
  assert(sdk.GetRuntime(runtime).ok());
  peers.SetMapHook([waiting, release] {
    waiting.Signal();
    assert(release.WaitFor(5s).ok());
  });
  assert(runtime
             .Post([&sdk, runtime, done](auto code) noexcept {
               assert(!code && runtime.CurrentWorker() == 0);
               BlobHandle reader;
               assert(sdk.OpenBlob(blob_peer::BlobPeers::kId, BlobOpenMode::ReadOnly, reader).ok());
               assert(runtime.CurrentWorker() == 0 && reader.Close().ok());
               done.Signal();
             })
             .ok());
  assert(waiting.WaitFor(5s).ok());
  assert(runtime
             .Post([runtime, release](auto code) noexcept {
               assert(!code && runtime.CurrentWorker() == 0);
               release.Signal();
             })
             .ok());
  assert(done.WaitFor(5s).ok());
  auto snapshot = Drain(runtime, 2);
  assert(!snapshot.control_threads && snapshot.io_threads == 1);
}

static void SynchronousRead() {
  blob_peer::BlobPeers peers(blob_peer::Fault::Healthy, "shared");
  Sdk sdk;
  const auto address = peers.CoordinatorAddress();
  SdkOptions o{address};
  o.cpu_budget = 1;
  o.read_timeout_ms = 3000;
  o.max_inflight_rpcs = 1;
  assert(sdk.Initialize(o).ok());
  BlobHandle reader;
  assert(sdk.OpenBlob(blob_peer::BlobPeers::kId, BlobOpenMode::ReadOnly, reader).ok());
  BlobSdkRuntime runtime;
  assert(sdk.GetRuntime(runtime).ok());
  BlobSdkEvent finished;
  auto accepted = runtime.Post([&reader, runtime, finished](auto code) noexcept {
    assert(code == KYTESTORE_OK && runtime.CurrentWorker() == 0);
    char data[6];
    size_t got = 0;
    assert(reader.PRead(0, data, sizeof(data), got).ok());
    assert(got == sizeof(data) && std::string_view(data, got) == "shared");
    assert(runtime.CurrentWorker() == 0);
    finished.Signal();
  });
  assert(accepted.ok());
  assert(finished.WaitFor(10s).ok());
  const auto stats = Drain(runtime, 1);
  assert(stats.io_threads == 1 && !stats.control_threads && stats.peak_inflight_rpcs == 1);
  assert(!stats.inflight_rpcs && stats.dispatchers_per_disk_peak == 1);
  assert(reader.Close().ok());
}

static void RepeatedNotifications() {
  auto* event = kytestore_blob_event_create();
  assert(event);
  for (unsigned i = 0; i < 128; ++i) {
    auto before = kytestore_blob_event_sequence(event);
    assert(before == i);
    assert(kytestore_blob_event_timed_wait_after(event, before, 0) == KYTESTORE_DEADLINE_EXCEEDED);
    kytestore_blob_event_signal(event);
    assert(kytestore_blob_event_timed_wait_after(event, before, 0) == KYTESTORE_OK);
    assert(kytestore_blob_event_wait_after(event, before) == KYTESTORE_OK);
    assert(kytestore_blob_event_wait(event, 0) == KYTESTORE_OK);
  }
  kytestore_blob_event_release(event);
  assert(kytestore_blob_event_wait_after(nullptr, 1) == KYTESTORE_INVALID_ARGUMENT);
  Sdk sdk;
  SdkOptions o{"127.0.0.1:1"};
  o.cpu_budget = 1;
  BlobSdkRuntime runtime;
  assert(sdk.Initialize(o).ok() && sdk.GetRuntime(runtime).ok());
  std::mutex mutex;
  BlobSdkCondition changed;
  unsigned turn = 0;
  for (unsigned id : {0u, 1u}) {
    assert(runtime
               .Post([&, id](auto code) noexcept {
                 assert(!code);
                 for (unsigned i = id; i < 512; i += 2) {
                   std::unique_lock lock(mutex);
                   changed.wait(lock, [&] { return turn == i; });
                   ++turn;
                   changed.notify_all();
                 }
               })
               .ok());
  }
  std::unique_lock lock(mutex);
  changed.wait(lock, [&] { return turn == 512; });
  lock.unlock();
  assert(Drain(runtime, 2).io_threads == 1);
}

static void Lifetime() {
  BlobSdkEvent gate, finished;
  BlobSdkRuntime runtime;
  {
    Sdk sdk;
    SdkOptions o{"127.0.0.1:1"};
    o.cpu_budget = 1;
    assert(sdk.Initialize(o).ok() && sdk.GetRuntime(runtime).ok());
  }
  auto accepted = runtime.Post([gate, finished](auto code) noexcept {
    assert(code == KYTESTORE_OK && gate.WaitFor(5s).ok());
    finished.Signal();
  });
  assert(accepted.ok());
  runtime = {};
  gate.Signal();
  assert(finished.WaitFor(8s).ok());
}

int Entry(int, char**) {
  Invalid();
  LocalChildren();
  Admission();
  ConcurrentAdmission();
  ParkControl();
  PartialReadDuringControlOutage();
  SynchronousRead();
  RepeatedNotifications();
  Lifetime();
  return 0;
}
}  // namespace kytestore::tests::blob_runtime
