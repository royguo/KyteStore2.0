#include "client/sdk_job_cache.h"

#include <photon/photon.h>
#include <photon/thread/thread11.h>

#include <array>
#include <atomic>
#include <cassert>
#include <cerrno>
#include <chrono>
#include <cstdint>
#include <future>
#include <latch>
#include <thread>

#include "client/cooperative_condition.h"
#include "client/sdk_runtime.h"

namespace kytestore::tests::sdk_job_cache {
using Cache = client::SdkJobCache<int>;

static void Handoff() {
  Cache cache;
  int item = 1;
  assert(!cache.Resume(&item));
  assert(!cache.Wait(1));
  assert(!cache.Resume(&item));

  std::array<photon::join_handle*, Cache::kCapacity> joins;
  std::array<int*, Cache::kCapacity> received{};
  for (size_t i = 0; i < joins.size(); ++i) {
    auto* thread = photon::thread_create11([&, i] { received[i] = cache.Wait(UINT64_MAX); });
    joins[i] = photon::thread_enable_join(thread);
    photon::thread_yield_to(thread);
  }
  // The next idle stack must retire immediately. Wake one waiter and stop the rest.
  assert(!cache.Wait(UINT64_MAX));
  assert(cache.Resume(&item));
  cache.Drain();
  for (auto* join : joins) photon::thread_join(join);
  for (size_t i = 0; i < received.size(); ++i) assert(received[i] == (i + 1 == received.size() ? &item : nullptr));
  assert(!cache.Resume(&item));
}

static void Withdraw() {
  Cache cache;
  int item = 2;
  int *a = nullptr, *b = nullptr;
  auto* first = photon::thread_create11([&] { a = cache.Wait(UINT64_MAX); });
  auto* first_join = photon::thread_enable_join(first);
  photon::thread_yield_to(first);
  auto* second = photon::thread_create11([&] { b = cache.Wait(UINT64_MAX); });
  auto* second_join = photon::thread_enable_join(second);
  photon::thread_yield_to(second);
  // A timed-out non-tail waiter must withdraw without leaving a pointer to a dead stack.
  photon::thread_interrupt(first, ETIMEDOUT);
  photon::thread_join(first_join);
  assert(!a);
  // This time dispatch wins after the wait became runnable but before it resumed.
  photon::thread_interrupt(second, ETIMEDOUT);
  assert(cache.Resume(&item));
  photon::thread_join(second_join);
  assert(b == &item && !cache.Resume(&item));
}

struct Probe {
  std::atomic<bool> invoked = false;  // Each submission must run exactly once.
  std::latch* completed;              // Owned by the submitting thread for this wave.
};

static void Check(void* arg, bool started) {
  auto& probe = *static_cast<Probe*>(arg);
  assert(started && !probe.invoked.exchange(true));
  auto* ctx = kytestore_io_current();
  assert(ctx && !ctx->in_callback && ctx->blob_deadline_us == UINT64_MAX && !ctx->client_deadline_us &&
         !ctx->receipt_deadline_us);
  ctx->in_callback = true;
  ctx->blob_deadline_us = ctx->client_deadline_us = ctx->receipt_deadline_us = 1;
  probe.completed->count_down();
}

static void RunWaves(kytestore_io_group group) {
  for (size_t wave = 0; wave < 24; ++wave) {
    std::array<Probe, 96> probes;
    std::latch done(probes.size());
    for (size_t i = 0; i < probes.size(); ++i) {
      probes[i].completed = &done;
      // Interleave cold jobs of a different stack size with eligible ones.
      const auto stack = kKyteBlobJobStackBytes * (1 + (i % 37 == 0));
      assert(kytestore_io_post_shared(group, stack, Check, &probes[i]) == KYTESTORE_OK);
    }
    done.wait();
    for (auto& probe : probes) assert(probe.invoked.load());
    if (wave == 12) std::this_thread::sleep_for(std::chrono::microseconds(3 * Cache::kIdleUs));
  }
}

static void NestedJobs(bool control) {
  using Group = kytestore_io_group;
  kytestore_io_pool* pool = nullptr;
  assert(!kytestore_io_pool_create_blob(1, 2, 10000, control, false, &pool));
  struct Context {
    kytestore_io_pool* pool;             // The submitting SDK.
    bool control;                        // True when blocking operations have a dedicated worker.
    std::latch done{1};                  // Wait for parent to observe the child's result.
    client::CooperativeCondition ready;  // Await the child on the same event loop.
    std::mutex mutex;                    // Guards completed.
    bool completed = false;              // The native operation returned.
    std::thread::id parent;              // Parent's Photon thread.
  } task{pool, control};
  assert(!kytestore_io_post_blob(
      pool, Group::kRequests, kKyteBlobJobStackBytes,
      [](void* p, bool started) {
        auto& t = *static_cast<Context*>(p);
        assert(started);
        t.parent = std::this_thread::get_id();
        assert(!kytestore_io_post_blob(
            t.pool, Group::kUnits, kKyteBlobJobStackBytes,
            [](void* ptr, bool ok) {
              auto& c = *static_cast<Context*>(ptr);
              assert(ok && c.parent == std::this_thread::get_id());
              assert(!kytestore_io_call_native(
                  [](void* data) {
                    auto& child = *static_cast<Context*>(data);
                    assert((std::this_thread::get_id() != child.parent) == child.control);
                  },
                  ptr));
              std::lock_guard lock(c.mutex);
              c.completed = true;
              c.ready.notify_all();
            },
            p));
        std::unique_lock lock(t.mutex);
        assert(t.ready.wait_for(lock, std::chrono::seconds(3), [&] { return t.completed; }));
        lock.unlock();
        t.done.count_down();
      },
      &task));
  task.done.wait();
  auto stats = kytestore_io_pool_workers(pool);
  assert(stats.control == unsigned(control) && stats.requests == 1 && stats.units == 1 && stats.local == 1);
  kytestore_io_pool_destroy(pool);
}

// A blocked control call must leave its only Photon worker available for IO.
// A second SDK must also be able to use its own control thread immediately.
static void ControlIsolation() {
  using Group = kytestore_io_group;
  kytestore_io_pool* pools[2]{};
  for (auto& pool : pools) assert(!kytestore_io_pool_create_blob(1, 1, 10000, true, false, &pool));
  struct Gate {
    std::promise<void> entered;  // First control thread is blocked until the test releases it.
    std::promise<void> unlock;   // Permission to return from the synchronous operation.
    std::promise<void> other;    // Completion of a different SDK's control request.
    std::promise<void> io;       // Completion on the first SDK's only Photon worker.
  } gate;
  auto wait = [](std::promise<void>& done) {
    assert(done.get_future().wait_for(std::chrono::seconds(5)) == std::future_status::ready);
  };
  assert(!kytestore_io_post_blob(
      pools[0], Group::kRequests, kKyteBlobJobStackBytes,
      [](void* arg, bool ok) {
        assert(ok &&
               !kytestore_io_call_native(
                   [](void* p) {
                     auto& g = *static_cast<Gate*>(p);
                     g.entered.set_value();
                     assert(g.unlock.get_future().wait_for(std::chrono::seconds(12)) == std::future_status::ready);
                   },
                   arg));
      },
      &gate));
  wait(gate.entered);
  assert(!kytestore_io_post_blob(
      pools[0], Group::kRequests, kKyteBlobJobStackBytes,
      [](void* arg, bool ok) {
        assert(ok);
        static_cast<Gate*>(arg)->io.set_value();
      },
      &gate));
  assert(!kytestore_io_post_blob(
      pools[1], Group::kRequests, kKyteBlobJobStackBytes,
      [](void* arg, bool ok) {
        assert(ok && !kytestore_io_call_native([](void* p) { static_cast<Gate*>(p)->other.set_value(); }, arg));
      },
      &gate));
  wait(gate.io);
  wait(gate.other);
  gate.unlock.set_value();
  for (auto* pool : pools) kytestore_io_pool_destroy(pool);
}

int Entry(int, char**) {
  ControlIsolation();
  NestedJobs(false);
  NestedJobs(true);
  assert(photon::init(photon::INIT_EVENT_EPOLL, photon::INIT_IO_NONE) == 0);
  Handoff();
  Withdraw();
  photon::fini();
  std::thread requests(RunWaves, kytestore_io_group::kRequests);
  RunWaves(kytestore_io_group::kUnits);
  requests.join();
  return 0;
}
}  // namespace kytestore::tests::sdk_job_cache
