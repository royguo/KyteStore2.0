#include "client/sdk_job_cache.h"

#include <photon/photon.h>
#include <photon/thread/thread11.h>

#include <array>
#include <atomic>
#include <cassert>
#include <cerrno>
#include <chrono>
#include <cstdint>
#include <latch>
#include <thread>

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

int Entry(int, char**) {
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
