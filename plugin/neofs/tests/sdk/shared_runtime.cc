#include <array>
#include <atomic>
#include <barrier>
#include <chrono>
#include <stdexcept>

#include "components/runtime_call.h"
#include "components/runtime_mutex.h"
#include "components/timed_worker.h"
#include "peer_bootstrap.h"
#include "runtime.h"
#include "sdk/io/batch.h"
#include "sdk/io/read_queue.h"
#include "sdk/io/write_queue.h"
#include "sdk/lease/token_renewal.h"

namespace neofs::test {
using namespace std::chrono_literals;
using namespace sdk::internal;
using kytestore::BlobSdkEvent;
using kytestore::BlobSdkRuntime;

static BlobSdkRuntime::Stats Idle(const BlobSdkRuntime& runtime) {
  BlobSdkRuntime::Stats stats{};
  auto end = std::chrono::steady_clock::now() + 5s;
  do {
    OK(runtime.GetStats(stats));
    if (!stats.plugin_tasks) return stats;
    CHECK(std::chrono::steady_clock::now() < end);
    std::this_thread::sleep_for(1ms);
  } while (true);
}

static ClientStats Limits() {
  ClientStats stats;
  stats.max_calls = stats.parallelism = 4;
  stats.settings.async_write_workers = 2;
  stats.settings.async_write_depth = 8;
  stats.settings.async_read_workers = 2;
  stats.settings.async_read_depth = 16;
  stats.settings.max_reads_per_rpc = 8;
  stats.work_bytes = 16ull << 20;
  return stats;
}

// A plain calling thread borrows one task. A nested write/flush must
// keep that task even if no other runtime admission slot is available.
static void ApplicationBoundary() {
  auto runtime = OneWorker();
  const auto caller = std::this_thread::get_id();
  unsigned calls = 0;
  OK(components::RuntimeCall(runtime, [&] {
    CHECK(runtime.CurrentWorker() == 0 && std::this_thread::get_id() != caller);
    BlobSdkEvent progress;
    OK(runtime.Post([progress](auto code) noexcept {
      CHECK(!code);
      progress.Signal();
    }));
    return components::RuntimeCall(runtime, [&] {
      CHECK(runtime.CurrentWorker() == 0);
      ++calls;
      return progress.WaitFor(3s);
    });
  }));
  CHECK(calls == 1 && Idle(runtime).plugin_completed == 2);
  CHECK(components::RuntimeCall(runtime, []() -> Status { throw std::bad_alloc(); }).code == KYTESTORE_OUT_OF_MEMORY);
  CHECK(components::RuntimeCall(runtime, []() -> Status { throw std::runtime_error("test"); }).code ==
        KYTESTORE_INTERNAL);
  OK(components::RuntimeCall(runtime, [] { return Status{}; }));
}

static void PeerRegistrationBackoff() {
  auto runtime = OneWorker();
  std::atomic<bool> progressed{false};
  OK(components::RuntimeCall(runtime, [&] {
    unsigned attempts = 0;
    return RegisterPeer(1, [&]() -> Status {
      if (++attempts == 1) {
        OK(runtime.Post([&](auto code) noexcept {
          CHECK(!code && runtime.CurrentWorker() == 0);
          progressed = true;
        }));
      } else if (progressed) {
        return {};
      }
      return {KYTESTORE_BUSY, {}, KYTESTORE_CONFLICT};
    });
  }));
  CHECK(Idle(runtime).plugin_completed == 2 && progressed);
}

// The application, read queue, fanout and a nested dispatch all share one
// worker. Each dependency deliberately waits for a different coroutine.
static void Nested() {
  auto runtime = OneWorker();
  InodeClient ops;
  Dispatcher batches(3, runtime);
  BlobSdkEvent done;
  OK(runtime.Post([&](auto code) noexcept {
    CHECK(!code && runtime.CurrentWorker() == 0);
    auto thread = std::this_thread::get_id();
    {
      ReadQueue queue(runtime, ops, Limits(), 1, [&](DirectoryRef, Inode&) -> Status {
        CHECK(runtime.CurrentWorker() == 0 && thread == std::this_thread::get_id());
        BlobSdkEvent second;
        std::array<std::atomic<unsigned>, 12> seen{};
        auto s = batches.Parallel(4, [&](size_t n) {
          if (n == 0) OK(second.WaitFor(3s));
          if (n == 1) second.Signal();
          OK(batches.Parallel(3, [&](size_t i) {
            CHECK(thread == std::this_thread::get_id());
            ++seen[3 * n + i];
            return Status{};
          }));
          return Error(n == 0 ? KYTESTORE_IO_TIMEOUT : KYTESTORE_CRC_FAILED);
        });
        for (auto& count : seen) CHECK(count == 1);
        return s;
      });
      CHECK(queue.WaitPoint("/", "file", 0, 1, false).status.code == KYTESTORE_IO_TIMEOUT);
      // Joining the otherwise idle read lane must also yield the worker.
    }
    done.Signal();
  }));
  OK(done.WaitFor(5s));
  auto stats = Idle(runtime);
  CHECK(stats.plugin_completed == 4 && stats.io_threads == 1 && !stats.control_threads);
}

// Occupy every stack credit. A queue that cannot start must return BUSY and
// remain reusable. An already-admitted batch still visits every index once.
static void Saturation() {
  auto runtime = OneWorker();
  auto limit = Idle(runtime).plan.plugin_task_limit;
  CHECK(limit > 1);
  BlobSdkEvent release;
  for (uint32_t i = 0; i < limit; ++i)
    OK(runtime.Post([release](auto code) noexcept {
      CHECK(!code);
      OK(release.WaitFor(5s));
    }));
  InodeClient ops;
  {
    ReadQueue queue(runtime, ops, Limits(), 1, [&](DirectoryRef, Inode&) -> Status {
      CHECK(runtime.CurrentWorker() == 0);
      return Error(KYTESTORE_NOT_FOUND);
    });
    CHECK(components::RuntimeCall(runtime, [] { return Status{}; }).code == KYTESTORE_BUSY);
    CHECK(queue.Point("/", "busy", 0, 1, false).get().status.code == KYTESTORE_BUSY);
    components::Fanout helpers(runtime);
    size_t visits = 0;
    helpers.Run(48, 4,
                [&](size_t i) { CHECK(runtime.CurrentWorker() == BlobSdkRuntime::kAnyWorker && visits++ == i); });
    CHECK(visits == 48);
    auto pending = std::make_shared<PendingWrites>();
    WriteQueue writes(runtime, Limits(), [](auto, auto) { return Status{}; });
    components::TimerQueue<components::RuntimeLoop> timer(1, runtime);
    TokenRenewal tokens([](auto, auto, auto) { return Status{}; });
    OpenToken key{1ull << 16, kSingleWriterToken | 1};
    CHECK(writes.Submit(key, 0, "x", pending, {}).get().code == KYTESTORE_BUSY);
    OK(pending->Wait());
    CHECK(!timer.Post([] { CHECK(false); }));
    CHECK(tokens.Start(runtime).code == KYTESTORE_BUSY);
    release.Signal();
    auto stats = Idle(runtime);
    CHECK(stats.plugin_completed == limit && stats.plugin_rejected == 6);
    OK(writes.Submit(key, 0, "ok", pending, {}).get());
    CHECK(timer.Post([] { CHECK(false); }, 1h));
    OK(tokens.Start(runtime));
    CHECK(queue.Point("/", "again", 0, 1, false).get().status.code == KYTESTORE_NOT_FOUND);
  }
  CHECK(Idle(runtime).plugin_completed == limit + 4);
}

// Block a helper on input while the caller throws. Drain must still service
// that request, wait for the helper and let the next plan borrow its slot.
static void BorrowedInput() {
  auto runtime = OneWorker();
  components::Fanout helpers(runtime);
  BlobSdkEvent entered;
  components::FanoutGroup group;
  const auto caller = std::this_thread::get_id();
  bool returned = false;
  try {
    helpers.Run(
        2, 2,
        [&](size_t i) {
          if (!i) {
            OK(entered.WaitFor(3s));
            throw std::runtime_error("caller");
          }
          CHECK(runtime.CurrentWorker() == 0);
          entered.Signal();
          group.OnCaller([&] {
            CHECK(std::this_thread::get_id() == caller);
            returned = true;
          });
        },
        {}, &group);
    CHECK(false);
  } catch (const std::runtime_error& e) {
    CHECK(returned && std::string_view(e.what()) == "caller");
  }
  components::FanoutGroup next;
  BlobSdkEvent ready;
  try {
    helpers.Run(
        2, 2,
        [&](size_t i) {
          if (!i) {
            OK(ready.WaitFor(3s));
            return;
          }
          ready.Signal();
          next.OnCaller([] { throw std::logic_error("input"); });
        },
        {}, &next);
    CHECK(false);
  } catch (const std::logic_error& e) {
    CHECK(std::string_view(e.what()) == "input");
  }
  CHECK(Idle(runtime).plugin_completed == 2);
}

// The caller must service another file's pull between two frames of a
// long upload. A child on this single worker runs only once the helper parks.
static void InterleavedInputs() {
  auto runtime = OneWorker();
  components::Fanout helpers(runtime);
  components::FanoutGroup group;
  BlobSdkEvent parked;
  std::string frames;
  helpers.Run(
      2, 2,
      [&](size_t i) {
        if (!i) {
          OK(parked.WaitFor(3s));
          group.OnCaller([&] { frames += "caller"; });
          CHECK(frames == "helpercaller");
          return;
        }
        OK(runtime.Post([parked](auto code) noexcept {
          CHECK(!code);
          parked.Signal();
        }));
        group.OnCaller([&] { frames += "helper"; });
      },
      {}, &group);
  CHECK(Idle(runtime).plugin_completed == 2);
}

// Simulate a successful Post followed by stack allocation failure. Both
// accepted jobs must settle once, with no dispatch on the failing worker.
class FailedWorker {
 public:
  using Condition = std::condition_variable;
  explicit FailedWorker(std::function<void()>& fail, std::promise<void>* posted = nullptr)
      : posted_(posted), fail_(fail) {}
  void Reserve(unsigned) {}
  size_t Size() const { return fail_ ? 1 : 0; }
  void Wake(Condition&) {}
  void Join() {}
  bool Start(auto, auto failed) {
    fail_ = [failed] { failed([](auto& job) { job.failed = true; }); };
    if (posted_) posted_->set_value();
    return true;
  }

 private:
  std::promise<void>* posted_;   // Optional handshake for a blocked producer.
  std::function<void()>& fail_;  // Failure injected by the test after both admissions.
};

static void FailedStart() {
  struct Task {
    unsigned* count;                // Owned by the driver through queue destruction.
    uint64_t weight = 1;            // One byte of synthetic budget.
    std::optional<uint32_t> key{};  // Unkeyed reads.
    bool failed = false;            // The continuation reported failed startup.
    void Publish() {
      CHECK(failed);
      ++*count;
    }
  };
  std::function<void()> fail;
  unsigned completed = 0;
  {
    components::BatchQueue<Task, FailedWorker> queue(
        1, 2, 2, [](auto, auto) { return 1; }, [](auto&) { CHECK(false); }, 1, components::KeyOrder::Parallel,
        FailedWorker(fail));
    CHECK(queue.Push(Task{&completed}) && queue.Push(Task{&completed}));
    fail();
    CHECK(!queue.Push(Task{&completed}));
  }
  CHECK(completed == 2);
  // A publication owns a pending Blob callback. Failed startup must return
  // ownership to its producer without completing or losing that callback.
  fail = {};
  std::promise<void> posted;
  components::BatchQueue<Task, FailedWorker, true> publisher(
      1, 2, 2, [](auto, auto) { return 1; }, [](auto&) { CHECK(false); }, 1, components::KeyOrder::Serial,
      FailedWorker(fail, &posted));
  auto admission = std::async(std::launch::async, [&] { return publisher.Push(Task{&completed}); });
  CHECK(posted.get_future().wait_for(3s) == std::future_status::ready);
  fail();
  CHECK(admission.wait_for(3s) == std::future_status::ready && !admission.get());
  CHECK(completed == 2);
}

static void BackgroundProgress() {
  auto runtime = OneWorker();
  BlobSdkEvent entered, release, complete;
  auto pending = std::make_shared<PendingWrites>();
  OpenToken key{1ull << 16, kSingleWriterToken | 11};
  {
    components::TimerQueue<components::RuntimeLoop> timer(2, runtime);
    CHECK(timer.Post([] { CHECK(false); }, 1h));
    WriteQueue writes(runtime, Limits(), [&](auto, auto) {
      CHECK(runtime.CurrentWorker() == 0);
      entered.Signal();
      OK(release.WaitFor(3s));
      return Error(KYTESTORE_IO_TIMEOUT);
    });
    auto result = writes.Submit(key, 0, "a", pending, {});
    OK(entered.WaitFor(3s));
    OK(runtime.Post([&](auto code) noexcept {
      CHECK(!code && pending->Wait().code == KYTESTORE_IO_TIMEOUT);
      OK(pending->Wait());
      complete.Signal();
    }));
    std::atomic<unsigned> calls{};
    TokenRenewal renewal(
        [&](auto shard, auto keys, auto) {
          CHECK(runtime.CurrentWorker() == 0 && !shard && keys.size() == 1 && keys[0].token == key.token);
          // Loss of a renewal task after it left the heap must not strand the token.
          if (++calls == 1) throw std::bad_alloc{};
          if (calls == 2) CHECK(timer.Post([release] { release.Signal(); }, 1ms));
          return Status{};
        },
        5ms);
    OK(renewal.Start(runtime));
    auto ticket = renewal.Track(key);
    OK(complete.WaitFor(5s));
    CHECK(result.get().code == KYTESTORE_IO_TIMEOUT && calls >= 2);
  }
  CHECK(Idle(runtime).plugin_completed == 4);
}

static void PublicationBarrier() {
  auto runtime = OneWorker();
  components::RuntimeMutex gate;
  BlobSdkEvent held, waiting, finished;
  OK(runtime.Post([&](auto code) noexcept {
    CHECK(!code);
    std::lock_guard owner(gate);
    held.Signal();
    OK(waiting.WaitFor(3s));
  }));
  OK(held.WaitFor(3s));
  OK(runtime.Post([&](auto code) noexcept {
    CHECK(!code);
    waiting.Signal();
    std::lock_guard barrier(gate);
    finished.Signal();
  }));
  OK(finished.WaitFor(5s));
  CHECK(Idle(runtime).plugin_completed == 2);
}
static void CallerProgress() {
  components::Fanout pool(OneWorker());
  std::barrier active(3);
  kytestore::BlobSdkEvent release;
  std::thread first([&] {
    pool.Run(2, 2, [&](size_t) {
      active.arrive_and_wait();
      release.Wait();
    });
  });
  active.arrive_and_wait();
  auto caller = std::this_thread::get_id();
  unsigned local = 0;
  unsigned reservations = 0;
  pool.Run(
      7, 2,
      [&](size_t i) {
        CHECK(std::this_thread::get_id() == caller && i == local);
        ++local;
      },
      [&] {
        ++reservations;
        return true;
      });
  CHECK(local == 7 && !reservations);
  release.Signal();
  first.join();
  std::array<std::atomic<unsigned>, 64> counts{};
  std::vector<std::thread> callers;
  for (unsigned i = 0; i < 12; i++)
    callers.emplace_back([&] {
      for (unsigned j = 0; j < 40; ++j) pool.Run(counts.size(), 4, [&](size_t n) { ++counts.at(n); });
    });
  for (auto& c : callers) c.join();
  for (auto& count : counts) CHECK(count == 480);
  bool caught = false;
  try {
    pool.Run(6, 3, [](size_t i) {
      if (i == 2) throw std::runtime_error("interrupted");
    });
  } catch (const std::runtime_error&) {
    caught = true;
  }
  CHECK(caught);
  pool.Run(1, 1, [&](size_t) { ++local; });
  CHECK(local == 8);
}

}  // namespace neofs::test

int main() {
  neofs::test::CallerProgress();
  neofs::test::ApplicationBoundary();
  neofs::test::PeerRegistrationBackoff();
  neofs::test::Nested();
  neofs::test::Saturation();
  neofs::test::BorrowedInput();
  neofs::test::InterleavedInputs();
  neofs::test::FailedStart();
  neofs::test::PublicationBarrier();
  neofs::test::BackgroundProgress();
}
