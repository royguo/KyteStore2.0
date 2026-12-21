#include <chrono>
#include <future>
#include <stdexcept>

#include "../check.h"
#include "components/runtime_loop.h"
#include "components/timed_worker.h"
#include "resources.h"
#include "runtime.h"
#include "sdk/io/write_queue.h"

namespace neofs::test {
using namespace std::chrono_literals;
using sdk::internal::PendingWrites;
using sdk::internal::WriteQueue;

static ClientStats Limits() {
  ClientStats limits;
  limits.work_bytes = 16 << 20;
  limits.settings.async_write_workers = 2;
  limits.settings.async_write_depth = 64;
  return limits;
}

static void Closed() {
  Client c;
  CHECK(c.PWriteAsync({}, 0, "data").get().code == KYTESTORE_CLOSED);
  Options options;
  options.resources = {4, 128 << 20};
  Resources r;
  OK(SizeResources(options, options.resources, false, r));
  CHECK(r.client.async_write_workers == 2 && r.client.async_write_depth == 256);
  for (auto depth : {0u, 4097u}) {
    options.async_write_depth = depth;
    CHECK(SizeResources(options, options.resources, false, r).code == KYTESTORE_INVALID_ARGUMENT);
  }
  options.async_write_depth = 1;
  OK(SizeResources(options, options.resources, false, r));
  CHECK(r.client.async_write_workers == 1);
  options.async_write_workers = 17;
  CHECK(SizeResources(options, options.resources, false, r).code == KYTESTORE_INVALID_ARGUMENT);
}

// Hold shard zero in an append. Two pending overwrites must stay ordered,
// but an independent shard must finish even when the first queue is full.
static void OrderAndBackpressure() {
  auto limits = Limits();
  limits.settings.async_write_depth = 4;
  OpenToken a{1ull << 16, kSingleWriterToken | 7}, b{(1ull << 16) | 1, kSingleWriterToken | 8};
  auto pending = std::make_shared<PendingWrites>();
  std::promise<void> entered;
  kytestore::BlobSdkEvent release;
  int calls = 0;
  WriteQueue q(OneWorker(), limits, [&](OpenToken file, std::span<const WriteRange> rows) -> Status {
    if (file.token == b.token) return {};
    if (++calls == 1) {
      entered.set_value();
      OK(release.WaitFor(3s));
    } else if (calls == 3) {
      CHECK(rows.size() == 1 && rows[0].offset == 4 && rows[0].data == "patch");
    } else {
      CHECK(rows.size() == 2 && rows[0].offset == 0 && rows[1].offset == 0);
      CHECK(rows[0].data.front() == 'b' && rows[1].data.front() == 'c');
    }
    return {};
  });
  std::string block(kMaxFileBytes, 'a');
  auto first = q.Submit(a, 0, block, pending, {});
  entered.get_future().wait();
  block[0] = 'b';
  auto next = q.Submit(a, 0, block, pending, {});
  block[0] = 'c';
  auto last = q.Submit(a, 0, block, pending, {});
  block[0] = 'd';
  CHECK(next.wait_for(0ms) == std::future_status::timeout);
  OK(q.Submit(b, 0, block, pending, {}).get());
  auto other = q.Submit(a, 4, "patch", pending, {});
  CHECK(q.Submit(a, 8, "x", pending, {}).get().code == KYTESTORE_BUSY);
  auto barrier = std::async(std::launch::async, [pending] { return pending->Wait(); });
  CHECK(barrier.wait_for(0ms) == std::future_status::timeout);
  release.Signal();
  OK(first.get());
  OK(next.get());
  OK(last.get());
  OK(other.get());
  OK(barrier.get());
  CHECK(calls == 3);
  q.Statistics(limits);
  CHECK(limits.async_writes == 5 && limits.write_groups == 4 && limits.write_rejected == 1);
}

static void Timer() {
  components::TimerQueue<components::RuntimeLoop> worker(2, OneWorker());
  std::promise<void> fired;
  auto done = fired.get_future();
  CHECK(worker.Post([] { CHECK(false); }, 1h));
  CHECK(worker.Post([&] { fired.set_value(); }));
  CHECK(done.wait_for(3s) == std::future_status::ready);
  CHECK(worker.Post([] { CHECK(false); }, 2h));
  CHECK(!worker.Post([] { CHECK(false); }));
  worker.Stop();
  CHECK(!worker.Post([] { CHECK(false); }));
}
static void DroppedFuture() {
  auto stats = Limits();
  auto pending = std::make_shared<PendingWrites>();
  std::future<Status> last;
  {
    WriteQueue q(OneWorker(), stats,
                 [](OpenToken, std::span<const WriteRange>) -> Status { throw std::runtime_error("lost"); });
    CHECK(q.Submit({}, INT64_MAX, "x", pending, {}).get().code == KYTESTORE_INVALID_ARGUMENT);
    CHECK(q.Submit({}, 0, std::string(kMaxRangeBytes + 1, 'x'), pending, {}).get().code == KYTESTORE_REQUEST_TOO_LARGE);
    q.Submit({}, 0, "unobserved", pending, {});
    last = q.Submit({}, 0, "pending", pending, {});
  }
  CHECK(last.get().code == KYTESTORE_OUTCOME_UNKNOWN);
  CHECK(pending->Wait().code == KYTESTORE_OUTCOME_UNKNOWN);
  OK(pending->Wait());
  stats.work_bytes = 64;
  WriteQueue full(OneWorker(), stats, [](OpenToken, auto) -> Status {
    CHECK(false);
    return {};
  });
  CHECK(full.Submit({}, 0, "no space", pending, {}).get().code == KYTESTORE_BUSY);
  OK(pending->Wait());
}
}  // namespace neofs::test

int main() {
  neofs::test::Closed();
  neofs::test::Timer();
  neofs::test::OrderAndBackpressure();
  neofs::test::DroppedFuture();
}
