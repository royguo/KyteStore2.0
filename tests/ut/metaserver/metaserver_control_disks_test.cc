#include <cassert>
#include <condition_variable>

#include "metaserver/control_disks.h"

namespace kytestore::tests::meta_control_disks {
using namespace kyte;
using namespace kyte::meta;

class SlowDiscovery final : public coordinator::Membership {
 public:
  coordinator::Result Resolve(std::string_view, std::string_view disk, coordinator::ChunkServerEndpoint&, uint64_t,
                              uint64_t*) const override {
    assert(!kytestore_io_current());
    std::unique_lock lock(mutex);
    if (disk == "slow") {
      ++slow_lookups;
      progress.notify_all();
      assert(progress.wait_for(lock, std::chrono::seconds(5), [&] { return release; }));
    }
    return {coordinator::Code::kNotFound};
  }
  coordinator::CoordinatorHeartbeatReply Report(const coordinator::ChunkServerReport&, uint64_t) override {
    std::abort();
  }
  coordinator::Result ListDisks(const coordinator::DiskPage&, std::vector<coordinator::LiveDisk>&,
                                uint64_t) const override {
    std::abort();
  }
  mutable std::mutex mutex;
  mutable std::condition_variable progress;
  mutable unsigned slow_lookups = 0;
  bool release = false;
};

static void CheckColdDisks(bool one_cached_disk) {
  SlowDiscovery directory;
  ControlDisks disks(directory, "127.0.0.1:1", 3, one_cached_disk ? 1 : 3);
  struct Lookup {
    SlowDiscovery& directory;     // Owns the test gate for the first slow lookup.
    ControlDisks& disks;          // Production cache shared by the three callers.
    std::string_view disk;        // Disk identity used as the cache key.
    uint64_t timeout_us;          // Total attempt budget, including time waiting for an existing dial.
    kytestore_status_t result{};  // Status observed by this caller.
    control::ReplyHint hint{};    // Distinguishes a local wait from a confirmed negative Coordinator reply.
    bool done = false;            // Result is available under the directory mutex.
  };
  std::array<Lookup, 3> calls{
      {{directory, disks, "slow", 3000000}, {directory, disks, "slow", 50000}, {directory, disks, "other", 2000000}}};
  kytestore_io_pool* pool = nullptr;
  assert(kytestore_io_pool_create(1, 3, &pool) == KYTESTORE_OK);
  auto submit = [&](Lookup& lookup) {
    assert(kytestore_io_post(
               pool, 256U << 10,
               [](void* arg, bool started) {
                 assert(started && kytestore_io_current());
                 auto& job = *static_cast<Lookup*>(arg);
                 ReplicaSlot slot{};
                 slot.target = {"node", std::string(job.disk)};
                 Call call{1, job.timeout_us};
                 call.reply_hint = &job.hint;
                 std::shared_ptr<kytestore::ChunkSdk> disk;
                 auto s = job.disks.Get(call, slot, v2::local::IoDeadline(job.timeout_us), disk);
                 assert(!disk);
                 std::lock_guard lock(job.directory.mutex);
                 job.result = s.code;
                 job.done = true;
                 job.directory.progress.notify_all();
               },
               &lookup) == KYTESTORE_OK);
  };
  submit(calls[0]);
  std::unique_lock lock(directory.mutex);
  assert(directory.progress.wait_for(lock, std::chrono::seconds(2), [&] { return directory.slow_lookups == 1; }));
  submit(calls[1]);
  submit(calls[2]);
  assert(directory.progress.wait_for(lock, std::chrono::seconds(2), [&] { return calls[1].done && calls[2].done; }));
  assert(!calls[0].done && calls[1].result == KYTESTORE_DEADLINE_EXCEEDED);
  assert(calls[1].hint.scope == control::FailureScope::Dependency);
  assert(calls[2].result == (one_cached_disk ? KYTESTORE_BUSY : KYTESTORE_NOT_FOUND));
  assert(calls[2].hint.scope == (one_cached_disk ? control::FailureScope::Dependency : control::FailureScope::Request));
  directory.release = true;
  directory.progress.notify_all();
  lock.unlock();
  kytestore_io_pool_destroy(pool);
  assert(directory.slow_lookups == 1 && calls[0].done && calls[0].result == KYTESTORE_NOT_FOUND);
  if (one_cached_disk) {
    // After the unsuccessful first dial releases its entry, another disk reaches Coordinator normally.
    ReplicaSlot slot{};
    slot.target = {"node", "other"};
    std::shared_ptr<kytestore::ChunkSdk> disk;
    control::ReplyHint hint;
    Call call{1, 2000000, 0, &hint};
    assert(disks.Get(call, slot, v2::local::IoDeadline(call.timeout_us), disk).code == KYTESTORE_NOT_FOUND);
    assert(hint.scope == control::FailureScope::Request);
  }
}
int Entry(int, char**) {
  CheckColdDisks(false);
  CheckColdDisks(true);
  return 0;
}
}  // namespace kytestore::tests::meta_control_disks
