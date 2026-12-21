#pragma once
#include <photon/thread/thread.h>

#include <atomic>
#include <memory>
#include <vector>

#include "sdk_runtime.h"

namespace kytestore::client {
class IoWorker;
class NativeControlWorkers;
std::shared_ptr<NativeControlWorkers> StartBlobControl();
}  // namespace kytestore::client
struct kytestore_io_pool {
  explicit kytestore_io_pool(uint32_t depth, uint64_t idle_us = 0);
  ~kytestore_io_pool();
  static std::unique_ptr<kytestore_io_pool> ForLocalCache();
  void Stop();  // Close admission on every worker, retaining all worker objects for late submissions.
  void Join();  // Wait for work accepted before Stop, including jobs awaiting other pools.
  std::shared_ptr<kytestore::client::NativeControlWorkers> control;  // Optional SDK-local blocking worker.
  bool blob = false;                                   // Select instance control handling even in single-thread mode.
  std::atomic<uint64_t> requests{}, units{}, local{};  // Posted jobs by kind and local child submissions.
  std::vector<std::shared_ptr<kytestore::client::IoWorker>> workers;  // Owned network event-loop workers.
  std::atomic<uint32_t> next{};                                       // Round-robin worker selector.
  std::atomic<uint32_t> active{};                                     // Current physical RPC count.
  std::atomic<uint32_t> peak{};                                       // Maximum simultaneous physical RPCs seen.
  const uint32_t depth;                    // SDK-wide physical RPC permits shared by all disks.
  std::atomic<uint32_t> live_disks{};      // Disks holding at least one live stream, across all their dispatchers.
  std::atomic<uint32_t> live_lanes{};      // Live stream handlers across pool workers.
  std::atomic<uint32_t> worker_sockets{};  // Lazily bound secondary RTC sockets.
  std::atomic<uint64_t> idle_closed{};     // Idle handlers released by their disk's dispatcher.
  photon::semaphore slots;                 // SDK-wide physical request semaphore.
  bool shared_jobs = false;                // Set before publication only for process-wide Blob job pools.
  const uint64_t idle_us;                  // Microseconds an idle stream remains reusable. Zero keeps fixed lanes.
};
