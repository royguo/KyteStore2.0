#pragma once

#include <iostream>
#include <thread>

#include "blob_assertions.h"
#include "blob_peer_fixture.h"

namespace kytestore::tests::blob_peer {
class DiskContract : public BlobPeers {
 public:
  using BlobPeers::BlobPeers;
  static constexpr auto CooldownMs() { return kStormCooldownMs; }
  void DiskRetryStorm(Sdk& sdk) {
    using namespace blob_assertions;
    std::array<BlobHandle, kHealthyBlob + 1> writers;
    for (size_t i = 0; i < writers.size(); ++i)
      Check(sdk.OpenBlob({kId.high, kId.low + i}, BlobOpenMode::Append, writers[i]), "open separate writer");
    BlobAppendResult result;
    for (size_t i = 0; i < 3; ++i)
      Require(writers[i].Append(data_, result).code == KYTESTORE_OUTCOME_UNKNOWN && result.offset == UINT64_MAX,
              "missing receipt certified a range");
    constexpr unsigned retries = 256;
    std::array<std::future<void>, kStormCallers> callers;
    for (unsigned j = 0; j < callers.size(); ++j) {
      callers[j] = std::async(std::launch::async, [&, j] {
        BlobAppendResult range;
        for (unsigned i = 0; i < retries / callers.size(); ++i) {
          auto s = writers[3 + j].Append(data_, range);
          Require(s.code == KYTESTORE_UNAVAILABLE && range.offset == UINT64_MAX, "known-offline disk admitted payload");
        }
      });
    }
    for (auto& caller : callers) caller.get();
    Require(append_calls_[0] == 3 && append_calls_[1] == 3 && !disk_probes_,
            "local rejection sent data or probed a cooling disk");
    Require(map_reads_ == kHealthyBlob && !operation_changed_,
            "retry storm amplified MS traffic or sent an unbound inspection hint");
    Check(writers[kHealthyBlob].Append(data_, result), "unrelated single-disk writer during outage");
    Require(result.offset == 0 && result.length == data_.size(), "unrelated writer returned a wrong range");
    // Its first group is full. MS first offers the offline disk, then a healthy private placement.
    Check(writers[kHealthyBlob].Append(data_, result), "rotate around a known-offline private unit");
    Require(result.offset == data_.size() && result.length == data_.size() && replacements_ == 1 && !operation_changed_,
            "rotation failed to replace the exact private candidate");
    // A probe on the still-offline disk loses its reply. No data was issued and the writer remains reusable.
    std::this_thread::sleep_for(std::chrono::milliseconds(kStormCooldownMs + 15));
    auto s = writers[3].Append(data_, result);
    Require(!s.ok() && s.code != KYTESTORE_OUTCOME_UNKNOWN && disk_probes_ == 1 && append_calls_[0] == 5 &&
                append_calls_[1] == 3,
            std::string("unreachable probe result=") + kytestore_status_label(s.code) + " detail=" + s.message +
                " probes=" + std::to_string(disk_probes_) + " payloads=" + std::to_string(append_calls_[0]) + "/" +
                std::to_string(append_calls_[1]));
    enabled_ = false;
    std::this_thread::sleep_for(std::chrono::milliseconds(kStormCooldownMs + 15));
    Check(writers[3].Append(data_, result), "application retry when disk returns");
    Require(result.offset == 0 && result.length == data_.size() && disk_probes_ == 2 && check_hints_ == 1 &&
                append_calls_[0] == 6 && append_calls_[1] == 4,
            "returning disk did not recover exactly once");
    Require(writers[0].Append(data_, result).code == KYTESTORE_OUTCOME_UNKNOWN,
            "disk recovery cleared an unresolved writer");
    std::cerr << "disk_retry_storm local_retries=" << retries << " payloads_during_cooldown=0 probes=" << disk_probes_
              << " ms_checks=" << check_hints_ << " ms_stat=" << map_reads_ << '\n';
  }

  void SlowDiskTrial(const std::string& addr, uint32_t depth, uint32_t workers = 1) {
    using namespace blob_assertions;
    Sdk sdk;
    SdkOptions opts{addr, 5000, 3000, 100};
    opts.read_timeout_ms = 3000;  // The gate deliberately holds a healthy source while checking the shared depth.
    opts.cpu_budget = workers == 1 ? 1 : workers + 1;
    opts.max_inflight_rpcs = depth;
    Check(sdk.Initialize(opts), "initialize a bounded network owner");
    const std::string_view expected(data_.data(), 4096);
    std::array<BlobHandle, 5> handles;
    for (size_t i = 0; i < handles.size(); ++i) {
      BlobId blob{kId.high, kId.low + (i == 4)};
      Check(sdk.OpenBlob(blob, BlobOpenMode::ReadOnly, handles[i]), "open isolation reader");
      ReadExactly(handles[i], 0, expected, false);
    }
    {
      std::lock_guard lock(gate_mutex_);
      hold_disk_ = true;
      slow_arrived_ = 0;
      healthy_arrived_ = false;
    }
    std::array<Completion, 5> done;
    std::array<std::array<char, 4096>, 5> buffers{};
    std::array<size_t, 5> sizes{};
    auto submit = [&](size_t i) {
      Check(handles[i].PReadAsync(0, buffers[i].data(), buffers[i].size(), sizes[i], done[i]), "submit isolation read");
    };
    // Fill the hot disk in steps so the next read must expand beyond a busy worker.
    // The last permit has to remain available to the already warm healthy disk.
    const auto target = depth > 1 ? depth - 1 : 1;
    std::unique_lock lock(gate_mutex_);
    bool slow = true;
    for (size_t i = 0; i < 4; ++i) {
      lock.unlock();
      submit(i);
      lock.lock();
      if (i < target) slow &= gate_.wait_for(lock, std::chrono::milliseconds(400), [&] { return slow_arrived_ > i; });
    }
    if (workers > 1)
      slow &= !gate_.wait_for(lock, std::chrono::milliseconds(50), [&] { return slow_arrived_ > target; });
    lock.unlock();
    submit(4);
    lock.lock();
    const auto wait = std::chrono::milliseconds(depth == 1 ? 40 : 750);
    const bool healthy = gate_.wait_for(lock, wait, [&] { return healthy_arrived_; });
    lock.unlock();
    if (healthy) Check(done[4].Wait(), "healthy callback while slow disk is held");
    lock.lock();
    hold_disk_ = false;
    lock.unlock();
    gate_.notify_all();
    for (size_t i = 0; i < handles.size(); ++i) {
      if (i != 4 || !healthy) Check(done[i].Wait(), "isolation read completion");
      Require(sizes[i] == expected.size() && std::string_view(buffers[i].data(), sizes[i]) == expected,
              "isolation read bytes changed");
      Check(handles[i].Close(), "close isolation handle");
    }
    std::string metrics;
    Check(sdk.GetMetricsText(metrics), "isolation limits");
    Require(slow && healthy == (depth > 1) &&
                metrics.find("kytestore_sdk_blob_io_threads " + std::to_string(workers) + "\n") != std::string::npos &&
                metrics.find("kytestore_sdk_blob_dispatchers_per_disk_peak " + std::to_string(workers) + "\n") !=
                    std::string::npos &&
                metrics.find("kytestore_sdk_blob_inflight_rpcs_peak " + std::to_string(depth) + "\n") !=
                    std::string::npos &&
                metrics.find("kytestore_sdk_blob_inflight_rpcs 0\n") != std::string::npos,
            "network depth or disk isolation");
    ++hits_;
  }
};
}  // namespace kytestore::tests::blob_peer
