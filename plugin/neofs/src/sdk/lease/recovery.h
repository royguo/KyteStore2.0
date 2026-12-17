#pragma once

#include <map>
#include <mutex>

#include "protocol.h"

namespace neofs::sdk::internal {
// HDFS callers supply only a path. Preserve the first observed writer across
// uncertain replies, even when a new HDFS view is built over the same client.
// Never evict a pending target to admit another path. No lock spans an RPC.
class RecoveryAttempts {
 public:
  static constexpr size_t kMaxPending = 64;  // Bound the memory for paths awaiting a definitive result.
  Status Run(std::string_view path, auto inspect, auto recover) {
    Attempt* attempt;
    {
      std::lock_guard lock(mutex_);
      auto it = attempts_.find(path);
      if (it == attempts_.end()) {
        if (attempts_.size() >= kMaxPending) return {KYTESTORE_BUSY, "too many pending lease recoveries"};
        it = attempts_.try_emplace(std::string(path)).first;
      }
      attempt = &it->second;
      if (attempt->running) return Error(KYTESTORE_BUSY);
      attempt->running = true;
    }

    // std::map keeps this entry stable while unrelated paths run. An exception
    // after submission must also leave the target available to a subsequent retry.
    struct Finish {
      RecoveryAttempts& owner;  // Owns the pending entries and lock.
      std::string_view path;    // Normalized path borrowed until Run returns.
      Attempt& attempt;         // Exclusive access until running is cleared.
      bool done = false;        // True on a definitive outcome.
      ~Finish() {
        std::lock_guard lock(owner.mutex_);
        if (done || !attempt.target.grant)
          owner.attempts_.erase(owner.attempts_.find(path));
        else
          attempt.running = false;
      }
    } finish{*this, path, *attempt};

    auto& target = attempt->target;
    if (!target.grant) {
      WriterLease observed;
      auto s = inspect(observed);
      if (!s.ok() || !observed.remaining_ms) return s;
      if (!observed.grant) return Error(KYTESTORE_BUSY);
      target = observed;
    }
    auto s = recover(target);
    finish.done =
        s.ok() || s.code == KYTESTORE_CONFLICT || s.code == KYTESTORE_NOT_FOUND || s.code == KYTESTORE_INVALID_ARGUMENT;
    return s;
  }

 private:
  struct Attempt {
    bool running = false;  // Prevent two concurrent calls from observing different writers.
    WriterLease target;    // Pinned before sending a conditional mutation.
  };
  std::mutex mutex_;                                      // Protects the map and running flags.
  std::map<std::string, Attempt, std::less<>> attempts_;  // Only active or unresolved paths.
};
}  // namespace neofs::sdk::internal
