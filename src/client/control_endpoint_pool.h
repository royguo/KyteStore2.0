#pragma once

#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <span>
#include <type_traits>
#include <vector>

#include "common/io_deadline.h"
#include "kytestore/chunk_options.h"

namespace kyte::control {
using Endpoint = kytestore::ChunkServerEndpoint;
using Deadline = v2::local::IoDeadline;
using kytestore::client::Code;
using kytestore::client::Result;

struct RetryOptions {
  static constexpr uint64_t kMinTimeoutSampleUs = 50'000;
  unsigned retries_per_endpoint = 1;         // Additional attempts on one endpoint.
  unsigned max_extra_attempts = 5;           // Extra attempts allowed across the entire call.
  unsigned failures_to_open = 3;             // Consecutive failures that trigger cooldown.
  uint64_t initial_cooldown_us = 5'000'000;  // Initial endpoint cooldown in microseconds.
  uint64_t max_cooldown_us = 30'000'000;     // Upper bound for an endpoint cooldown in microseconds.
};
struct RetryBudget {
  Deadline deadline;             // Absolute deadline shared by all attempts.
  unsigned extra_attempts_left;  // Remaining retries across all peers.
  explicit RetryBudget(uint64_t timeout_us, RetryOptions options = {})
      : deadline(timeout_us), extra_attempts_left(options.max_extra_attempts) {}
};
enum class Service { Coordinator, Meta };
enum class AttemptSource { Reply, Transport, Local };
enum class Replay { ConfirmedNoEffectOnly, ReadOnly, IdempotentMutation };
struct AttemptResult {
  Result status;                                // Result of this transport attempt.
  AttemptSource source = AttemptSource::Reply;  // Origin used to classify the result for retry.
  static AttemptResult Transport(Result, bool submitted);
};
struct EndpointPreference {
  size_t affinity = 0;               // Seed for the first endpoint index when no observer is preferred.
  std::optional<Endpoint> observer;  // Coordinator that observed a conflicting registration, preferred on retry.
};
struct RetryStats {
  uint64_t retries = 0;    // Additional attempts issued.
  uint64_t switches = 0;   // Moves to a different endpoint.
  uint64_t opened = 0;     // Cooldown circuits opened.
  uint64_t probes = 0;     // Attempts probing a cooling endpoint.
  uint64_t recovered = 0;  // Peers restored after a successful probe.
  uint64_t exhausted = 0;  // Calls that exhausted the retry budget.
};

class ControlEndpointPool {
 public:
  using Clock = uint64_t (*)();
  explicit ControlEndpointPool(Service service, RetryOptions options = {},
                               Clock clock = kytestore::SystemUtil::MonotonicMicros);
  void ReplaceEndpoints(std::span<const Endpoint>);
  // Borrow the adapters for this synchronous call, including cooperative Photon waits.
  template <class SendOnce, class RefreshOnce = std::nullptr_t>
  Result Call(RetryBudget& budget, Replay replay, SendOnce&& send, const EndpointPreference* preferred = nullptr,
              RefreshOnce&& refresh = nullptr) {
    if constexpr (std::is_same_v<std::remove_cvref_t<RefreshOnce>, std::nullptr_t>)
      return Run(budget, replay, std::ref(send), preferred, {});
    else
      return Run(budget, replay, std::ref(send), preferred, std::ref(refresh));
  }
  RetryStats Stats() const;
  RetryBudget Budget(uint64_t timeout_us) const { return RetryBudget(timeout_us, options_); }

 private:
  using Send = std::function<AttemptResult(const Endpoint&, const Deadline&)>;
  using Refresh = std::function<Result(RetryBudget&)>;
  Result Run(RetryBudget&, Replay, const Send&, const EndpointPreference*, const Refresh&);
  struct Peer {
    Endpoint address;         // Peer network address.
    unsigned failures = 0;    // Recorded consecutive failures.
    uint64_t generation = 0;  // Peer generation for validating late results.
    uint64_t until = 0;       // Monotonic cooldown deadline in microseconds.
    uint64_t backoff = 0;     // Current cooldown interval in microseconds.
    bool probing = false;     // A recovery probe is in progress.
    bool foreign = false;     // Endpoint belongs to another cluster.
  };
  using PeerPtr = std::shared_ptr<Peer>;
  struct Ticket {
    PeerPtr peer;             // Peer selected for this attempt.
    uint64_t generation = 0;  // Generation observed when selecting the peer.
    size_t slots = 1;         // Number of candidate endpoint slots.
    bool foreign = false;     // Selection observed a foreign cluster.
  };
  Ticket Acquire(const std::vector<PeerPtr>& visited, const PeerPtr& same, const EndpointPreference*);
  void Complete(const Ticket&, const AttemptResult&, bool local_timeout);
  void Cool(Peer&, uint64_t delay, uint64_t now);
  const Service service_;
  const RetryOptions options_;
  const Clock clock_;
  mutable std::mutex mutex_;
  std::vector<PeerPtr> peers_;
  size_t next_ = 0;
  uint64_t jitter_;
  RetryStats stats_;
};
}  // namespace kyte::control
