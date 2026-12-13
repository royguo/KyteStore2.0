#include "client/control_endpoint_pool.h"

#include <unistd.h>

#include <algorithm>

#include "common/log.h"

namespace kyte::control {
AttemptResult AttemptResult::Transport(Result status, bool submitted) {
  if (status.code == Code::kUnsupported || status.code == Code::kInvalidArgument || status.code == Code::kOutOfMemory)
    return {std::move(status), AttemptSource::Local};
  status.control_hint = {FailureScope::Endpoint,
                         submitted ? Execution::MayHaveApplied : Execution::NoEffectThisAttempt};
  return {std::move(status), AttemptSource::Transport};
}
ControlEndpointPool::ControlEndpointPool(Service service, RetryOptions options, Clock clock)
    : service_(service),
      options_(options),
      clock_(clock),
      jitter_(clock() ^ reinterpret_cast<uintptr_t>(this) ^ getpid()) {}
void ControlEndpointPool::ReplaceEndpoints(std::span<const Endpoint> addresses) {
  std::lock_guard guard(mutex_);
  if (std::equal(addresses.begin(), addresses.end(), peers_.begin(), peers_.end(),
                 [](const auto& a, const auto& p) { return a == p->address; }))
    return;
  std::vector<PeerPtr> fresh;
  fresh.reserve(addresses.size());
  for (const auto& address : addresses) {
    auto matches = [&](const PeerPtr& p) { return p->address == address; };
    if (std::any_of(fresh.begin(), fresh.end(), matches)) continue;
    auto it = std::find_if(peers_.begin(), peers_.end(), matches);
    fresh.push_back(it == peers_.end() ? std::make_shared<Peer>(Peer{address}) : *it);
  }
  peers_ = std::move(fresh);
  if (!peers_.empty()) next_ %= peers_.size();
}
RetryStats ControlEndpointPool::Stats() const {
  std::lock_guard guard(mutex_);
  return stats_;
}
ControlEndpointPool::Ticket ControlEndpointPool::Acquire(const std::vector<PeerPtr>& visited, const PeerPtr& same,
                                                         const EndpointPreference* preference) {
  std::lock_guard guard(mutex_);
  Ticket ticket;
  const auto now = clock_();
  const size_t count = peers_.size();
  if (!count) return ticket;
  auto take = [&](size_t i, bool advance) {
    auto& p = peers_[i];
    ticket.foreign |= p->foreign;
    if (p->probing || p->until > now ||
        std::any_of(visited.begin(), visited.end(), [&](const auto& old) { return old->address == p->address; }))
      return false;
    if (p->until) {
      p->probing = true;
      ++stats_.probes;
    }
    ticket.peer = p;
    ticket.generation = p->generation;
    ticket.slots = count - std::min(count - 1, visited.size());
    if (advance) next_ = (i + 1) % count;
    return true;
  };
  if (same) {
    auto found = std::find(peers_.begin(), peers_.end(), same);
    if (found != peers_.end()) take(found - peers_.begin(), false);
    return ticket;
  }
  if (preference) {
    size_t start = preference->affinity % count;
    if (preference->observer) {
      auto it = std::find_if(peers_.begin(), peers_.end(),
                             [&](const auto& p) { return p->address == *preference->observer; });
      if (it != peers_.end()) start = it - peers_.begin();
    }
    if (take(start, false)) return ticket;
  }
  for (size_t offset = 0; offset < count; ++offset)
    if (take((next_ + offset) % count, true)) break;
  return ticket;
}
void ControlEndpointPool::Cool(Peer& p, uint64_t base, uint64_t now) {
  base = std::max<uint64_t>(1, std::min(base, options_.max_cooldown_us));
  jitter_ = jitter_ * 6364136223846793005ULL + 1;
  const auto delay = base - jitter_ % (1 + base / 5);
  p.until = now + std::min(delay, UINT64_MAX - now);
  p.backoff = base;
  p.probing = false;
  ++p.generation;
  ++stats_.opened;
}
void ControlEndpointPool::Complete(const Ticket& ticket, const AttemptResult& attempt, bool local_timeout) {
  std::unique_lock guard(mutex_);
  auto& peer = *ticket.peer;
  if (peer.generation != ticket.generation) return;
  const auto& result = attempt.status;
  const bool was_probe = peer.probing;
  if (local_timeout || attempt.source == AttemptSource::Local ||
      result.control_hint.scope == FailureScope::Dependency) {
    if (peer.probing) Cool(peer, options_.initial_cooldown_us, clock_());
  } else if (result.control_hint.scope == FailureScope::Endpoint || result.code == Code::kClusterMismatch) {
    peer.foreign |= result.code == Code::kClusterMismatch;
    if (peer.probing || peer.foreign || ++peer.failures >= options_.failures_to_open) {
      const auto base = peer.probing ? peer.backoff + std::min(peer.backoff, UINT64_MAX - peer.backoff)
                                     : options_.initial_cooldown_us;
      Cool(peer, base, clock_());
    }
  } else {
    if (peer.probing) {
      ++stats_.recovered;
      ++peer.generation;
    }
    peer.probing = peer.foreign = false;
    peer.until = peer.backoff = peer.failures = 0;
  }
  if (peer.generation == ticket.generation) return;
  const bool opened = peer.until != 0;
  const auto until = peer.until;
  guard.unlock();
  if (opened) {
    LOG_EVERY_N_SECONDS(WARNING, 5, "control_endpoint_cooling service=%s endpoint=%s:%u code=%s until_us=%llu probe=%u",
                        service_ == Service::Coordinator ? "Coordinator" : "MS", peer.address.ip.c_str(),
                        peer.address.port, kytestore::client::CodeName(result.code),
                        static_cast<unsigned long long>(until), unsigned(was_probe));
  } else {
    LOG_EVERY_N_SECONDS(INFO, 5, "control_endpoint_recovered service=%s endpoint=%s:%u",
                        service_ == Service::Coordinator ? "Coordinator" : "MS", peer.address.ip.c_str(),
                        peer.address.port);
  }
}
Result ControlEndpointPool::Run(RetryBudget& budget, Replay replay, const Send& send,
                                const EndpointPreference* preferred, const Refresh& refresh) {
  std::vector<PeerPtr> visited;
  PeerPtr same;
  unsigned same_retries = 0;
  bool sent = false, refreshed = false, dependency = false, foreign = false;
  std::optional<Result> unknown;
  Result last{Code::kUnavailable, "no available control endpoint"};
  last.control_hint.scope = FailureScope::Endpoint;
  while (!budget.deadline.Expired()) {
    if (sent && !budget.extra_attempts_left) {
      std::lock_guard guard(mutex_);
      ++stats_.exhausted;
      break;
    }
    auto ticket = Acquire(visited, same, !sent ? preferred : nullptr);
    if (!ticket.peer) {
      foreign |= ticket.foreign;
      if (same) {
        visited.push_back(std::move(same));
        same_retries = 0;
        continue;
      }
      if (!refresh || refreshed || dependency) break;
      refreshed = true;
      auto discovery = refresh(budget);
      if (!discovery.ok()) {
        last = std::move(discovery);
        break;
      }
      continue;
    }
    const auto remaining = budget.deadline.Remaining();
    if (!remaining) {
      Complete(ticket, {}, true);
      break;
    }
    if (sent) {
      --budget.extra_attempts_left;
      std::lock_guard guard(mutex_);
      ++stats_.retries;
      if (!same) ++stats_.switches;
    }
    sent = true;
    const size_t slots = std::min<size_t>(ticket.slots, 1ULL + budget.extra_attempts_left);
    const auto allowance = std::max<uint64_t>(1, remaining / slots);
    const auto attempt_deadline = budget.deadline.Capped(allowance);
    AttemptResult outcome;
    try {
      outcome = send(ticket.peer->address, attempt_deadline);
    } catch (...) {
      Complete(ticket, outcome, true);
      throw;
    }
    const bool transport_failure = outcome.source == AttemptSource::Transport;
    const bool expired =
        attempt_deadline.Expired() && (budget.deadline.Expired() || allowance < RetryOptions::kMinTimeoutSampleUs);
    Complete(ticket, outcome, expired && transport_failure);
    last = std::move(outcome.status);
    const auto hint = last.control_hint;
    if (last.ok() || hint.execution == Execution::OperationDecided) return last;
    if (replay != Replay::ReadOnly &&
        (hint.execution == Execution::MayHaveApplied || last.code == Code::kOutcomeUnknown)) {
      if (!unknown) unknown = kytestore::client::UnknownMutation(last);
      if (replay == Replay::ConfirmedNoEffectOnly) break;
    }
    foreign |= last.code == Code::kClusterMismatch;
    if (hint.scope == FailureScope::Request && last.code != Code::kClusterMismatch)
      return unknown ? std::move(*unknown) : std::move(last);
    if (outcome.source == AttemptSource::Reply && hint.scope == FailureScope::Dependency &&
        hint.execution == Execution::NoEffectThisAttempt && last.code == Code::kBusy && last.cause == Code::kConflict &&
        replay != Replay::ConfirmedNoEffectOnly) {
      // A confirmed transaction abort leaves the primary healthy. Start a fresh RPC with the original operation
      // identity and the remaining call budget. Never replay a raw transaction callback or a data append here.
      same = ticket.peer;
      continue;
    }
    if (dependency) break;  // Only one alternate may try a failed shared dependency.
    dependency = hint.scope == FailureScope::Dependency;
    if (transport_failure && !dependency && !expired && last.code != Code::kProtocolError &&
        last.code != Code::kClusterMismatch && same_retries < options_.retries_per_endpoint) {
      same = ticket.peer;
      ++same_retries;
    } else {
      visited.push_back(ticket.peer);
      same.reset();
      same_retries = 0;
    }
  }
  if (unknown) return std::move(*unknown);
  if (foreign) return {Code::kClusterMismatch, "control endpoint belongs to another cluster"};
  if (budget.deadline.Expired()) return {Code::kDeadlineExceeded, "control request deadline expired"};
  return last;
}
}  // namespace kyte::control
