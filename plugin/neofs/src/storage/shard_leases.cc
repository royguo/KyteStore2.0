#include "storage/shard_leases.h"

#include <chrono>
#include <cstdio>

namespace neofs {
int64_t ShardLeases::Now() {
  return std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now().time_since_epoch())
      .count();
}
ShardLeases::ShardLeases(const kytestore::Sdk& sdk, uint16_t ns, uint32_t ttl_ms)
    : sdk_(sdk), ns_(ns), ttl_ms_(ttl_ms) {}
ShardLeases::~ShardLeases() {
  {
    std::lock_guard lock(mutex_);
    stopped_ = true;
    wake_.notify_all();
  }
  worker_.Join();
}
ShardLeases::Token ShardLeases::Watch(uint16_t shard, const std::string& resource, const kytestore_lease_state_t& grant,
                                      int64_t deadline) {
  auto token = std::make_shared<Grant>(shard, resource, grant, deadline);
  kytestore::BlobSdkRuntime runtime;
  if (!sdk_.GetRuntime(runtime).ok()) return {};
  std::unique_lock lock(mutex_);
  // Never expose an unrenewable grant if the shared runtime rejects a job.
  if (!worker_.Start(lock, runtime, [this] { Run(); }).ok() || stopped_ || Failure()) return {};
  grants_[shard] = token;
  return token;
}
bool ShardLeases::Wait(std::unique_lock<std::mutex>& lock, std::chrono::steady_clock::time_point deadline) {
  while (!stopped_ && std::chrono::steady_clock::now() < deadline) wake_.wait_until(lock, deadline);
  return !stopped_;
}
void ShardLeases::Run() {
  std::unique_lock lock(mutex_);
  const auto period = std::chrono::milliseconds(ttl_ms_ / 3);
  auto next = std::chrono::steady_clock::now() + period;
  while (!Failure() && Wait(lock, next)) {
    next = std::chrono::steady_clock::now() + period;
    std::vector<Token> live;
    for (auto it = grants_.begin(); it != grants_.end();) {
      auto grant = it->second.lock();
      if (!grant || !grant->Live()) {
        it = grants_.erase(it);
      } else {
        live.push_back(std::move(grant));
        ++it;
      }
    }
    lock.unlock();
    std::span<const Token> pending(live);
    while (!pending.empty() && !Failure()) {
      auto n = std::min<size_t>(KYTESTORE_LEASE_RENEW_BATCH_MAX, pending.size());
      Refresh(pending.first(n));
      pending = pending.subspan(n);
    }
    lock.lock();
  }
}
void ShardLeases::Refresh(std::span<const Token> tokens) {
  std::vector<kytestore_lease_renewal_t> requests;
  std::vector<kytestore_lease_renewal_result_t> results;
  std::vector<Grant*> pending;
  // The RPC can still renew a younger sibling after an older grant expires.
  // Validate each successful row against its own original deadline below.
  int64_t latest = 0;
  const auto now = Now();
  for (const auto& token : tokens) {
    auto deadline = token->expires.load();
    if (deadline <= now) continue;
    latest = std::max(latest, deadline);
    pending.push_back(token.get());
    requests.push_back({{token->resource.data(), token->resource.size()}, token->state.owner, token->state.fence});
  }
  if (requests.empty()) return;
  auto backoff = [&](int64_t delay) {
    std::unique_lock lock(mutex_);
    return Wait(lock, std::chrono::steady_clock::now() + std::chrono::milliseconds(delay));
  };
  // A timeout is ambiguous. Only explicitly aborted RPCs may be retried.
  const auto batch = RenewBefore(requests.front().owner, latest, ttl_ms_, Now, backoff, [&] {
    return sdk_.BatchRenewLeases(ns_, requests, ttl_ms_, std::min(1500u, ttl_ms_ / 3), results);
  });
  if (batch.code) {
    // A normal handoff can retire an entire batch while MS is replying.
    // A stale callback for those grants has no authority over a successor.
    for (auto* token : pending) {
      if (token->expires.load()) {
        failure_.store(batch.code);
        break;
      }
    }
  }
  for (size_t row = 0; row < pending.size(); ++row) {
    auto* token = pending[row];
    auto code = batch.code;
    if (!code) code = RenewalStatus(token->state, results[row]);
    int64_t previous = token->expires.load();
    if (!previous) continue;
    if (!code && Now() >= std::min(previous, batch.deadline)) code = KYTESTORE_UNAVAILABLE;
    // An intervening release permanently zeroes the old deadline.
    if (!token->expires.compare_exchange_strong(previous, code ? 0 : batch.deadline)) continue;
    if (code)
      std::fprintf(stderr, "NeoFS lease lost shard=%u fence=%lu status=%d attempts=%u\n", token->shard,
                   token->state.fence, code, batch.attempts);
  }
}
}  // namespace neofs
