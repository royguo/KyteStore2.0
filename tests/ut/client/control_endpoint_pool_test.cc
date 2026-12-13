#include "client/control_endpoint_pool.h"

#include <atomic>
#include <cassert>
#include <latch>
#include <thread>

namespace kytestore::tests::control_endpoint_pool {
using namespace kyte::control;
class Fixture {
 public:
  static inline std::atomic<uint64_t> now{1'000'000};
  static uint64_t Clock() { return now.load(); }
  const std::vector<Endpoint> peers{{"127.0.0.1", 1}, {"127.0.0.1", 2}, {"127.0.0.1", 3}};
  ControlEndpointPool pool{Service::Coordinator, {}, Clock};

  static AttemptResult Disconnect(bool submitted = false) {
    return AttemptResult::Transport({Code::kUnavailable, "lost connection"}, submitted);
  }
  void ConfirmedAbort() {
    pool.ReplaceEndpoints(std::span(peers).first(1));
    const auto abort = [] {
      Result s{Code::kBusy, "transaction aborted"};
      s.cause = Code::kConflict;
      s.control_hint.scope = FailureScope::Dependency;
      return AttemptResult{std::move(s)};
    };
    unsigned calls = 0;
    auto budget = pool.Budget(3'000'000);
    assert(pool.Call(budget, Replay::IdempotentMutation,
                     [&](const Endpoint&, const Deadline&) { return ++calls <= 2 ? abort() : AttemptResult{}; })
               .ok());
    assert(calls == 3 && budget.extra_attempts_left == 3);
    calls = 0;
    budget = pool.Budget(3'000'000);
    auto exhausted = pool.Call(budget, Replay::ReadOnly, [&](const Endpoint&, const Deadline&) {
      ++calls;
      return abort();
    });
    assert(exhausted.code == Code::kBusy && calls == 6);
  }
  void Rotation() {
    pool.ReplaceEndpoints(peers);
    EndpointPreference prefer_first{};
    std::vector<unsigned> attempts;
    const auto send = [&](const Endpoint& e, const Deadline&) {
      attempts.push_back(e.port);
      return e.port == 1 ? Disconnect() : AttemptResult{};
    };
    auto budget = pool.Budget(3'000'000);
    assert(pool.Call(budget, Replay::ReadOnly, send, &prefer_first).ok());
    assert((attempts == std::vector<unsigned>{1, 1, 2}) && budget.extra_attempts_left == 3);
    attempts.clear();
    budget = pool.Budget(3'000'000);
    assert(pool.Call(budget, Replay::ReadOnly, send, &prefer_first).ok());
    assert((attempts == std::vector<unsigned>{1, 3}) && pool.Stats().opened == 1);
    pool.ReplaceEndpoints(std::vector<Endpoint>{peers[1], peers[0]});
    attempts.clear();
    budget = pool.Budget(3'000'000);
    assert(pool.Call(budget, Replay::ReadOnly, send).ok() && attempts == std::vector<unsigned>{2});
  }
  void Evidence() {
    pool.ReplaceEndpoints(peers);
    for (const auto policy : {Replay::ConfirmedNoEffectOnly, Replay::IdempotentMutation}) {
      unsigned sends = 0;
      auto budget = pool.Budget(3'000'000);
      auto answer = pool.Call(budget, policy, [&](const Endpoint&, const Deadline&) {
        if (++sends == 1) return Disconnect(true);
        return AttemptResult{{Code::kConflict, "current fact only"}};
      });
      assert(answer.code == Code::kOutcomeUnknown && answer.cause == Code::kUnavailable);
      assert(sends == (policy == Replay::IdempotentMutation ? 2U : 1U));
    }
    unsigned sends = 0;
    auto budget = pool.Budget(3'000'000);
    auto confirmed = pool.Call(budget, Replay::IdempotentMutation, [&](const Endpoint&, const Deadline&) {
      if (++sends == 1) return Disconnect(true);
      Result receipt{Code::kAlreadyExists, "same operation receipt"};
      receipt.control_hint.execution = Execution::OperationDecided;
      return AttemptResult{receipt};
    });
    assert(confirmed.code == Code::kAlreadyExists);
    sends = 0;
    budget = pool.Budget(3'000'000);
    const auto shared = pool.Call(
        budget, Replay::ReadOnly,
        [&](const Endpoint&, const Deadline&) {
          ++sends;
          Result r{Code::kUnavailable};
          r.control_hint.scope = FailureScope::Dependency;
          return AttemptResult{r};
        },
        nullptr,
        [](RetryBudget&) -> Result {
          assert(false);
          return {};
        });
    assert(shared.code == Code::kUnavailable && sends == 2 && pool.Stats().opened == 0);
  }
  void Probe() {
    RetryOptions options;
    options.failures_to_open = 1;
    ControlEndpointPool isolated(Service::Meta, options, Clock);
    isolated.ReplaceEndpoints(std::span(peers).first(1));
    std::latch old_started(1), finish_old(1);
    std::thread late([&] {
      auto budget = isolated.Budget(3'000'000);
      assert(isolated
                 .Call(budget, Replay::ReadOnly,
                       [&](const Endpoint&, const Deadline&) {
                         old_started.count_down();
                         finish_old.wait();
                         return AttemptResult{};
                       })
                 .ok());
    });
    old_started.wait();
    auto budget = isolated.Budget(3'000'000);
    assert(
        !isolated.Call(budget, Replay::ReadOnly, [](const Endpoint&, const Deadline&) { return Disconnect(); }).ok());
    finish_old.count_down();
    late.join();
    const auto should_skip = [&] {
      auto separate = isolated.Budget(3'000'000);
      auto r = isolated.Call(separate, Replay::ReadOnly, [](const Endpoint&, const Deadline&) -> AttemptResult {
        assert(false);
        return {};
      });
      assert(r.code == Code::kUnavailable);
    };
    should_skip();
    now += options.initial_cooldown_us;
    std::latch probing(1), release(1);
    std::thread first([&] {
      auto separate = isolated.Budget(3'000'000);
      assert(isolated
                 .Call(separate, Replay::ReadOnly,
                       [&](const Endpoint&, const Deadline&) {
                         probing.count_down();
                         release.wait();
                         return AttemptResult{};
                       })
                 .ok());
    });
    probing.wait();
    std::vector<std::thread> callers;
    for (int i = 0; i < 100; ++i) callers.emplace_back(should_skip);
    for (auto& c : callers) c.join();
    release.count_down();
    first.join();
    assert(isolated.Stats().probes == 1 && isolated.Stats().recovered == 1);
  }
  void BudgetAndRefresh() {
    pool.ReplaceEndpoints(std::span(peers).first(1));
    unsigned sends = 0, refreshes = 0;
    auto budget = pool.Budget(3'000'000);
    auto r = pool.Call(
        budget, Replay::IdempotentMutation,
        [&](const Endpoint& e, const Deadline&) {
          ++sends;
          return e.port == 1 ? Disconnect(true) : AttemptResult{};
        },
        nullptr,
        [&](RetryBudget& remaining) {
          ++refreshes;
          assert(remaining.extra_attempts_left == 4);
          pool.ReplaceEndpoints(peers);
          return Result{};
        });
    assert(r.ok() && sends == 3 && refreshes == 1 && budget.extra_attempts_left == 3);
    std::vector<Endpoint> many;
    for (uint16_t i = 10; i < 18; ++i) many.push_back({"127.0.0.1", i});
    pool.ReplaceEndpoints(many);
    sends = 0;
    const auto fail = [&](const Endpoint& e, const Deadline&) {
      ++sends;
      return e.port == 17 ? AttemptResult{} : Disconnect();
    };
    for (int i = 0; i < 3; ++i) {
      budget = pool.Budget(3'000'000);
      r = pool.Call(budget, Replay::ReadOnly, fail);
      if (r.ok()) break;
      assert(sends == 6U * (i + 1));
    }
    assert(r.ok() && sends <= 18);
  }
};
int Entry(int, char**) {
  Fixture{}.ConfirmedAbort();
  Fixture{}.Rotation();
  Fixture{}.Evidence();
  Fixture{}.Probe();
  Fixture{}.BudgetAndRefresh();
  return 0;
}
}  // namespace kytestore::tests::control_endpoint_pool
