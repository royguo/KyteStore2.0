#include "service/admission.h"

#include <cassert>
#include <deque>
#include <iostream>
namespace kytestore::tests::admission {

using namespace kyte;

void DefaultsAndValidation() {
  AdmissionConfig c;
  assert(c.control.max_qps == 200000);
  assert(AdmissionController::ValidateConfig(c));
  c = {};
  c.control.max_qps = 0;
  assert(AdmissionController::ValidateConfig(c));
  c = {};
  c.sample_window_us = 9999;
  assert(!AdmissionController::ValidateConfig(c));
}
void InstantSafetyAndTickets() {
  AdmissionConfig c;
  c.max_inflight = 2;
  c.max_inflight_bytes = 100;
  AdmissionController a(c);
  AdmissionTicket x, y, z;
  assert(a.TryAcquire(0, 80, &x) == AdmissionDecision::Accepted);
  assert(a.TryAcquire(0, 21, &y) == AdmissionDecision::MemoryLimited);
  assert(a.TryAcquire(0, 20, &y) == AdmissionDecision::Accepted);
  assert(a.TryAcquire(0, 0, &z) == AdmissionDecision::InflightLimited);
  assert(a.TryAcquire(0, 0, &x) == AdmissionDecision::Invalid);
  c.max_inflight_bytes = 1;
  c.max_inflight = 1;
  assert(a.UpdateConfig(c, 1));
  assert(a.snapshot().inflight == 2 && a.snapshot().inflight_bytes == 100);
  assert(a.Complete(&x, 2));
  assert(!a.Complete(&x, 2));
  assert(a.Complete(&y, 3));
  assert(a.snapshot().inflight == 0 && a.snapshot().inflight_bytes == 0);
  assert(a.TryAcquire(4, 1, &z) == AdmissionDecision::Accepted);
  assert(!a.Complete(&z, 3));
  assert(a.Complete(&z, 5, false));
  assert(a.snapshot().failed == 1);
}
void SlowRequestAndRateLimit() {
  AdmissionConfig config;
  config.control.max_qps = 1000;
  AdmissionController controller(config);
  AdmissionTicket slow, other, excess;
  assert(controller.TryAcquire(0, 1, &slow) == AdmissionDecision::Accepted);
  assert(controller.TryAcquire(0, 1, &other) == AdmissionDecision::RateLimited);
  assert(controller.UpdateConfig(config, 0));
  assert(controller.TryAcquire(0, 1, &other) == AdmissionDecision::RateLimited);
  assert(controller.TryAcquire(50001, 1, &other) == AdmissionDecision::Accepted);
  assert(controller.snapshot().oldest_age_us == 50001);
  assert(controller.TryAcquire(50001, 1, &excess) == AdmissionDecision::RateLimited);
  assert(controller.Complete(&other, 50002));
  assert(controller.Complete(&slow, 50003));
  assert(controller.snapshot().oldest_age_us == 0);
}

void ObservationsDoNotReduceCapacity() {
  AdmissionConfig config;
  config.max_inflight = 128;
  AdmissionController controller(config);
  AdmissionTicket slow;
  assert(controller.TryAcquire(0, 1, &slow) == AdmissionDecision::Accepted);
  uint64_t now = 1;
  for (size_t i = 0; i < 100; ++i) {
    AdmissionTicket ticket;
    assert(controller.TryAcquire(now, 1, &ticket) == AdmissionDecision::Accepted);
    now += i % 10 == 0 ? 200000 : 1000;
    assert(controller.Complete(&ticket, now, i % 2 == 0));
  }
  controller.Tick(4000000);
  auto stats = controller.snapshot();
  assert(stats.failed == 50 && stats.samples == 50 && stats.avg_us > 10000);
  assert(stats.jitter_ratio > 1 && stats.variance_us2 > 0 && stats.oldest_age_us == 4000000);
  AdmissionTicket tickets[127], excess;
  for (auto& ticket : tickets) assert(controller.TryAcquire(4000000, 1, &ticket) == AdmissionDecision::Accepted);
  assert(controller.TryAcquire(4000000, 1, &excess) == AdmissionDecision::InflightLimited);
  assert(controller.Complete(&slow, 4000001));
  for (auto& ticket : tickets) assert(controller.Complete(&ticket, 4000001, AdmissionOutcome::Neutral));
  controller.Tick(5000000);
  assert(controller.snapshot().samples == 51 && controller.snapshot().neutral == 127);
  config.sample_window_us = 2000000;
  assert(controller.UpdateConfig(config, 5000000));
  assert(controller.snapshot().samples == 0 && controller.snapshot().failed == 50);
  AdmissionTicket ticket;
  assert(controller.TryAcquire(5000000, 1, &ticket) == AdmissionDecision::Accepted);
  assert(controller.Complete(&ticket, 5000123));
  controller.Tick(5200000);
  assert(controller.snapshot().p99_us == 123);
  controller.Tick(7000000);
  assert(controller.snapshot().samples == 1);
  controller.Tick(7200000);
  assert(controller.snapshot().samples == 0);
  controller.Tick(10000000);
  assert(controller.snapshot().samples == 0);
}
void RollingRateCeiling() {
  for (uint64_t rate : {1ULL, 3ULL, 1000ULL, 1001ULL, 200000ULL}) {
    AdmissionConfig c;
    c.control.max_qps = rate;
    AdmissionController a(c);
    std::deque<uint64_t> accepted;
    for (uint64_t now = 0; now < 2200000; now += 1) {
      while (!accepted.empty() && now - accepted.front() >= 1000000) accepted.pop_front();
      AdmissionTicket t;
      if (a.TryAcquire(now, 0, &t) == AdmissionDecision::Accepted) {
        accepted.push_back(now);
        assert(accepted.size() <= rate);
        assert(a.Complete(&t, now));
      }
    }
  }
  AdmissionConfig c;
  c.control.max_qps = 200000;
  AdmissionController a(c);
  AdmissionTicket t;
  assert(a.TryAcquire(0, 0, &t) == AdmissionDecision::Accepted);
  assert(a.Complete(&t, 0));
  c.control.max_qps = 1;
  assert(a.UpdateConfig(c, 10));
  assert(a.TryAcquire(999999, 0, &t) == AdmissionDecision::RateLimited);
  assert(a.TryAcquire(1000010, 0, &t) == AdmissionDecision::Accepted);
  assert(a.Complete(&t, 1000010));
}
void DirectionalLimits() {
  constexpr uint64_t mib = 1U << 20;
  AdmissionConfig config;
  assert(!config.read.mib_per_second && !config.write.mib_per_second);
  assert(config.read.max_qps == 500000 && config.write.max_qps == 200000);
  config.control.max_qps = 1;
  config.write = {2, 1};
  config.read = {1, 0};
  AdmissionController admission(config);
  auto issue = [&](uint64_t now, AdmissionTraffic traffic, uint64_t payload) {
    AdmissionTicket ticket;
    auto decision = admission.TryAcquire(now, 4096, &ticket, traffic, payload);
    if (decision == AdmissionDecision::Accepted) assert(admission.Complete(&ticket, now));
    return decision;
  };
  using enum AdmissionTraffic;
  using enum AdmissionDecision;
  assert(issue(0, Write, mib) == Accepted);
  assert(issue(100, Write, 1) == RateLimited);
  assert(issue(100, Read, 1024) == Accepted);
  assert(issue(101, Read, 1024) == RateLimited);
  assert(issue(101, Control, 0) == Accepted);
  assert(issue(500000, Write, 4096) == BandwidthLimited);
  // A bandwidth rejection does not consume QPS, a QPS rejection consumes no bytes.
  assert(issue(1000000, Write, 64 * mib) == Accepted);
  assert(issue(1500000, Write, 4096) == BandwidthLimited);
  assert(issue(1500000, Read, 64 * mib) == Accepted);
  assert(issue(65000000, Write, 64 * mib) == Accepted);
  config.write = {0, 0};
  assert(admission.UpdateConfig(config, 65000000));
  for (int i = 0; i < 100; ++i) assert(issue(65000000, Write, 64 * mib) == Accepted);
  auto stats = admission.snapshot();
  assert(stats.throttled[size_t(Write)].qps == 1 && stats.throttled[size_t(Write)].bandwidth == 2);
  assert(stats.throttled[size_t(Read)].qps == 1 && !stats.throttled[size_t(Read)].bandwidth);
}
void DefaultForegroundRates() {
  using enum AdmissionTraffic;
  using enum AdmissionDecision;
  // A burst of large ingest requests must consume QPS only, regardless of its byte count.
  // Use a constant clock so one millisecond of initial request credit is the exact boundary.
  for (auto direction : {Read, Write}) {
    AdmissionConfig config;
    AdmissionController controller(config);
    auto issue = [&] {
      AdmissionTicket ticket;
      auto decision = controller.TryAcquire(0, 4096, &ticket, direction, 64ULL << 20);
      if (decision == Accepted) assert(controller.Complete(&ticket, 0));
      return decision;
    };
    const auto burst = config.Rate(direction).max_qps / 1000;
    for (uint64_t i = 0; i < burst; ++i) assert(issue() == Accepted);
    assert(issue() == RateLimited);
    const auto throttled = controller.snapshot().throttled[size_t(direction)];
    assert(throttled.qps == 1 && !throttled.bandwidth);
  }
}
void ConfiguredBandwidth() {
  using enum AdmissionTraffic;
  using enum AdmissionDecision;
  auto at_rate = [](AdmissionTraffic direction, uint64_t payload, uint64_t mib_per_second) {
    AdmissionConfig config;
    (direction == Read ? config.read : config.write).mib_per_second = mib_per_second;
    AdmissionController controller(config);
    uint64_t bytes = 0;
    for (uint64_t now = 0; now < 1000000; now += 2) {
      AdmissionTicket ticket;
      auto decision = controller.TryAcquire(now, payload, &ticket, direction, payload);
      if (decision == Accepted) {
        bytes += payload;
        assert(controller.Complete(&ticket, now));
      } else {
        assert(decision == BandwidthLimited);
      }
    }
    const uint64_t rate = mib_per_second << 20;
    return bytes >= rate - payload && bytes <= rate + rate / 1000;
  };
  assert(at_rate(Read, 4096, 1536));
  assert(at_rate(Write, 16384, 2048));
}
void AdaptiveFeedback() {
  using namespace kytestore::admission;
  AdaptiveLimit controller;
  Load load{.depth = 8, .byte_budget = 1024};
  uint64_t now = 0;
  auto step = [&] {
    assert(controller.Due(now));
    controller.Sample(now, 20, 2048, load);
    assert(!controller.Due(now));
    now += AdaptiveLimit::kIntervalUs;
    return controller.stats().limit;
  };
  assert(step() == 16 && controller.stats().bytes == 1024);
  assert(step() == 16);  // An idle backend is not a reason to grow.
  controller.Demand(16);
  assert(step() == 18);
  controller.Demand(19);
  assert(step() == 19);
  load.wait_us = 5000;
  assert(step() == 19 && step() == 14);
  for (int i = 0; i < 50; ++i) step();
  assert(controller.stats().limit == 8);
  load.wait_us = 0;
  ++load.allocation_failures;
  assert(step() == 6);
  assert(step() == 6);
  load.memory_high = true;
  for (int i = 0; i < 50; ++i) step();
  assert(controller.stats().limit == 1);
  load.memory_high = false;
  controller.Demand(1);
  assert(step() == 2);
  now += 1000000;
  assert(step() == 16);
  controller.Reset();
  controller.Sample(now, 1, 32, load);
  assert(controller.stats().limit == 1 && controller.stats().bytes == 32);
}
int Entry(int, char**) {
  AdaptiveFeedback();
  DefaultsAndValidation();
  InstantSafetyAndTickets();
  SlowRequestAndRateLimit();
  ObservationsDoNotReduceCapacity();
  RollingRateCeiling();
  DirectionalLimits();
  DefaultForegroundRates();
  ConfiguredBandwidth();
  std::cout << "admission tests passed\n";
  return 0;
}
}  // namespace kytestore::tests::admission
