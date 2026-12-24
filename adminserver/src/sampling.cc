#include <future>
#include <iostream>

#include "console.h"
#include "http_client.h"

namespace kyte::admin {
Sample Sample::Parse(const Target& t, std::string_view body, const Sample* previous, Time now) {
  auto doc = json::parse(body);
  auto& obj = doc.as_object();
  Sample result;
  result.at = obj.at("sample_ms").as_int64();
  if (!result.at || !obj.at("sample_current").as_bool() || obj.at("role").as_string() != RoleName(t.role) ||
      (t.role == "cs" && (obj.at("node_id").as_string() != t.node || obj.at("disk_id").as_string() != t.disk)))
    throw std::runtime_error("invalid process identity or stale sample");
  // A stalled owner can keep its HTTP server alive. Re-reading the same
  // timestamp cannot refresh its local deadline, even with clock skew.
  result.received = previous && result.at == previous->at ? previous->received : now;
  if (auto* phase = obj.if_contains("phase")) result.phase = phase->as_string();
  for (auto key : {"role", "sample_ms", "phase", "sample_current", "node_id", "disk_id", "used_bytes", "usable_bytes",
                   "free_bytes", "logical_bytes", "allocation_bytes", "reclaim_pending", "reclaim_bytes"}) {
    if (auto* v = obj.if_contains(key))
      result.fields[key] = *v;
    else
      result.fields[key] = nullptr;
  }
  auto bytes = [&](const char* name) -> std::optional<uint64_t> {
    auto& v = result.fields.at(name);
    if (v.is_null()) return {};
    return v.to_number<uint64_t>();
  };
  result.used = bytes("used_bytes");
  result.usable = bytes("usable_bytes");
  result.logical = bytes("logical_bytes");
  result.reclaim = bytes("reclaim_pending");
  result.pending_bytes = bytes("reclaim_bytes");
  return result;
}
void Console::RunSampler() {
  std::unique_lock lock(wake_mutex_);
  auto due = std::chrono::steady_clock::now() + config_.Interval();
  while (!stopping_) {
    wake_.wait_until(lock, due, [&] { return stopping_ || resume_; });
    if (stopping_) break;
    resume_ = false;
    // Measure cadence from the start. A full sweep can itself take the
    // whole interval, and must not double the time to the next round.
    due = std::chrono::steady_clock::now() + config_.Interval();
    lock.unlock();
    try {
      SampleRound();
    } catch (const std::exception&) {
      std::cerr << "Status collection interrupted, retrying on the next round\n";
    }
    lock.lock();
  }
}
void Console::SampleRound() {
  using Steady = std::chrono::steady_clock;
  auto original = Read();
  auto age = config_.Freshness();
  if (!original->Confirmed(Clock::now(), age)) return;
  auto deadline = Steady::now() + config_.Interval();
  const auto& cat = *original->catalog;
  std::vector<size_t> jobs;
  for (size_t i = 0; i < cat.targets.size(); ++i) {
    auto& t = cat.targets[i];
    if (t.role != "cs" && !t.route.empty() && t.expires > cat.at) jobs.push_back(i);
  }
  size_t first_disk = jobs.size();
  for (size_t i = 0; i < cat.targets.size(); ++i) {
    auto pos = (next_disk_ + i) % cat.targets.size();
    auto& t = cat.targets[pos];
    if (t.role == "cs" && !t.route.empty() && t.expires > cat.at) jobs.push_back(pos);
  }
  // Each worker owns one result slot at a time. No network operation holds
  // a publication lock, so a blocked dashboard cannot delay lease renewal.
  std::vector<std::optional<Sample>> results(jobs.size());
  std::atomic<size_t> cursor{0};
  auto work = [&] {
    while (!stopping_ && Steady::now() < deadline) {
      auto i = cursor.fetch_add(1);
      if (i >= jobs.size()) return;
      auto& t = cat.targets[jobs[i]];
      auto key = t.Key();
      auto current = Read();
      auto now = Clock::now();
      auto* renewed = current->catalog->Find(key);
      if (original->interrupted != current->interrupted || !current->Confirmed(now, age) || !t.SameOwner(renewed, now))
        continue;
      try {
        auto timeout = std::min(Millis(2s), std::chrono::duration_cast<Millis>(deadline - Steady::now()));
        auto r = Remote(*renewed, "/api/status", 128 << 10, timeout);
        if (r.status == 200) results[i] = Sample::Parse(t, r.body, original->FindSample(key), Clock::now());
      } catch (const std::exception&) { /* A failed probe withdraws just this process. */
      }
    }
  };
  std::vector<std::future<void>> workers;
  for (size_t i = 0; i < std::min<size_t>(config_.workers, jobs.size()); ++i)
    workers.push_back(std::async(std::launch::async, work));
  for (auto& worker : workers) worker.get();
  auto count = std::min(cursor.load(), jobs.size());
  if (count > first_disk) next_disk_ = (jobs[count - 1] + 1) % cat.targets.size();

  std::lock_guard guard(publish_mutex_);
  auto current = Read();
  auto now = Clock::now();
  if (original->interrupted != current->interrupted || current->catalog->cluster != cat.cluster ||
      !current->Confirmed(now, age))
    return;
  auto next = std::make_shared<Snapshot>(*current);
  // Keep unvisited results within their freshness window. A visited failure
  // and a response from a former owner must both drop the previous sample.
  for (size_t i = 0; i < count; ++i) {
    auto& t = cat.targets[jobs[i]];
    auto key = t.Key();
    if (results[i] && t.SameOwner(current->catalog->Find(key), now))
      next->samples[key] = std::move(*results[i]);
    else
      next->samples.erase(key);
  }
  Publish(next);
}
}  // namespace kyte::admin
