#include "console.h"

#include <iostream>

#include "http_client.h"

namespace kyte::admin {
Console::~Console() {
  {
    std::lock_guard lock(wake_mutex_);
    stopping_ = true;
  }
  wake_.notify_all();
  for (auto& t : threads_) t.join();
}
bool Console::Wait(Millis delay) {
  std::unique_lock lock(wake_mutex_);
  return wake_.wait_for(lock, delay, [&] { return stopping_.load(); });
}
void Console::Start() {
  threads_.emplace_back([this] { Discover(); });
  threads_.emplace_back([this] { RunSampler(); });
  threads_.emplace_back([this] {
    while (!Wait(1s)) View();
  });
  if (config_.monitoring)
    threads_.emplace_back([this] {
      while (!Wait(15s)) UpdatePerformance();
    });
}
Publication Console::Read() const {
  std::lock_guard lock(state_mutex_);
  return current_;
}
void Console::Publish(Publication replacement) {
  std::lock_guard lock(state_mutex_);
  current_ = std::move(replacement);
}
void Console::Install(Catalog cat, bool live) {
  std::lock_guard guard(publish_mutex_);
  auto old = Read();
  auto next = std::make_shared<Snapshot>();
  next->interrupted = old->interrupted;
  next->leases = old->NextHistory(cat, config_.Freshness());
  next->live = live;
  next->problem = live ? "" : "Showing saved inventory while waiting for Coordinator";
  const auto now = Clock::now();
  if (live && old->live && old->catalog->cluster == cat.cluster) {
    for (auto& [key, s] : old->samples) {
      auto prev = old->catalog->Find(key);
      if (prev && prev->SameOwner(cat.Find(key), now)) next->samples.emplace(key, s);
    }
  }
  next->catalog = std::make_shared<Catalog>(std::move(cat));
  Publish(next);
  // Short lease renewals must not restart a large sweep. Wake only on first
  // discovery or recovery after an interruption.
  if (live && !old->live) {
    {
      std::lock_guard lock(wake_mutex_);
      resume_ = true;
    }
    wake_.notify_all();
  }
}
void Console::Withdraw(const std::string& problem) {
  std::lock_guard guard(publish_mutex_);
  auto old = Read();
  auto next = std::make_shared<Snapshot>();
  next->catalog = old->catalog;
  next->leases = old->leases;
  next->interrupted = old->interrupted + 1;
  next->problem = problem;
  Publish(next);
}
std::shared_ptr<const Inventory> Console::View() {
  std::lock_guard guard(view_mutex_);
  for (;;) {
    auto state = Read();
    auto now = Clock::now();
    if (view_ && view_->Valid(state, now)) return view_;
    auto next = std::make_shared<Inventory>(state, now, config_.Freshness());
    // Group and index outside the publication lock. Retry if a sampler or
    // a discovery completed while a large cluster was being grouped.
    if (Read() == state) {
      view_ = std::move(next);
      return view_;
    }
  }
}
json::object Console::Summary(Query q) {
  auto view = View();
  auto page = view->Page(std::move(q));
  auto now = Clock::now();
  page["monitoring"] = config_.monitoring;
  page["now"] = Timestamp(now);
  std::lock_guard lock(state_mutex_);
  page["performance_unavailable"] = prom_failed_;
  page["performance"] = performance_.Current(view->Source().catalog->cluster, now);
  return page;
}

void Console::Bootstrap() {
  if (bootstrapped_) return;
  try {
    auto cat = store_.Load();
    if (!cat.cluster.empty()) Install(std::move(cat), false);
    bootstrapped_ = true;
  } catch (const std::exception& e) {
    throw std::runtime_error("admin catalog unavailable: " + std::string(e.what()));
  }
}
void Console::Discover() {
  std::string last;
  auto checkpoint = std::chrono::steady_clock::time_point{};
  while (!stopping_) {
    Millis delay = std::min(config_.Interval(), Millis(5s));
    try {
      Bootstrap();
      auto scope = Read()->catalog->cluster;
      Catalog cat;
      std::string problem;
      for (auto& seed : config_.coordinators) {
        if (stopping_) return;
        try {
          cat = Catalog::Discover(seed, scope, stopping_);
          break;
        } catch (const std::exception& e) {
          problem = e.what();
        }
      }
      if (cat.cluster.empty()) throw std::runtime_error("Coordinator inventory unavailable: " + problem);
      if (std::chrono::steady_clock::now() >= checkpoint) {
        store_.Save(cat);
        checkpoint = std::chrono::steady_clock::now() + config_.Interval();
      }
      delay = cat.Delay(Clock::now(), config_.Interval());
      Install(std::move(cat), true);
      last.clear();
    } catch (const std::exception& e) {
      if (stopping_) return;
      Withdraw(e.what());
      if (last != e.what()) {
        last = e.what();
        std::cerr << "Inventory refresh failed: " << last << '\n';
      }
    }
    Wait(delay);
  }
}
}  // namespace kyte::admin
