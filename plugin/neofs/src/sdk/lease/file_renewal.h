#pragma once

#include <algorithm>
#include <array>
#include <chrono>
#include <condition_variable>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <span>
#include <system_error>
#include <thread>
#include <vector>

#include "format/open.h"

namespace neofs::sdk::internal {
// One registration per open description, shared by Dup. The last close
// drops it even if the application retains copies of a closed descriptor.
// A late renewal cannot resurrect a token removed by the inode owner.
class FileRenewal {
 public:
  using Milliseconds = std::chrono::milliseconds;
  using Renew = std::function<Status(std::span<const OpenToken>, std::span<kytestore_status_t>)>;
  explicit FileRenewal(Renew renew, Milliseconds period = Milliseconds(kFileLeaseMs / 3))
      : renew_(std::move(renew)), period_(period) {}
  FileRenewal(const FileRenewal&) = delete;
  ~FileRenewal() {
    {
      std::lock_guard lock(state_->mutex);
      state_->stopping = true;
    }
    state_->wake.notify_one();
    if (worker_.joinable()) worker_.join();
  }

  // Fail before the owner can create or truncate a file when no thread
  // can be started. Concurrent opens share the same worker.
  Status Start() {
    std::lock_guard lock(state_->mutex);
    if (!worker_.joinable()) {
      try {
        worker_ = std::thread([this] { Run(); });
      } catch (const std::system_error& e) {
        return {KYTESTORE_BUSY, e.what()};
      }
    }
    return {};
  }

  std::shared_ptr<void> Track(OpenToken key) {
    auto ticket = std::make_shared<Ticket>(state_, key);
    std::lock_guard lock(state_->mutex);
    state_->active.emplace(Id(key), Clock::now() + period_);
    if (state_->active.size() == 1) state_->wake.notify_one();
    return ticket;
  }

 private:
  using Clock = std::chrono::steady_clock;
  using Key = std::pair<Inode, uint64_t>;
  static Key Id(OpenToken key) { return {key.inode, key.token}; }
  struct State {
    std::mutex mutex;                         // Guards the registration set and shutdown.
    std::condition_variable wake;             // First open or shutdown.
    std::map<Key, Clock::time_point> active;  // Next renewal per live lease.
    bool stopping = false;                    // Never start another renewal after shutdown.
  };
  struct Ticket {
    Ticket(std::weak_ptr<State> s, OpenToken k) : state(std::move(s)), key(k) {}
    ~Ticket() {
      if (auto s = state.lock()) {
        std::lock_guard lock(s->mutex);
        s->active.erase(Id(key));
      }
    }
    std::weak_ptr<State> state;  // A handle may outlive its opening SDK.
    OpenToken key;               // Never reused within this filesystem.
  };
  void Run() {
    auto& state = *state_;
    std::unique_lock lock(state.mutex);
    while (!state.stopping) {
      if (state.active.empty()) {
        state.wake.wait(lock);
        continue;
      }
      auto now = Clock::now();
      auto next = now + period_;
      std::vector<OpenToken> due;
      for (const auto& [id, when] : state.active) {
        if (when <= now + std::min(period_ / 10, Milliseconds(500)))
          due.push_back({id.first, id.second});
        else
          next = std::min(next, when);
      }
      if (due.empty()) {
        state.wake.wait_until(lock, next);
        continue;
      }
      // Coalesce nearby deadlines by owner. Keep the registration mutex
      // available to Open and Close throughout sorting and the actual RPC.
      lock.unlock();
      auto owner = [](OpenToken key) { return static_cast<uint16_t>(key.inode); };
      std::sort(due.begin(), due.end(), [&](auto a, auto b) { return owner(a) < owner(b); });
      lock.lock();
      for (size_t i = 0; i < due.size();) {
        if (state.stopping) return;
        auto shard = owner(due[i]);
        std::array<OpenToken, kMaxBatch> group;
        std::array<kytestore_status_t, kMaxBatch> codes{};
        size_t count = 0;
        while (i < due.size() && owner(due[i]) == shard && count < kMaxBatch) {
          auto key = due[i++];
          if (state.active.contains(Id(key))) group[count++] = key;
        }
        if (!count) continue;
        lock.unlock();
        const auto sent = Clock::now();
        auto s = renew_({group.data(), count}, {codes.data(), count});
        lock.lock();
        for (size_t j = 0; j < count; ++j) {
          auto it = state.active.find(Id(group[j]));
          if (it == state.active.end()) continue;
          auto code = s.ok() ? codes[j] : s.code;
          if (code == KYTESTORE_CLOSED)
            state.active.erase(it);
          else
            it->second = code == KYTESTORE_OK ? sent + period_ : Clock::now() + std::min(period_, Milliseconds(1000));
        }
      }
    }
  }
  std::shared_ptr<State> state_ = std::make_shared<State>();  // Owned by the opening SDK.
  Renew renew_;                                               // Runs without the registration or cursor mutex.
  Milliseconds period_;                                       // Normally one third of the owner TTL.
  std::thread worker_;                                        // Lazy, joined before destruction of the peer.
};
}  // namespace neofs::sdk::internal
