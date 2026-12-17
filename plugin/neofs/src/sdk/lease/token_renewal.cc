#include "sdk/lease/token_renewal.h"

#include <algorithm>
#include <array>
#include <system_error>

namespace neofs::sdk::internal {
TokenRenewal::~TokenRenewal() {
  {
    std::lock_guard lock(state_->mutex);
    state_->stopping = true;
  }
  state_->wake.notify_one();
  if (worker_.joinable()) worker_.join();
}
Status TokenRenewal::Start() {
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

TokenRenewal::Ticket::~Ticket() {
  if (auto s = state.lock()) {
    std::lock_guard lock(s->mutex);
    auto it = s->active.find(key);
    if (it == s->active.end()) return;
    if (it->second.due != s->schedule.end()) s->schedule.erase(it->second.due);
    s->active.erase(it);
  }
}
std::shared_ptr<void> TokenRenewal::Track(OpenToken key, Time sent) {
  auto ticket = std::make_shared<Ticket>(state_, Key{key.inode, key.token});
  std::lock_guard lock(state_->mutex);
  // Network delay must never buy extra lifetime for a cached handle.
  auto due = state_->schedule.emplace(sent + period_, ticket->key);
  state_->active.emplace(ticket->key, Open{due, sent + Milliseconds(kFileLeaseMs)});
  if (due == state_->schedule.begin()) state_->wake.notify_one();
  return ticket;
}
bool TokenRenewal::Live(OpenToken key) const {
  std::lock_guard lock(state_->mutex);
  auto it = state_->active.find({key.inode, key.token});
  return it != state_->active.end() && Clock::now() < it->second.expires;
}
void TokenRenewal::Observe(uint16_t shard, bool missing_grant) {
  std::lock_guard lock(state_->mutex);
  const auto now = Clock::now();
  auto [it, fresh] = state_->readers.try_emplace(shard, Reader{now, now});
  auto& reader = it->second;
  reader.idle = now + 10 * poll_;
  // After a revision change a whole scan can finish before the next
  // periodic poll. Wake the existing loop once, only on continued demand.
  // A cold start, an in-flight RPC or an outage cannot trigger a retry storm.
  if (!fresh && (!missing_grant || now < reader.early || reader.due <= now)) return;
  reader.due = now;
  state_->wake.notify_one();
}

void TokenRenewal::Run() {
  auto& state = *state_;
  std::unique_lock lock(state.mutex);
  while (!state.stopping) {
    const auto now = Clock::now();
    auto next = Time::max();
    std::map<uint16_t, std::vector<Key>> due;
    while (!state.schedule.empty()) {
      auto it = state.schedule.begin();
      if (it->first > now + std::min(period_ / 10, Milliseconds(500))) {
        next = it->first;
        break;
      }
      const auto key = it->second;
      due[static_cast<uint16_t>(key.first)].push_back(key);
      state.active.at(key).due = state.schedule.end();
      state.schedule.erase(it);
    }
    for (auto it = state.readers.begin(); it != state.readers.end();) {
      auto& reader = it->second;
      if (reader.idle <= now) {
        it = state.readers.erase(it);
        continue;
      }
      if (reader.due <= now || due.contains(it->first)) {
        due.try_emplace(it->first);
        reader.due = now + poll_;
        reader.early = Time::max();
      }
      next = std::min(next, reader.due);
      ++it;
    }
    if (due.empty()) {
      if (next == Time::max())
        state.wake.wait(lock);
      else
        state.wake.wait_until(lock, next);
      continue;
    }
    lock.unlock();
    if (dispatch_ && due.size() > 1) {
      std::vector<decltype(due)::const_iterator> owners;
      for (auto it = due.begin(); it != due.end(); ++it) owners.push_back(it);
      dispatch_(owners.size(), [&](size_t i) { Sync(owners[i]->first, owners[i]->second); });
    } else {
      for (auto& [shard, keys] : due) Sync(shard, keys);
    }
    lock.lock();
  }
}

void TokenRenewal::Sync(uint16_t shard, const std::vector<Key>& keys) {
  size_t i = 0;
  auto& state = *state_;
  do {
    std::array<OpenToken, kMaxBatch> batch;
    std::array<kytestore_status_t, kMaxBatch> codes{};
    size_t count = 0;
    {
      std::lock_guard lock(state.mutex);
      if (state.stopping) return;
      while (i < keys.size() && count < batch.size()) {
        auto key = keys[i++];
        if (state.active.contains(key)) batch[count++] = {key.first, key.second};
      }
    }
    if (!count && !keys.empty()) return;
    const auto sent = Clock::now();
    auto status = renew_(shard, {batch.data(), count}, {codes.data(), count});
    std::lock_guard lock(state.mutex);
    if (auto it = state.readers.find(shard); it != state.readers.end()) {
      // Never accelerate open-token renewals. The demand poll has an
      // empty handle list unless the normal writer timer is also due.
      it->second.early = status.ok() ? sent + Milliseconds(100) : Time::max();
    }
    for (size_t j = 0; j < count; ++j) {
      Key key{batch[j].inode, batch[j].token};
      auto it = state.active.find(key);
      if (it == state.active.end()) continue;
      auto code = status.ok() ? codes[j] : status.code;
      if (code == KYTESTORE_CLOSED && status.ok()) {
        state.active.erase(it);
        continue;
      }
      auto next = Clock::now() + std::min(period_, Milliseconds(1000));
      if (code == KYTESTORE_OK) {
        next = sent + period_;
        it->second.expires = sent + Milliseconds(kFileLeaseMs);
      }
      it->second.due = state.schedule.emplace(next, key);
    }
  } while (i < keys.size());
}
}  // namespace neofs::sdk::internal
