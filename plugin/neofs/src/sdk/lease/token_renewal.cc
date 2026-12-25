#include "sdk/lease/token_renewal.h"

#include <algorithm>
#include <array>
#include <cstdio>

#include "protocol.h"

namespace neofs::sdk::internal {
TokenRenewal::~TokenRenewal() {
  {
    std::lock_guard lock(state_->mutex);
    state_->stopping = true;
  }
  state_->wake.notify_all();
  worker_.Join();
}
Status TokenRenewal::Start(const kytestore::BlobSdkRuntime& runtime) {
  std::unique_lock lock(state_->mutex);
  return worker_.Start(lock, runtime, [this] { Run(); });
}

TokenRenewal::Ticket::~Ticket() {
  if (auto s = state.lock()) {
    std::unique_lock lock(s->mutex);
    const auto key = entry->first;
    s->schedule.Cancel(entry);
    const bool failed = entry->second.failure != KYTESTORE_OK;
    if (failed) --s->failures;
    s->active.erase(entry);
    if (s->active.empty()) s->schedule.ReleaseIfEmpty();
    // A cache lookup holds the cache mutex while checking Live. Never
    // call into the cache with the registration mutex held.
    lock.unlock();
    if (!failed && s->retire) s->retire({key.first, key.second});
  }
}
static bool ReaderPin(OpenToken key) { return (key.token & kReadOnlyPin) && !IsWritePin(key.token); }
std::shared_ptr<void> TokenRenewal::Track(OpenToken key, Time sent, bool automatic) {
  if (!automatic && !ReaderPin(key)) return {};
  auto ticket = std::make_shared<Ticket>();
  std::lock_guard lock(state_->mutex);
  // Dup shares an existing ticket. A second registration must never
  // replace a live token or leave an extra wakeup for the same open.
  // Manual readers share terminal rejections across Dup. They never become
  // eligible for a cached mapping or a background renewal.
  const auto expires = automatic ? sent + Milliseconds(kFileLeaseMs) : Time::min();
  auto [it, inserted] =
      state_->active.try_emplace(Key{key.inode, key.token}, Open{Schedule::kAbsent, KYTESTORE_OK, expires});
  if (!inserted) return {};
  // Neither network delay nor a retry can extend the advertised lifetime.
  const auto next = automatic ? sent + period_ : Time::max();
  const auto earlier = next < state_->schedule.Next();
  // If the heap allocation fails, destruction runs after lock release
  // and removes the unqueued entry through the normal close path.
  ticket->entry = it;
  ticket->state = state_;
  state_->schedule.Schedule(it, next);
  if (earlier) state_->wake.notify_all();
  return ticket;
}
bool TokenRenewal::Live(OpenToken key) const {
  std::lock_guard lock(state_->mutex);
  auto it = state_->active.find({key.inode, key.token});
  return it != state_->active.end() && Clock::now() < it->second.expires;
}
bool TokenRenewal::ReaderClosed(OpenToken key) const { return ReaderPin(key) && Failure(key) == KYTESTORE_CLOSED; }
void TokenRenewal::ObserveReply(const Request& r, kytestore_status_t code, const Reply& reply) {
  // Only a decoded NM reply is authoritative. A transport or Blob CLOSED
  // says nothing about an open file. A batch rejects individual rows.
  if (!r.direct) return;
  OpenToken key{r.parent, r.token};
  if (code == KYTESTORE_CLOSED && ReaderPin(key)) Fail(key, code);
  if (!r.handle_ranges || code != KYTESTORE_OK || reply.results.size() != r.batch.size()) return;
  for (size_t i = 0; i < reply.results.size(); ++i)
    if (reply.results[i].status.code == KYTESTORE_CLOSED && DecodeHandle(r.batch[i].name, key) && ReaderPin(key))
      Fail(key, KYTESTORE_CLOSED);
}
Status TokenRenewal::CheckRead(const Request& r, Reply& reply) const {
  // A cache hit or Blob fetch can complete after a concurrent rejection.
  // Keep independent successful reads in the same async group intact.
  if (!r.direct || !state_->failures.load()) return {};
  if (ReaderClosed({r.parent, r.token})) {
    reply = {};
    return Error(KYTESTORE_CLOSED);
  }
  if (r.handle_ranges && reply.results.size() == r.batch.size()) {
    for (size_t i = 0; i < reply.results.size(); ++i) {
      OpenToken key;
      auto& row = reply.results[i];
      if (row.status.ok() && DecodeHandle(r.batch[i].name, key) && ReaderClosed(key)) {
        row = {};
        row.status = Error(KYTESTORE_CLOSED);
      }
    }
  }
  return {};
}
void TokenRenewal::Fail(OpenToken key, kytestore_status_t code) {
  if (!code) return;
  std::unique_lock lock(state_->mutex);
  auto it = state_->active.find({key.inode, key.token});
  if (it == state_->active.end() || it->second.failure) return;
  auto& entry = it->second;
  state_->schedule.Cancel(it);
  entry.failure = code;
  entry.expires = Time::min();
  ++state_->failures;
  lock.unlock();
  if (state_->retire) state_->retire(key);
}
kytestore_status_t TokenRenewal::Failure(OpenToken key) const {
  if (!state_->failures.load()) return KYTESTORE_OK;
  std::lock_guard lock(state_->mutex);
  auto it = state_->active.find({key.inode, key.token});
  return it == state_->active.end() ? KYTESTORE_OK : it->second.failure;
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
  state_->wake.notify_all();
}

void TokenRenewal::Run() {
  auto& state = *state_;
  std::unique_lock lock(state.mutex);
  bool repair = false;
  while (!state.stopping) {
    try {
      if (repair) {
        // Dispatch drains all borrowed helpers before propagating an exception.
        // Requeue only unacknowledged live registrations. Never extend a grant
        // or reschedule a permanently rejected token on a local failure.
        const auto retry = Clock::now() + std::min(period_, Milliseconds(1000));
        for (auto it = state.active.begin(); it != state.active.end(); ++it)
          if (!it->second.failure && it->second.position == Schedule::kAbsent) state.schedule.Schedule(it, retry);
        repair = false;
      }
      Round(lock);
    } catch (...) {
      if (!lock.owns_lock()) lock.lock();
      if (!repair) std::fprintf(stderr, "NeoFS token renewal failed locally, retrying live tokens\n");
      repair = true;
      state.wake.wait_until(lock, Clock::now() + Milliseconds(10));
    }
  }
}
void TokenRenewal::Round(std::unique_lock<std::mutex>& lock) {
  auto& state = *state_;
  const auto now = Clock::now();
  const auto cutoff = now + std::min(period_ / 10, Milliseconds(500));
  std::map<uint16_t, std::vector<Key>> due;
  while (state.schedule.Next() <= cutoff) {
    auto it = state.schedule.First();
    // Never carry an iterator or a strong ticket reference across
    // dispatch. A concurrent last close can erase the registration.
    due[static_cast<uint16_t>(it->first.first)].push_back(it->first);
    state.schedule.Cancel(it);
  }
  auto next = state.schedule.Next();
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
    // A new registration can advance the next deadline. Wait without
    // occupying a Photon worker, even when no handles are open yet.
    state.wake.wait_until(lock, next);
    return;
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
        auto it = state.active.find(key);
        if (it != state.active.end() && !it->second.failure && it->second.position == Schedule::kAbsent)
          batch[count++] = {key.first, key.second};
      }
    }
    if (!count && !keys.empty()) return;
    const auto sent = Clock::now();
    auto status = renew_(shard, {batch.data(), count}, {codes.data(), count});
    std::unique_lock lock(state.mutex);
    size_t retired = 0;
    if (auto it = state.readers.find(shard); it != state.readers.end()) {
      // Never accelerate open-token renewals. The demand poll has an
      // empty handle list unless the normal writer timer is also due.
      it->second.early = status.ok() ? sent + Milliseconds(100) : Time::max();
    }
    for (size_t j = 0; j < count; ++j) {
      Key key{batch[j].inode, batch[j].token};
      auto it = state.active.find(key);
      // An open can fail while this RPC is in flight. A late reply
      // cannot revive that grant or attach its error to a replacement.
      // There is one synchronous dispatch round at a time. A replacement
      // registration is queued and cannot have been taken by this round.
      if (it == state.active.end() || it->second.failure || it->second.position != Schedule::kAbsent) continue;
      auto code = status.ok() ? codes[j] : status.code;
      if (code == KYTESTORE_CLOSED && status.ok()) {
        it->second.failure = code;
        it->second.expires = Time::min();
        ++state.failures;
        batch[retired++] = batch[j];
        continue;
      }
      auto next = Clock::now() + std::min(period_, Milliseconds(1000));
      if (code == KYTESTORE_OK) {
        next = sent + period_;
        it->second.expires = sent + Milliseconds(kFileLeaseMs);
      }
      state.schedule.Schedule(it, next);
    }
    lock.unlock();
    if (state.retire) {
      for (size_t j = 0; j < retired; ++j) state.retire(batch[j]);
    }
  } while (i < keys.size());
}
}  // namespace neofs::sdk::internal
