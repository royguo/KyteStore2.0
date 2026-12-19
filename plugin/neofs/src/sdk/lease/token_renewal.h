#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <span>
#include <thread>
#include <vector>

#include "format/open.h"

namespace neofs::sdk::internal {
// One pull loop per SDK. A reader follows an owner revision. An open
// description additionally pins an inode, including after unlink. Only
// acknowledged, still registered opens are eligible for durable renewal.
class TokenRenewal {
 public:
  using Clock = std::chrono::steady_clock;
  using Milliseconds = std::chrono::milliseconds;
  static constexpr Milliseconds kPoll{1000};
  using Renew = std::function<Status(uint16_t, std::span<const OpenToken>, std::span<kytestore_status_t>)>;
  using Retire = std::function<void(OpenToken)>;
  using Dispatch = std::function<void(size_t, const std::function<void(size_t)>&)>;
  explicit TokenRenewal(Renew renew, Milliseconds period = Milliseconds(kFileLeaseMs / 3), Dispatch dispatch = {},
                        Milliseconds poll = kPoll, Retire retire = {})
      : state_(std::make_shared<State>(std::move(retire))), renew_(std::move(renew)), period_(period), dispatch_(std::move(dispatch)), poll_(poll) {}
  TokenRenewal(const TokenRenewal&) = delete;
  ~TokenRenewal();
  Status Start();
  // Last Dup releases the registration. A handle can outlive this SDK.
  std::shared_ptr<void> Track(OpenToken key, Clock::time_point sent = Clock::now());
  bool Live(OpenToken key) const;
  // Fail only the grants whose acknowledged appends now need NM recovery.
  void Fail(OpenToken key, kytestore_status_t code);
  kytestore_status_t Failure(OpenToken key) const;
  void Observe(uint16_t shard, bool missing_grant);

 private:
  using Key = std::pair<Inode, uint64_t>;
  using Time = Clock::time_point;
  using Schedule = std::multimap<Time, Key>;
  struct Open {
    Schedule::iterator due;                     // End while awaiting a batched renewal.
    kytestore_status_t failure = KYTESTORE_OK;  // Sticky until the last alias drops its registration.
    Time expires;                               // Conservative local cutoff for cached reads.
  };
  struct Reader {
    Time due;                  // Next shard proof refresh.
    Time idle;                 // Stop polling after this time without a positioned read.
    Time early = Time::max();  // Earliest demand refresh after a successful poll. Disabled while pending or failed.
  };
  struct State {
    explicit State(Retire retire) : retire(std::move(retire)) {}
    const Retire retire;  // Evict a dead open token outside the registration lock.
    std::mutex mutex;                    // Never held across an RPC or dispatcher wait.
    std::condition_variable wake;        // Earlier deadline or shutdown.
    Schedule schedule;                   // A reader poll never has to scan every open file.
    std::map<Key, Open> active;          // One entry per registered open description.
    std::map<uint16_t, Reader> readers;  // Recently read shards only.
    std::atomic<size_t> failures{0};     // Successful SDKs do not need a second token lookup per write.
    bool stopping = false;               // Set before joining the worker.
  };
  struct Ticket {
    Ticket(std::weak_ptr<State> s, Key k) : state(std::move(s)), key(k) {}
    ~Ticket();
    std::weak_ptr<State> state;  // Dropping a descriptor cannot revive an SDK.
    Key key;                     // Inode and never-reused open sequence, including access tag.
  };
  void Run();
  void Sync(uint16_t shard, const std::vector<Key>& keys);
  std::shared_ptr<State> state_;  // Referenced weakly by descriptors.
  Renew renew_;                                               // One RPC per owner batch, empty for a pure reader.
  Milliseconds period_;                                       // Target spacing between open renewals.
  Dispatch dispatch_;   // Uses the SDK's bounded helpers, one serial stream per owner.
  Milliseconds poll_;   // Active reader heartbeat interval.
  std::thread worker_;  // Owned and joined by this SDK.
};
}  // namespace neofs::sdk::internal
