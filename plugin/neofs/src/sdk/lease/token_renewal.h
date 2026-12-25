#pragma once

#include <atomic>
#include <chrono>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <span>
#include <vector>

#include "components/deadline_queue.h"
#include "components/runtime_loop.h"
#include "format/open.h"

namespace neofs {
struct Request;
struct Reply;
}  // namespace neofs
namespace neofs::sdk::internal {
// One pull loop per SDK. A reader follows an owner revision. An open
// description additionally pins an inode, including after unlink. Only
// acknowledged, still registered opens are eligible for renewal.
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
      : state_(std::make_shared<State>(std::move(retire))),
        renew_(std::move(renew)),
        period_(period),
        dispatch_(std::move(dispatch)),
        poll_(poll) {}
  TokenRenewal(const TokenRenewal&) = delete;
  ~TokenRenewal();
  Status Start(const kytestore::BlobSdkRuntime& runtime);
  // Last Dup releases the registration. A handle can outlive this SDK.
  std::shared_ptr<void> Track(OpenToken key, Clock::time_point sent = Clock::now(), bool automatic = true);
  bool Live(OpenToken key) const;
  // A terminal owner rejection fences cached reads and late renewals.
  void ObserveReply(const Request&, kytestore_status_t code, const Reply&);
  bool ReaderClosed(OpenToken key) const;
  Status CheckRead(const Request&, Reply&) const;
  void Fail(OpenToken key, kytestore_status_t code);
  kytestore_status_t Failure(OpenToken key) const;
  void Observe(uint16_t shard, bool missing_grant);

 private:
  using Key = std::pair<Inode, uint64_t>;
  using Time = Clock::time_point;
  struct Open {
    size_t position;                            // Heap index, absent during an RPC or after permanent failure.
    kytestore_status_t failure = KYTESTORE_OK;  // Sticky until the last alias drops its registration.
    Time expires;                               // Conservative local cutoff for cached reads.
  };
  using Registry = std::map<Key, Open>;
  struct Position {
    size_t& operator()(Registry::iterator it) const { return it->second.position; }
  };
  using Schedule = components::DeadlineQueue<Registry::iterator, Position>;
  struct Reader {
    Time due;                  // Next shard proof refresh.
    Time idle;                 // Stop polling after this time without a positioned read.
    Time early = Time::max();  // Earliest demand refresh after a successful poll. Disabled while pending or failed.
  };
  struct State {
    explicit State(Retire retire) : retire(std::move(retire)) {}
    const Retire retire;                 // Evict a dead open token outside the registration lock.
    std::mutex mutex;                    // Never held across an RPC or dispatcher wait.
    kytestore::BlobSdkCondition wake;    // Earlier deadline or shutdown.
    Registry active;                     // Stable nodes for the lifetime of each open description.
    Schedule schedule;                   // Only registered opens awaiting their next renewal.
    std::map<uint16_t, Reader> readers;  // Recently read shards only.
    std::atomic<size_t> failures{0};     // Successful SDKs do not need a second token lookup per write.
    bool stopping = false;               // Set before joining the worker.
  };
  struct Ticket {
    ~Ticket();
    std::weak_ptr<State> state;  // Set only after successful insertion. Handles may outlive the SDK.
    Registry::iterator entry;    // The last shared ticket owns removal from both tables.
  };
  void Run();
  void Round(std::unique_lock<std::mutex>&);
  void Sync(uint16_t shard, const std::vector<Key>& keys);
  std::shared_ptr<State> state_;    // Referenced weakly by descriptors.
  Renew renew_;                     // One RPC per owner batch, empty for a pure reader.
  Milliseconds period_;             // Target spacing between open renewals.
  Dispatch dispatch_;               // Uses the SDK's bounded helpers, one serial stream per owner.
  Milliseconds poll_;               // Active reader heartbeat interval.
  components::RuntimeLoop worker_;  // Owned and joined by this SDK.
};
}  // namespace neofs::sdk::internal
