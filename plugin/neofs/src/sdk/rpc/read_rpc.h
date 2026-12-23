#pragma once
#include <atomic>
#include <functional>
#include <optional>

#include "components/admission.h"
#include "components/batch_plan.h"
#include "components/fanout.h"
#include "format/open.h"
#include "protocol.h"
#include "sdk/io/extent_cache.h"

namespace neofs::sdk::internal {
using Plan = components::BatchPlan<uint16_t>;

// The reactor only hands off an owning buffer. Validation, redirects, retries
// and any user work take place on the submitting SDK's caller or coroutine.
struct ReadRpc final : kytestore::PeerCompletion {
  std::optional<components::Admission::Ticket> charge;  // Deferred point groups keep their own reservation.
  Request request{};                 // Owned name or inode slice, retained for validation and scattering.
  uint64_t epoch = 0;                // Exact MS grant used by this lookup, including extent cache hits.
  uint16_t shard = 0;                // Owner of this slice in the formatted filesystem.
  std::string wire;                  // Loan to Peer until Done.
  bool prepared = false;             // A failed writer flush or a known vacancy must not enter transport retry.
  bool single_only = false;          // A cached owner lacks handle batches. No frame reached that owner.
  bool locate = false;               // Negotiated on the same cached route as the peer ID.
  ExtentTicket ticket{};             // Local generation captured before async dispatch.
  MissingRanges missing;             // Handle rows requiring an owner lookup under the same proof.
  Reply mapped;                      // Cache hits still finish on the SDK worker, never on the reactor.
  Status status;                     // Submission or transport result, before decoding the application status.
  kytestore::PeerResponse response;  // Original receive buffer, independent of connection lifetime.
  std::function<void()> ready;       // Posts the completed slot back to its sole consumer.
  // ReadWindow reuses slots. Discard the previous proof before any
  // early return, especially a failed barrier on a writable handle.
  Status Begin(auto flush) {
    prepared = single_only = false;
    ticket = {};
    missing.rows.clear();
    mapped = {};
    if (request.handle_ranges || (request.token & kSingleWriterToken)) return flush();
    return {};
  }
  // Resolve both the capability and peer ID from one snapshot, including on
  // a route retry. A malformed reply must never trigger a downgrade.
  Status HandleOwner(const kytestore::TopologyMember& member, uint64_t& owner) {
    if (!member.sdk_id) return Error(KYTESTORE_NOT_FOUND);
    if (!(member.capabilities & kHandleRangesV1)) {
      single_only = true;
      return Error(KYTESTORE_UNSUPPORTED);
    }
    owner = member.sdk_id;
    return {};
  }
  void Done(Status s, kytestore::PeerResponse bytes) noexcept override {
    status = std::move(s);
    response = std::move(bytes);
    // The consumer may immediately recycle or destroy this slot.
    auto signal = std::move(ready);
    signal();
  }
};

class ReadTransport {
 public:
  virtual ~ReadTransport() = default;
  virtual Status Start(ReadRpc&) const = 0;
  virtual Status Finish(ReadRpc&, Reply&) const = 0;
};

// Borrow at most parallelism - 1 extra RPCs across concurrent SDK calls. One
// caller always has its own lane. Slots and completion storage never grow while
// requests are in flight. Out-of-order replies return credits in completion order.
class ReadWindow {
 public:
  ReadWindow(size_t parallelism, const ReadTransport* transport, components::Fanout& helpers)
      : spare_(parallelism > 0 ? parallelism - 1 : 0), transport_(transport), helpers_(helpers) {}

  using Build = std::function<Request(const Plan::Part&)>;
  using Apply = std::function<Status(const Plan::Part&, Request&, Status, Reply&)>;
  Status Run(std::span<const Plan::Part> groups, const Build&, const Apply&);

 private:
  std::atomic<size_t> spare_;       // Shared extra concurrency, independent of caller count.
  const ReadTransport* transport_;  // Borrowed from the SDK through the last reply.
  components::Fanout& helpers_;     // Same bounded helpers as Blob IO, ingest and mutation calls.
};
}  // namespace neofs::sdk::internal
