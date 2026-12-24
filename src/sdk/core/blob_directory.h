#pragma once
#include <unistd.h>

#include <atomic>
#include <condition_variable>
#include <memory>

#include "blob_control.h"
#include "blob_deadline.h"
#include "client/coordinator_client.h"
#include "protocol/meta_catalog.h"
#include "protocol/meta_io.h"
#include "sdk/runtime/blob_condition.h"

namespace kytestore::blob {
class BlobDirectory {
 public:
  BlobDirectory(memory::InstanceBudget& memory, std::vector<ChunkServerEndpoint> coordinators, uint32_t timeout_ms,
                kyte::control::RetryOptions retries = {})
      : memory_(memory),
        coordinators_(coordinators, BlobControl::Coordinator, retries, BlobControl::Exchange),
        timeout_us_(uint64_t(timeout_ms) * 1000),
        metas_(kyte::control::Service::Meta, retries),
        refresh_backoff_us_(retries.initial_cooldown_us) {
    for (const auto& ep : coordinators) {
      if (!coordinator_seeds_.empty()) coordinator_seeds_ += ',';
      coordinator_seeds_ += ep.ip + ":" + std::to_string(ep.port);
    }
  }
  // Attempt discovery and range reservation at startup. A disconnected SDK can acquire its range on reconnection.
  void PrimeOperationIds();
  const char* CoordinatorSeeds() const { return coordinator_seeds_.c_str(); }
  client::Result Catalog(kyte::protocol::MetaCatalogWire::Op, BlobCreateOptions, BlobId&);
  using Wire = kyte::protocol::MetaIoWire;
  using Lease = memory::InstanceBudget::Lease;
  Status OpenRead(BlobId id, kyte::meta::BlobReadMap& map, Lease& retained, bool bypass_cache = false);
  Status RefreshReadMap(const kyte::meta::ReadMapStamp&, kyte::meta::BlobReadMap&, Lease&, bool& unchanged);
  Status Rename(BlobId, std::string_view from, std::string_view to, RenameMode);
  Status ListBindings(uint16_t ns, std::string_view prefix, std::string_view after, uint32_t limit, BlobListPage& page,
                      Lease& retained);
  Status Remove(BlobId, std::optional<std::string_view> name);
  struct TruncateAttempt {
    kyte::meta::OperationId id{};      // Stable decision identity across retries of this cut.
    kyte::meta::TailCutGuard guard{};  // Snapshot taken once for a detached cut, before any mutation is sent.
  };
  Status Truncate(BlobId, uint64_t end, const kyte::meta::WriterProgress*, TruncateAttempt&,
                  kyte::meta::ResizeReply<kyte::meta::AdoptedEnd>&, Lease&);
  Status Discard(BlobId, const std::vector<BlobRange>&);
  Status FTruncate(BlobId, uint64_t before, uint64_t& first);
  Status Sync(const kyte::meta::WriterProgress&, uint64_t end, kyte::meta::OperationId&, kyte::meta::PublishedEnd&);
  template <class Output, class... Input>
  Status Request(Wire::Op op, BlobId blob, Output& out, const Input&... input) {
    kyte::meta::OperationId id{};
    return RequestWithId(id, op, blob, out, input...);
  }
  template <class Output, class... Input>
  Status RequestWithId(kyte::meta::OperationId& id, Wire::Op op, BlobId blob, Output& out, const Input&... input) {
    return DecodeRequest(id, op, blob, nullptr, out, input...);
  }
  // Busy is a definite, retryable rejection, including a rolled-back MySQL
  // deadlock. Keep one operation identity and one deadline across attempts.
  template <class Output, class... Input>
  Status RequestWhenReady(kyte::meta::OperationId& id, Wire::Op op, BlobId blob, Output& out, const Input&... input) {
    return DecodeWhenReady(id, op, blob, nullptr, out, input...);
  }
  template <class Output, class... Input>
  Status DecodeWhenReady(kyte::meta::OperationId& id, Wire::Op op, BlobId blob, Lease* retained, Output& out,
                         const Input&... input) {
    BlobDeadline scope(BlobDeadline::Current().Capped(timeout_us_));
    uint64_t backoff = 10'000;
    for (;;) {
      auto s = DecodeRequest(id, op, blob, retained, out, input...);
      if (s.code != KYTESTORE_BUSY || !WaitForDecision(backoff)) return s;
    }
  }
  template <class Output, class... Input>
  Status RequestRetained(Lease& retained, Wire::Op op, BlobId blob, Output& out, const Input&... input) {
    kyte::meta::OperationId id{};
    return DecodeRequest(id, op, blob, &retained, out, input...);
  }
  template <class Output, class... Input>
  Status DecodeRequest(kyte::meta::OperationId& id, Wire::Op op, BlobId blob, Lease* retained, Output& out,
                       const Input&... input) {
    bool received = false;
    try {
      Lease encoded(memory_), decoded_memory(memory_);
      kyte::meta::RowWriter w;
      w(input...);
      std::string body;
      encoded.Grow(w.data.capacity() + 32);
      auto status = Exchange(op, blob, id, w.data, body, encoded);
      if (!status.ok()) return status;
      received = true;
      kyte::meta::RowReader r(body, &decoded_memory);
      Output decoded{};
      r(decoded);
      if (!r.bytes.empty()) kyte::meta::RecordFormat::Invalid();
      out = std::move(decoded);
      if (retained) *retained = std::move(decoded_memory);
      return {};
    } catch (const std::bad_alloc&) {
      if (received && Wire::Mutation(op)) return {KYTESTORE_OUTCOME_UNKNOWN, {}, KYTESTORE_OUT_OF_MEMORY};
      return {KYTESTORE_OUT_OF_MEMORY, {}};
    } catch (const kyte::meta::StoreFailure&) {
      if (received && Wire::Mutation(op)) return {KYTESTORE_OUTCOME_UNKNOWN, {}, KYTESTORE_PROTOCOL_ERROR};
      return {KYTESTORE_PROTOCOL_ERROR, "invalid metadata result"};
    }
  }
  Status Resolve(const ChunkServerTarget& target, ChunkServerEndpoint& endpoint, uint64_t timeout = 0) {
    const auto remaining = BlobDeadline::Current().Capped(timeout ? timeout : timeout_us_).Remaining();
    if (!remaining) return {KYTESTORE_DEADLINE_EXCEEDED, "expired before disk lookup"};
    auto r = coordinators_.Resolve(target.node_id, target.disk_id, endpoint, remaining);
    return {static_cast<kytestore_status_t>(r.code), std::move(r.message), static_cast<kytestore_status_t>(r.cause)};
  }
  uint64_t TimeoutUs() const { return timeout_us_; }
  const kyte::coordinator::CoordinatorClient& Coordinators() const { return coordinators_; }
  kyte::control::RetryStats Stats() const { return metas_.Stats(); }
  bool Matches(BlobId id) const {
    auto view = std::atomic_load(&cached_);
    return !view || view->directory.cluster_id == id.high;
  }

 private:
  static bool WaitForDecision(uint64_t& backoff, uint64_t hint = 0);
  Status Await(const kyte::meta::OperationQuery&, kyte::meta::Pending, kyte::meta::OperationValue&);
  template <class T>
  Status Complete(Status status, const kyte::meta::OperationQuery& query, kyte::meta::Decision<T>& decision, T& out) {
    if (!status.ok()) return status;
    if (auto* value = std::get_if<T>(&decision)) {
      out = std::move(*value);
      return {};
    }
    kyte::meta::OperationValue result;
    status = Await(query, std::get<kyte::meta::Pending>(decision), result);
    if (!status.ok()) return status;
    if (auto* value = std::get_if<T>(&result)) {
      out = std::move(*value);
      return {};
    }
    return {KYTESTORE_OUTCOME_UNKNOWN, "unexpected metadata decision type", KYTESTORE_PROTOCOL_ERROR};
  }
  Status Exchange(Wire::Op, BlobId, kyte::meta::OperationId&, std::string&, std::string&, Lease&,
                  kyte::meta::BlobReadMap* map = nullptr, Lease* retained = nullptr, bool* unchanged = nullptr);
  struct Snapshot {
    Lease charge;                                   // Memory reservation for the directory snapshot.
    kyte::coordinator::ServiceDirectory directory;  // Discovered cluster and MetaServer routes.
    uint64_t expires_us = 0;                        // Monotonic expiry time in microseconds.
  };
  using SnapshotPtr = std::shared_ptr<const Snapshot>;
  client::Result Discover(SnapshotPtr&, kyte::control::RetryBudget&);
  client::Result EnsureIssuer(uint64_t scope, const kyte::control::Deadline&);
  client::Result NextOperationId(uint64_t scope, const kyte::control::Deadline&, kyte::meta::OperationId&);
  const pid_t owner_pid_ = ::getpid();
  std::mutex issuer_mutex_;     // Serialize reservation without holding a native lock across IO.
  BlobCondition issuer_ready_;  // Also wakes native callers and coroutines on the same worker.
  bool issuing_ = false;        // Exactly one outstanding reservation per runtime.
  std::atomic<uint64_t> issuer_{0}, sequence_{0};
  client::Result Refresh(SnapshotPtr&, kyte::control::RetryBudget&, bool forced);
  memory::InstanceBudget& memory_;
  kyte::coordinator::CoordinatorClient coordinators_;
  std::string coordinator_seeds_;
  const uint64_t timeout_us_;
  SnapshotPtr cached_;
  kyte::control::ControlEndpointPool metas_;
  const uint64_t refresh_backoff_us_;
  std::mutex refresh_mutex_;
  BlobCondition refreshed_;
  bool refreshing_ = false;
  uint64_t next_refresh_us_ = 0;
  client::Result last_refresh_;
};
}  // namespace kytestore::blob
