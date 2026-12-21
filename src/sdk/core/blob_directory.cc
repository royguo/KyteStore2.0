#include "blob_directory.h"

#include <unistd.h>

#include <chrono>

#include "blob_control_executor.h"
#include "common/system_util.h"
#include "protocol/control_socket.h"
#include "protocol/native_control.h"

namespace kytestore::blob {
using client::Code;
using client::Result;
using CatalogWire = kyte::protocol::MetaCatalogWire;
namespace control = kyte::control;

Result BlobDirectory::Refresh(SnapshotPtr& view, control::RetryBudget& budget, bool forced) {
  std::unique_lock lock(refresh_mutex_);
  if (refreshing_) {
    if (!refreshed_.wait_for(lock, std::chrono::microseconds(budget.deadline.Remaining()),
                             [&] { return !refreshing_; }))
      return {Code::kDeadlineExceeded, "deadline waiting for MS discovery"};
    view = std::atomic_load(&cached_);
    return last_refresh_;
  }
  const auto current = std::atomic_load(&cached_);
  if (view != current) {
    view = current;
    return {};
  }
  if (SystemUtil::MonotonicMicros() < next_refresh_us_) return last_refresh_;
  auto fresh = std::make_shared<Snapshot>();
  refreshing_ = true;
  lock.unlock();
  Result result;
  try {
    fresh->charge = Lease(memory_);
    result = coordinators_.Discover(fresh->directory, budget);
    if (result.ok()) {
      for (const auto& endpoint : fresh->directory.metaservers)
        fresh->charge.Grow(3 * (sizeof(endpoint) + endpoint.ip.capacity() + 64));
      fresh->expires_us =
          SystemUtil::MonotonicMicros() + kyte::coordinator::LeasePolicy::kDefaultIntervalSeconds * 1000000;
      metas_.ReplaceEndpoints(fresh->directory.metaservers);
    }
  } catch (const std::bad_alloc&) {
    result.code = Code::kOutOfMemory;
  } catch (...) {
    // Wake every caller waiting on this refresh even when an adapter throws.
    result.code = Code::kInternal;
  }
  lock.lock();
  if (result.ok()) {
    view = std::move(fresh);
    std::atomic_store(&cached_, view);
  }
  if (forced || !result.ok() || view->directory.metaservers.empty())
    next_refresh_us_ = SystemUtil::MonotonicMicros() + refresh_backoff_us_;
  refreshing_ = false;
  last_refresh_ = std::move(result);
  refreshed_.notify_all();
  return last_refresh_;
}

Result BlobDirectory::Discover(SnapshotPtr& view, control::RetryBudget& budget) {
  view = std::atomic_load(&cached_);
  if (!view || view->directory.metaservers.empty() || view->expires_us <= SystemUtil::MonotonicMicros()) {
    auto status = Refresh(view, budget, false);
    if (!status.ok()) return status;
    if (!view || view->directory.metaservers.empty()) return {Code::kUnavailable, "no live MetaServer"};
  }
  return {};
}
Result BlobDirectory::EnsureIssuer(uint64_t scope, const control::Deadline& deadline) {
  if (issuer_.load(std::memory_order_acquire)) return {};
  std::unique_lock lock(issuer_mutex_, std::defer_lock);
  if (!lock.try_lock_for(std::chrono::microseconds(deadline.Remaining())))
    return {Code::kDeadlineExceeded, "deadline waiting for operation ID range"};
  if (issuer_.load(std::memory_order_relaxed)) return {};
  BlobDeadline remaining(deadline);
  uint64_t issued = 0;
  auto status = Request(Wire::Op::AcquireOperationIssuer, {scope, 0}, issued);
  if (!status.ok()) {
    Result result{static_cast<Code>(status.code), std::move(status.message)};
    result.cause = static_cast<Code>(status.cause_code);
    return result;
  }
  if (!issued) return {Code::kProtocolError, "MetaServer returned an empty operation ID range"};
  issuer_.store(issued, std::memory_order_release);
  return {};
}
void BlobDirectory::PrimeOperationIds() {
  BlobControlExecutor::Call([&] {
    auto budget = metas_.Budget(BlobDeadline::Current()
                                    .Capped(std::min(timeout_us_, kyte::coordinator::LeasePolicy::kRpcTimeoutUs))
                                    .Remaining());
    SnapshotPtr view;
    auto status = Discover(view, budget);
    return status.ok() ? EnsureIssuer(view->directory.cluster_id, budget.deadline) : status;
  });
}
Result BlobDirectory::NextOperationId(uint64_t scope, const control::Deadline& deadline, kyte::meta::OperationId& out) {
  if (owner_pid_ != ::getpid()) return {Code::kInvalidArgument, "initialize a new SDK after fork"};
  if (auto status = EnsureIssuer(scope, deadline); !status.ok()) return status;
  auto last = sequence_.load(std::memory_order_relaxed);
  do {
    if (last == UINT64_MAX) return {Code::kMetadataLimitExceeded, "SDK operation ID range exhausted"};
  } while (!sequence_.compare_exchange_weak(last, last + 1, std::memory_order_relaxed));
  out = {issuer_.load(std::memory_order_relaxed), last + 1};
  return {};
}
Result BlobDirectory::Catalog(CatalogWire::Op op, BlobCreateOptions blob, BlobId& id) {
#ifdef KYTE_BLOB_DATA_CLIENT
  if (BlobControlExecutor::Offload()) return BlobControlExecutor::Call([&] { return Catalog(op, blob, id); });
#endif
  auto budget = metas_.Budget(BlobDeadline::Current().Capped(timeout_us_).Remaining());
  CatalogWire::Request req;
  req.op = op;
  req.blob = blob;
  const bool mutation = op == CatalogWire::Op::Create;
  SnapshotPtr view;
  if (auto status = Discover(view, budget); !status.ok()) return status;
  req.cluster_id = view->directory.cluster_id;
  if (mutation) {
    kyte::meta::OperationId operation;
    if (auto status = NextOperationId(req.cluster_id, budget.deadline, operation); !status.ok()) return status;
    req.operation_high = operation.high;
    req.operation_low = operation.low;
  }
  BlobId accepted{};
  auto send = [&](CatalogWire::Op method, const ChunkServerEndpoint& endpoint,
                  const control::Deadline& deadline) -> control::AttemptResult {
    req.op = method;
    req.timeout_us = deadline.Remaining();
    if (!req.timeout_us) return {{Code::kDeadlineExceeded, "metadata attempt expired"}, control::AttemptSource::Local};
    CatalogWire::Frame frame;
    CatalogWire::NameBuffer name;
    auto status = CatalogWire::Encode(req, frame, name);
    if (!status.ok()) return {std::move(status), control::AttemptSource::Local};
    bool submitted = false;
    CatalogWire::Reply reply;
    status = kyte::protocol::NativeControl::Send(endpoint, frame, deadline, submitted, [&](int fd) {
      if (!kyte::protocol::ControlSocket::Transfer(fd, CatalogWire::NameBody(frame, name), true, deadline) ||
          !kyte::protocol::ControlSocket::Transfer(fd, frame, false, deadline))
        return Result{Code::kUnavailable, "incomplete metadata reply"};
      return CatalogWire::Decode(frame, reply);
    });
    if (!status.ok()) return control::AttemptResult::Transport(std::move(status), submitted);
    if (reply.cluster_id != req.cluster_id && (reply.cluster_id || reply.status.code != Code::kUnavailable)) {
      if (reply.status.code == Code::kClusterMismatch) return {std::move(reply.status)};
      return control::AttemptResult::Transport({Code::kClusterMismatch, "foreign metadata reply"}, submitted);
    }
    if (reply.status.ok()) {
      if (!kyte::meta::BlobValidation::InNamespace(reply.id, ResolveNamespaceId(req.blob.namespace_id)))
        return control::AttemptResult::Transport({Code::kProtocolError, "foreign namespace in catalog reply"},
                                                 submitted);
      accepted = reply.id;
    }
    return {std::move(reply.status)};
  };
  bool resolve_before_replay = false;
  auto result = metas_.Call(
      budget, mutation ? control::Replay::IdempotentMutation : control::Replay::ReadOnly,
      [&](const ChunkServerEndpoint& endpoint, const control::Deadline& limit) -> control::AttemptResult {
        const auto deadline = limit.Capped(kyte::coordinator::LeasePolicy::kRpcTimeoutUs);
        if (resolve_before_replay) {
          auto resolved = send(CatalogWire::Op::ResolveCreate, endpoint, deadline);
          if (resolved.status.code != Code::kNotFound || resolved.source != control::AttemptSource::Reply)
            return resolved;
          // A missing receipt is one snapshot. The original transaction can still commit. Replay with the same ID.
        }
        auto attempt = send(op, endpoint, deadline);
        if (!mutation) return attempt;
        // A live MS may itself lose its database commit acknowledgement. Its read path can already see the
        // decision even if there is only one endpoint and the retry pool has no healthy alternative.
        if (attempt.source == control::AttemptSource::Reply &&
            (attempt.status.code == Code::kAlreadyExists || attempt.status.code == Code::kOutcomeUnknown ||
             attempt.status.control_hint.execution == control::Execution::MayHaveApplied)) {
          auto resolved = send(CatalogWire::Op::ResolveCreate, endpoint, deadline);
          if (resolved.status.control_hint.execution == control::Execution::OperationDecided) return resolved;
          if (attempt.status.code == Code::kAlreadyExists &&
              attempt.status.control_hint.execution != control::Execution::OperationDecided)
            attempt =
                control::AttemptResult::Transport({Code::kOutcomeUnknown, "unconfirmed Create name collision"}, true);
        }
        resolve_before_replay |= attempt.status.control_hint.execution == control::Execution::MayHaveApplied ||
                                 attempt.status.code == Code::kOutcomeUnknown;
        return attempt;
      },
      nullptr, [&](control::RetryBudget& remaining) { return Refresh(view, remaining, true); });
  if (result.ok()) id = accepted;
  return result;
}

Status BlobDirectory::OpenRead(BlobId id, kyte::meta::BlobReadMap& map, Lease& retained, bool bypass_cache) {
  Lease encoded(memory_);
  kyte::meta::RowWriter input;
  input(id);
  if (bypass_cache) input(true);
  kyte::meta::OperationId request{};
  std::string output;
  return Exchange(Wire::Op::OpenRead, id, request, input.data, output, encoded, &map, &retained);
}
Status BlobDirectory::RefreshReadMap(const kyte::meta::ReadMapStamp& cached, kyte::meta::BlobReadMap& map,
                                     Lease& retained, bool& unchanged) {
  Lease encoded(memory_);
  kyte::meta::RowWriter input;
  input(cached);
  kyte::meta::OperationId request{};
  std::string output;
  unchanged = false;
  return Exchange(Wire::Op::RefreshReadMap, cached.blob, request, input.data, output, encoded, &map, &retained,
                  &unchanged);
}
Status BlobDirectory::Exchange(Wire::Op op, BlobId blob, kyte::meta::OperationId& id, std::string& input,
                               std::string& output, Lease& encoded, kyte::meta::BlobReadMap* map, Lease* retained,
                               bool* unchanged) {
#ifdef KYTE_BLOB_DATA_CLIENT
  if (BlobControlExecutor::Offload())
    return BlobControlExecutor::Call(
        [&] { return Exchange(op, blob, id, input, output, encoded, map, retained, unchanged); });
#endif
  auto budget = metas_.Budget(BlobDeadline::Current().Capped(timeout_us_).Remaining());
  SnapshotPtr view;
  auto status = [&]() -> Result {
    if (auto found = Discover(view, budget); !found.ok()) return found;
    const auto scope = view->directory.cluster_id;
    if (!Wire::CatalogWithoutBlobId(op) && blob.high != scope) return {Code::kClusterMismatch, "foreign blob ID"};
    Wire::Header h{op, scope};
    const bool mutation = Wire::Mutation(op);
    if (mutation && !id.high && !id.low) {
      if (auto status = NextOperationId(scope, budget.deadline, id); !status.ok()) return status;
    }
    h.id = id;
    return metas_.Call(
        budget, mutation ? control::Replay::IdempotentMutation : control::Replay::ReadOnly,
        [&](const ChunkServerEndpoint& endpoint, const control::Deadline& limit) -> control::AttemptResult {
          auto deadline = map ? limit : limit.Capped(kyte::coordinator::LeasePolicy::kRpcTimeoutUs);
          h.timeout_us = deadline.Remaining();
          if (!h.timeout_us)
            return {{Code::kDeadlineExceeded, "metadata attempt expired"}, control::AttemptSource::Local};
          kyte::protocol::ControlFrame::Frame frame;
          Wire::Encode(h, input, frame);
          bool submitted = false;
          Result business;
          auto transport =
              kyte::protocol::NativeControl::Send(endpoint, frame, deadline, submitted, [&](int fd) -> Result {
                Wire::Header reply;
                std::string data;
                if (!kyte::protocol::ControlSocket::Transfer(fd, input, true, deadline) ||
                    !kyte::protocol::ControlSocket::Transfer(fd, frame, false, deadline) ||
                    !Wire::Decode(frame, reply) || reply.op != op || reply.cluster_id != h.cluster_id ||
                    reply.id != h.id)
                  return {Code::kUnavailable, "incomplete metadata response"};
                try {
                  Lease frame_charge(memory_);
                  frame_charge.Grow(uint64_t(reply.size) + 32);
                  if (!Wire::Receive(fd, reply, data, deadline))
                    return {Code::kUnavailable, "incomplete metadata response"};
                  kyte::meta::RowReader reader(data);
                  Status result;
                  uint32_t hint;
                  reader(result, hint);
                  if (!client::IsValidCode(result.code) || !client::IsValidCode(result.cause_code) ||
                      !control::ReplyHint::Decode(hint, business.control_hint))
                    return {Code::kProtocolError, "invalid metadata status"};
                  business.code = static_cast<Code>(result.code);
                  business.cause = static_cast<Code>(result.cause_code);
                  business.message = std::move(result.message);
                  if (business.ok() && map) {
                    if (unchanged) {
                      bool matched = false;
                      reader(matched);
                      if (matched) {
                        if (reader.bytes != input)
                          return {Code::kProtocolError, "incorrect cached read map confirmation"};
                        *unchanged = true;
                        return {};
                      }
                    }
                    return Wire::ReceiveReadMap(fd, h, reader, blob, *map, deadline, retained);
                  }
                  if (business.ok()) {
                    encoded.Grow(reader.bytes.size() + 32);
                    output.assign(reader.bytes);
                  }
                } catch (const std::bad_alloc&) {
                  business.code = mutation ? Code::kOutcomeUnknown : Code::kOutOfMemory;
                  if (mutation) business.cause = Code::kOutOfMemory;
                  return {};
                } catch (const kyte::meta::StoreFailure&) {
                  return {Code::kProtocolError, "invalid metadata response"};
                }
                return {};
              });
          if (!transport.ok()) return control::AttemptResult::Transport(std::move(transport), submitted);
          return {std::move(business)};
        },
        nullptr, [&](control::RetryBudget& remaining) { return Refresh(view, remaining, true); });
  }();
  return {static_cast<kytestore_status_t>(status.code), std::move(status.message),
          static_cast<kytestore_status_t>(status.cause)};
}
}  // namespace kytestore::blob
