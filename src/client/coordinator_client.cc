#include <functional>

#include "coordinator_call.h"

namespace kyte::coordinator {
struct CoordinatorClient::Exchange {
  CoordinatorWire::Request request{};      // Request arguments held across retries.
  CoordinatorWire::Reply reply{};          // Decoded result of the exchange.
  std::vector<LiveDisk> disks;             // Storage routes returned for a disk page.
  std::vector<ChunkServerEndpoint> metas;  // Service endpoints returned for discovery.
};
CoordinatorClient::CoordinatorClient(std::vector<ChunkServerEndpoint> endpoints, CoordinatorTransport transport,
                                     control::RetryOptions options, protocol::ControlExchange topology)
    : peers_(control::Service::Coordinator, options),
      transport_(transport),
      topology_(topology),
      configuration_(transport ? MembershipPolicy::ValidateEndpoints(endpoints)
                               : Result{Code::kInvalidArgument, "missing Coordinator transport"}) {
  peers_.ReplaceEndpoints(endpoints);
}

void CoordinatorClient::Run(Exchange& op, control::RetryBudget& budget) const {
  CoordinatorWire::Frame frame;
  if (!configuration_.ok()) {
    op.reply.heartbeat.status = configuration_;
    return;
  }
  if (!cluster_id_.load() && op.request.op != CoordinatorWire::Request::Discover) {
    Exchange identity;
    identity.request.op = CoordinatorWire::Request::Discover;
    identity.request.page.limit = 0;
    Run(identity, budget);
    if (!identity.reply.heartbeat.status.ok()) {
      op.reply.heartbeat.status = std::move(identity.reply.heartbeat.status);
      return;
    }
  }
  op.request.cluster_id = cluster_id_.load();
  auto encoded = CoordinatorWire::Encode(op.request, frame);
  if (!encoded.ok()) {
    op.reply.heartbeat.status = std::move(encoded);
    return;
  }
  const bool registration = op.request.op == CoordinatorWire::Request::Report && !op.request.session;
  const bool write = op.request.op == CoordinatorWire::Request::Report ||
                     op.request.op == CoordinatorWire::Request::PublishMeta ||
                     (op.request.op == CoordinatorWire::Request::Policy && op.request.disk_policy.desired);
  control::EndpointPreference preference;
  if (registration) {
    preference.affinity = std::hash<std::string>{}(op.request.report.attempt_id);
    preference.observer = op.request.report.observer;
  }
  auto result = peers_.Call(
      budget, write ? control::Replay::IdempotentMutation : control::Replay::ReadOnly,
      [&](const ChunkServerEndpoint& endpoint, const control::Deadline& deadline) -> control::AttemptResult {
        CoordinatorCall call{op.request, frame, deadline};
        auto sent = transport_(endpoint, call);
        if (!sent.ok()) return control::AttemptResult::Transport(std::move(sent), call.submitted);
        auto& h = call.reply.heartbeat;
        if (h.status.ok() && !op.request.cluster_id) {
          uint64_t pinned = 0;
          if (!cluster_id_.compare_exchange_strong(pinned, call.reply.cluster_id) && pinned != call.reply.cluster_id)
            return {{Code::kClusterMismatch, "discovery raced with a different cluster"}};
        }
        if (registration && h.status.code == Code::kBusy && h.retry_after_us) h.observer = endpoint;
        auto status = std::move(h.status);
        op.reply = std::move(call.reply);
        op.metas = std::move(call.metas);
        op.disks = std::move(call.disks);
        return {std::move(status)};
      },
      registration ? &preference : nullptr);
  if (!result.ok()) {
    op.reply.heartbeat.session = op.reply.heartbeat.remaining_lease_us = 0;
    if (result.code != Code::kBusy) {
      op.reply.heartbeat.retry_after_us = 0;
      op.reply.heartbeat.observer.reset();
    }
  }
  op.reply.heartbeat.status = std::move(result);
}
Result CoordinatorClient::Discover(ServiceDirectory& out, uint64_t timeout_us) const {
  auto budget = peers_.Budget(timeout_us);
  return Discover(out, budget);
}
Result CoordinatorClient::Discover(ServiceDirectory& out, control::RetryBudget& parent) const {
  auto budget = parent;
  budget.deadline = parent.deadline.Capped(LeasePolicy::kRpcTimeoutUs);
  ServiceDirectory view;
  Exchange page;
  page.request.op = CoordinatorWire::Request::Discover;
  for (;;) {
    Run(page, budget);
    parent.extra_attempts_left = budget.extra_attempts_left;
    if (!page.reply.heartbeat.status.ok()) return std::move(page.reply.heartbeat.status);
    view.cluster_id = page.reply.cluster_id;
    for (auto& endpoint : page.metas) view.metaservers.push_back(std::move(endpoint));
    if (page.metas.size() < page.request.page.limit) break;
    page.request.after = view.metaservers.back();
  }
  out = std::move(view);
  return {};
}
Result CoordinatorClient::PublishMeta(const ControlServiceReport& report) {
  Exchange op;
  op.request.op = CoordinatorWire::Request::PublishMeta;
  op.request.meta = report;
  auto budget = peers_.Budget(LeasePolicy::kRpcTimeoutUs);
  Run(op, budget);
  return std::move(op.reply.heartbeat.status);
}
CoordinatorHeartbeatReply CoordinatorClient::Report(const ChunkServerReport& r, uint64_t session) {
  Exchange op{{CoordinatorWire::Request::Report, r, session}};
  auto budget = peers_.Budget(LeasePolicy::kRpcTimeoutUs);
  Run(op, budget);
  return std::move(op.reply.heartbeat);
}
Result CoordinatorClient::Resolve(std::string_view node, std::string_view disk, ChunkServerEndpoint& endpoint,
                                  uint64_t timeout_us, uint64_t* session) const {
  Exchange op;
  op.request.op = CoordinatorWire::Request::Resolve;
  op.request.report.node_id = node;
  op.request.report.disk_ids[0] = disk;
  auto budget = peers_.Budget(std::min(timeout_us, LeasePolicy::kRpcTimeoutUs));
  Run(op, budget);
  if (op.reply.heartbeat.status.ok()) {
    endpoint = std::move(op.reply.endpoint);
    if (session) *session = op.reply.heartbeat.session;
  }
  return std::move(op.reply.heartbeat.status);
}
CoordinatorHeartbeatReply CoordinatorClient::ManageDisk(const DiskPolicyRequest& request, uint64_t timeout_us) {
  Exchange op;
  op.request.op = CoordinatorWire::Request::Policy;
  op.request.disk_policy = request;
  auto budget = peers_.Budget(std::min(timeout_us, LeasePolicy::kRpcTimeoutUs));
  Run(op, budget);
  return std::move(op.reply.heartbeat);
}
Result CoordinatorClient::ListDisks(const DiskPage& page, std::vector<LiveDisk>& disks, uint64_t timeout_us) const {
  Exchange op;
  op.request.op = CoordinatorWire::Request::List;
  op.request.page = page;
  auto budget = peers_.Budget(std::min(timeout_us, LeasePolicy::kRpcTimeoutUs));
  Run(op, budget);
  if (op.reply.heartbeat.status.ok()) disks = std::move(op.disks);
  return std::move(op.reply.heartbeat.status);
}
}  // namespace kyte::coordinator
