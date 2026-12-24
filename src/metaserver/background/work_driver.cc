#include "common/log.h"
#include "metaserver/service.h"
#include "protocol/openmetrics_counters.h"

namespace kyte::meta {
void Service::CountWork(const Call& c, const WorkResult& item, const Status& reported, WorkOutcome outcome) {
  const auto& w = item.work;
  const auto kind = w.Operation();
  const auto& slot = w.target.replica;
  const auto& failure = reported.ok() ? item.executed : reported;
  if (!reported.ok()) outcome = Unconfirmed;
  if (!failure.ok() && outcome != Obsolete)
    LOG_EVERY_N_SECONDS(
        WARNING, 10, (kytestore::logging::Fields{slot.unique_id, slot.target.node_id, slot.target.disk_id}),
        "MS physical work op=%.*s phase=%s task=%llu cluster_id=%llu blob=%llu group=%llu chunk=%llu decision=%llu "
        "code=%s cause=%s detail=%s",
        int(ReplicaWork::kNames[kind].size()), ReplicaWork::kNames[kind].data(),
        outcome == AwaitingReconciliation ? "awaiting_reconciliation"
        : reported.ok()                   ? "execute"
                                          : "record",
        (unsigned long long)w.ticket.task_id, (unsigned long long)w.blob.high, (unsigned long long)w.blob.low,
        (unsigned long long)w.target.chunk.chunk_id, (unsigned long long)slot.unit_chunk_id,
        (unsigned long long)w.ticket.decision_revision, kytestore_status_label(failure.code),
        kytestore_status_label(failure.cause_code), failure.message.c_str());
  work_attempts_[kind][outcome].fetch_add(1, std::memory_order_relaxed);
}

// Claim a persistent ticket, issue its physical RPC outside the transaction, then record evidence against
// the claim generation. A late worker must not publish into a replacement binding.
Status Service::ProcessReplicaWork(const Call& c, std::string_view worker, uint32_t limit, uint32_t& processed) {
  processed = 0;
  if (!limit || limit > ServiceOptions::kMaxWorkClaim)
    return {KYTESTORE_INVALID_ARGUMENT, "invalid physical work budget"};
  Status result;
  std::vector<ReplicaWork> work;
  while (processed < limit) {
    bool advanced;
    auto status = ClaimReady(c, worker, limit - processed, work, advanced);
    if (!status.ok()) return status;
    if (!advanced) break;
    std::vector<WorkResult> completed;
    completed.reserve(work.size());
    for (auto& w : work) {
      auto& item = completed.emplace_back(WorkResult{std::move(w), {}, {}});
      executor_.ExecuteWork(c, item);
    }
    processed += std::max<size_t>(1, completed.size());
    if (completed.empty()) continue;
    auto reported = ReportResults(c, completed);
    if (result.ok()) result = std::move(reported);
  }
  return result;
}
PhysicalWorkSnapshot Service::PhysicalSnapshot() const noexcept {
  return {.claimed = claimed_tickets_.load(std::memory_order_relaxed),
          .seal_receipts = healthy_receipts_.load(std::memory_order_relaxed),
          .seal_packets = executor_.SealBatches(),
          .seal_slots = executor_.SealSlots(),
          .foreground_yields = pressure_yields_.load(std::memory_order_relaxed),
          .claim_us = work_stage_us_[Claim].load(std::memory_order_relaxed),
          .execute_us = executor_.ElapsedUs(),
          .report_us = work_stage_us_[Report].load(std::memory_order_relaxed),
          .inflight = executor_.Inflight(),
          .last_due_age_us = last_due_age_us_.load(std::memory_order_relaxed)};
}

std::string Service::WorkMetricsText() const {
  protocol::OpenMetricsCounters out;
  WorkMetrics(out);
  return out.Finish();
}
void Service::WorkMetrics(protocol::OpenMetricsCounters& out) const {
  read_maps_.Metrics(out);
  out.Family("kytestore_metaserver_reclaim_turns");
  out.Sample(reclaim_turns_.load(std::memory_order_relaxed));
  out.Family("kytestore_metaserver_reclaim_groups");
  out.Sample(prefix_groups_.load(std::memory_order_relaxed), {{"source", "prefix"}});
  out.Sample(detached_groups_.load(std::memory_order_relaxed), {{"source", "detached"}});
  out.Family("kytestore_metaserver_reclaim_mapped_bytes");
  out.Sample(prefix_bytes_.load(std::memory_order_relaxed), {{"source", "prefix"}});
  out.Sample(detached_bytes_.load(std::memory_order_relaxed), {{"source", "detached"}});
  out.Family("kytestore_metaserver_reclaim_trim_batches");
  out.Sample(trim_batches_.load(std::memory_order_relaxed));
  out.Family("kytestore_metaserver_reclaim_trim_bytes");
  out.Sample(trim_bytes_.load(std::memory_order_relaxed));
  out.Family("kytestore_metaserver_offline_disk_scan_pages");
  out.Sample(offline_pages_.load(std::memory_order_relaxed));
  out.Family("kytestore_metaserver_offline_disk_checks");
  out.Sample(offline_checks_.load(std::memory_order_relaxed));
  out.Family("kytestore_metaserver_inventory_pages");
  out.Sample(inventory_pages_.load());
  out.Family("kytestore_metaserver_inventory_units");
  out.Sample(inventory_units_.load());
  out.Family("kytestore_metaserver_inventory_orphans");
  out.Sample(inventory_orphans_.load());
  out.Family("kytestore_metaserver_inventory_failures");
  out.Sample(inventory_failures_.load());
  constexpr std::array outcomes{"complete", "retry", "unconfirmed", "obsolete", "awaiting_reconciliation"};
  out.Family("kytestore_metaserver_physical_work_attempts");
  for (size_t i = 0; i < ReplicaWork::Count; ++i)
    for (size_t j = 0; j < outcomes.size(); ++j)
      out.Sample(work_attempts_[i][j].load(std::memory_order_relaxed),
                 {{"operation", ReplicaWork::kNames[i]}, {"outcome", outcomes[j]}});
  out.Family("kytestore_metaserver_replica_route_changes");
  for (size_t i = 0; i < RouteChangeCount; ++i)
    out.Sample(route_changes_[i].load(std::memory_order_relaxed), {{"change", kRouteChanges[i]}});
  constexpr std::array stages{"claim", "execute", "report"};
  out.Family("kytestore_metaserver_physical_claimed_tickets");
  out.Sample(claimed_tickets_.load(std::memory_order_relaxed));
  out.Family("kytestore_metaserver_physical_stage_calls");
  for (size_t i = 0; i < StageCount; ++i)
    out.Sample(i == Execute ? executor_.Calls() : work_stage_calls_[i].load(), {{"stage", stages[i]}});
  out.Family("kytestore_metaserver_physical_stage_microseconds");
  for (size_t i = 0; i < StageCount; ++i)
    out.Sample(i == Execute ? executor_.ElapsedUs() : work_stage_us_[i].load(), {{"stage", stages[i]}});
  out.Gauge("kytestore_metaserver_physical_inflight_packets", executor_.Inflight());
  out.Gauge("kytestore_metaserver_physical_peak_inflight_packets", executor_.PeakInflight());
  out.Gauge("kytestore_metaserver_physical_claim_workers", options_.ClaimWorkers());
  out.Gauge("kytestore_metaserver_physical_inflight_limit", options_.PhysicalDepth());
  out.Family("kytestore_metaserver_physical_seal_rpc_batches");
  out.Sample(executor_.SealBatches(), {});
  out.Family("kytestore_metaserver_physical_seal_batched_slots");
  out.Sample(executor_.SealSlots(), {});
  out.Family("kytestore_metaserver_healthy_seal_batches");
  out.Sample(healthy_batches_.load(), {});
  out.Family("kytestore_metaserver_batched_seal_receipts");
  out.Sample(healthy_receipts_.load(), {});
  out.Family("kytestore_metaserver_healthy_delete_batches");
  out.Sample(delete_batches_.load(), {});
  out.Family("kytestore_metaserver_batched_delete_receipts");
  out.Sample(delete_receipts_.load(), {});
  out.Family("kytestore_metaserver_physical_claim_busy_rows");
  out.Sample(busy_tasks_.load(), {{"family", "task"}});
  out.Sample(busy_groups_.load(), {{"family", "group"}});
  out.Family("kytestore_metaserver_physical_foreground_yields");
  out.Sample(pressure_yields_.load());
  out.GaugeFamily("kytestore_metaserver_last_due_page_age_microseconds");
  out.Sample(last_due_age_us_.load());
  chunks_.ConnectionMetrics(out);
  store_.Metrics(out);
  gc_.Metrics(out);
  ids_.Metrics(out);
}
}  // namespace kyte::meta
