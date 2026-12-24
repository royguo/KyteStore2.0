#include "metaserver/foreground_rpc_metrics.h"

#include "protocol/openmetrics_counters.h"

namespace kyte::meta {
ForegroundRpcMetrics::Outcome ForegroundRpcMetrics::Classify(kytestore_status_t code,
                                                             kytestore_status_t cause) noexcept {
  switch (code) {
    case KYTESTORE_OK:
      return Ok;
    case KYTESTORE_BUSY:
      return cause == KYTESTORE_CONFLICT ? BusyConflict : Busy;
    case KYTESTORE_DEADLINE_EXCEEDED:
    case KYTESTORE_IO_TIMEOUT:
      return Timeout;
    case KYTESTORE_UNAVAILABLE:
      return Unavailable;
    case KYTESTORE_OUTCOME_UNKNOWN:
      return Unknown;
    default:
      return Error;
  }
}
void ForegroundRpcMetrics::Record(size_t index, kytestore_status_t code, kytestore_status_t cause,
                                  uint64_t elapsed_us) noexcept {
  auto& op = operations_[index];
  op.outcomes[Classify(code, cause)].fetch_add(1, std::memory_order_relaxed);
  op.elapsed_us.fetch_add(elapsed_us, std::memory_order_relaxed);
}
void ForegroundRpcMetrics::Record(protocol::MetaIoWire::Op op, kytestore_status_t code, kytestore_status_t cause,
                                  uint64_t elapsed_us) noexcept {
  const auto index = static_cast<size_t>(op);
  if (index < kCreate && op != protocol::MetaIoWire::Op::MaintenanceMetrics) Record(index, code, cause, elapsed_us);
}
void ForegroundRpcMetrics::Record(protocol::MetaCatalogWire::Op op, kytestore_status_t code, kytestore_status_t cause,
                                  uint64_t elapsed_us) noexcept {
  switch (op) {
    case protocol::MetaCatalogWire::Op::Create:
      return Record(kCreate, code, cause, elapsed_us);
    case protocol::MetaCatalogWire::Op::ResolveCreate:
      return Record(kResolveCreate, code, cause, elapsed_us);
    case protocol::MetaCatalogWire::Op::Lookup:
      return Record(kLookup, code, cause, elapsed_us);
  }
}
ForegroundRpcMetrics::TotalsSnapshot ForegroundRpcMetrics::Totals() const noexcept {
  TotalsSnapshot sum;
  for (const auto& op : operations_) {
    for (size_t i = 0; i < op.outcomes.size(); ++i) {
      const auto count = op.outcomes[i].load(std::memory_order_relaxed);
      sum.requests += count;
      if (i != Ok) sum.failures += count;
      if (i == BusyConflict) sum.conflicts += count;
    }
    sum.elapsed_us += op.elapsed_us.load(std::memory_order_relaxed);
  }
  return sum;
}
void ForegroundRpcMetrics::Metrics(protocol::OpenMetricsCounters& out) const {
  // Binary RPC indices follow the wire opcode. The catalog RPCs have their own framing.
  static constexpr std::array<std::string_view, kResolveCreate + 1> names{"create_session",
                                                                          "renew_session",
                                                                          "end_session",
                                                                          "open_read",
                                                                          "get_chunks",
                                                                          "stat",
                                                                          "open_write",
                                                                          "prepare_chunk_group",
                                                                          "commit_chunk_group",
                                                                          "checkin",
                                                                          "close_writer",
                                                                          "repair_topology",
                                                                          "watch_installation",
                                                                          "",
                                                                          "request_chunk_check",
                                                                          "authorize_install",
                                                                          "list_names",
                                                                          "hard_link",
                                                                          "rename",
                                                                          "unlink",
                                                                          "delete_blob",
                                                                          "query_operation",
                                                                          "sync",
                                                                          "truncate",
                                                                          "ftruncate",
                                                                          "confirm_sync",
                                                                          "refresh_read_map",
                                                                          "list_blobs",
                                                                          "refill_groups",
                                                                          "close_handle",
                                                                          "get_tail_cut_guard",
                                                                          "acquire_operation_issuer",
                                                                          "create_namespace",
                                                                          "rename_namespace",
                                                                          "soft_delete_namespace",
                                                                          "list_namespaces",
                                                                          "change_lease",
                                                                          "inspect_lease",
                                                                          "change_lease_heads",
                                                                          "namespace_usage",
                                                                          "renew_named_lease",
                                                                          "inspect_lease_heads",
                                                                          "batch_renew_leases",
                                                                          "discard_blob",
                                                                          "create_blob",
                                                                          "lookup_blob",
                                                                          "resolve_create"};
  static_assert(names[kCreate] == "create_blob" &&
                names[static_cast<size_t>(protocol::MetaIoWire::Op::MaintenanceMetrics)].empty());
  static constexpr std::array<std::string_view, OutcomeCount> outcomes{
      "ok", "busy_conflict", "busy", "timeout", "unavailable", "outcome_unknown", "error"};
  out.Family("kytestore_metaserver_rpc_requests");
  for (size_t i = 0; i < operations_.size(); ++i) {
    if (names[i].empty()) continue;
    for (size_t j = 0; j < outcomes.size(); ++j)
      out.Sample(operations_[i].outcomes[j].load(std::memory_order_relaxed),
                 {{"operation", names[i]}, {"outcome", outcomes[j]}});
  }
  out.Family("kytestore_metaserver_rpc_processing_microseconds");
  for (size_t i = 0; i < operations_.size(); ++i)
    if (!names[i].empty())
      out.Sample(operations_[i].elapsed_us.load(std::memory_order_relaxed), {{"operation", names[i]}});
}
}  // namespace kyte::meta
