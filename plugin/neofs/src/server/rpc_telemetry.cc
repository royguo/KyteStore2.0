#include <algorithm>
#include <chrono>
#include <cstdio>

#include "monitoring/openmetrics.h"
#include "server/telemetry.h"

namespace neofs {
static constexpr std::string_view names[] = {"unknown",
                                             "lookup",
                                             "list",
                                             "read",
                                             "stats",
                                             "check_directory",
                                             "pread",
                                             "read_ranges",
                                             "mkdir",
                                             "mkdir_striped",
                                             "create",
                                             "write",
                                             "unlink",
                                             "rmdir",
                                             "link",
                                             "rename",
                                             "replace",
                                             "append",
                                             "pwrite",
                                             "truncate",
                                             "open",
                                             "renew",
                                             "close",
                                             "ingest",
                                             "set_times",
                                             "maintain",
                                             "transaction",
                                             "coordinate",
                                             "seek_extent",
                                             "get_writer_lease",
                                             "recover_lease",
                                             "sync_tokens",
                                             "freeze_directory",
                                             "allocate_data",
                                             "inspect_data",
                                             "publish_data",
                                             "release_data",
                                             "symlink",
                                             "readlink",
                                             "allocate_range",
                                             "get_attributes",
                                             "set_attributes",
                                             "get_lock",
                                             "set_lock",
                                             "mknod",
                                             "stat_node",
                                             "directory_activity"};
static_assert(std::size(names) == static_cast<size_t>(kLastOperation) + 1);

// ENOENT and conflicts are ordinary filesystem responses. Keep the existing
// all-error series intact and expose service faults separately for alerting.
static bool Fault(uint32_t code) {
  switch (code) {
    case KYTESTORE_CORRUPTION:
    case KYTESTORE_CRC_FAILED:
    case KYTESTORE_INVALID_PAGE:
    case KYTESTORE_CHUNK_BROKEN:
    case KYTESTORE_IO_ERROR:
    case KYTESTORE_IO_TIMEOUT:
    case KYTESTORE_DEADLINE_EXCEEDED:
    case KYTESTORE_UNAVAILABLE:
    case KYTESTORE_OUTCOME_UNKNOWN:
    case KYTESTORE_INTERNAL:
    case KYTESTORE_NO_SPACE:
    case KYTESTORE_PROTOCOL_ERROR:
    case KYTESTORE_JOURNAL_UNAVAILABLE:
    case KYTESTORE_OUT_OF_MEMORY:
    case KYTESTORE_METADATA_LIMIT_EXCEEDED:
    case KYTESTORE_CLUSTER_MISMATCH:
      return true;
    default:
      return false;
  }
}

void Telemetry::Observe(uint32_t ns, uint64_t nm, uint64_t peer, std::string_view request, std::string_view reply,
                        const Status& result, uint64_t us, uint32_t trace_every) {
  // Only inspect fixed fields. A failed transport can leave an old reply in
  // the caller's buffer. Its bytes must never mask the transport status.
  const auto op = Operation(request);
  auto& c = rpc[op];
  auto status = static_cast<uint32_t>(result.code);
  if (result.ok())
    status = reply.size() >= 8 ? Decoder(reply.substr(4, 4)).U32() : static_cast<uint32_t>(KYTESTORE_PROTOCOL_ERROR);
  constexpr auto relaxed = std::memory_order_relaxed;
  const auto n = c.calls.fetch_add(1, relaxed);
  c.micros.fetch_add(us, relaxed);
  const auto bin = std::lower_bound(kLatencyUs.begin(), kLatencyUs.end(), us) - kLatencyUs.begin();
  c.bins[bin].fetch_add(1, relaxed);
  const bool slow = us >= kSlowUs, fault = Fault(status);
  if (status) c.errors.fetch_add(1, relaxed);
  if (fault) c.faults.fetch_add(1, relaxed);
  if (slow) c.slow.fetch_add(1, relaxed);
  if (!status && op == static_cast<size_t>(Op::StatNode)) stat_nodes.fetch_add(StatNodes(reply), relaxed);
  // The benchmark fences its final RPC sample on all acknowledged pins.
  if (!status && op == static_cast<size_t>(Op::CloseFile))
    closed_tokens.fetch_add(ClosedTokens(reply), std::memory_order_release);
  if (!trace_every || n % trace_every != 0) {
    if (!slow && !fault) return;
    const auto now = std::chrono::steady_clock::now().time_since_epoch();
    if (!(fault ? c.fault_log : c.slow_log).Admit(std::chrono::duration_cast<std::chrono::milliseconds>(now).count()))
      return;
  }
  uint16_t shard = 0;
  const bool addressed = RequestShard(request, UINT16_MAX, shard);
  std::fprintf(stderr,
               "NeoFS nm_rpc stage=handle shard=%d peer=%lu op=%s sample=%lu request_bytes=%zu "
               "response_bytes=%zu elapsed_us=%lu status=%u cause=%d namespace=%u nm=%lu result=%s fault=%d slow=%d\n",
               addressed ? int(shard) : -1, peer, names[op].data(), n + 1, request.size(),
               result.ok() ? reply.size() : 0, us, status, result.cause_code, ns, nm, kytestore_status_label(status),
               fault, slow);
}
// Format without rounding the cumulative sum or relying on the process locale.
static std::string Seconds(uint64_t us) {
  auto fraction = std::to_string(1000000 + us % 1000000);
  while (fraction.size() > 2 && fraction.back() == '0') fraction.pop_back();
  fraction.front() = '.';
  return std::to_string(us / 1000000) + fraction;
}

void Telemetry::ExportRpc(monitoring::OpenMetrics& metrics) const {
  auto ops = [&](std::string name, auto field) {
    metrics.Type(name, true);
    for (size_t i = 0; i < rpc.size(); ++i) {
      metrics.Sample(name + "_total", (rpc[i].*field).load(std::memory_order_relaxed),
                     ",op=\"" + std::string(names[i]) + "\"");
    }
  };
  metrics.Help("nm_stat_nodes", "Rows in successful StatNode RPCs, including per-name errors.");
  metrics.Counter("nm_stat_nodes", stat_nodes.load(std::memory_order_relaxed));
  metrics.Help("nm_closed_tokens", "Successfully closed file tokens, including each successful batch item.");
  metrics.Counter("nm_closed_tokens", closed_tokens.load(std::memory_order_acquire));
  metrics.Help("rpc_requests", "Completed metadata RPCs, including admission errors.");
  ops("rpc_requests", &Telemetry::Counter::calls);
  metrics.Help("rpc_errors", "Unsuccessful metadata RPCs, including normal filesystem errors.");
  ops("rpc_errors", &Telemetry::Counter::errors);
  metrics.Help("rpc_duration_us", "Cumulative handler time in microseconds.");
  ops("rpc_duration_us", &Telemetry::Counter::micros);
  metrics.Help("rpc_slow", "Metadata RPCs taking at least 100 milliseconds.");
  ops("rpc_slow", &Telemetry::Counter::slow);
  metrics.Help("rpc_faults", "Metadata RPCs reporting a service or storage fault.");
  ops("rpc_faults", &Telemetry::Counter::faults);
  metrics.Help("rpc_latency_seconds", "Metadata RPC wall time from shard admission through handler completion.");
  metrics.Histogram("rpc_latency_seconds");
  for (size_t i = 0; i < rpc.size(); ++i) {
    const auto& c = rpc[i];
    const auto labels = ",op=\"" + std::string(names[i]) + "\"";
    uint64_t cumulative = 0;
    for (size_t j = 0; j < c.bins.size(); ++j) {
      cumulative += c.bins[j].load(std::memory_order_relaxed);
      const auto le = j < kLatencyUs.size() ? Seconds(kLatencyUs[j]) : "+Inf";
      metrics.Sample("rpc_latency_seconds_bucket", cumulative, labels + ",le=\"" + le + "\"");
    }
    // Derive count from the same loads so it always equals the +Inf sample.
    metrics.Sample("rpc_latency_seconds_count", cumulative, labels);
    metrics.Sample("rpc_latency_seconds_sum", Seconds(c.micros.load(std::memory_order_relaxed)), labels);
  }
}
}  // namespace neofs
