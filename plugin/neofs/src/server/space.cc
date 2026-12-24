#include "components/peer_call.h"
#include "gc/report.h"
#include "server/shard_manager.h"

namespace neofs {
using namespace std::chrono_literals;

void ShardManager::ScheduleReport() {
  uint64_t target = 0;
  // Keep local diagnostics fresh even when no aggregator can be reached.
  // A newly visible owner triggers an immediate report on the next pass.
  if (!routes_.Owner(0, target).ok()) target = 0;
  const auto now = Clock::now();
  if (retry_report_.exchange(false)) next_report_ = std::min(next_report_, now + 1s);
  if (target == target_ && now < next_report_) return;
  if (!reporter_->Post([this, target] { ReportSpace(target); })) return;
  if (target != target_) {
    std::fprintf(stderr, "NeoFS space_route namespace=%u peer=%lu previous=%lu current=%lu\n",
                 config_.options.namespace_id, info_.sdk_id, target_, target);
    target_ = target;
  }
  next_report_ = now + std::chrono::milliseconds(node_.space_report_ms);
}

void ShardManager::ReportSpace(uint64_t target) {
  const auto start = ShardLeases::Now();
  const auto seq = ++sequence_;
  std::vector<space::Sample> batch;
  auto flush = [&] {
    if (batch.empty()) return;
    std::string response;
    const auto frame = space::Report(batch);
    auto s = target == info_.sdk_id ? ReceiveSpace(target, frame, response)
                                    : components::PeerCall(peer_, target, frame, response);
    if (!s.ok() || response != "ok") {
      ++telemetry_.send_failures;
      retry_report_ = true;
    }
    if (!s.ok() || response != "ok" || node_.trace_every) {
      std::fprintf(stderr,
                   "NeoFS space_report namespace=%u peer=%lu target=%lu sequence=%lu shards=%zu "
                   "elapsed_ms=%ld status=%d accepted=%d\n",
                   config_.options.namespace_id, info_.sdk_id, target, seq, batch.size(), ShardLeases::Now() - start,
                   s.code, response == "ok");
    }
    batch.clear();
  };
  for (size_t id = 0; id < shards_.size(); ++id) {
    auto local = Lookup(id);
    if (!local || !local->service.Healthy()) continue;
    Stats stats;
    auto s = local->service.Snapshot(stats);
    if (!s.ok()) {
      ++telemetry_.snapshot_errors;
      retry_report_ = true;
      std::fprintf(stderr, "NeoFS space_snapshot namespace=%u shard=%zu status=%d\n", config_.options.namespace_id, id,
                   s.code);
      continue;
    }
    {
      std::lock_guard lock(local->sample_mutex);
      local->snapshot = stats;
      local->sampled = ShardLeases::Now();
      if (!stats.ObsoleteDataBytes() && !stats.data_gc_pending_bytes) {
        local->backlog_since = 0;
      } else if (!local->backlog_since) {
        local->backlog_since = local->sampled;
      }
    }
    if (Clock::now() >= local->report) {
      std::fprintf(stderr, "%s\n", gc::Report(config_.options.namespace_id, id, stats).c_str());
      local->report = Clock::now() + 1min;
    }
    if (!target) continue;
    batch.push_back(space::Sample::From(id, local->backend.Fence(), seq, stats));
    local.reset();  // Do not pin a retiring shard across a peer call.
    if (batch.size() == space::kBatch) flush();
  }
  flush();
  if (auto zero = Lookup(0); zero && target == info_.sdk_id && zero->service.Healthy()) {
    auto u = zero->registry->Snapshot(ShardLeases::Now());
    std::fprintf(stderr,
                 "NeoFS space namespace=%u peer=%lu reported=%u total=%u stale=%u oldest_ms=%lu files=%lu "
                 "directories=%lu user_bytes=%lu capacity_bytes=%lu meta_bytes=%lu data_bytes=%lu physical_bytes=%lu "
                 "gc_backlog_bytes=%lu complete=%d over_capacity=%d\n",
                 config_.options.namespace_id, info_.sdk_id, u.reported_shards, u.total_shards, u.stale_shards,
                 u.oldest_report_ms, u.file_count, u.directory_count, u.user_bytes, u.capacity_bytes, u.meta_bytes,
                 u.data_bytes, space::Physical(u), space::Backlog(u), u.Complete(), space::OverCapacity(u));
  }
}

Status ShardManager::ReceiveSpace(uint64_t sender, std::string_view frame, std::string& response) {
  auto zero = Lookup(0);
  uint64_t owner = 0, serving = 0;
  if (!zero || !zero->service.Healthy() || !routes_.Owner(0, owner, &serving).ok() || owner != info_.sdk_id ||
      serving != zero->backend.Fence())
    return Error(KYTESTORE_UNAVAILABLE);
  if (frame.starts_with(space::kQuery)) {
    Decoder d(frame.substr(space::kQuery.size()));
    const auto sequence = d.U64();
    if (!sequence || !d.Done()) return Error(KYTESTORE_PROTOCOL_ERROR);
    const auto count = telemetry_.queries++;
    auto u = zero->registry->Snapshot(ShardLeases::Now());
    response = space::Answer(u);
    if (node_.trace_every && count % node_.trace_every == 0)
      std::fprintf(stderr,
                   "NeoFS nm_space namespace=%u peer=%lu nm=%lu sequence=%lu fence=%lu reported=%u total=%u stale=%u\n",
                   config_.options.namespace_id, sender, info_.sdk_id, sequence, zero->backend.Fence(),
                   u.reported_shards, u.total_shards, u.stale_shards);
    return {};
  }
  std::vector<space::Sample> samples;
  if (!space::ReadReport(frame, config_.options.shard_count, samples)) return Error(KYTESTORE_PROTOCOL_ERROR);
  // SDK readers cannot populate the table. Validate the whole batch using
  // cached topology before accepting any counters, including local reports.
  for (const auto& row : samples) {
    uint64_t epoch = 0;
    if (!routes_.Owner(row.shard, owner, &epoch).ok() || owner != sender || epoch != row.fence) {
      ++telemetry_.rejected;
      return Error(KYTESTORE_CONFLICT);
    }
  }
  const auto accepted = zero->registry->Update(samples, ShardLeases::Now());
  telemetry_.accepted += accepted;
  telemetry_.ignored += samples.size() - accepted;
  response = "ok";
  return {};
}
}  // namespace neofs
