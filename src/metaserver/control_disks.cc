#include "control_disks.h"

#include "../client/native_control.h"
#include "metaserver/service.h"

namespace kyte::meta {
Status ControlDisks::Dial(const Call& call, const ReplicaSlot& slot, const v2::local::IoDeadline& limit, Entry& entry) {
  coordinator::ChunkServerEndpoint endpoint;
  // Coordinator uses a blocking transport. Dial on a native worker so unrelated warm disks keep issuing RPCs.
  // Include any wait for that worker in the original attempt deadline.
  entry.dependency = true;
  auto found = kytestore::client::NativeControl::Call([&]() -> Status {
    if (limit.Expired()) return {KYTESTORE_DEADLINE_EXCEEDED, "discovery deadline before Coordinator lookup"};
    auto r = coordinators_.Resolve(slot.target.node_id, slot.target.disk_id, endpoint, limit.Remaining());
    if (!r.ok()) {
      entry.dependency = r.control_hint.scope != control::FailureScope::Request || r.transport_failure ||
                         (r.code != coordinator::Code::kUnavailable && r.code != coordinator::Code::kNotFound);
      return {static_cast<kytestore_status_t>(r.code), std::move(r.message)};
    }
    try {
      std::call_once(init_, [&] {
        kytestore_io_pool* pool = nullptr;
        auto code = kytestore_io_pool_create(kNetworkThreads, depth_, &pool);
        if (code) throw Status{code, "MS physical client runtime unavailable"};
        pool_.reset(pool);
      });
    } catch (const Status& failure) {
      return failure;
    }
    return {};
  });
  if (!found.ok()) return found;
  entry.dependency = false;
  if (limit.Expired()) return {KYTESTORE_DEADLINE_EXCEEDED, "physical connection deadline"};
  entry.resolver = {seeds_.c_str(), call.cluster_id};
  kytestore::ChunkSdkOptions options;
  options.host = std::move(endpoint.ip);
  options.port = endpoint.port;
  options.rdma_port = endpoint.rdma_port;
  options.target = slot.target;
  options.max_connections = std::min(depth_, ServiceOptions::kPhysicalPerDisk);
  // PhysicalAttempt sets a fresh absolute deadline for every caller, including the first dial.
  options.timeout_us = options.kMaxTimeoutUs;
  options.resolve_target = kytestore_client_resolve_disk;
  options.resolve_context = &entry.resolver;
  return entry.client.OpenBound(options, pool_.get());
}
Status ControlDisks::Get(const Call& call, const ReplicaSlot& slot, const v2::local::IoDeadline& limit,
                         std::shared_ptr<kytestore::ChunkSdk>& out) {
  out.reset();
  if (limit.Expired()) return {KYTESTORE_DEADLINE_EXCEEDED, "physical connection deadline"};
  const auto key = std::pair{slot.target.node_id, slot.target.disk_id};
  std::shared_ptr<Entry> entry, retired;
  std::unique_lock lock(mutex_);
  auto it = entries_.find(key);
  if (it != entries_.end()) {
    entry = it->second;
    hits_.fetch_add(1, std::memory_order_relaxed);
    if (!entry->ready.wait_for(lock, std::chrono::microseconds(limit.Remaining()), [&] { return !entry->opening; })) {
      if (call.reply_hint) call.reply_hint->scope = control::FailureScope::Dependency;
      return {KYTESTORE_DEADLINE_EXCEEDED, "waiting for physical connection"};
    }
  } else {
    if (entries_.size() >= cache_capacity_) {
      auto oldest = entries_.end();
      for (auto i = entries_.begin(); i != entries_.end(); ++i)
        if (!i->second->opening && i->second.use_count() == 1 &&
            (oldest == entries_.end() || i->second->used < oldest->second->used))
          oldest = i;
      if (oldest == entries_.end()) {
        if (call.reply_hint) call.reply_hint->scope = control::FailureScope::Dependency;
        return {KYTESTORE_BUSY, "all physical connections are active"};
      }
      retired = std::move(oldest->second);
      entries_.erase(oldest);
      evictions_.fetch_add(1, std::memory_order_relaxed);
    }
    entry = std::make_shared<Entry>();
    entries_.emplace(key, entry);
    lock.unlock();
    retired.reset();
    dials_.fetch_add(1, std::memory_order_relaxed);
    Status s;
    try {
      s = Dial(call, slot, limit, *entry);
    } catch (const std::bad_alloc&) {
      s.code = KYTESTORE_OUT_OF_MEMORY;
    } catch (...) {
      s.code = KYTESTORE_INTERNAL;
    }
    lock.lock();
    entry->status = std::move(s);
    entry->opening = false;
    if (!entry->status.ok()) entries_.erase(key);
    entry->ready.notify_all();
  }
  entry->used = ++clock_;
  if (entry->dependency && call.reply_hint) call.reply_hint->scope = control::FailureScope::Dependency;
  if (entry->status.ok()) out = std::shared_ptr<kytestore::ChunkSdk>(entry, &entry->client);
  return entry->status;
}
void ControlDisks::Metrics(protocol::OpenMetricsCounters& out) const {
  out.Family("kytestore_metaserver_physical_connections");
  out.Sample(hits_.load(), {{"event", "reuse"}});
  out.Sample(dials_.load(), {{"event", "dial"}});
  out.Sample(evictions_.load(), {{"event", "evict"}});
  std::lock_guard lock(mutex_);
  out.Gauge("kytestore_metaserver_cached_disks", entries_.size());
  out.Gauge("kytestore_metaserver_physical_cached_disk_limit", cache_capacity_);
}
}  // namespace kyte::meta
