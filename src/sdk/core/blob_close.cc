#include "blob_io.h"
#ifdef KYTE_BLOB_DATA_CLIENT
#include <algorithm>
#include <tuple>

#include "common/log.h"
#include "metaserver/blob_validation.h"

namespace kytestore::blob {
void BlobIo::DispatchSeals(std::vector<kyte::meta::GroupSealNotice> notices, BlobDirectory::Lease charge,
                           uint64_t retained_end) noexcept {
  if (notices.empty()) return;
  // Close has committed. Transfer ownership of the writer's original, UID-bound routes to a best-effort job.
  // Lost notifications and SDK shutdown are covered by the independent persistent MS work.
  try {
    kyte::meta::SealedChunk tail;
    if (progress_.tail) {
      tail.plan = std::move(plan_);
      tail.seal_length = progress_.tail->confirmed_length;
      tail.uaw = std::move(progress_.tail->uaw);
    }
    const auto slots =
        kyte::meta::BlobValidation::Slots(view_.state.replica_type, view_.state.ec, view_.state.replica_count);
    BlobExecutor::Requests().Post(
        runtime_, [runtime = runtime_, id = id_, slots, retained_end, notices = std::move(notices),
                   history = std::move(private_history_), tail = std::move(tail),
                   tail_charge = std::move(writer_charge_), charge = std::move(charge)](bool started) mutable {
          if (!started) return;
          try {
            BlobDeadline deadline(BlobDeadline::Deadline(runtime->directory.TimeoutUs()), 0);
            struct Delivery {
              const kyte::meta::ReplicaSlot* slot;  // Borrows the writer's retained map for this job.
              protocol::DiskSeal decision;          // Exact MS decision for this physical incarnation.
            };
            // One Blob has one layout. Reserve once before expanding Groups into physical slots.
            const size_t total = notices.size() * slots;
            if (!slots || !charge.TryGrow(total * (sizeof(Delivery) + sizeof(size_t)) + sizeof(size_t))) return;
            std::vector<Delivery> items;
            items.reserve(total);
            size_t pos = 0;
            for (const auto& notice : notices) {
              // MS returns Groups in Blob order and can omit Groups requiring recovery-specific work.
              while (pos < history.size() && history[pos].group.plan.key.chunk_id != notice.group_id) ++pos;
              const auto& group = pos < history.size() ? history[pos++].group : tail;
              if (group.plan.key.chunk_id != notice.group_id || !notice.first_task || !notice.revision || !notice.time)
                return;
              if (group.plan.blob_start >= retained_end) continue;
              if (group.plan.replicas.size() != slots) return;
              for (const auto& slot : group.plan.replicas) {
                items.push_back({&slot,
                                 {notice.first_task + slot.slot, slot.unit_chunk_id, slot.unique_id, notice.revision,
                                  notice.time, kyte::meta::BlobValidation::SealedUnitEnd(group, slot.slot)}});
              }
            }
            std::sort(items.begin(), items.end(), [](const auto& a, const auto& b) {
              return std::tie(a.slot->target.disk_id, a.slot->target.node_id, a.decision.chunk) <
                     std::tie(b.slot->target.disk_id, b.slot->target.node_id, b.decision.chunk);
            });
            std::vector<size_t> starts;
            starts.reserve(total + 1);
            for (size_t i = 0; i < items.size(); ++i)
              if (!i || items[i].slot->target != items[i - 1].slot->target) starts.push_back(i);
            starts.push_back(items.size());
            // Reuse a bounded number of fibers even if a large Blob spans thousands of target disks.
            std::atomic<size_t> next{0};
            const auto disks = starts.size() - 1;
            BlobExecutor::Parallel(runtime, std::min(disks, BlobExecutor::kMaxParallelUnits), [&](size_t) -> Status {
              std::array<protocol::DiskSeal, protocol::kDiskSealBatch> batch;
              for (size_t n;
                   (n = next.fetch_add(1, std::memory_order_relaxed)) < disks && !BlobDeadline::Current().Expired();) {
                const auto& slot = *items[starts[n]].slot;
                for (size_t i = starts[n]; i < starts[n + 1];) {
                  const auto count = std::min(batch.size(), starts[n + 1] - i);
                  for (size_t j = 0; j < count; ++j) batch[j] = items[i + j].decision;
                  auto s = runtime->disks.NotifySeals(id, slot.target, slot.endpoint, std::span(batch).first(count));
                  if (!s.ok()) {
                    if (s.code != KYTESTORE_BUSY)
                      LOG_EVERY_N_SECONDS(WARNING, 30,
                                          (logging::Fields{slot.unique_id, slot.target.node_id, slot.target.disk_id}),
                                          "close_seal_deferred blob=%llu code=%s", (unsigned long long)id.low,
                                          kytestore_status_label(s.code));
                    break;
                  }
                  i += count;
                }
              }
              return {};
            });
          } catch (...) {
            LOG_EVERY_N_SECONDS(WARNING, 30, "close_seal_deferred blob=%llu", (unsigned long long)id.low);
          }
        });
  } catch (...) {
    // The caller already owns a committed Close result.
  }
}
}  // namespace kytestore::blob
#endif
