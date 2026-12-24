#include <cinttypes>

#include "common/log.h"
#include "common/system_util.h"
#include "metaserver/store.h"

namespace kyte::meta {
std::vector<StoreKey> Transaction::Keys(const StoreKey& first, const StoreKey& last, size_t limit, bool reverse) const {
  std::vector<StoreKey> keys;
  for (auto& [key, value] : Range(first, last, limit, reverse)) keys.push_back(std::move(key));
  return keys;
}
void Transaction::Erase(const StoreKey& key, const RemovalIdentity& subject) {
  if (RemoveRow(key)) RecordErase(key, subject);
}
void Transaction::LogicalRemoval(uint64_t blob) { removals_.Add({Table::Blob, blob}, {blob}, true); }
void Transaction::DiscardWrites() {
  RollbackWrites();
  removals_ = {};
}

void MetadataRemovalLog::Add(const StoreKey& key, const RemovalIdentity& identity, bool tombstone) noexcept {
  if (!kytestore::logging::Enabled(kytestore::logging::Level::INFO)) return;
  try {
    entries_.push_back({key, identity, tombstone});
  } catch (const std::bad_alloc&) {
    ++dropped_;
    return;
  }
  auto& subject = entries_.back().subject;
  switch (key.table) {
    case Table::Blob:
    case Table::Alias:
    case Table::Mapping:
      subject.blob = key.owner;
      break;
    case Table::Detached:
      subject.group = key.index;
      [[fallthrough]];
    case Table::Reclaim:
    case Table::RemovalLease:
    case Table::GcMember:
      subject.blob = key.owner;
      break;
    case Table::OwnerBlob:
      subject.blob = key.index;
      break;
    case Table::TrimProgress:
    case Table::PendingTrim:
    case Table::Group:
      subject.group = key.owner;
      break;
    case Table::Work:
      subject.task = key.owner;
      break;
    case Table::Ready:
      subject.task = key.index;
      break;
    default:
      break;
  }
}

void MetadataRemovalLog::Write(const Call& call, bool collection) const noexcept {
  if (dropped_)
    LOG(WARNING, "event=metadata_removal_log_dropped cluster_id=%" PRIu64 " count=%zu", call.cluster_id, dropped_);
  if (entries_.empty() || !kytestore::logging::Enabled(kytestore::logging::Level::INFO)) return;
  static constexpr std::array names{"sequence",      "session",      "blob",          "name",         "alias",
                                    "owner_blob",    "group",        "mapping",       "physical",     "operation",
                                    "work",          "ready",        "disk",          "reclaim",      "session_expiry",
                                    "removal_lease", "gc_due",       "gc_member",     "gc_state",     "detached",
                                    "inventory",     "creation_key", "offline_scan",  "namespace",    "namespace_name",
                                    "named_lease",   "lease_head",   "lease_renewal", "pending_trim", "trim_progress"};
  static_assert(names.size() == size_t(Table::Last) + 1);
  // Hex preserves arbitrary key bytes. Bound each fragment so the common logger can fit even a maximum-length name.
  constexpr char hex[] = "0123456789abcdef";
  constexpr size_t fragment = 512;
  static std::atomic<uint64_t> next_fragmented_key{1};
  const auto now = kytestore::SystemUtil::UnixMicros();
  for (const auto& [key, subject, tombstone] : entries_) {
    const bool index = key.table == Table::Ready || key.table == Table::SessionExpiry || key.table == Table::GcDue;
    const char* reason = collection ? "collection" : index ? "index_update" : "lifecycle";
    const auto parts = std::max<size_t>(1, (key.name.size() + fragment - 1) / fragment);
    // Distinguish interleaved fragments for different names with identical numeric keys in this MS process.
    const auto key_id = parts > 1 ? next_fragmented_key.fetch_add(1, std::memory_order_relaxed) : 0;
    for (size_t i = 0; i < parts; ++i) {
      const auto bytes = std::string_view(key.name).substr(i * fragment, fragment);
      char suffix[2 * fragment + 1];
      auto* pos = suffix;
      for (unsigned char byte : bytes) {
        *pos++ = hex[byte >> 4];
        *pos++ = hex[byte & 15];
      }
      *pos = 0;
      const kytestore::logging::Fields fields{subject.uid, subject.target.node_id, subject.target.disk_id};
      LOG(INFO, fields,
          "event=%s cluster_id=%" PRIu64 " time_us=%" PRIu64 " trace_id=%" PRIu64 " family=%s owner=%" PRIu64
          " index=%" PRIu64 " reason=%s blob_id=%" PRIu64 " group_id=%" PRIu64 " task_id=%" PRIu64 " revision=%" PRIu64
          " key_id=%" PRIu64 " key_part=%zu/%zu suffix_hex=%s",
          tombstone ? "blob_logically_deleted" : "metadata_removed", call.cluster_id, now, call.trace_id,
          names[size_t(key.table)], key.owner, key.index, reason, subject.blob, subject.group, subject.task,
          subject.revision, key_id, i + 1, parts, suffix);
    }
  }
}
}  // namespace kyte::meta
