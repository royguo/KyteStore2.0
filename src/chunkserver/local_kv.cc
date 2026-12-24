#include <unistd.h>

#include <algorithm>

#include "chunkserver/local_chunk.h"
#include "common/fault_injection.h"

namespace kyte::v2::local {
MemoryLocalKV::MemoryLocalKV(std::size_t reserve_records, MetadataBudget* budget)
    : owner_(std::this_thread::get_id()),
      budget_(budget ? budget : &local_budget_),
      index_(0, std::hash<uint64_t>{}, std::equal_to<uint64_t>{},
             MetadataAllocator<std::pair<const uint64_t, size_t>>(budget_)),
      records_(MetadataAllocator<KVRecord>(budget_)) {
  index_.max_load_factor(0.75f);
  index_.reserve(std::min(reserve_records, budget_->options().max_records));
}
bool MemoryLocalKV::IsOwner() const noexcept { return std::this_thread::get_id() == owner_; }
MetadataStats MemoryLocalKV::Metadata() const {
  if (!IsOwner()) std::terminate();
  auto s = budget_->Snapshot();
  s.records = committed_;
  s.preparing = preparing_;
  s.states = states_;
  static_cast<DiskSpaceUsage&>(s) = logical_space_.Usage(physical_used_bytes_);
  s.recovery_pending = recovery_pending_;
  s.reclaim_pending = reclaim_pending_;
  s.reclaim_bytes = static_cast<uint64_t>(std::min<unsigned __int128>(reclaim_bytes_, UINT64_MAX));
  return s;
}
void MemoryLocalKV::Adopt(MemoryLocalKV& other) {
  if (!IsOwner() || !other.IsOwner() || budget_ != other.budget_ || preparing_ || other.preparing_) std::terminate();
  inventory_incarnation_ = other.inventory_incarnation_ = 0;
  index_.swap(other.index_);
  records_.swap(other.records_);
  std::swap(free_head_, other.free_head_);
  std::swap(committed_, other.committed_);
  std::swap(recovery_pending_, other.recovery_pending_);
  std::swap(reclaim_pending_, other.reclaim_pending_);
  std::swap(reclaim_bytes_, other.reclaim_bytes_);
  std::swap(logical_space_, other.logical_space_);
  std::swap(states_, other.states_);
  std::swap(snapshot_valid_, other.snapshot_valid_);
}
Result MemoryLocalKV::Get(std::uint64_t id, ChunkState& state) {
  if (!IsOwner()) return {Code::kInvalidArgument, "LocalKV wrong owner thread"};
  const auto it = index_.find(id);
  if (it == index_.end()) return {Code::kNotFound, "chunk not found"};
  const auto& record = records_[it->second];
  if (!record.version) return {Code::kBusy, "chunk creation in progress"};
  state = record.state;
  return {};
}
void MemoryLocalKV::FreeSlot(size_t slot) noexcept {
  auto& record = records_[slot];
  record.version = 0;
  record.id = free_head_;
  free_head_ = slot;
}
Result MemoryLocalKV::PrepareCreate(std::uint64_t id) try {
  if (!IsOwner()) return {Code::kInvalidArgument, "LocalKV wrong owner thread"};
  const auto found = index_.find(id);
  if (found != index_.end()) return {records_[found->second].version ? Code::kAlreadyExists : Code::kBusy, {}};
  if (!budget_->AllowRecords(index_.size() + 1)) return {Code::kMetadataLimitExceeded, {}};
  size_t slot = free_head_;
  if (slot == SIZE_MAX) {
    slot = records_.size();
    records_.emplace_back();
  } else
    free_head_ = records_[slot].id;
  try {
    index_.emplace(id, slot);
    if (!budget_->ReserveRecord()) {
      index_.erase(id);
      FreeSlot(slot);
      return {Code::kMetadataLimitExceeded, {}};
    }
  } catch (...) {
    FreeSlot(slot);
    throw;
  }
  records_[slot].id = id;
  records_[slot].version = 0;
  ++preparing_;
  return {};
} catch (const MetadataBudget::Limit&) {
  return {Code::kMetadataLimitExceeded, {}};
} catch (const std::bad_alloc&) {
  return {Code::kOutOfMemory, {}};
}
void MemoryLocalKV::CancelCreate(std::uint64_t id) noexcept {
  if (!IsOwner()) std::terminate();
  auto found = index_.find(id);
  if (found == index_.end() || records_[found->second].version) return;
  FreeSlot(found->second);
  index_.erase(found);
  budget_->ReturnRecords(1);
  --preparing_;
}
Result MemoryLocalKV::Put(std::uint64_t id, const ChunkState& state) {
  KYTE_FAULT_RETURN("meta.put");
  if (!IsOwner()) return {Code::kInvalidArgument, "LocalKV wrong owner thread"};
  if (!state.status.ValidBound(state.length, state.read_limit) ||
      !state.status.ValidFreezeOperationIdentity(state.freeze, state.target.revision) ||
      !ChunkState::ValidRecheck(state.status, state.recheck_pending))
    return {Code::kInvalidArgument, "invalid chunk state or recovery target"};
  auto found = index_.find(id);
  if (found == index_.end()) {
    auto result = PrepareCreate(id);
    if (!result.ok()) return result;
    found = index_.find(id);
  }
  auto& record = records_[found->second];
  if (record.version == UINT64_MAX) return {Code::kOutOfRange, "LocalKV version exhausted"};
  if (record.version) logical_space_.Remove(record.state);
  logical_space_.Add(state);
  if (record.version && record.state.NeedsLocalRecheck()) --recovery_pending_;
  if (state.NeedsLocalRecheck()) ++recovery_pending_;
  if (record.version && record.state.NeedsReclaim()) {
    --reclaim_pending_;
    reclaim_bytes_ -= record.state.length;
  }
  if (state.NeedsReclaim()) {
    ++reclaim_pending_;
    reclaim_bytes_ += state.length;
  }
  if (!record.version) {
    --preparing_;
    ++committed_;
    ++states_[static_cast<size_t>(state.status.Summary())];
  } else if (record.state.status != state.status) {
    --states_[static_cast<size_t>(record.state.status.Summary())];
    ++states_[static_cast<size_t>(state.status.Summary())];
  }
  record.state = state;
  ++record.version;
  return {};
}
void MemoryLocalKV::ObserveWritableLengths(std::span<KVRecord> records) const noexcept {
  if (!IsOwner()) std::terminate();
  for (auto& record : records) {
    if (record.state.status != ChunkStatus::Writable) continue;
    const auto it = index_.find(record.id);
    if (it == index_.end()) continue;
    const auto& live = records_[it->second];
    if (live.version && live.state.status == ChunkStatus::Writable &&
        live.state.chunk_journal_sn == record.state.chunk_journal_sn)
      record.state.length = live.state.length;
  }
}
std::size_t MemoryLocalKV::SnapshotLimit() const {
  if (!IsOwner()) std::terminate();
  return records_.size();
}
std::optional<uint64_t> MemoryLocalKV::NextRecoveryCandidate(size_t& cursor, size_t limit) const {
  if (!IsOwner() || limit > records_.size()) std::terminate();
  while (cursor < limit) {
    const auto& record = records_[cursor++];
    if (record.version && (record.state.NeedsLocalRecheck() || record.state.NeedsReclaim())) return record.id;
  }
  return std::nullopt;
}
std::optional<KVRecord> MemoryLocalKV::NextScrubCandidate(size_t& cursor, size_t limit, bool broken) const {
  if (!IsOwner() || limit > records_.size()) std::terminate();
  while (cursor < limit) {
    const auto& r = records_[cursor++];
    if (!r.version || r.state.NeedsReclaim()) continue;
    if (broken) {
      if (r.state.ReadyForRepair()) return r;
    } else if (!IsBroken(r.state.status) && !r.state.recheck_pending && !r.state.NeedsWriteRecovery())
      return r;
  }
  return std::nullopt;
}
Result MemoryLocalKV::EraseDeleted(uint64_t id, uint64_t chunk_journal_sn) {
  if (!IsOwner()) return {Code::kInvalidArgument, {}};
  const auto it = index_.find(id);
  if (it == index_.end()) return {Code::kNotFound, {}};
  const auto& record = records_[it->second];
  if (!record.version || record.state.status != ChunkStatus::LogicalDeleted ||
      record.state.chunk_journal_sn != chunk_journal_sn)
    return {Code::kConflict, "tombstone no longer matches delete chunk_journal_sn"};
  --reclaim_pending_;
  reclaim_bytes_ -= record.state.length;
  --committed_;
  --states_[size_t(ChunkStatus::LogicalDeleted)];
  FreeSlot(it->second);
  index_.erase(it);
  budget_->ReturnRecords(1);
  return {};
}
Result MemoryLocalKV::Inventory(const kytestore::protocol::InventoryCursor& from, uint32_t limit,
                                kytestore::protocol::ChunkInventoryPage& out) try {
  using kytestore::protocol::ChunkInventoryPage;
  out = {};
  if (!IsOwner() || !from.Valid() || !limit || limit > ChunkInventoryPage::kMaxSlots)
    return {Code::kInvalidArgument, "invalid inventory request"};
  if (!inventory_incarnation_ &&
      (::getentropy(&inventory_incarnation_, sizeof(inventory_incarnation_)) || !inventory_incarnation_))
    return {Code::kIoError, "cannot initialize directory incarnation"};
  if (from.incarnation && (from.incarnation != inventory_incarnation_ || from.ceiling > records_.size()))
    return {Code::kConflict, "directory changed during inventory"};
  const uint64_t ceiling = from.incarnation ? from.ceiling : records_.size();
  const auto end = from.position + std::min<uint64_t>(limit, ceiling - from.position);
  out.units.reserve(end - from.position);
  for (auto i = from.position; i < end; ++i) {
    const auto& record = records_[i];
    const auto& s = record.state;
    if (record.version && s.status != ChunkStatus::LogicalDeleted)
      out.units.push_back({record.id, s.unique_id, s.replacement ? 0 : s.options.creation_tag, s.options.Flags()});
  }
  out.cursor = {inventory_incarnation_, end, ceiling};
  return {};
} catch (const std::bad_alloc&) {
  out = {};
  return {Code::kOutOfMemory, {}};
}
Result MemoryLocalKV::CopyBatch(std::size_t& cursor, std::size_t limit, std::size_t batch,
                                std::vector<KVRecord>& output) const {
  if (!IsOwner()) return {Code::kInvalidArgument, "LocalKV wrong owner thread"};
  if (cursor > limit || limit > records_.size() || !batch)
    return {Code::kInvalidArgument, "invalid LocalKV snapshot cursor"};
  output.clear();
  const auto count = std::min(batch, limit - cursor);
  try {
    output.reserve(count);
    for (size_t i = 0; i < count; ++i) {
      const auto& record = records_[cursor + i];
      if (record.version) output.push_back(record);  // Pending/cancelled slots never reach disk.
    }
  } catch (const std::bad_alloc&) {
    output.clear();
    return {Code::kOutOfMemory, {}};
  }
  cursor += count;
  return {};
}
}  // namespace kyte::v2::local
