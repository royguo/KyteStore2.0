#include <algorithm>

#include "index/delta.h"
#include "journal.h"

namespace neofs::test {
Status RawJournal::Commit(uint32_t mutations, WriteGroup* data) {
  if (dirty_.empty()) return data ? data->Wait() : Status{};
  Stripe stripe(config_, next_, *segment_, inodes);
  // Compute the redo size before assigning payload offsets. The full unmodified pending strings
  // must still be available if the group needs to rotate instead of appending to the current head.
  std::map<PageKey, DeltaPlan> patches;  // Borrow only the changed records through extent assignment.
  Pins proposed(&pin_meter_);            // Move to deltas_ only after the durability barrier.
  std::vector<Record*> pending;
  // Count the physical allocations of both the index and the image. Leave
  // half the budget evictable even for an update-only workload. Keep the old
  // count limit for tiny pins, independent of the on-disk recovery bound.
  const auto budget = config_.deltas && config_.cache_pages >= 2 ? CacheBytes() / 2 : 0;
  const auto max_pins = std::min<size_t>(MaxDeltas(), CacheBytes() / 4 / 512);
  auto pins = deltas_.size();
  auto charged = delta_charge_;
  size_t encoded = 0, planned = stripe.Size();
  for (auto& [key, page] : dirty_) {
    auto base = Resident(key);
    if (auto pin = deltas_.find(key); pin != deltas_.end()) {
      --pins;
      charged -= pin->second.charge;
    }
    const auto size = PageBytes(key, page);
    planned += CollectContents(nullptr, page, pending);
    if (base && !page.empty() && pins < max_pins && charged + 512 <= budget) {
      DeltaPlan patch(*base, page);
      const auto bytes = patch.Bytes(key);
      if (bytes < size) {
        auto initial = pin_meter_.Bytes();
        auto it = proposed.emplace(key, Pinned{CompactPage::Reserve(page), 0, size, PayloadBytes(page)}).first;
        auto& pin = it->second;
        pin.charge = std::max<size_t>(512, pin_meter_.Bytes() - initial + PageCost{}(it->first, pin.image));
        if (charged + pin.charge <= budget) {
          ++pins;
          charged += pin.charge;
          encoded += bytes + kItemHeader;
          patches.emplace(key, std::move(patch));
          continue;
        }
        proposed.erase(it);
      }
    }
    planned += size + kItemHeader;
  }
  planned += encoded;
  Status s;
  const bool rotated =
      planned > kStripeBytes || planned + segment_->Size() > config_.capacity || (!keep_contents_ && ShouldRotate());
  if (rotated) {
    patches.clear();
    proposed.clear();
    Materialize();
  } else {
    stripe.Reserve(planned);
    s = WriteContents(stripe, pending);
    if (!s.ok()) return s;
    for (const auto& [key, page] : dirty_) {
      if (auto patch = patches.find(key); patch != patches.end()) {
        auto& image = proposed.at(key).image;
        const auto reserved = image.StorageBytes();
        image.Fill(page);
        if (reserved != image.StorageBytes()) return Error(KYTESTORE_INTERNAL);
        stripe.Delta(key, patch->second);
        continue;
      }
      auto loc = stripe.Add(key, page);
      if (!page.empty()) index_.at(key) = std::move(loc);
    }
    if (stripe.Size() != planned) return Error(KYTESTORE_INTERNAL);
  }
  // A crashed writer can leave a recoverable Meta Blob append even without a Sync reply. Only private
  // CPU work may overlap Data Blob publication. Check this once, before either path writes any metadata.
  if (data) {
    s = data->Wait();
    if (!s.ok()) return s;
  }
  if (rotated) {
    auto start = Micros();
    s = Replace(false);
    stats_.cleaning_us += Micros() - start;
  } else {
    auto start = Micros();
    s = stripe.Flush(*segment_, Frame::Commit);
    stats_.append_us += Micros() - start;
    if (s.ok()) {
      ++stats_.appends;
      start = Micros();
      s = segment_->Sync();
      stats_.sync_us += Micros() - start;
      if (s.ok()) {
        ++stats_.syncs;
        stats_.appended_bytes += stripe.Size();
        stats_.delta_records += patches.size();
        stats_.delta_bytes += encoded;
        stats_.storage_bytes += stripe.Size();
        // Two appends may share the last physical page of the active Blob.
        stats_.meta_physical_bytes += PhysicalBytes(segment_->Size()) - PhysicalBytes(stats_.tail_bytes);
      }
    }
  }
  // An unconfirmed group poisons this journal. A new directory must replay before service resumes.
  if (s.ok()) {
    // A successful foreground append still owns the serialized bytes here. Populate the read cache
    // only after Sync and before moving dirty pages, while pointers into the plan are valid.
    if (!rotated) {
      for (auto* record : pending) {
        const auto& ref = std::get<Payload>(record->data);
        CacheContent(ref, stripe.Contents(ref));
      }
    }
    for (auto& [key, page] : dirty_) {
      cache_.Erase(key);
      deltas_.erase(key);
    }
    deltas_.merge(proposed);
    // Pinned and ordinary pages share the configured byte budget. A small descriptor page may
    // grow on an overwrite, so make room before admitting more pages or cached file contents.
    if (!rotated) delta_charge_ = charged;
    cache_.Resize(CacheBytes() - delta_charge_);
    contents_.Trim(SpareBytes());
    for (auto& [key, page] : dirty_)
      if (!patches.contains(key)) Remember(key, page);
    stats_.delta_pages = deltas_.size();
    keep_contents_ = false;
    dirty_.clear();
    dirty_bytes_ = 0;
    stats_.mutations += mutations;
    stats_.tail_bytes = segment_->Size();
  }
  return s;
}
}  // namespace neofs::test
