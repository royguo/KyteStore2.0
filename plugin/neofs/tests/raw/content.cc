#include "journal.h"
namespace neofs::test {
// With no victim chosen yet, a staged update only needs its new contents and page image.
// After segment selection add precisely the existing extents that must be relocated.
size_t RawJournal::CheckpointBytes(const PageKey& key, const Page& page, const std::set<SegmentId>* keep) {
  size_t bytes = kItemHeader + PageBytes(key, page);
  if (page.Edits()) return bytes;
  for (const auto& [pos, record] : page) {
    if (!record.External()) continue;
    const auto* ref = std::get_if<Payload>(&record.data);
    if (!ref || (keep && !keep->contains(ref->segment))) bytes += kItemHeader + record.Size();
  }
  return bytes;
}

// A foreground write preserves every immutable extent. A checkpoint moves only contents whose
// source will be retired. Keeping the descriptor never requires reading the file bytes.
size_t RawJournal::CollectContents(const std::set<SegmentId>* keep, Page& page, std::vector<Record*>& pending) {
  if (page.Edits()) return 0;
  size_t bytes = 0;
  for (auto& [pos, r] : page) {
    if (!r.External()) continue;
    if (auto ref = std::get_if<Payload>(&r.data); ref && (!keep || keep->contains(ref->segment))) continue;
    pending.push_back(&r);
    bytes += kItemHeader + r.Size();
  }
  return bytes;
}
Status RawJournal::WriteContents(Stripe& stripe, std::vector<Record*>& pending) {
  if (pending.empty()) return {};
  // Batch creates allocate consecutive inodes. Keep their contents contiguous even across hash splits.
  std::sort(pending.begin(), pending.end(), [](auto a, auto b) { return a->inode < b->inode; });
  std::vector<ContentRead> old;
  for (auto* r : pending) {
    if (auto ref = std::get_if<Payload>(&r->data)) {
      if (keep_contents_) return Error(KYTESTORE_INTERNAL);
      auto source = *ref;
      old.push_back({source, &r->data.emplace<std::string>()});
    }
  }
  auto s = ReadContents(old, false);
  if (!s.ok()) return s;
  for (auto* r : pending) r->data = stripe.AddPayload(std::get<std::string>(r->data));
  return {};
}
}  // namespace neofs::test
