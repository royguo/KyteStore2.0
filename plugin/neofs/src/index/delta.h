#pragma once

#include "codec.h"
#include "index/page_view.h"

namespace neofs {
// A delta names one range and replaces or removes only its changed entries. Only a foreground
// commit can contain deltas. Rotation materializes every remaining delta into an ordinary page.
class DeltaPlan {
 public:
  // The after image must outlive the plan. Its rows stay in place while pending file
  // bytes turn into immutable extents. Only that substitution is allowed before Encode.
  DeltaPlan(const CompactPage& before, const Page& after);
  size_t Bytes(const PageKey& key) const;
  void AppendTo(Encoder& e, const PageKey& key) const;
  std::string Encode(const PageKey& key) const;

 private:
  struct Edit {
    std::string name;                         // Own deleted names independently of the cache entry.
    const Record* record;                     // Both pointers null means deletion.
    const ExtentLeaf::Row* extent = nullptr;  // Borrowed final embedded value, never a pending payload.
  };
  std::vector<Edit> edits_;  // Changed positions in original cursor order.
};
bool DeltaKey(Decoder& d, PageKey& key);
bool ApplyDelta(Decoder& d, const PageKey& key, Page& page, SegmentId segment, uint64_t offset);
}  // namespace neofs
