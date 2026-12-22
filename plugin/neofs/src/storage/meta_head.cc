#include "storage/blob.h"

namespace neofs {
Status BlobBackend::Previous(std::unique_ptr<Segment>& out) {
  if (!head_.low) return {};
  return Open({head_.high, head_.low}, out);
}
Status BlobBackend::Create(std::unique_ptr<Segment>& out) { return Allocate(false, out); }
Status BlobBackend::PublishHead(Segment& segment, const std::set<SegmentId>& retained) {
  return CommitHead(segment, retained);
}
}  // namespace neofs
