#include "storage/segment.h"

#include "storage/read_retry.h"

namespace neofs {
Status Segment::Read(uint64_t offset, size_t length, std::string& bytes) {
  Extent extent{offset, length, &bytes};
  return Gather({&extent, 1});
}
Status Segment::GatherOnce(std::span<Extent> extents) {
  for (auto& part : extents) {
    auto s = ReadOnce(part.offset, part.length, *part.out);
    if (!s.ok()) return s;
  }
  return {};
}
Status Segment::Gather(std::span<Extent> extents) {
  if (extents.empty()) return {};
  for (auto& e : extents)
    if (!e.out || e.offset > Size() || e.length > Size() - e.offset) return Corrupt();
  // Pinned extents never change, including during recovery. A missing backing Blob is a storage error.
  return RetryImmutableRead([&]() -> Status {
    auto& first = extents.front();
    auto s = extents.size() == 1 ? ReadOnce(first.offset, first.length, *first.out) : GatherOnce(extents);
    if (s.ok()) {
      for (const auto& e : extents)
        if (e.out->size() != e.length) return Corrupt();
      return {};
    }
    if (s.code == KYTESTORE_NOT_FOUND || s.code == KYTESTORE_READ_PAST_END)
      return {KYTESTORE_CORRUPTION, "missing segment extent", s.code};
    return s;
  });
}
}  // namespace neofs
