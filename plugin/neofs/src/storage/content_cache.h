#pragma once

#include "components/segmented_cache.h"
#include "index/page.h"

namespace neofs {
// The immutable extent identity survives renames but changes on an overwrite.
// A caller owns its copy even after a later fill recycles the backing allocation.
class ContentCache {
 public:
  // Valid only until the next cache operation. Copy the requested slice immediately.
  bool Contains(const Payload& ref) const { return entries_.Peek(ref) != nullptr; }
  const std::string* Find(const Payload& ref) { return entries_.Get(ref); }
  bool Get(const Payload& ref, std::string& out) {
    auto p = Find(ref);
    if (!p) return false;
    out = *p;
    return true;
  }
  bool Forget(const Payload& ref) {
    if (!entries_.Peek(ref)) return false;
    entries_.Erase(ref);
    return true;
  }
  void Put(const Payload& ref, std::string_view data, uint64_t budget) {
    Trim(budget);
    if (!ref.length || ref.length != data.size() || ref.length > budget || entries_.Peek(ref)) return;
    if (entries_.Recycle(ref, [&](std::string& bytes) {
          if (bytes.size() != data.size()) return false;
          std::copy(data.begin(), data.end(), bytes.begin());
          return true;
        }))
      return;
    entries_.Put(ref, std::string(data));
  }
  void Trim(uint64_t budget) { entries_.Resize(budget); }
  uint64_t Bytes() const { return entries_.Bytes(); }

 private:
  struct Cost {
    size_t operator()(const Payload&, const std::string& bytes) const { return components::StringBytes(bytes); }
  };
  components::SegmentedCache<Payload, std::string, Cost, false> entries_{0};  // Spare cache bytes only.
};
}  // namespace neofs
