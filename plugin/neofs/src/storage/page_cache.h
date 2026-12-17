#pragma once

#include "components/segmented_cache.h"
#include "index/page_view.h"

namespace neofs {
enum class PageAccess { Demand, Scan };

struct PageCost {
  size_t operator()(const PageKey& key, const CompactPage& page) const {
    return components::StringBytes(key.low.name) + page.StorageBytes();
  }
};
using PageCache = components::SegmentedCache<PageKey, CompactPage, PageCost>;
}  // namespace neofs
