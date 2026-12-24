#pragma once
#include "../../../common/neofs_inspection.h"
#include "index/extent.h"
#include "storage/journal.h"

namespace neofs::inspection {
// Only the owning shard can fill this page. Do not retain views of index
// rows or inline bytes beyond the FIFO job, even for a single inode.
struct Item {
  Inode id;
  uint64_t size = 0, created = 0, modified = 0;
  uint32_t links = 0, inline_bytes = 0;
  uint16_t first_shard = 0, width = 0;  // Directory placement only.
};
struct Page {
  explicit Page(const Query& query) : q(query) {}
  Query q;
  PublishedPrefix head{};
  uint64_t files = 0, directories = 0, user_bytes = 0, meta_bytes = 0, data_bytes = 0;
  std::vector<Item> items;
  std::vector<FileExtent> extents;
  uint64_t next = 0;
};
}  // namespace neofs::inspection
