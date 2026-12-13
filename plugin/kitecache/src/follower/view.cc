#include "follower/view.h"

#include <mutex>
#include <new>

namespace kytestore::kitecache {
PublishedView::PublishedView(const Sdk& sdk, const KiteCacheOptions& options, const std::string& identity,
                             uint32_t bucket, const BucketResources& resources)
    : resources_(resources), files_(sdk, options, identity + "/" + std::to_string(bucket), bucket) {}

Status PublishedView::Open(BlobId head) {
  if (store_.env_) return {KYTESTORE_ALREADY_EXISTS, "secondary already prepared"};
  FileDirectory directory;
  auto s = files_.ReadPublished(head, directory);
  if (s.ok()) s = files_.BindSecondary(store_, directory);
  if (s.ok()) s = store_.OpenSecondary(resources_, directory);
  if (s.ok()) {
    current_ = std::move(directory.current);
    ready_ = true;
  }
  return s;
}

Status PublishedView::CatchUp(BlobId head) {
  // Keep serving the previous head during directory I/O. A different MANIFEST may belong to a
  // new writer or a clean start. Open it in a separate Env so cached file numbers cannot alias.
  FileDirectory directory;
  auto s = files_.ReadPublished(head, directory);
  if (!s.ok()) return s;
  if (directory.current != current_) return {KYTESTORE_CONFLICT};
  std::unique_lock lock(gate_);
  ready_ = false;
  s = files_.BindSecondary(store_, directory);
  if (s.ok()) s = store_.CatchUp(directory);
  ready_ = s.ok();
  return s;
}

Status PublishedView::Read(std::string_view key, std::string* value) const try {
  std::shared_lock lock(gate_, std::try_to_lock);
  if (!lock || !ready_) return {KYTESTORE_BUSY, "secondary publication in progress"};
  return store_.ReadOnly(key, value);
} catch (const std::bad_alloc&) {
  return {KYTESTORE_OUT_OF_MEMORY};
}

Status PublishedView::Get(std::string_view key, std::string& value) const { return Read(key, &value); }

Status PublishedView::Exist(std::string_view key, bool& found) const {
  auto s = Read(key, nullptr);
  if (!s.ok() && s.code != KYTESTORE_NOT_FOUND) return s;
  found = s.ok();
  return {};
}
}  // namespace kytestore::kitecache
