#include "follower/view.h"

#include <new>

#include "bucket/files.h"

namespace kytestore::kitecache {
PublishedView::PublishedView(const Sdk& sdk, const KiteCacheOptions& options, const std::string& identity,
                             uint32_t bucket, const BucketResources& resources)
    : sdk_(sdk),
      options_(options),
      identity_(identity + "/" + std::to_string(bucket)),
      bucket_(bucket),
      resources_(resources) {}

Status PublishedView::Open(BlobId head) {
  if (store_.env_) return {KYTESTORE_ALREADY_EXISTS, "cache view already prepared"};
  try {
    // The Env keeps the filesystem and its native readers alive. No publisher or grant is installed.
    RemoteFiles files(sdk_, options_, identity_, bucket_);
    auto s = files.PrepareReadOnly(store_, head);
    return s.ok() ? store_.OpenReadOnly(resources_) : s;
  } catch (const std::bad_alloc&) {
    return {KYTESTORE_OUT_OF_MEMORY};
  }
}

Status PublishedView::Get(std::string_view key, std::string& value) const {
  try {
    return store_.ReadOnly(key, &value);
  } catch (const std::bad_alloc&) {
    return {KYTESTORE_OUT_OF_MEMORY};
  }
}

Status PublishedView::Exist(std::string_view key, bool& found) const {
  try {
    auto s = store_.ReadOnly(key, nullptr);
    if (!s.ok() && s.code != KYTESTORE_NOT_FOUND) return s;
    found = s.ok();
    return {};
  } catch (const std::bad_alloc&) {
    return {KYTESTORE_OUT_OF_MEMORY};
  }
}
}  // namespace kytestore::kitecache
