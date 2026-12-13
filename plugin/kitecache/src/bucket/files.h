#pragma once

#include <map>
#include <mutex>
#include <optional>
#include <unordered_set>

#include "bucket/store.h"
#include "kytestore/cpp/sdk.h"

namespace kytestore::kitecache {
class Ownership;
class BlobFileSystem;
// CURRENT identifies a single native RocksDB MANIFEST shared by both column families.
// Each live SST or BlobDB value file has one immutable Blob binding. The MANIFEST bytes are stored inline.
struct FileDirectory {
  struct Entry {
    bool operator==(const Entry& rhs) const {
      return token == rhs.token && bytes == rhs.bytes && policy == rhs.policy && id.high == rhs.id.high &&
             id.low == rhs.id.low;
    }
    uint64_t token = 0;   // Random immutable object name within this bucket, unrelated to the access order.
    uint64_t bytes = 0;   // Native file size before any EC stripe padding.
    bool policy = false;  // Policy CF table on the fixed three-replica layout. Never set on a value file.
    BlobId id{};          // Immutable Blob for this exact output. A restarted writer may reuse a RocksDB file number.
  };
  std::map<std::string, Entry> entries;  // Native .sst or .blob basename to its remote file.
  std::string current;                   // Native MANIFEST basename without the newline in CURRENT.
  std::string manifest;                  // Complete committed prefix at the size reported by RocksDB.

  static constexpr size_t kMaxBytes = 64u << 20;
  Status Encode(std::string_view identity, std::string& bytes) const;
  Status Decode(std::string_view identity, std::string_view bytes);
};

// A failed compaction may have read either a published input or its own new output. Only a matching
// immutable Blob in the restored directory warrants a probe. Native file numbers can be reused.
struct FailedRead {
  BlobId id{};          // Exact immutable object, including the namespace and issuer.
  uint64_t offset = 0;  // Start of the failed fragment within the file.
  size_t length = 0;    // Zero if RocksDB reported corruption without a failed Blob read.
};

// Readers can restore a sampled immutable head. Only the shard controller can publish or reclaim files.
// The filesystem serves engine threads independently for each open DB.
class RemoteFiles {
 public:
  RemoteFiles(const Sdk& sdk, const KiteCacheOptions& options, std::string identity, uint32_t bucket);
  uint32_t BucketId() const { return bucket_; }
  FailedRead LastFailure() const;
  Status Prepare(BucketStore& store, BlobId head = {}, const FailedRead& check = {});
  Status ReadPublished(BlobId head, FileDirectory&) const;
  Status BindSecondary(BucketStore&, const FileDirectory&);
  Status Publish(BucketStore& store, Ownership& ownership, bool replace = false);
  NamespaceUsage Usage() const;
  bool Retired() const;
  static std::string RootPrefix(const std::string& descriptor) { return "__kitecache/bucket/" + descriptor + "/"; }
  bool MayHaveFiles(const BlobListPage& initial) const;
  Status CollectPage(const Ownership&, bool unopened, const UnlinkOptions&, UnlinkResult&);
  Status ConfirmEmpty() const;

 private:
  static Status WriteControlFiles(BucketStore&, const FileDirectory&);
  Status ReadDirectory(BlobId head, FileDirectory& files, uint64_t& bytes) const;
  Status Measure(const FileDirectory&, uint64_t directory_bytes, NamespaceUsage&) const;
  void Install(FileDirectory&, NamespaceUsage);
  Status WriteDirectory(std::string_view bytes, BlobId& next) const;
  Status Capture(BucketStore& store, FileDirectory& files) const;

  const Sdk& sdk_;                      // Borrowed from the KiteCache instance.
  const BlobCreateOptions native_;      // Protection for data SST and BlobDB files, independent of the current writer.
  const std::string identity_;          // Immutable cache descriptor ID and bucket number.
  const uint32_t bucket_;               // Slot within the shared shard grant.
  const std::string prefix_;            // Private prefix with a trailing slash, shared by this bucket's files.
  std::shared_ptr<BlobFileSystem> fs_;  // Private native file bindings for this open DB.
  mutable std::mutex usage_mutex_;      // Protects the two published counters, never held across Blob calls.
  NamespaceUsage usage_;                // Only immutable files reachable from the last confirmed bucket head.
  std::map<std::string, FileDirectory::Entry>
      entries_;  // Last confirmed directory, protected even after native unlink.
  // Build once on the first scan after each directory install. No allocation between committing and installing a head.
  std::optional<std::unordered_set<std::string>> retained_;  // Published paths, even after RocksDB retires a file.
  std::string manifest_;      // Last confirmed MANIFEST basename. New versions append or roll to a new name.
  size_t manifest_size_ = 0;  // Committed prefix length, including edits that only move files between levels.
};
}  // namespace kytestore::kitecache
