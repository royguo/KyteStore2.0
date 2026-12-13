#pragma once
#include <rocksdb/file_system.h>

#include <mutex>
#include <optional>
#include <unordered_set>

#include "bucket/files.h"

namespace kytestore::kitecache {
// Remote objects are immutable. A private name is pinned before CreateBlob, through the last read
// handle, independently of whether a MANIFEST has referenced it yet.
struct ObjectPins {
  std::mutex mutex;                       // Protects names and the failed range, never held during a Blob RPC.
  std::unordered_set<std::string> names;  // In-flight outputs, engine-visible files and outstanding readers.
  FailedRead failed;                 // First confirmed read error for this engine. Never pins a reader or its Blob.
  std::atomic<bool> retired{false};  // Ask the publisher for another GC pass when the last reference leaves.
};

struct NativeFile {
  ~NativeFile();
  std::shared_ptr<ObjectPins> pins;  // Assigned after reserving the unique remote name.
  std::string path;                  // Full name including bucket scope and random token.
  FileDirectory::Entry ref;          // Immutable once installed in the engine's file map.
  std::mutex open_mutex;             // Serializes the first open of this file independently of all other files.
  std::optional<BlobHandle> reader;  // Set once before exposing any native reader. Remains pinned until its last read.
};

Status NewFileToken(uint64_t& token);
Status Unpublished(Status status);
engine::IOStatus FileStatus(const Status& status);

// One synthetic /db per grant and bucket. Only control files live in RocksDB's memory filesystem.
// The SDK is borrowed through KiteCache::Close, which joins all jobs before destroying the environment.
class BlobFileSystem final : public engine::FileSystemWrapper {
 public:
  BlobFileSystem(const Sdk&, BlobCreateOptions, std::string prefix);
  const char* Name() const override { return "KiteCache"; }
  FailedRead LastFailure() const {
    std::lock_guard lock(pins_->mutex);
    return pins_->failed;
  }
  Status Restore(const std::string& name, FileDirectory::Entry ref, const FailedRead& check);
  // Bind only the Data CF inputs. RocksDB opens them on demand through NewRandomAccessFile.
  Status BindSecondary(const FileDirectory&);
  Status Describe(const std::string& name, uint64_t bytes, FileDirectory::Entry& ref);
  std::string ObjectPath(std::string_view name, const FileDirectory::Entry& ref) const;
  BlobCreateOptions Layout(bool policy) const;
  uint64_t StoredLength(uint64_t bytes, bool policy) const;
  bool Pinned(const std::string& path) const;
  bool Retired() { return pins_->retired.exchange(false); }

  engine::IOStatus NewWritableFile(const std::string&, const engine::FileOptions&,
                                   std::unique_ptr<engine::FSWritableFile>*, engine::IODebugContext*) override;
  engine::IOStatus ReopenWritableFile(const std::string&, const engine::FileOptions&,
                                      std::unique_ptr<engine::FSWritableFile>*, engine::IODebugContext*) override;
  engine::IOStatus NewRandomAccessFile(const std::string&, const engine::FileOptions&,
                                       std::unique_ptr<engine::FSRandomAccessFile>*, engine::IODebugContext*) override;
  engine::IOStatus NewSequentialFile(const std::string&, const engine::FileOptions&,
                                     std::unique_ptr<engine::FSSequentialFile>*, engine::IODebugContext*) override;
  engine::IOStatus GetChildren(const std::string&, const engine::IOOptions&, std::vector<std::string>*,
                               engine::IODebugContext*) override;
  engine::IOStatus GetChildrenFileAttributes(const std::string&, const engine::IOOptions&,
                                             std::vector<engine::FileAttributes>*, engine::IODebugContext*) override;
  engine::IOStatus GetFileSize(const std::string&, const engine::IOOptions&, uint64_t*,
                               engine::IODebugContext*) override;
  engine::IOStatus FileExists(const std::string&, const engine::IOOptions&, engine::IODebugContext*) override;
  engine::IOStatus DeleteFile(const std::string&, const engine::IOOptions&, engine::IODebugContext*) override;
  engine::IOStatus RenameFile(const std::string&, const std::string&, const engine::IOOptions&,
                              engine::IODebugContext*) override;

 private:
  class Writer;
  static bool Native(std::string_view path);
  static std::string NameOf(const std::string& path);
  std::shared_ptr<NativeFile> Find(const std::string& name);
  Status Reserve(const std::string& name, NativeFile& file);
  Status OpenReader(NativeFile&);
  Status Install(const std::string& name, const std::shared_ptr<NativeFile>& file);

  const Sdk& sdk_;                  // Used by RocksDB background writers and open-time binding.
  const BlobCreateOptions native_;  // Resolved protection, namespace and EC geometry.
  const std::string prefix_;        // Bucket prefix with trailing slash.
  const std::shared_ptr<ObjectPins> pins_ = std::make_shared<ObjectPins>();  // Shared until the last handle closes.
  std::mutex mutex_;  // Serializes the private map. No Blob I/O under this mutex.
  std::map<std::string, std::shared_ptr<NativeFile>>
      files_;  // Native basename to sealed file, including unpublished ones.
};
}  // namespace kytestore::kitecache
