#pragma once

#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "kytestore/cpp/status.h"

namespace kytestore::tree {
// One exclusively owned store per tree. Calls may suspend, must finish consuming
// all borrowed buffers before returning and may overlap reads of immutable segments.
class Storage {
 public:
  struct Range {
    uint64_t segment;  // Monotonic, nonzero metadata segment identifier.
    uint64_t offset;   // Byte offset from segment start.
    uint32_t length;   // Exact number of bytes required.
    std::string data;  // Owned result, in request order.
  };
  virtual ~Storage() = default;
  // Called under the engine mutex before issuing new views or accepting
  // mutations. Only consult local state. Existing immutable views stay pinned.
  virtual bool OwnsStore() const noexcept { return true; }
  // Return empty bytes for a new store. List even unreachable segments so IDs
  // are never reused after an interrupted checkpoint.
  virtual Status Load(std::string& manifest, std::string& wal, std::vector<uint64_t>& segments) = 0;
  virtual Status Read(std::span<Range> ranges) = 0;
  // Success means the complete group is durable. Failure may be ambiguous.
  virtual Status Commit(std::string_view frame) = 0;
  // Consecutive calls build one fresh segment. The last call must sync it.
  virtual Status Append(uint64_t segment, std::string_view bytes, bool last) = 0;
  // Atomically publish and sync the manifest before discarding any WAL prefix.
  // A crash between the two steps leaves an already checkpointed prefix to skip.
  virtual Status Publish(std::string_view manifest, uint64_t discard_bytes) = 0;
  virtual Status TrimTail(uint64_t valid_bytes) = 0;
  virtual Status Remove(uint64_t segment) = 0;

 private:
  friend class Tree;
  std::weak_ptr<void> owner_;  // One open engine, including its surviving read views.
  std::mutex owner_lock_;      // Protects acquisition only.
};

// The caller runs blocking filesystem work off the SDK workers and parks the
// calling coroutine until completion. No private threads are allocated by the store.
using DiskDispatch = std::function<Status(std::function<Status()>)>;
Status OpenLocalStorage(const std::string& directory, DiskDispatch dispatch, std::shared_ptr<Storage>& result);
}  // namespace kytestore::tree
