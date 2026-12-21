#pragma once

#include <atomic>
#include <functional>
#include <memory>
#include <mutex>

#include "components/segmented_cache.h"
#include "kytestore/cpp/sdk.h"
#include "protocol.h"

namespace neofs::sdk::internal {
class Dispatcher;

// Owns Blob handles independently of the lifetime of the SDK's extent index.
class DataReader {
 public:
  explicit DataReader(size_t handles) : limit_(handles) {}
  using Fetch = std::function<Status(kytestore::BlobId, std::span<kytestore::BlobReadRange>)>;
  using Learn = std::function<void(const Reply&)>;
  // Invoked for one failed Blob on its IO worker. Different Blobs may fail concurrently.
  using Reject = std::function<void(std::span<const ReadExtent>)>;
  using Replay = std::function<Status(Reply&)>;
  Status Read(const kytestore::Sdk&, const FilesystemInfo&, uint16_t shard, const Request&, Reply&, Dispatcher&,
              const Replay&, const Learn& = {}, const Reject& = {});
  // Expose the I/O boundary so that tests can move a live record or
  // reclaim its old Blob immediately after the owner has replied.
  Status Complete(const FilesystemInfo&, uint16_t shard, const Request&, Reply&, Dispatcher&, const Fetch&,
                  const Replay&, const Learn& = {}, const Reject& = {});
  void Statistics(ClientStats&) const;

 private:
  struct Opened {
    kytestore::BlobHandle handle;     // A read-only handle shared by concurrent requests to one Blob.
    kytestore::BlobSdkEvent ready;    // Followers wait cooperatively during the first open.
    std::atomic<bool> opened{false};  // Acquire on hot hits avoids locking the event.
    Status status;                    // Opening result published before opened.
  };
  using Reader = std::shared_ptr<Opened>;
  struct Cost {
    uint64_t operator()(uint64_t, const Reader&) const { return sizeof(Opened); }
  };
  Status Recover(Status, Reply&, const Replay&);
  Status FetchBlob(const kytestore::Sdk&, kytestore::BlobId, std::span<kytestore::BlobReadRange>, bool single_window);
  const size_t limit_;  // Retained handles per client. Blob SDK accounts for their maps separately.
  std::mutex mutex_;    // Protects cache membership, never held over an open or read.
  components::SegmentedCache<uint64_t, Reader, Cost, false> readers_{UINT64_MAX};  // Low ID within one cluster.
  std::atomic<uint64_t> opens_{0};                                                 // Actual open attempts.
  std::atomic<uint64_t> reads_{0};                                                 // Physical Blob API submissions.
  std::atomic<uint64_t> bytes_{0};    // Successfully assembled file bytes, excluding gaps.
  std::atomic<uint64_t> retries_{0};  // Requests requiring a fresh extent map.
};
}  // namespace neofs::sdk::internal
