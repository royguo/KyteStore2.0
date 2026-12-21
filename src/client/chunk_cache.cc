#include "chunk_cache.h"

#include <algorithm>
#include <array>
#include <bit>
#include <cstring>
#include <filesystem>
#include <list>
#include <mutex>
#include <system_error>
#include <unordered_map>
#include <vector>

#include "chunk_cache_storage.h"
#include "common/crc32c.h"
#include "common/iovec_range.h"
#include "common/system_util.h"
#include "cooperative_condition.h"
#include "sdk_io_slots.h"

namespace kytestore::client {
namespace fs = std::filesystem;

class ChunkCache {
  using Result = CacheBlockFile::Result;
  static constexpr size_t kPage = CacheBlockFile::kPage;
  static constexpr size_t kGroup = CacheBlockFile::kGroup;
  static constexpr size_t kWindow = 256U << 10;
  static constexpr size_t kStack = 128U << 10;
  static constexpr unsigned kDepth = 16;
  static constexpr size_t kMaxVictims = 64;  // Bound foreground-triggered filesystem housekeeping per window.
  struct Key {
    uint64_t chunk;  // Chunk directory number.
    uint32_t block;  // File index within the Chunk.
    uint16_t space;  // Business namespace from the Blob ID.
    bool operator==(const Key&) const = default;
  };
  struct Hash {
    size_t operator()(const Key& k) const noexcept {
      return std::hash<uint64_t>{}(k.chunk ^ std::rotl(uint64_t(k.block), 27) ^ (uint64_t(k.space) << 48));
    }
  };
  struct Entry {
    Key key;                               // Numeric path relative to this SDK's session.
    uint64_t cluster;                      // Physical cluster that owns the Blob.
    uint64_t blob;                         // Namespace and sequence word of the pinned Blob ID.
    uint64_t uid;                          // Local incarnation on the bound disk.
    uint64_t revision;                     // Published map revision authorizing this data.
    std::string node;                      // Stable node identity.
    std::string disk;                      // Stable disk identity, independent of the connection endpoint.
    fs::path path;                         // File in the session directory.
    std::vector<uint64_t> present;         // One bit per paid-for data page. A hit also requires a valid on-disk tag.
    uint32_t identity_crc;                 // Binds tags to the Blob, Chunk incarnation, location and file index.
    uint64_t bytes = 0;                    // Reserved SSD bytes, including tag pages.
    unsigned readers = 0;                  // Parallel verified reads holding a pin.
    bool writing = false;                  // One fill owns the data and checksum pages exclusively.
    bool invalid = false;                  // Local corruption or failed I/O requires replacement before reuse.
    memory::InstanceBudget::Lease charge;  // Charge for key, path, index and bitmap.
    bool Pinned() const { return writing || readers; }
    bool Matches(const CacheSource& s) const {
      return !invalid && cluster == s.cluster && blob == s.blob && uid == s.uid && revision == s.revision &&
             node == s.node && disk == s.disk;
    }
    bool Has(size_t i) const { return present[i / 64] & (uint64_t{1} << (i % 64)); }
    bool HasGroup(size_t g) const {
      const auto first = g * (kGroup / 64);
      const auto last = std::min(first + kGroup / 64, present.size());
      return std::any_of(present.begin() + first, present.begin() + last, [](auto word) { return word != 0; });
    }
  };
  using Files = std::list<Entry>;
  struct Job {
    ChunkCache& owner;                     // Owner drains the worker before destroying the index.
    CacheSource source;                    // Node/disk views refer to the owned strings below.
    std::string node;                      // Owned node identity, retained past the caller deadline.
    std::string disk;                      // Identity survives a caller deadline.
    uint64_t offset;                       // Physical Chunk's logical byte offset.
    size_t bytes;                          // User bytes in this contiguous window.
    bool fill;                             // Publish authoritative remote data if true.
    memory::InstanceBudget::Lease charge;  // Worker stack, paging buffer and request data.
    std::vector<char> payload;             // Owned input/output. No application memory is used after timeout.
    std::mutex mutex;                      // Protects completion and its result.
    CooperativeCondition ready;            // Parks only the calling fiber on SDK workers.
    bool done = false;                     // Worker published a result under the job mutex.
    bool success = false;                  // Transfer and local integrity checks succeeded.
    Job(ChunkCache& c, const CacheSource& s, uint64_t at, size_t n, bool write, memory::InstanceBudget::Lease budget)
        : owner(c),
          source(s),
          node(s.node),
          disk(s.disk),
          offset(at),
          bytes(n),
          fill(write),
          charge(std::move(budget)),
          payload(n) {
      source.node = node;
      source.disk = disk;
    }
  };

 public:
  ChunkCache(kytestore_io_pool* pool, kytestore_blob_cache_options_t options, memory::InstanceBudget& memory)
      : base_(memory),
        capacity_(options.capacity_bytes),
        block_(options.block_bytes ? options.block_bytes : KYTESTORE_BLOB_DEFAULT_CACHE_BLOCK_BYTES),
        session_({options.directory.data, options.directory.size}) {
    base_.Grow((pool ? 0 : SystemUtil::NativeThreadStackBytes()) + sizeof(*this) + 65536);
    if (!pool) owned_ = kytestore_io_pool::ForLocalCache();
    worker_ = pool ? pool : owned_.get();
  }
  ~ChunkCache() {
    // Fills may outlive the remote read. Drain them before releasing their index
    // or memory budget without stopping the SDK's shared event loops.
    std::unique_lock lock(mutex_);
    drained_.wait(lock, [&] { return !active_.load(); });
  }
  CacheRun Probe(const CacheSource& s, uint64_t at, size_t bytes) {
    const auto local = at % block_;
    auto n = std::min<uint64_t>(bytes, block_ - local);
    if (at / block_ > UINT32_MAX) return {n, false};
    std::lock_guard lock(mutex_);
    auto i = index_.find(PathKey(s, at));
    if (i == index_.end() || !i->second->Matches(s) || i->second->writing) return {n, false};
    auto& e = *i->second;
    const bool present = e.Has(local / kPage);
    for (size_t p = (local / kPage + 1) * kPage; p < local + n; p += kPage)
      if (e.Has(p / kPage) != present) {
        n = p - local;
        break;
      }
    return {n, present};
  }
  CacheStats Stats() const {
    std::lock_guard lock(mutex_);
    auto snapshot = stats_;
    snapshot.hits = served_bytes_.load(std::memory_order_relaxed);
    return snapshot;
  }
  unsigned Inflight() const { return std::min(kDepth, active_.load(std::memory_order_relaxed)); }

  bool Transfer(const CacheSource& s, uint64_t at, std::span<const iovec> buffers, size_t skip, size_t bytes, bool fill,
                uint64_t timeout) {
    const auto start = SystemUtil::MonotonicMicros();
    const size_t requested = bytes;
    while (bytes) {
      const size_t local = at % block_;
      const size_t n = std::min({bytes, size_t(block_) - local, kWindow - local % kWindow});
      const auto elapsed = SystemUtil::MonotonicMicros() - start;
      if (elapsed >= timeout || at / block_ > UINT32_MAX || !Window(s, at, buffers, skip, n, fill, timeout - elapsed))
        return false;
      bytes -= n;
      at += n;
      skip += n;
    }
    // The planner replaces this entire run if a later window misses or the caller times out.
    if (!fill) served_bytes_.fetch_add(requested, std::memory_order_relaxed);
    return true;
  }

 private:
  Key PathKey(const CacheSource& s, uint64_t at) const {
    return {s.chunk, static_cast<uint32_t>(at / block_), kytestore_blob_namespace_id({s.cluster, s.blob})};
  }
  static bool Copy(std::span<const iovec> buffers, size_t skip, std::span<char> data, bool gather) {
    return VisitIovecRange(buffers, skip, data.size(), [&](iovec part) {
      if (gather)
        memcpy(data.data(), part.iov_base, part.iov_len);
      else
        memcpy(part.iov_base, data.data(), part.iov_len);
      data = data.subspan(part.iov_len);
    });
  }
  bool Window(const CacheSource& s, uint64_t at, std::span<const iovec> buffers, size_t skip, size_t n, bool fill,
              uint64_t timeout) {
    if (active_.fetch_add(1, std::memory_order_relaxed) >= kDepth) {
      --active_;
      return false;
    }
    try {
      auto charge = base_.Sibling();
      charge.Grow(2 * n + kStack + 4 * kPage + s.node.size() + s.disk.size() + sizeof(Job));
      auto job = std::make_shared<Job>(*this, s, at, n, fill, std::move(charge));
      if (fill && !Copy(buffers, skip, job->payload, true)) {
        --active_;
        return false;
      }
      auto arg = std::make_unique<std::shared_ptr<Job>>(job);
      // Transfer the reference before posting: another CPU can execute immediately.
      auto* raw = arg.release();
      if (kytestore_io_post_on(worker_, 0, kStack, Execute, raw) != KYTESTORE_OK) {
        delete raw;
        --active_;
        return false;
      }
      if (fill) return true;  // The worker now owns the bytes and never delays a successful remote read.
      std::unique_lock lock(job->mutex);
      const bool completed =
          timeout >= uint64_t(INT64_MAX / 1000)
              ? (job->ready.wait(lock, [&] { return job->done; }), true)
              : job->ready.wait_for(lock, std::chrono::microseconds(timeout), [&] { return job->done; });
      if (!completed || !job->success) return false;
      return Copy(buffers, skip, job->payload, false);
    } catch (const std::bad_alloc&) {
      --active_;
      return false;
    }
  }
  static void Execute(void* context, bool runnable) {
    std::unique_ptr<std::shared_ptr<Job>> owned(static_cast<std::shared_ptr<Job>*>(context));
    auto& job = **owned;
    bool ok = false;
    try {
      if (runnable) ok = job.owner.Run(job);
    } catch (...) {
    }
    auto& owner = job.owner;
    {
      std::lock_guard lock(job.mutex);
      job.success = ok;
      job.done = true;
      job.ready.notify_all();
    }
    owned.reset();
    std::lock_guard lock(owner.mutex_);
    if (!--owner.active_) owner.drained_.notify_all();
  }
  bool Remove(Files::iterator it, std::unique_lock<std::mutex>& lock) {
    if (it->Pinned()) return false;
    // Only the cache worker changes the index. Release the foreground lookup lock before filesystem calls.
    it->invalid = true;
    lock.unlock();
    const bool removed = CacheBlockFile::Remove(it->path);
    lock.lock();
    if (!removed) {
      ++stats_.errors;
      return false;
    }
    stats_.used -= it->bytes;
    --stats_.files;
    index_.erase(it->key);
    files_.erase(it);
    return true;
  }
  bool Reserve(uint64_t n, std::unique_lock<std::mutex>& lock) {
    if (n > capacity_) return false;
    size_t remaining = kMaxVictims;
    for (auto it = files_.end(); n > capacity_ - stats_.used;) {
      if (it == files_.begin()) return false;
      auto victim = --it;
      if (victim->Pinned()) continue;
      if (!remaining--) return false;
      it = std::next(victim);
      if (!Remove(victim, lock)) return false;
      ++stats_.evictions;
    }
    return true;
  }
  Files::iterator Get(const CacheSource& s, uint64_t at, bool fill, std::unique_lock<std::mutex>& lock) {
    const auto key = PathKey(s, at);
    auto pos = index_.find(key);
    if (pos != index_.end()) {
      if (pos->second->writing) return files_.end();
      if (pos->second->Matches(s)) return pos->second;
      if (!fill || !Remove(pos->second, lock)) return files_.end();
    }
    if (!fill) return files_.end();
    // Evict before reserving RAM as well: a full sparse index must continue to admit new hot blocks.
    const size_t words = (uint64_t(block_) / kPage + 63) / 64;
    auto charge = base_.Sibling();
    const size_t index_bytes = words * sizeof(uint64_t) + sizeof(Entry) + 512 + 4 * session_.path.native().size() +
                               s.node.size() + s.disk.size();
    size_t remaining = kMaxVictims;
    while (!charge.TryGrow(index_bytes)) {
      if (!remaining--) return files_.end();
      auto victim = std::find_if(files_.rbegin(), files_.rend(), [](const Entry& e) { return !e.Pinned(); });
      if (victim == files_.rend() || !Remove(std::prev(victim.base()), lock)) return files_.end();
      ++stats_.evictions;
    }
    auto path =
        session_.path / std::to_string(key.space) / std::to_string(key.chunk) / (std::to_string(key.block) + ".cache");
    const std::array<uint64_t, 6> identity{s.cluster, s.blob, s.chunk, s.uid, s.revision, key.block};
    auto seed = kyte::v2::local::Crc32c({reinterpret_cast<const char*>(identity.data()), sizeof(identity)});
    seed = kyte::v2::local::ExtendCrc32c(kyte::v2::local::ExtendCrc32c(seed, s.node), s.disk);
    files_.push_front({key, s.cluster, s.blob, s.uid, s.revision, std::string(s.node), std::string(s.disk),
                       std::move(path), std::vector<uint64_t>(words), seed, 0, 0, false, false, std::move(charge)});
    try {
      index_.emplace(key, files_.begin());
    } catch (...) {
      files_.pop_front();
      throw;
    }
    ++stats_.files;
    return files_.begin();
  }
  bool Run(Job& j) {
    const size_t local = j.offset % block_, first = local / kPage, last = (local + j.bytes - 1) / kPage;
    std::unique_lock lock(mutex_);
    // Fills of disjoint windows in one file share its checksum page. Only this worker mutates entries;
    // its coroutine can register a waiter after unlocking without losing a notification.
    const auto key = PathKey(j.source, j.offset);
    for (;;) {
      auto found = index_.find(key);
      if (!j.fill || found == index_.end() || !found->second->Pinned()) break;
      lock.unlock();
      changed_.wait_no_lock();
      lock.lock();
    }
    auto it = Get(j.source, j.offset, j.fill, lock);
    if (it == files_.end()) return false;
    const bool first_write = it->bytes == 0;
    const bool group_exists = it->HasGroup(first / kGroup);
    size_t added = group_exists ? 0 : kPage;
    for (size_t p = first; p <= last; ++p) {
      if (!it->Has(p)) {
        if (!j.fill) return false;
        added += kPage;
      }
    }
    if (j.fill)
      it->writing = true;
    else
      ++it->readers;  // Pin the iterator across AIO completion.
    if (j.fill && !Reserve(added, lock)) {
      it->writing = false;
      changed_.notify_all();
      if (!it->bytes) Remove(it, lock);
      return false;
    }
    if (j.fill) {
      stats_.used += added;
      it->bytes += added;
    }
    lock.unlock();
    Result result = Result::Error;
    try {
      result = CacheBlockFile::Transfer(it->path, it->identity_crc, block_, local, j.payload, j.fill, first_write,
                                        group_exists);
    } catch (...) {
    }
    lock.lock();
    if (j.fill)
      it->writing = false;
    else
      --it->readers;
    changed_.notify_all();
    if (result == Result::Hit) {
      if (j.fill) {
        for (size_t p = first; p <= last; ++p) it->present[p / 64] |= uint64_t{1} << (p % 64);
      }
      files_.splice(files_.begin(), files_, it);
    } else if (result == Result::Error || (j.fill && added)) {
      ++stats_.errors;
      it->invalid = true;
      Remove(it, lock);
    }
    return result == Result::Hit;
  }
  photon::condition_variable changed_;
  memory::InstanceBudget::Lease base_;
  const uint64_t capacity_;
  const uint32_t block_;
  CacheSession session_;
  mutable std::mutex mutex_;
  Files files_;
  std::unordered_map<Key, Files::iterator, Hash> index_;
  CacheStats stats_{};
  std::atomic<uint64_t> served_bytes_{};
  std::atomic<unsigned> active_{};
  CooperativeCondition drained_;              // Wakes teardown after the last admitted cache job.
  std::unique_ptr<kytestore_io_pool> owned_;  // Only standalone cache clients own a pool.
  kytestore_io_pool* worker_;                 // Worker zero is the sole index mutator.
};
}  // namespace kytestore::client

struct kytestore_chunk_cache : kytestore::client::ChunkCache {
  using ChunkCache::ChunkCache;
};

kytestore_status_t kytestore_chunk_cache_create(kytestore_blob_cache_options_t options,
                                                kytestore::memory::InstanceBudget& memory,
                                                kytestore_chunk_cache** out) {
  return kytestore_chunk_cache_create_on(nullptr, options, memory, out);
}
kytestore_status_t kytestore_chunk_cache_create_on(kytestore_io_pool* pool, kytestore_blob_cache_options_t options,
                                                   kytestore::memory::InstanceBudget& memory,
                                                   kytestore_chunk_cache** out) {
  if (!out || *out || !options.directory.data || !options.directory.size || options.capacity_bytes < 8192 ||
      options.block_bytes % 4096)
    return KYTESTORE_INVALID_ARGUMENT;
  try {
    *out = new kytestore_chunk_cache(pool, options, memory);
    return KYTESTORE_OK;
  } catch (const std::bad_alloc&) {
    return KYTESTORE_OUT_OF_MEMORY;
  } catch (...) {
    return KYTESTORE_IO_ERROR;
  }
}
void kytestore_chunk_cache_destroy(kytestore_chunk_cache* cache) { delete cache; }
kytestore::client::CacheRun kytestore_chunk_cache_probe(kytestore_chunk_cache* cache,
                                                        const kytestore::client::CacheSource& s, uint64_t at,
                                                        size_t bytes) {
  return cache->Probe(s, at, bytes);
}
bool kytestore_chunk_cache_transfer(kytestore_chunk_cache* cache, const kytestore::client::CacheSource& s, uint64_t at,
                                    std::span<const iovec> buffers, size_t skip, size_t bytes, bool fill,
                                    uint64_t timeout) {
  return cache->Transfer(s, at, buffers, skip, bytes, fill, timeout);
}
kytestore::client::CacheStats kytestore_chunk_cache_stats(kytestore_chunk_cache* cache) { return cache->Stats(); }
uint32_t kytestore_chunk_cache_inflight(const kytestore_chunk_cache* cache) { return cache->Inflight(); }
