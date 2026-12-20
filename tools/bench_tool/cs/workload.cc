#include "workload.h"

#include <sys/resource.h>

#include <atomic>
#include <cstring>
#include <exception>
#include <random>
#include <sstream>
#include <stdexcept>

#include "common/photon_memory.h"
#include "common/system_util.h"
#include "protocol/rtc_route.h"

namespace kytestore::bench::cs {
using namespace kyte::v2::local;
using Stores = std::span<LocalChunkStore* const>;
using Clock = kytestore::SystemUtil;

static void Check(const Result& status) {
  if (!status.ok()) throw std::runtime_error(std::string(client::CodeName(status.code)) + " " + status.message);
}

// All fibers in a group run on the same owner. A failed launch must wake
// callers on other owners and join every local borrower before unwinding.
template <class F>
static void Parallel(unsigned count, std::atomic<bool>& failed, F run) {
  std::vector<photon::join_handle*> threads;
  threads.reserve(count);
  std::exception_ptr error;
  for (unsigned i = 0; i < count; ++i) {
    auto* t = PhotonMemory::Create(
        [&, i] {
          try {
            run(i);
          } catch (...) {
            if (!error) error = std::current_exception();
            failed = true;
          }
        },
        256 * 1024);
    if (!t) {
      failed = true;
      break;
    }
    threads.push_back(photon::thread_enable_join(t));
  }
  for (auto* t : threads) photon::thread_join(t);
  if (error) std::rethrow_exception(error);
  if (threads.size() != count) throw std::runtime_error("insufficient memory for workload fibers");
}

struct Target {
  uint64_t id;         // Chunk chosen by the production partition hash.
  unsigned partition;  // Index into the current owner's borrowed store table.
  uint64_t uid = 0;    // Incarnation returned by Create and required by every I/O.
  uint64_t Marker(uint64_t offset) const { return (id << 32) | offset; }
};

struct alignas(64) Owner {
  std::vector<Target> chunks;  // Distinct IDs, equally many for each owned partition.
  std::string pattern;         // Immutable expected block, except for its location marker.
  uint64_t completed = 0;      // Successful operations completed inside the timed interval.
  uint64_t pages = 0;          // Number of CS pages spanned by the completed logical requests.
  uint64_t late = 0;           // Successful requests drained after the timed interval.
  uint64_t finish = 0;         // Timestamp of the final completion in fixed-work runs.
  std::vector<uint64_t> latency = std::vector<uint64_t>(100001);  // Microseconds, last bin includes longer calls.

  void Record(uint64_t begin, uint64_t end, size_t count) {
    ++completed;
    finish = end;
    pages += count;
    ++latency[std::min<size_t>(end - begin, latency.size() - 1)];
  }

  // Compare the returned scatter list in place. A location tag can straddle
  // two pages when a logical block starts near the end of a payload.
  size_t Read(LocalChunkStore& store, const Target& t, uint64_t offset) const {
    ChunkBuffer data;
    Check(store.Read(t.id, offset, pattern.size(), data, nullptr, {}, t.uid));
    const auto tag = t.Marker(offset);
    size_t pos = 0;
    for (size_t i = 0; i < data.page_count; ++i) {
      auto v = data.Payload(i);
      if (pos < sizeof(tag)) {
        auto n = std::min(sizeof(tag) - pos, v.size());
        if (std::memcmp(v.data(), reinterpret_cast<const char*>(&tag) + pos, n))
          throw std::runtime_error("Chunk or offset mismatch");
        v.remove_prefix(n);
        pos += n;
      }
      if (v.size() > pattern.size() - pos || std::memcmp(v.data(), pattern.data() + pos, v.size()))
        throw std::runtime_error("Chunk payload mismatch");
      pos += v.size();
    }
    if (pos != pattern.size() || data.length != pos) throw std::runtime_error("short read");
    return data.page_count;
  }

  void Prepare(Stores stores, const Options& o, unsigned rtc, const std::atomic<bool>& failed) {
    std::mt19937_64 rng(o.seed + rtc);
    pattern.resize(o.bytes);
    for (size_t i = 0; i < pattern.size(); i += 8) {
      const auto word = rng();
      std::memcpy(pattern.data() + i, &word, 8);
    }
    // Bulk prefill keeps 4 KiB setup outside the measured read window.
    std::string batch(o.operation == "append" ? 0 : std::max(1U << 20, o.bytes), 0);
    for (size_t i = 0; i < batch.size(); i += o.bytes) std::memcpy(batch.data() + i, pattern.data(), o.bytes);
    for (auto& t : chunks) {
      if (failed || ChunkServerHost::StopRequested()) return;
      if (!stores[t.partition]) throw std::runtime_error("partition assigned to a foreign RTC");
      auto& store = *stores[t.partition];
      Check(store.Create(t.id, {o.Capacity(), false}, &t.uid));
      if (!t.uid) throw std::runtime_error("invalid Chunk UID");
      if (o.operation == "append") continue;
      for (uint64_t offset = 0; offset < o.Capacity(); offset += batch.size()) {
        if (failed || ChunkServerHost::StopRequested()) return;
        for (size_t i = 0; i < batch.size(); i += o.bytes) {
          const auto tag = t.Marker(offset + i);
          std::memcpy(batch.data() + i, &tag, sizeof(tag));
        }
        Check(store.Append(t.id, t.uid, offset, batch));
      }
      Check(store.Seal(t.id, t.uid, Clock::UnixMicros()));
    }
  }
};

static uint64_t CpuMicros() {
  rusage r{};
  if (getrusage(RUSAGE_SELF, &r)) throw std::runtime_error("getrusage failed");
  return (r.ru_utime.tv_sec + r.ru_stime.tv_sec) * 1000000ULL + r.ru_utime.tv_usec + r.ru_stime.tv_usec;
}

class Workload {
 public:
  Workload(const Options& o, const ChunkServerHost::Dispatch& dispatch) : o_(o), dispatch_(dispatch), owners_(o.rtc) {
    std::vector<unsigned> counts(o.partitions);
    // No consecutive-ID assumption. Route every Chunk exactly as the SDK does.
    for (uint64_t id = 1, left = uint64_t(o.chunks) * o.partitions; left; ++id) {
      unsigned p = wire::RtcRoute::ForChunk(id, o.partitions);
      if (counts[p] >= o.chunks) continue;
      ++counts[p];
      owners_[p % o.rtc].chunks.push_back({id, p});
      --left;
    }
  }
  std::string Run() {
    EachOwner([&](Owner& owner, unsigned index, Stores stores) { owner.Prepare(stores, o_, index, failed_); });
    if (o_.warmup_ms) Window(true);
    Window(false);
    auto cpu = CpuMicros() - cpu_;
    if (o_.operation == "append") {
      // One lane owns each Chunk through its final append. Seal and check
      // every acknowledged byte outside the throughput and latency windows.
      EachOwner([&](Owner& owner, unsigned, Stores stores) {
        for (auto& t : owner.chunks) {
          auto& store = *stores[t.partition];
          Check(store.Seal(t.id, t.uid, Clock::UnixMicros()));
          for (uint64_t offset = 0; offset < o_.Capacity(); offset += o_.bytes) {
            if (Cancelled()) return;
            owner.Read(store, t, offset);
          }
        }
      });
    }
    return Report(cpu);
  }

 private:
  const Options& o_;                           // Fixed for all windows.
  const ChunkServerHost::Dispatch& dispatch_;  // Synchronous handoff once per RTC and phase.
  std::vector<Owner> owners_;                  // Only the owning thread updates its counters.
  std::atomic<bool> failed_{false};            // Cancels other workers even if setup fails before the start barrier.
  std::atomic<unsigned> ready_{0};             // Number of fibers ready to start this phase.
  std::atomic<uint64_t> start_{0};             // Shared monotonic start in microseconds, zero while arming.
  uint64_t cpu_ = 0;                           // Process CPU time at the beginning of the current window.

  bool Cancelled() const { return failed_.load(std::memory_order_relaxed) || ChunkServerHost::StopRequested(); }

  template <class F>
  void EachOwner(F fn) {
    Parallel(o_.rtc, failed_, [&](unsigned i) {
      Check(dispatch_(i, [&](Stores stores) -> Result {
        try {
          fn(owners_[i], i, stores);
          return {};
        } catch (const std::exception& e) {
          failed_ = true;
          return {Code::kInternal, e.what()};
        }
      }));
    });
    if (Cancelled()) throw std::runtime_error("local workload interrupted");
  }

  void Window(bool warmup) {
    ready_ = 0;
    start_ = 0;
    const bool append = o_.operation == "append";
    const auto ms = warmup ? o_.warmup_ms : o_.duration_ms;
    EachOwner([&](Owner& owner, unsigned rtc, Stores stores) {
      const unsigned lanes = o_.Callers(rtc);
      Parallel(lanes, failed_, [&](unsigned lane) {
        std::mt19937_64 rng(o_.seed + rtc * 1024 + lane + (warmup ? 0 : 65536));
        std::string block;
        if (append) block = owner.pattern;
        // Never block a Photon scheduler at a thread barrier. The last armed
        // caller publishes a common time after all private buffers are ready.
        if (++ready_ == o_.concurrency) start_ = Clock::MonotonicMicros() + 2000;
        while (!start_ || Clock::MonotonicMicros() < start_) {
          if (Cancelled()) return;
          photon::thread_usleep(25);
        }
        if (!rtc && !lane) cpu_ = CpuMicros();
        if (append) {
          for (size_t j = lane; j < owner.chunks.size(); j += lanes) {
            auto& t = owner.chunks[j];
            for (uint64_t offset = 0; offset < o_.Capacity(); offset += o_.bytes) {
              if (Cancelled()) return;
              auto tag = t.Marker(offset);
              std::memcpy(block.data(), &tag, sizeof(tag));
              const auto tick = Clock::MonotonicMicros();
              Check(stores[t.partition]->Append(t.id, t.uid, offset, block));
              owner.Record(tick, Clock::MonotonicMicros(), ChunkBuffer::Pages(offset, o_.bytes));
            }
          }
          return;
        }
        const auto deadline = start_.load() + uint64_t(ms) * 1000;
        for (uint64_t i = 0; ms || i < o_.iterations; ++i) {
          if (Cancelled()) return;
          const auto tick = Clock::MonotonicMicros();
          if (ms && tick >= deadline) break;
          const auto& t = owner.chunks[rng() % owner.chunks.size()];
          auto offset = (rng() % (o_.Capacity() / o_.bytes)) * o_.bytes;
          auto pages = owner.Read(*stores[t.partition], t, offset);
          const auto now = Clock::MonotonicMicros();
          if (warmup) continue;
          if (ms && now >= deadline) {
            ++owner.late;
            break;
          }
          owner.Record(tick, now, pages);
        }
      });
    });
  }

  std::string Report(uint64_t cpu) const;
};

std::string Workload::Report(uint64_t cpu) const {
  uint64_t ops = 0, pages = 0, drained = 0, last = 0;
  std::vector<uint64_t> bins(owners_.front().latency.size());
  for (const auto& owner : owners_) {
    if (!owner.completed) throw std::runtime_error("RTC completed no requests, increase duration-ms");
    ops += owner.completed;
    drained += owner.late;
    pages += owner.pages;
    last = std::max(last, owner.finish);
    for (size_t i = 0; i < bins.size(); ++i) bins[i] += owner.latency[i];
  }
  if ((o_.iterations && ops != uint64_t(o_.iterations) * o_.concurrency) ||
      (o_.operation == "append" && ops * o_.bytes != o_.WorkingSet()))
    throw std::runtime_error("incomplete workload");
  const uint64_t elapsed =
      o_.duration_ms ? uint64_t(o_.duration_ms) * 1000 : std::max<uint64_t>(1, last - start_.load());
  auto pct = [&](unsigned permille) {
    uint64_t count = 0;
    for (size_t i = 0; i < bins.size(); ++i)
      if ((count += bins[i]) * 1000 >= ops * permille) return i;
    return bins.size() - 1;
  };
  std::ostringstream out;
  out.precision(10);
  out << "{\"mode\":\"local\",\"backend\":\"spdk-aio\",\"direct_io\":true,\"operation\":\"" << o_.operation
      << "\",\"rtc_workers\":" << o_.rtc << ",\"partitions\":" << o_.partitions << ",\"io_depth\":" << o_.depth
      << ",\"aio_interrupts\":" << (o_.interrupts ? "true" : "false") << ",\"concurrency\":" << o_.concurrency
      << ",\"working_set_bytes\":" << o_.WorkingSet() << ",\"block_bytes\":" << o_.bytes << ",\"successful\":" << ops
      << ",\"drained\":" << drained << ",\"errors\":0,\"bytes\":" << ops * o_.bytes << ",\"seconds\":" << elapsed / 1e6
      << ",\"ops_s\":" << ops * 1e6 / elapsed << ",\"mib_s\":" << ops * 1e6 / elapsed * o_.bytes / (1 << 20)
      << ",\"pages_per_io\":" << double(pages) / ops << ",\"cpu_cores\":" << double(cpu) / elapsed
      << ",\"p50_us\":" << pct(500) << ",\"p95_us\":" << pct(950) << ",\"p99_us\":" << pct(990)
      << ",\"p999_us\":" << pct(999) << '}';
  return out.str();
}

std::string MeasureLocal(const Options& options, const ChunkServerHost::Dispatch& dispatch) {
  return Workload(options, dispatch).Run();
}
}  // namespace kytestore::bench::cs
