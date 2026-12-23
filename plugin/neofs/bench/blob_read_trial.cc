// Read the same seeded bytes as neofs_trial without involving NM. One
// producer per handle recycles only completed requests, including inline
// completions. Buffers belong to the slot until all its ranges are verified.
#include <barrier>
#include <condition_variable>
#include <ctime>
#include <deque>
#include <mutex>
#include <random>
#include <thread>

#include "budget.h"
#include "format/back_pointer.h"
#include "resources.h"
#include "sdk/io/blob_io.h"
#include "trial_sample.h"

namespace neofs::sdk::bench {
struct Geometry {
  size_t mib;       // Total logical MiB, evenly split between Blobs.
  size_t seconds;   // Offer requests for this many seconds, then drain.
  size_t block;     // Logical bytes per random range.
  size_t depth;     // Logical ranges across all handles.
  size_t pack;      // Ranges submitted in one call.
  size_t pad;       // Simulated reverse header bytes per 4 KiB, or zero.
  size_t handles;   // Concurrent producers, each using a distinct read handle.
  size_t blobs;     // Distinct backing objects with separate stamps.
  size_t replicas;  // Physical replicas created for this run.
  bool sequential;  // Walk each block once, in increasing address order.
  size_t Address(size_t logical) const { return logical / stamp * (stamp + pad); }

  void Image(std::string& data, size_t id, uint64_t offset, size_t length, bool seed = false) const {
    if (!pad) return Fill(data, id, offset, length, 0);
    data.resize(Address(length) - (seed ? 0 : pad));
    for (size_t p = 0; p < length; p += stamp) {
      auto* dest = data.data() + Address(p);
      if (seed || p) {
        std::memset(dest - (seed ? 0 : pad), 0, pad);
      }
      FillBlock(dest + (seed ? pad : 0), id, offset + p, stamp, 0);
    }
  }
};

static kytestore::BlobId Create(kytestore::Sdk& sdk, const Geometry& g, uint16_t ns, const std::string& name,
                                size_t id) {
  kytestore::BlobCreateOptions co;
  co.namespace_id = ns;
  co.replica_count = g.replicas;
  co.capacity_bytes = 4ull << 30;
  const auto object_name = name + "-" + std::to_string(id);
  co.blob_name = object_name;
  kytestore::BlobId blob;
  Check(sdk.CreateBlob(co, blob), "create");
  return blob;
}

static kytestore::BlobId Seed(kytestore::Sdk& sdk, const Geometry& g, uint16_t ns, const std::string& name, size_t id) {
  auto blob = Create(sdk, g, ns, name, id);
  kytestore::BlobHandle writer;
  Check(sdk.OpenBlob(blob, kytestore::BlobOpenMode::Append, writer), "open-writer");
  std::string data;
  const uint64_t size = g.mib / g.blobs * large;
  for (uint64_t pos = 0; pos < size; pos += large) {
    g.Image(data, id, pos, large, true);
    kytestore::BlobAppendResult ack{};
    Check(writer.Append(data, ack), "seed");
    Require(ack.offset == g.Address(pos) && ack.length == data.size(), "seed-ack");
  }
  uint64_t end = 0;
  Check(writer.SyncBlobMeta(end), "publish");
  Require(end == g.Address(size), "seed-eof");
  Check(writer.Close(), "close-writer");
  return blob;
}

struct Slot;
struct Completed {
  std::mutex mutex;                 // Serializes inline and worker callbacks.
  std::condition_variable changed;  // Producer sleeps only when no results are ready.
  std::vector<Slot*> ready;         // Preallocated, one entry per outstanding request.
};
struct Slot final : kytestore::BlobCompletion {
  Completed* sink = nullptr;                     // Valid until all issued requests drain.
  std::vector<kytestore::BlobReadRange> ranges;  // Descriptors borrowed by the SDK.
  std::string output;                            // Disjoint fixed-size regions, allocated before timing.
  Clock::time_point tick;                        // Submission time of this generation.
  Status status;                                 // Overall result, checked before individual ranges.
  void Done(Status s) noexcept override {
    std::lock_guard lock(sink->mutex);
    status = s;
    sink->ready.push_back(this);
    if (sink->ready.size() == 1) sink->changed.notify_one();
  }
};

static void Read(kytestore::BlobHandle& handle, const Geometry& g, size_t index, std::barrier<>& gate,
                 const Clock::time_point& start, Sample& sample) {
  const auto id = index % g.blobs, length = g.Address(g.block) - g.pad;
  const auto positions = g.mib / g.blobs * large / g.block;
  const size_t window = g.depth / g.handles / g.pack;
  Completed sink;
  std::vector<Slot*> ready;
  ready.reserve(window);
  sink.ready.reserve(window);
  std::vector<Slot> slots(window);
  for (auto& slot : slots) {
    slot.sink = &sink;
    slot.output.resize(length * g.pack);
    slot.ranges.resize(g.pack);
  }
  std::string expected;
  std::mt19937_64 random(uint64_t{EnvironmentNumber("NEOFS_BENCH_RANDOM_SEED", 7289)} + index);
  // Resolve the map outside the measured window, without warming a data cache.
  for (size_t pos = 0; pos < g.mib / g.blobs * large; pos += 16 * large) {
    size_t n = 0;
    Check(handle.PRead(g.Address(pos) + g.pad, slots.front().output.data(), length, n), "warm");
    Require(n == length, "warm-size");
  }
  size_t issued = 0;
  auto issue = [&](Slot& slot) {
    for (size_t i = 0; i < g.pack; ++i) {
      const auto pos = (g.sequential ? issued++ : random() % positions) * g.block;
      slot.ranges[i] = {g.Address(pos) + g.pad, slot.output.data() + i * length, length, 0, {}};
    }
    auto& r = slot.ranges.front();
    slot.tick = Clock::now();
    Check(g.pack == 1 ? handle.PReadAsync(r.offset, r.buffer, length, r.bytes_read, slot)
                      : handle.MultiPReadAsync(slot.ranges.data(), g.pack, slot),
          "submit");
  };
  gate.arrive_and_wait();
  gate.arrive_and_wait();
  const auto stop = start + std::chrono::seconds(g.seconds);
  size_t outstanding = g.sequential ? std::min(window, positions / g.pack) : window;
  for (size_t i = 0; i < outstanding; ++i) issue(slots[i]);
  while (outstanding) {
    {
      std::unique_lock lock(sink.mutex);
      sink.changed.wait(lock, [&] { return !sink.ready.empty(); });
      ready.swap(sink.ready);
    }
    for (auto* p : ready) {
      Check(p->status, "callback");
      sample.Add(p->tick, g.block * g.pack, g.pack);
      for (const auto& r : p->ranges) {
        const auto logical = (r.offset - g.pad) / (stamp + g.pad) * stamp;
        g.Image(expected, id, logical, g.block);
        Require(!r.status.code && r.bytes_read == length && std::memcmp(r.buffer, expected.data(), length) == 0,
                "content");
      }
      if (g.sequential ? issued < positions : Clock::now() < stop)
        issue(*p);
      else
        --outstanding;
    }
    ready.clear();
  }
}

// One ordered stream per new Blob. Account only for acknowledgements of
// real block-sized appends and include the final published length in time.
static void Append(kytestore::BlobHandle& handle, const Geometry& g, size_t id, std::barrier<>& gate, Sample& sample) {
  struct Pending {
    std::string bytes;                  // Borrowed by the transport until its callback fires.
    kytestore::BlobAppendResult ack{};  // Assert the physical append order.
    Clock::time_point start;            // Submission timestamp.
    internal::BlobIo io;                // Drain before releasing the payload.
  };
  std::deque<Pending> queue;
  const auto size = g.mib / g.blobs * large;
  uint64_t completed = 0;
  auto drain = [&] {
    auto& next = queue.front();
    Check(next.io.Wait(), "append-reply");
    Require(next.ack.offset == completed && next.ack.length == g.block, "append-order");
    sample.Add(next.start, g.block);
    queue.pop_front();
    completed += g.block;
  };
  gate.arrive_and_wait();
  gate.arrive_and_wait();
  for (uint64_t at = 0; at < size; at += g.block) {
    if (queue.size() == g.depth / g.handles) drain();
    auto& next = queue.emplace_back();
    Fill(next.bytes, id, at, g.block, 0);
    next.start = Clock::now();
    next.io.Start([&](auto& done) { return handle.AppendAsync(next.bytes, next.ack, done); });
  }
  while (!queue.empty()) drain();
  uint64_t end = 0;
  Check(handle.SyncBlobMeta(end), "append-sync");
  Require(end == size && completed == size, "append-length");
}

static int Run(int argc, char** argv) {
  Require(argc == 12 || argc == 14,
          "CO NAME TOTAL_MIB SECONDS BLOCK DEPTH PACK PAD HANDLES BLOBS REPLICAS [PHASE START_MS]");
  const std::string phase = argc == 14 ? argv[12] : "blob-read";
  const bool append = phase == "file-append", scan = phase == "file-read", create = phase == "file-seed";
  const bool legacy = argc == 12;
  const auto epoch = legacy ? 0 : std::stoll(argv[13]);
  const std::string name = argv[2];
  const Geometry g{
      std::stoul(argv[3]), std::stoul(argv[4]), std::stoul(argv[5]),  std::stoul(argv[6]),  std::stoul(argv[7]),
      std::stoul(argv[8]), std::stoul(argv[9]), std::stoul(argv[10]), std::stoul(argv[11]), scan};
  Require(name.starts_with("trial-") && g.mib && g.mib <= 16384 && g.seconds && g.seconds <= 120 &&
              (g.block == stamp || g.block == 65536) && g.depth && g.depth <= kMaxReadBatch && g.pack &&
              g.pack <= KYTESTORE_BLOB_MAX_READ_RANGES && (g.pad == 0 || g.pad == kDataHeader) && g.handles &&
              g.handles <= 64 && g.blobs && g.blobs <= g.handles && g.mib % g.blobs == 0 && g.handles % g.blobs == 0 &&
              g.depth % (g.handles * g.pack) == 0 && g.depth / g.handles / g.pack < 256 &&
              g.depth / g.handles * g.Address(g.block) < (128u << 20) && (g.replicas == 1 || g.replicas == 3),
          "geometry");
  Require(legacy ||
              ((scan || append || create || phase == "file-random") && g.blobs == g.handles && !g.pad &&
               g.mib / g.blobs <= 256 && (g.mib / g.blobs * large / g.block) % g.pack == 0 && (!append || g.pack == 1)),
          "file-geometry");
  Options o;
  ConfigureClient(o);
  o.coordinator_endpoints = argv[1];
  o.connections.blob_io_threads = EnvironmentNumber("NEOFS_BENCH_IO_THREADS", 0);
  o.connections.blob_max_inflight_rpcs = EnvironmentNumber("NEOFS_BENCH_INFLIGHT", 0);
  o.connections.blob_connections_per_disk = EnvironmentNumber("NEOFS_BENCH_DISK_CONNECTIONS", 0);
  o.async_read_depth = std::max<size_t>(32, g.depth);
  Resources resources;
  Check(SizeResources(o, AvailableResources(), false, resources), "resources");
  kytestore::SdkOptions opts{o.coordinator_endpoints};
  resources.ConfigureBlob(opts);
  kytestore::Sdk sdk;
  Check(sdk.Initialize(opts), "initialize");
  std::vector<kytestore::BlobId> ids;
  for (size_t i = 0; i < g.blobs; ++i) {
    if (legacy || create)
      ids.push_back(Seed(sdk, g, o.namespace_id, name, i));
    else if (append)
      ids.push_back(Create(sdk, g, o.namespace_id, name, i));
    else {
      kytestore::BlobId id;
      Check(sdk.LookupBlobId(name + "-" + std::to_string(i), id, o.namespace_id), "lookup");
      ids.push_back(id);
    }
  }
  if (create) {
    std::printf("{\"phase\":\"file-seed\",\"blobs\":%lu}\n", g.blobs);
    return 0;
  }
  std::vector<kytestore::BlobHandle> handles(g.handles);
  std::vector<Sample> samples(g.handles);
  std::vector<std::thread> tasks;
  Clock::time_point start;
  std::barrier gate(g.handles + 1);
  std::clock_t cpu = 0;
  int64_t wall = 0;
  for (size_t i = 0; i < g.handles; ++i) {
    Check(sdk.OpenBlob(ids[i % g.blobs], append ? kytestore::BlobOpenMode::Append : kytestore::BlobOpenMode::ReadOnly,
                       handles[i]),
          "open-handle");
    tasks.emplace_back([&, i] {
      if (append)
        Append(handles[i], g, i, gate, samples[i]);
      else
        Read(handles[i], g, i, gate, start, samples[i]);
    });
  }
  // A second rendezvous publishes the timestamps after every map is warm.
  gate.arrive_and_wait();
  if (epoch) {
    auto until = std::chrono::system_clock::time_point(std::chrono::milliseconds(epoch));
    auto now = std::chrono::system_clock::now();
    Require(until > now && until - now < 900s, "missed-start");
    std::this_thread::sleep_until(until);
  }
  wall = std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::system_clock::now().time_since_epoch())
             .count();
  cpu = std::clock();
  start = Clock::now();
  gate.arrive_and_wait();
  for (auto& t : tasks) t.join();
  const auto elapsed = Us(start);
  const auto used = uint64_t((std::clock() - cpu) * 1e6 / CLOCKS_PER_SEC);
  Sample sum;
  for (auto& s : samples) sum.Merge(s);
  for (auto& h : handles) Check(h.Close(), "close-handle");
  if (legacy)
    for (auto id : ids) Check(sdk.DeleteBlob(id), "cleanup");
  if (scan || append) Require(sum.bytes == g.mib * large && sum.ops == g.mib * large / g.block, "short-pass");
  Require(sum.calls > 0 && sum.ops == sum.calls * g.pack, "missing-completion");
  std::printf(
      "{\"phase\":\"%s\",\"start_ms\":%ld,\"client_cpu_us\":%lu,\"io_bytes\":%lu,\"ops\":%lu,\"elapsed_us\":%lu,"
      "\"depth\":%lu,\"pack\":%lu,\"pad\":%lu,\"handles\":%lu,\"blobs\":%lu,\"replicas\":%lu,\"requests\":%lu,"
      "\"workers\":%u,\"max_rpcs\":%u,\"total_us\":%lu,\"hist\":[",
      phase.c_str(), wall, used, g.block, sum.ops, elapsed, g.depth, g.pack, g.pad, g.handles, g.blobs, g.replicas,
      sum.calls, opts.io_threads, opts.max_inflight_rpcs, sum.total_us);
  for (size_t i = 0; i < sum.hist.size(); ++i) std::printf("%s%lu", i ? "," : "", sum.hist[i]);
  std::puts("]}");
  return 0;
}
}  // namespace neofs::sdk::bench
int main(int argc, char** argv) { return neofs::sdk::bench::Run(argc, argv); }
