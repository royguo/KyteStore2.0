#include <photon/photon.h>
#include <photon/thread/thread.h>
#include <photon/thread/thread11.h>

#include <cassert>
#include <iostream>

#include "chunkserver/spdk_chunk.h"
#include "common/fault_injection.h"
#include "ut/common/chunk_instance.h"

namespace kytestore::tests::io_metrics {
using namespace kyte::v2::local;
class IoMetricsTest {
 public:
  template <typename Snapshot>
  static auto WaitForQueue(Snapshot snapshot) {
    const auto deadline = kytestore::SystemUtil::MonotonicMicros() + 5'000'000;
    auto queue = snapshot();
    while (queue.depth != 1 || queue.oldest_us < 10000) {
      assert(kytestore::SystemUtil::MonotonicMicros() < deadline);
      photon::thread_usleep(200);
      queue = snapshot();
    }
    return queue;
  }
  static void Run() {
    RtcEventRecorder recorder;
    recorder.Record("uncaptured");
    const auto& events = recorder.Start();
    assert(events.empty());
    recorder.Record("captured");
    assert(events.size() == 1 && events[0].stage == "captured" && events[0].tid == kytestore::SystemUtil::ThreadId());
    PhotonSpdkChunkFS fs;
    SpdkChunkOptions options;
    options.max_inflight_io = 1;
    options.chunk_bytes = 8ULL << 20;
    assert(fs.Initialize(options).ok());
    LocalChunkStore store(fs);
    assert(store.Create(1).ok());
    assert(store.Create(2).ok());
    const std::string data(8192, 'x');
    assert(store.Append(1, kytestore::tests::ObservedUid(store, 1), 0, data).ok());
    IoOperationMetrics first, second;
    // An actual exhausted SPDK DMA pool: one request waits, the independent
    // context remains untouched. No current-request TLS may be used here.
    PageBuffer held;
    assert(fs.AcquirePages(1, held).ok());
    Result result;
    bool done = false;
    auto* thread = photon::thread_create11([&] {
      // A non-DMA caller still uses the independently bounded IO staging pool.
      std::array<Page, 3> pages;
      IoTrace trace(&first, true);
      result = fs.ReadPages(1, 0, pages, &trace);
      done = true;
    });
    auto* join = photon::thread_enable_join(thread);
    const auto waiting = WaitForQueue([&] { return fs.GetIoResources().dma_wait; });
    assert(!done);
    assert(fs.GetIoResources().dma_live == 1 && fs.GetIoResources().dma_capacity == 1);
    assert(first.counters[size_t(IoCounter::DmaWaits)] == 1);
    assert(waiting.peak == 1 && waiting.bytes > 0);
    {
      IoTrace trace(&second, false);
      std::string out;
      assert(store.Read(2, 0, 0, out, &trace).ok());
    }
    held.Reset();
    photon::thread_join(join);
    assert(result.ok());
    assert(first.stages[size_t(IoStage::DmaAcquire)].sum_us >= 10000);
    assert(first.stages[size_t(IoStage::BackendIo)].count == 1);
    assert(first.stages[size_t(IoStage::IoResume)].count == 1);
    assert(first.counters[size_t(IoCounter::ReadBytes)] == 3 * kPageBytes);
    assert(second.sampled_requests == 0 && second.stages[size_t(IoStage::Chunk)].count == 0);
    assert(fs.GetIoResources().dma_live == 0);
    assert(!fs.GetIoResources().dma_wait.depth && !fs.GetIoResources().dma_wait.oldest_us);
    assert(first.sizes[size_t(IoSize::BackendRead)].count == 1);
    assert(first.sizes[size_t(IoSize::BackendRead)].sum_bytes == 3 * kPageBytes);
    // Size distributions and byte counters are independent of latency sampling.
    {
      IoTrace trace(&second, false);
      assert(store.Append(2, kytestore::tests::ObservedUid(store, 2), 0, data, &trace).ok());
    }
    assert(second.counters[size_t(IoCounter::WriteBytes)] == 3 * kPageBytes);
    assert(second.sizes[size_t(IoSize::BackendWrite)].sum_bytes == 3 * kPageBytes);
    assert(second.stages[size_t(IoStage::BackendIo)].count == 0);
#ifdef KYTE_ENABLE_FAULT_INJECTION
    Delays(fs, store, data);
#endif
    assert(fs.Close().ok());
    std::cout << "PASS explicit per-fiber metrics, bounded DMA wait, IO/callback split and sampling\n";
  }
#ifdef KYTE_ENABLE_FAULT_INJECTION
  class DelayGate {
   public:
    explicit DelayGate(const char* site) {
      kytestore::fault::Rule rule{site, 1000000, 0, 1};
      rule.before_delay = [this] {
        entered_.signal(1);
        assert(release_.wait(1, 5000000) == 0);
      };
      kytestore::fault::Configure(1, {rule});
    }
    ~DelayGate() { kytestore::fault::Reset(); }
    void WaitEntered() { assert(entered_.wait(1, 5000000) == 0); }
    void Release() { release_.signal(1); }

   private:
    photon::semaphore entered_;
    photon::semaphore release_;
  };
  static void Delay(const char* site) {
    kytestore::fault::Configure(1, {{site, 1000000, 0, 1, Code::kIoError, 20000}});
  }
  static void Pending(PhotonSpdkChunkFS& fs, LocalChunkStore& store, const std::string& data, uint64_t offset,
                      IoOperationMetrics& m, bool poll) {
    DelayGate gate(poll ? "spdk.poll" : "spdk.resume");
    Result result;
    auto* t = photon::thread_create11([&] {
      IoTrace trace(&m, true);
      result = store.Append(1, kytestore::tests::ObservedUid(store, 1), offset, data, &trace);
    });
    auto* join = photon::thread_enable_join(t);
    gate.WaitEntered();
    // Keep the specific stage suspended until the observer has actually seen its queue and age.
    const auto queue = WaitForQueue([&] {
      auto r = fs.GetIoResources();
      return poll ? r.io_pending : r.io_resume;
    });
    assert(queue.bytes > 0);
    const auto held = fs.GetIoResources();
    assert((poll ? held.io_resume : held.io_pending).depth == 0);
    gate.Release();
    photon::thread_join(join);
    assert(result.ok());
    const auto r = fs.GetIoResources();
    assert(!r.io_pending.depth && !r.io_resume.depth && !r.io_pending.oldest_us && !r.io_resume.oldest_us);
  }
  static void Delays(PhotonSpdkChunkFS& fs, LocalChunkStore& store, const std::string& data) {
    IoOperationMetrics poll, resume;
    Pending(fs, store, data, data.size(), poll, true);
    assert(poll.stages[size_t(IoStage::BackendIo)].sum_us >= 10000);
    assert(poll.stages[size_t(IoStage::IoResume)].count > 0);
    Pending(fs, store, data, 2 * data.size(), resume, false);
    assert(resume.stages[size_t(IoStage::IoResume)].sum_us >= 10000);
    assert(resume.stages[size_t(IoStage::BackendIo)].count > 0);
    PhotonChunkServerOptions options;
    options.metrics_sample_every = 1;
    PhotonChunkServer server(store, options);
    assert(server.Start().ok());
    PhotonChunkClient client;
    assert(client.Connect("127.0.0.1", server.port()).ok());
    const auto uid = ObservedUid(store, 2);
    Delay("rpc.receive");
    assert(client.Append(2, uid, data.size(), data).ok());
    kytestore::fault::Reset();
    auto snapshot = server.GetMetricsSnapshot();
    assert(snapshot.io[0].stages[size_t(IoStage::Receive)].sum_us >= 10000);
    assert(snapshot.io[0].stages[size_t(IoStage::Chunk)].count > 0);
    Delay("rpc.send");
    std::string out;
    assert(client.Read(2, 0, data.size(), out).ok());
    kytestore::fault::Reset();
    snapshot = server.GetMetricsSnapshot();
    assert(out == data && snapshot.io[1].stages[size_t(IoStage::Send)].sum_us >= 10000);
    // Hold the first writer across completion; a concurrent writer must wait,
    // then see the advanced offset. The two trace contexts stay independent.
    const auto before = snapshot.io[0].stages[size_t(IoStage::WriterWait)].sum_us;
    DelayGate gate("spdk.resume");
    Result a, b;
    auto* t = photon::thread_create11([&] { a = client.Append(2, uid, 2 * data.size(), data); });
    auto* join = photon::thread_enable_join(t);
    gate.WaitEntered();
    PhotonChunkClient other;
    assert(other.Connect("127.0.0.1", server.port()).ok());
    auto* waiter = photon::thread_create11([&] { b = other.Append(2, uid, 2 * data.size(), data); });
    auto* wait_join = photon::thread_enable_join(waiter);
    WaitForQueue([&] { return server.GetMetricsSnapshot().writer_wait; });
    assert(server.GetMetricsSnapshot().connections.active == 2);
    gate.Release();
    photon::thread_join(join);
    photon::thread_join(wait_join);
    assert(a.ok() && b.code == Code::kOffsetMismatch);
    snapshot = server.GetMetricsSnapshot();
    assert(snapshot.io[0].stages[size_t(IoStage::WriterWait)].sum_us - before >= 10000);
    assert(snapshot.writer_wait.depth == 0 && snapshot.writer_wait.peak == 1 && !snapshot.writer_wait.oldest_us);
    assert(fs.GetIoResources().dma_live == 0);
    client.Close();
    other.Close();
    server.Stop();
  }
#endif
};
int Entry(int, char**) {
  assert(photon::init(photon::INIT_EVENT_EPOLL, photon::INIT_IO_NONE) == 0);
  IoMetricsTest::Run();
  photon::fini();
  return 0;
}
}  // namespace kytestore::tests::io_metrics
