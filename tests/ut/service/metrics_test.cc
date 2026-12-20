#include "service/metrics.h"

#include <photon/photon.h>
#include <photon/thread/thread.h>

#include <cassert>
#include <iostream>

#include "chunkserver/file_chunk_fs.h"
#include "service/chunkserver_admin.h"
#include "service/maintenance_scheduler.h"
#include "transport/photon_chunk.h"
#include "ut/common/chunk_instance.h"
#include "ut/common/file_io_mock.h"

namespace kytestore::tests::metrics {
using namespace kyte::v2::local;
class MetricsTest {
 public:
  static void Reporter(const std::string& directory) {
    PhotonFileChunkFS fs(directory);
    assert(fs.Ready().ok());
    LocalChunkStore store(fs);
    PhotonChunkServerOptions rpc;
    rpc.metrics_sample_every = 1;
    PhotonChunkServer server(store, rpc);
    assert(server.Start().ok());
    MetricsOptions options;
    options.node = "unit";
    options.interval_seconds = 1;
    ChunkServerMetricsReporter reporter(server, options);
    MaintenanceScheduler scheduler;
    assert(
        scheduler
            .Start({{MaintenanceTask::Metrics, 1000000, [&](const std::atomic<bool>&) { return reporter.Collect(); }}})
            .ok());
    assert(!reporter.OpenMetrics());
    assert(reporter.Start(&scheduler).ok());
    assert(!reporter.Start().ok());
    ChunkServerAdminEndpoint endpoint(server, {}, &reporter);
    assert(endpoint.Execute("GET").find("metrics_interval_seconds=1") != std::string::npos);
    assert(endpoint.Execute("SET metrics_interval_seconds=3 max_control_qps=-2").starts_with("ERR"));
    assert(reporter.IntervalSeconds() == 1);
    assert(endpoint.Execute("SET max_control_qps=123 metrics_interval_seconds=0").starts_with("ERR"));
    assert(server.GetAdmissionConfig().control.max_qps != 123);
    assert(endpoint.Execute("SET metrics_interval_seconds=2").starts_with("OK"));
    assert(reporter.IntervalSeconds() == 2);
    assert(endpoint.Execute("SET metrics_interval_seconds=1").starts_with("OK"));
    assert(!reporter.SetIntervalSeconds(0).ok());
    assert(!reporter.SetIntervalSeconds(86401).ok());
    PhotonChunkClient client;
    assert(client.Connect("127.0.0.1", server.port()).ok());
    assert(client.Create(1).ok());
    assert(client.Create(1).code == Code::kAlreadyExists);
    assert(client.Append(1, kytestore::tests::ObservedUid(client, 1), 0, "metrics").ok());
    std::string result;
    assert(client.Read(1, 0, 7, result).ok() && result == "metrics");
    assert(client.Read(1, 7, 1, result).code == Code::kReadPastEnd);
    assert(client.Append(1, kytestore::tests::ObservedUid(client, 1), 0, "x").code == Code::kOffsetMismatch);
    photon::thread_usleep(1200000);
    const auto stats = server.GetMetricsSnapshot();
    assert(stats.operations[1].requests == 2 && stats.operations[1].completed == 2 && stats.operations[1].failed == 1);
    assert(stats.operations[2].bytes == 7 && stats.operations[3].bytes == 7);
    assert(stats.operations[3].latency.count == 2);
    // Failed RPCs do not add payload. A tail hit submits no backend read.
    for (const auto& op : stats.io) {
      const auto& size = op.sizes[size_t(IoSize::Request)];
      assert(size.count == 1 && size.sum_bytes == 7);
    }
    assert(stats.io[0].sizes[size_t(IoSize::BackendWrite)].sum_bytes == kPageBytes);
    assert(!stats.io[1].sizes[size_t(IoSize::BackendRead)].count);
    assert(stats.io[0].sampled_requests == 2 && stats.io[1].sampled_requests == 2);
    assert(stats.io[0].counters[size_t(IoCounter::ReceiveBytes)] == 8);
    assert(stats.io[0].counters[size_t(IoCounter::WriteBytes)] == kPageBytes);
    assert(stats.io[0].stages[size_t(IoStage::BackendIo)].count == 1);
    assert(stats.io[0].stages[size_t(IoStage::IoResume)].count == 0);  // libaio has no callback hook.
    assert(stats.io[0].stages[size_t(IoStage::Chunk)].count == 1);
    assert(stats.resources.io_pending.peak >= 1 && stats.resources.io_pending.entered >= 1 &&
           !stats.resources.io_pending.depth);
    assert(!stats.resources.io_pending.oldest_us);
    assert(stats.io[1].counters[size_t(IoCounter::TailHits)] == 1);
    assert(stats.errors[static_cast<size_t>(Code::kReadPastEnd)] == 1);
    const auto text = reporter.OpenMetrics();
    assert(text && text->find("operation=\"append\"") != text->npos);
    assert(text->find("queue=\"io_pending\"") != text->npos && text->find("queue=\"io_wait\"") == text->npos &&
           text->find("queue=\"dma_wait\"") == text->npos && text->find("queue=\"io_resume\"") == text->npos);
    assert(!server.GetMetricsSnapshot(false).resources.disk_allocation && stats.resources.disk_allocation);
    assert(reporter.Stats().published >= 2 && reporter.Stats().attempts == 0);
    // Real budget exhaustion during background encoding must preserve owner/RPC
    // liveness and recover on the next interval, not kill the metrics worker.
    const auto budget = kytestore::memory::GetBudgetSnapshot();
    const auto failures = reporter.Stats().encode_failures;
    assert(kytestore::memory::SetBudgetLimit(budget.used + 1024));
    photon::thread_usleep(1200000);
    kytestore::memory::SetBudgetLimit(budget.limit);
    assert(reporter.Stats().encode_failures > failures);
    photon::thread_usleep(1200000);
    assert(reporter.OpenMetrics());
    client.Close();
    scheduler.Stop();
    reporter.Stop();
    reporter.Stop();
    assert(!reporter.OpenMetrics());
    // Startup errors release the worker and its explicit reservation.
    options.node.clear();
    ChunkServerMetricsReporter invalid(server, options);
    assert(!invalid.Start().ok());
    options.node = "unit";
    options.remote_write_url = "http://127.0.0.1:1/api/v1/write";
    options.bearer_token_file = directory + "/missing-token";
    ChunkServerMetricsReporter missing(server, options);
    assert(missing.Start().code == Code::kInvalidArgument);
    server.Stop();
  }
};
int Entry(int argc, char** argv) {
  assert(argc == 2);
  assert(photon::init(photon::INIT_EVENT_EPOLL, kytestore::tests::file_io_mock::Engine()) == 0);
  MetricsTest::Reporter(argv[1]);
  photon::fini();
  std::cout << "PASS metrics protocol, histograms, stale markers, RPC counters, owner snapshots, logging, interval "
               "transactions and lifecycle\n";
  return 0;
}
}  // namespace kytestore::tests::metrics
