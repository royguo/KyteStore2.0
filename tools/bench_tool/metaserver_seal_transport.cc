#include <algorithm>
#include <atomic>
#include <barrier>
#include <chrono>
#include <iostream>
#include <thread>

#include "../../src/metaserver/chunk_control.h"
#include "common/system_util.h"
#include "metaserver/service.h"

namespace kytestore::benchmarks::seal {
using namespace kyte::meta;
using Clock = std::chrono::steady_clock;

static void Check(const auto& status) {
  if (!status.ok()) throw std::runtime_error(status.message);
}
static int Run(std::string seeds, std::string_view route, bool freeze, unsigned count, unsigned callers,
               uint64_t base) {
  std::vector<ChunkServerEndpoint> endpoints;
  Check(kyte::coordinator::MembershipPolicy::ParseEndpoints(seeds, endpoints));
  kyte::coordinator::CoordinatorClient coordinator(endpoints);
  kyte::coordinator::ServiceDirectory directory;
  Check(coordinator.Discover(directory));
  std::vector<kyte::coordinator::LiveDisk> disks;
  Check(coordinator.ListDisks({{}, 128}, disks));
  if (disks.empty()) throw std::runtime_error("empty benchmark topology");
  const Call call{directory.cluster_id, 3'000'000};
  kyte::meta::ChunkControl ms(coordinator, seeds, callers);
  kytestore_io_pool* runtime = nullptr;
  if (kytestore_io_pool_create(2, callers, &runtime)) throw std::runtime_error("client runtime failed");
  std::unique_ptr<kytestore_io_pool, decltype(&kytestore_io_pool_destroy)> owner(runtime, kytestore_io_pool_destroy);
  std::vector<std::unique_ptr<client::PooledChunkClient>> writers;
  auto options = [&](size_t i) {
    ChunkSdkOptions o;
    o.target = {disks[i].node_id, disks[i].disk_id};
    o.host = disks[i].endpoint.ip;
    o.port = disks[i].endpoint.port;
    o.max_connections = std::min(callers, ServiceOptions::kPhysicalPerDisk);
    o.timeout_us = call.timeout_us;
    return o;
  };
  for (size_t i = 0; i < disks.size(); ++i) {
    auto writer = std::make_unique<client::PooledChunkClient>();
    Check(writer->OpenBound(options(i), runtime));
    writers.push_back(std::move(writer));
  }
  constexpr size_t bytes = 4096;
  const std::string input(bytes, 'x');
  std::vector<ReplicaWorkTarget> targets(count);
  for (unsigned i = 0; i < count; ++i) {
    auto d = i % disks.size();
    auto& target = targets[i];
    auto& slot = target.replica;
    target.chunk = {base + i, 0, 1};
    slot.target = options(d).target;
    slot.unit_chunk_id = base + i;
    Check(
        writers[d]->CreateUnit(slot.unit_chunk_id, 8192, ReplicaType::Replica, KYTESTORE_NO_EC_SHARD, slot.unique_id));
    Check(writers[d]->AppendChunk(slot.unit_chunk_id, slot.unique_id, 0, input));
  }
  std::barrier start(callers + 1);
  std::vector<std::thread> threads;
  std::vector<std::exception_ptr> errors(callers);
  std::vector<uint64_t> samples(count);
  for (unsigned t = 0; t < callers; ++t)
    threads.emplace_back([&, t] {
      start.arrive_and_wait();
      try {
        // At depth eight each of four disks receives exactly two calls in flight on every route.
        for (unsigned i = t; i < count; i += callers) {
          const auto before = Clock::now();
          auto d = i % disks.size();
          const auto& target = targets[i];
          const auto& slot = target.replica;
          if (route == "ms") {
            if (freeze) {
              FenceReceipt receipt;
              Check(ms.FenceTail(call, {target, {1, 1}}, receipt));
              if (receipt.stable.unique_id != slot.unique_id || receipt.stable.length != bytes)
                throw std::runtime_error("wrong frozen MS receipt");
            } else {
              WorkEvidence evidence;
              Check(ms.ApplyWork(call, {{i + 1, 1, 1}, {call.cluster_id, 1}, target, SealWork{bytes, 1}}, evidence));
              const auto& receipt = std::get<UnitWorkReceipt>(evidence);
              if (!receipt.durable || receipt.physical_end != bytes) throw std::runtime_error("invalid MS receipt");
            }
          } else {
            ChunkSdk cold;
            ChunkSdk* disk = writers[d].get();
            if (route == "cold") {
              kyte::coordinator::ChunkServerEndpoint ep;
              Check(coordinator.Resolve(slot.target.node_id, slot.target.disk_id, ep, call.timeout_us));
              auto o = options(d);
              o.max_connections = 1;
              o.host = ep.ip;
              o.port = ep.port;
              Check(cold.Open(o));
              disk = &cold;
            }
            if (freeze) {
              ChunkInfo info{};
              Check(disk->FreezeChunk(slot.unit_chunk_id, slot.unique_id, {1, 1}, info));
              if (info.observed_size != bytes || info.unique_id != slot.unique_id || !info.lifecycle_chunk_journal_sn)
                throw std::runtime_error("wrong frozen direct receipt");
            } else {
              auto r = disk->SealChunk(slot.unit_chunk_id, {bytes, 1, 1, slot.unique_id});
              Check(r);
              if (r.info.observed_eof != bytes) throw std::runtime_error("wrong sealed end");
            }
          }
          samples[i] = std::chrono::duration_cast<std::chrono::microseconds>(Clock::now() - before).count();
        }
      } catch (...) {
        errors[t] = std::current_exception();
      }
    });
  const auto before = Clock::now();
  start.arrive_and_wait();
  for (auto& thread : threads) thread.join();
  const double seconds = std::chrono::duration<double>(Clock::now() - before).count();
  for (const auto& e : errors)
    if (e) std::rethrow_exception(e);
  for (unsigned i = 0; i < count; ++i) {
    const auto& slot = targets[i].replica;
    ChunkInfo info{};
    auto& disk = *writers[i % disks.size()];
    Check(disk.GetChunkInfo(slot.unit_chunk_id, info));
    if (info.phase != (freeze ? KYTESTORE_PHASE_FROZEN : KYTESTORE_PHASE_SEALED) || info.unique_id != slot.unique_id ||
        info.observed_size != bytes)
      throw std::runtime_error("final state mismatch");
    if (freeze) Check(disk.SealChunk(slot.unit_chunk_id, {bytes, 1, 1, slot.unique_id, {1, 1}}));
    Check(disk.DeleteChunk(slot.unit_chunk_id, slot.unique_id));
  }
  std::ranges::sort(samples);
  std::cout << route << ',' << (freeze ? "freeze" : "seal") << ',' << disks.size() << ',' << callers << ',' << count
            << ',' << count / seconds << ',' << samples[(count - 1) / 2] << ',' << samples[(count * 99 - 1) / 100]
            << '\n';
  kyte::protocol::OpenMetricsCounters metrics;
  ms.ConnectionMetrics(metrics);
  std::cerr << metrics.Finish();
  return 0;
}
}  // namespace kytestore::benchmarks::seal
int main(int argc, char** argv) try {
  uint64_t count, callers, base;
  if (argc != 7 ||
      (std::string_view(argv[2]) != "cold" && std::string_view(argv[2]) != "ms" &&
       std::string_view(argv[2]) != "writer") ||
      (std::string_view(argv[3]) != "seal" && std::string_view(argv[3]) != "freeze") ||
      !kytestore::SystemUtil::ParseUnsigned(argv[4], count) || !count || count > 4096 ||
      !kytestore::SystemUtil::ParseUnsigned(argv[5], callers) || !callers || callers > 32 ||
      !kytestore::SystemUtil::ParseUnsigned(argv[6], base) || !base || base > UINT64_MAX - count)
    throw std::invalid_argument(
        "expected private COORDINATOR_ENDPOINT cold|ms|writer seal|freeze COUNT CALLERS FIRST_CHUNK_ID");
  return kytestore::benchmarks::seal::Run(argv[1], argv[2], std::string_view(argv[3]) == "freeze", count, callers,
                                          base);
} catch (const std::exception& e) {
  std::cerr << e.what() << '\n';
  return 1;
}
