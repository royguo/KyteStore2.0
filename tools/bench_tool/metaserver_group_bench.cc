#include <algorithm>
#include <atomic>
#include <barrier>
#include <chrono>
#include <iostream>
#include <numeric>
#include <stdexcept>
#include <thread>

#include "../../tests/ut/common/metaserver_fixture.h"
#include "common/system_util.h"
#include "metaserver/sql_store.h"

namespace kytestore::benchmarks::groups {
using namespace tests::meta_fixture;
using Clock = std::chrono::steady_clock;
static constexpr uint64_t kUnitBytes = UINT64_C(64) << 20;

static void Check(const auto& status) {
  if (!status.ok()) throw std::runtime_error(status.message);
}
static void Require(bool valid, const char* reason) {
  if (!valid) throw std::runtime_error(reason);
}
static unsigned RetryBusy(size_t seed, auto execute) {
  const auto deadline = Clock::now() + std::chrono::seconds(30);
  for (unsigned retries = 0;; ++retries) {
    const auto s = execute();
    if (s.ok()) return retries;
    if (s.code != KYTESTORE_BUSY || Clock::now() >= deadline) Check(s);
    std::this_thread::sleep_for(std::chrono::microseconds(80 + (seed + retries * 439) % 2500));
  }
}

struct Writer {
  BlobId blob;                       // Distinct Blob in this trial's cluster.
  SessionLease lease;                // Session owning the exclusive writer.
  Decision<WriteView> opened;        // First private candidate returned by OpenWrite.
  WriterPosition position;           // Lease and map revision used to prepare its successor.
  CommittedChunkGroup first, next;   // MS publication replies in logical order.
  PreparedChunkGroup candidate;      // Private successor placement and its creation tag.
  CommitChunkGroupRequest bindings;  // Staged UID or UAW evidence for the upcoming publication.
  TailProgress progress;             // Full predecessor with synthetic per-unit EOFs.
};

static Mutation Operation(const Call& call, size_t blob, unsigned step) { return {call, {blob + 1, step + 1}}; }

// Use the fixture's receipt format and actual bound UIDs. Extend one complete stripe to the full unit EOF
// outside the timer so the study can measure a full group boundary without generating its user bytes.
static TailProgress FullProgress(Faults& faults, const ChunkPlan& plan) {
  ChunkClient chunks(faults);
  const auto bytes = plan.replica_type == ReplicaType::Replica ? 4096u : plan.ec.stripe_size_bytes;
  auto tail = chunks.Write(plan, std::string(bytes, 'x'));
  tail.confirmed_length = plan.capacity_bytes;
  if (tail.uaw) {
    tail.uaw->protected_length = tail.uaw->parity_prefix = plan.capacity_bytes;
    for (auto& unit : tail.uaw->units)
      if (unit.unit.role != UnitRole::Redo) unit.valid_end = plan.unit_capacity_bytes;
  } else {
    for (auto& r : tail.receipts) {
      auto& a = r.append;
      a.expect_offset = a.assigned_offset = plan.unit_capacity_bytes - a.request_length;
      a.observed_eof = plan.unit_capacity_bytes;
    }
  }
  return tail;
}

template <class F>
static void Measure(std::string_view phase, Fixture& f, unsigned callers, size_t count, F execute) {
  std::vector<uint64_t> times(count);
  std::vector<unsigned> retries(count);
  std::vector<std::exception_ptr> errors(callers);
  std::vector<std::thread> threads;
  std::atomic<size_t> next{0};
  std::barrier start(callers + 1);
  for (unsigned t = 0; t < callers; ++t) {
    threads.emplace_back([&, t] {
      auto& ms = t % 2 ? *f.b : *f.a;
      start.arrive_and_wait();
      try {
        for (size_t i; (i = next.fetch_add(1)) < count;) {
          const auto begin = Clock::now();
          retries[i] = RetryBusy(i * 47 + t * 79, [&] { return execute(ms, i + 2); });
          times[i] = std::chrono::duration_cast<std::chrono::microseconds>(Clock::now() - begin).count();
        }
      } catch (...) {
        errors[t] = std::current_exception();
      }
    });
  }
  const auto utc = std::chrono::system_clock::now();
  const auto begin = Clock::now();
  start.arrive_and_wait();
  for (auto& t : threads) t.join();
  const double seconds = std::chrono::duration<double>(Clock::now() - begin).count();
  for (auto& e : errors)
    if (e) std::rethrow_exception(e);
  std::ranges::sort(times);
  std::cout << phase << ',' << count << ',' << count / seconds << ',' << times[(count - 1) / 2] << ','
            << times[(99 * count - 1) / 100] << ',' << std::accumulate(retries.begin(), retries.end(), uint64_t{0})
            << ',' << std::chrono::duration_cast<std::chrono::microseconds>(utc.time_since_epoch()).count() << ','
            << seconds << std::endl;
}

static int Run(std::string_view layout, unsigned callers, size_t count, bool drain_seals) {
  ReplicaType type;
  kytestore::EcLayout ec{};
  if (layout == "replica3")
    type = ReplicaType::Replica;
  else if (layout == "aw8_3")
    type = ReplicaType::EcAw;
  else if (layout == "uaw8_3" || layout == "uaw4_2") {
    type = ReplicaType::EcUaw;
    if (layout == "uaw4_2") ec = {4, 2, 512u << 10};
  } else
    throw std::invalid_argument("expected replica3, aw8_3, uaw8_3 or uaw4_2");
  kyte::metastore::MetaStoreOptions opts;
  Check(kyte::metastore::MetaStoreOptions::FromEnvironment(opts));
  Require(opts.backend == "postgres", "the group benchmark requires PostgreSQL");
  opts.pool_size = (callers + 1) / 2;
  SqlMetadataStore first(opts, 7), second(opts, 7);
  Check(first.ApplySchema());
  Fixture f(first, second, 7);
  if (layout == "uaw4_2") {
    // Each of the eight UAW slots must select a different host even when each host advertises 16 disks.
    f.coordinator.disks.clear();
    for (unsigned i = 0; i < 128; ++i)
      f.coordinator.disks.push_back({"node" + std::to_string(i / 16),
                                     "disk" + std::to_string(100 + i),
                                     {"127.0.0.1", static_cast<uint16_t>(2000 + i)},
                                     i + 1});
  }
  Check(first.Run(f.call, false, [](Transaction& tx) -> Status {
    Require(tx.Keys({Table::Blob}, {Table::Blob, UINT64_MAX}, 1).empty(), "benchmark cluster already contains Blobs");
    return {};
  }));
  f.options.unit_capacity = f.options.redo_capacity = kUnitBytes;
  f.options.session_lease_us = 600'000'000;
  f.options.placement_refresh_us = 60'000'000;
  f.call.timeout_us = 30'000'000;
  f.Restart();

  const uint64_t blob_capacity = (layout == "uaw4_2" ? UINT64_C(4) : UINT64_C(2)) << 30;
  std::vector<Writer> writers(count + 2);
  for (size_t i = 0; i < writers.size(); ++i) {
    auto& ms = i % 2 ? *f.b : *f.a;
    auto& w = writers[i];
    const auto name = "rotation/" + std::to_string(i);
    const BlobCreateOptions options{blob_capacity, type, name, ec, uint16_t(type == ReplicaType::Replica ? 3 : 0)};
    RetryBusy(i, [&] { return ms.CreateBlob(Operation(f.call, i, 0), options, w.blob); });
    RetryBusy(i, [&] { return ms.CreateSession(Operation(f.call, i, 1), name, w.lease); });
  }
  // Warm each MS with a separate writer at every phase. CS evidence is constructed sequentially between phases.
  const auto phase = [&](std::string_view label, auto execute) {
    RetryBusy(0, [&] { return execute(*f.a, 0); });
    RetryBusy(1, [&] { return execute(*f.b, 1); });
    Measure(label, f, callers, count, execute);
  };
  std::cout << "phase,calls,calls_per_s,p50_us,p99_us,busy_retries,start_unix_us,seconds\n";
  phase("open_first", [&](Service& ms, size_t i) {
    auto& w = writers[i];
    return ms.OpenWrite(Operation(f.call, i, 2), w.blob, w.lease.session_id, w.opened);
  });
  for (auto& w : writers) {
    const auto& view = std::get<WriteView>(w.opened);
    Require(view.candidate.has_value() && !view.append_offset, "missing initial placement");
    const auto& group = *view.candidate;
    w.position = {view.owner, view.view.state.map_version, 0};
    w.bindings = {{w.position, {}}, group.plan.key, {}, f.chunks.CreateUnits(group), true};
  }
  phase("commit_first", [&](Service& ms, size_t i) {
    return ms.CommitChunkGroup(Operation(f.call, i, 3), writers[i].bindings, writers[i].first);
  });
  for (auto& w : writers) {
    Require(w.first.active.key == w.bindings.candidate && !w.first.append_offset, "incorrect first publication");
    w.position.map_version = w.first.map_version;
    w.progress = FullProgress(f.faults, w.first.active);
  }
  phase("prepare_next", [&](Service& ms, size_t i) {
    auto& w = writers[i];
    return ms.PrepareChunkGroup(Operation(f.call, i, 4), {w.position, w.first.active.key}, w.candidate);
  });
  for (auto& w : writers) {
    const auto& group = w.candidate;
    Require(group.predecessor == w.first.active.key && group.creation_tag, "incorrect successor placement");
    w.bindings = {{w.position, w.progress}, group.plan.key, group.predecessor, f.chunks.CreateUnits(group), true};
  }
  phase("commit_next", [&](Service& ms, size_t i) {
    return ms.CommitChunkGroup(Operation(f.call, i, 5), writers[i].bindings, writers[i].next);
  });
  phase("lookup_name", [&](Service& ms, size_t i) {
    BlobId id;
    auto s = ms.LookupBlobId(f.call, "rotation/" + std::to_string(i), id);
    const auto expected = writers[i].blob;
    if (s.ok()) Require(id.high == expected.high && id.low == expected.low, "incorrect name binding");
    return s;
  });
  phase("stat_blob", [&](Service& ms, size_t i) {
    const auto& w = writers[i];
    BlobState state;
    auto s = ms.StatBlob(f.call, w.blob, state);
    if (s.ok())
      Require(state.blob.high == w.blob.high && state.blob.low == w.blob.low &&
                  state.sealed_prefix_end == w.progress.confirmed_length && state.open_tail &&
                  state.open_tail->plan.key == w.next.active.key,
              "incorrect published boundaries");
    return s;
  });
  // Read through the other service and replay each publication outside the timer. A failed check invalidates the trial.
  for (size_t i = 0; i < writers.size(); ++i) {
    const auto& w = writers[i];
    CommittedChunkGroup replay;
    Check(f.b->CommitChunkGroup(Operation(f.call, i, 5), w.bindings, replay));
    BlobReadMap map;
    Check(f.b->OpenRead(f.call, w.blob, map));
    Require(replay.active.key == w.candidate.plan.key && replay.active.key == w.next.active.key &&
                replay.append_offset == w.progress.confirmed_length && map.Valid(w.blob) &&
                map.info.map_version == w.next.map_version && map.info.eof == replay.append_offset &&
                map.blocks.size() == 1 && map.blocks.front().groups.size() == 1 &&
                map.blocks.front().groups.front().group_id == w.first.active.key.chunk_id,
            "inconsistent successor receipt, adopted EOF or sealed mapping");
  }
  Check(second.Run(f.call, false, [&](Transaction& tx) -> Status {
    const size_t expected = writers.size() * writers.front().first.active.replicas.size();
    for (auto table : {Table::Work, Table::Ready, Table::GcMember})
      Require(tx.Keys({table}, {table, UINT64_MAX}, expected + 1).size() == expected, "missing Seal work or index");
    return {};
  }));
  if (drain_seals) {
    // Present the same unit EOFs as the foreground proof. Only metadata and the mock CS receipt are under test.
    for (const auto& w : writers)
      for (const auto& unit : w.first.active.replicas)
        f.chunks.units.at({unit.unit_chunk_id, unit.slot}).length =
            w.progress.uaw ? w.progress.uaw->units[unit.slot].valid_end : w.first.active.unit_capacity_bytes;
    // A deployed MS runs one physical worker and immediately claims the next ticket while the queue is nonempty.
    const size_t expected = writers.size() * writers.front().first.active.replicas.size();
    Measure("seal_work", f, 1, expected, [&](Service& ms, size_t) {
      uint32_t processed = 0;
      auto s = ms.ProcessReplicaWork(f.call, "bench-seal", 1, processed);
      if (s.ok()) Require(processed == 1, "worker did not claim a predecessor Seal");
      return s;
    });
    Check(second.Run(f.call, false, [&](Transaction& tx) -> Status {
      Require(tx.Keys({Table::Ready}, {Table::Ready, UINT64_MAX}, 1).empty(), "Seal work remains ready");
      for (const auto& w : writers) {
        const auto& group = tx.Required<GroupRecord>({Table::Group, w.first.active.key.chunk_id});
        Require(group.durable.size() == w.first.active.replicas.size() &&
                    std::ranges::all_of(group.durable, [](bool done) { return done; }),
                "missing durable unit Seal receipt");
      }
      return {};
    }));
  }
  return 0;
}
}  // namespace kytestore::benchmarks::groups

int main(int argc, char** argv) try {
  uint64_t callers = 0, count = 0;
  if ((argc != 4 && (argc != 5 || std::string_view(argv[4]) != "--drain-seals")) ||
      !kytestore::SystemUtil::ParseUnsigned(argv[2], callers) || !callers || callers > 128 ||
      !kytestore::SystemUtil::ParseUnsigned(argv[3], count) || count < callers || count > 4096)
    throw std::invalid_argument("expected LAYOUT CALLERS(1..128) BLOBS(CALLERS..4096) [--drain-seals] in an empty DB");
  return kytestore::benchmarks::groups::Run(argv[1], callers, count, argc == 5);
} catch (const std::exception& e) {
  std::cerr << e.what() << '\n';
  return 1;
}
