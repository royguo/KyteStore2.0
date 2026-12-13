#include <pthread.h>
#include <sched.h>
#include <time.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <barrier>
#include <chrono>
#include <cstdlib>
#include <fstream>
#include <future>
#include <iostream>
#include <map>
#include <memory>
#include <mutex>
#include <numeric>
#include <set>
#include <sstream>
#include <stdexcept>
#include <thread>

#ifdef KYTE_HAS_PHOTON
#include "../../src/client/sdk_runtime.h"
#endif
#include "../../src/metaserver/blob_rpc.h"
#include "common/io_deadline.h"
#include "common/system_util.h"
#include "metaserver/group_grant_policy.h"
#include "metaserver/metaserver.h"
#include "metaserver/sql_store.h"
#include "sdk/core/blob_directory.h"

namespace kytestore::benchmarks::ms_node {
using namespace kyte::meta;
using Clock = std::chrono::steady_clock;
using Op = kyte::protocol::MetaIoWire::Op;
using CatalogOp = kyte::protocol::MetaCatalogWire::Op;
static constexpr uint64_t kUnit = UINT64_C(64) << 20, kGroup = 4 * kUnit;
static constexpr unsigned kDefaultGroupCount = 16;

static void Require(bool condition, const char* reason) {
  if (!condition) throw std::runtime_error(reason);
}
static uint64_t NodeCounter(const std::string& metrics, std::string_view name) {
  const auto pos = metrics.find("\n" + std::string(name) + " ");
  Require(pos != std::string::npos, "missing MS benchmark counter");
  return std::stoull(metrics.substr(pos + name.size() + 2));
}
static uint64_t Counter(const std::vector<std::string>& metrics, std::string_view name) {
  uint64_t sum = 0;
  for (const auto& node : metrics) sum += NodeCounter(node, name);
  return sum;
}
static void Check(const auto& status) {
  if (!status.ok()) throw std::runtime_error(status.message);
}

// The data-plane dependency attests to the expected physical end after the configured disk latency. The MS still
// has to claim every ticket, validate its identity, store the receipt and advance the durable slot state.
class ReadyDisks final : public ChunkControlClient {
 public:
  explicit ReadyDisks(uint64_t delay_us) : delay_us_(delay_us) {}
  uint32_t Peak() const { return peak_.load(); }

  bool Deleted(const std::set<uint64_t>& expected) const {
    std::lock_guard lock(mutex_);
    return deleted_ == expected;
  }
  static uint64_t Uid(const ReplicaSlot& slot) { return 16 * slot.unit_chunk_id + slot.slot + 1; }
  Status ApplyWork(const Call&, const ReplicaWork& w, WorkEvidence& evidence) override {
    WaitForDisk();
    const auto* seal = std::get_if<SealWork>(&w.action);
    const auto& slot = w.target.replica;
    if (w.Operation() == ReplicaWork::Delete && slot.unique_id == Uid(slot) && w.ticket.decision_revision) {
      std::lock_guard lock(mutex_);
      const bool absent = !deleted_.insert(slot.unique_id).second;
      evidence = UnitWorkReceipt{w.target, w.ticket.decision_revision, 0, true, absent};
      return {};
    }
    if (!seal || slot.unique_id != Uid(slot) || !w.ticket.decision_revision ||
        seal->seal_length != (slot.role == UnitRole::Redo ? 0 : kUnit))
      return {KYTESTORE_CONFLICT, "unexpected physical seal decision"};
    evidence = UnitWorkReceipt{w.target, w.ticket.decision_revision, seal->seal_length, true, false};
    return {};
  }
  Status SealBatch(const Call&, const ReplicaSlot&, std::span<const protocol::DiskSeal> items,
                   uint64_t& mask) override {
    WaitForDisk();
    mask = 0;
    for (size_t i = 0; i < items.size(); ++i) {
      const auto& unit = items[i];
      if (!unit.task || !unit.revision || !unit.time || unit.uid <= 16 * unit.chunk || unit.uid > 16 * unit.chunk + 8 ||
          unit.end != ((unit.uid - 16 * unit.chunk <= 6) ? kUnit : 0))
        return {KYTESTORE_CONFLICT, "unexpected physical batch decision"};
      mask |= UINT64_C(1) << i;
    }
    return {};
  }
  Status FenceTail(const Call&, const FenceRequest&, FenceReceipt&) override { return {KYTESTORE_UNSUPPORTED}; }
  Status ListReplicaInventory(const Call&, const DiskSession&, const kytestore::ChunkServerEndpoint&,
                              const InventoryCursor&, uint32_t, ChunkInventoryPage&) override {
    return {KYTESTORE_UNSUPPORTED};
  }
  Status InspectTail(const Call&, const ChunkPlan&, uint64_t&) override { return {KYTESTORE_UNSUPPORTED}; }
  static UawProgress Proof(const ChunkPlan& plan, uint64_t end) {
    Require(plan.capacity_bytes == kGroup && plan.replicas.size() == 8, "unexpected group capacity or placement width");
    Require(end <= kGroup && end % plan.ec.stripe_size_bytes == 0, "expected a stripe-aligned publication");
    UawProgress p{end / plan.ec.stripe_size_bytes, end, end};
    for (auto slot : plan.replicas) {
      if (!slot.unique_id) slot.unique_id = Uid(slot);
      Require(slot.unique_id == Uid(slot), "candidate UID changed");
      p.units.push_back(
          {plan.key, slot, plan.writer_epoch, p.version, slot.role != UnitRole::Redo ? end / plan.ec.data_units : 0});
    }
    return p;
  }

 private:
  // Model one asynchronous response per packet. The same latency parks a Photon caller or sleeps a native caller.
  void WaitForDisk() {
    if (!delay_us_) return;
    const auto active = active_.fetch_add(1, std::memory_order_relaxed) + 1;
    auto peak = peak_.load(std::memory_order_relaxed);
    while (peak < active && !peak_.compare_exchange_weak(peak, active, std::memory_order_relaxed)) {
    }
#ifdef KYTE_HAS_PHOTON
    if (auto* task = kytestore_io_current()) {
      const kyte::v2::local::IoDeadline delay(delay_us_);
      while (auto left = delay.Remaining()) kytestore_io_park(task, left);
    } else
#endif
      std::this_thread::sleep_for(std::chrono::microseconds(delay_us_));
    active_.fetch_sub(1, std::memory_order_relaxed);
  }
  mutable std::mutex mutex_;
  std::set<uint64_t> deleted_;
  const uint64_t delay_us_;
  std::atomic<uint32_t> active_{}, peak_{};
};

struct Handle {
  BlobId id;                     // Identity returned by the SDK catalog RPC.
  SessionLease session;          // Exclusive writer session for this Blob.
  WriterProgress writer;         // Last published position and synthetic whole-group evidence.
  PreparedChunkGroup candidate;  // Private candidate awaiting publication.
  GroupGrant grant;              // Current private window for the experimental workload.
  size_t next = 0;               // First unconsumed plan in this window.
  size_t refills = 0;            // Actual group-specific refill RPCs.
  std::vector<uint64_t> groups;  // Published Group IDs in file order, checked after the timed phases.
  std::map<std::string_view, std::vector<double>> rpc_us;  // Per-method wall time in microseconds for this writer.
};

static void WriteManifest(const char* path, std::span<const Handle> writers) {
  std::ofstream file(path);
  for (const auto& h : writers) {
    file << h.id.high << ' ' << h.id.low << ' ' << h.groups.size() * kGroup;
    for (const auto group : h.groups) file << ' ' << group;
    file << '\n';
  }
  file.close();
  Require(bool(file), "cannot write the published map manifest");
}

static void WaitForMapDriver(std::string_view expected) {
  std::string message;
  Require(std::getline(std::cin, message) && message == expected, "concurrent map driver did not reach its barrier");
}

class Workload {
 public:
  Workload(blob::BlobDirectory& directory, unsigned stripe_kib, uint64_t expected, unsigned groups,
           bool sync_before_close)
      : directory_(directory),
        stripe_(stripe_kib << 10),
        expected_(expected),
        groups_(groups),
        sync_before_close_(sync_before_close) {}
  void Create(Handle& h, size_t i) {
    const auto name = "node-bench/" + std::to_string(i);
    auto begin = Clock::now();
    auto result = directory_.Catalog(CatalogOp::Create,
                                     {groups_ * kGroup, ReplicaType::EcUaw, name, {4, 2, stripe_}, 0, expected_}, h.id);
    h.rpc_us["rpc_create"].push_back(Micros(begin));
    if (!result.ok())
      throw std::runtime_error(std::string("CreateBlob code=") + client::CodeName(result.code) +
                               " cause=" + client::CodeName(result.cause) + " detail=" + result.message);
  }
  void Session(Handle& h) { Request(Op::Session, h, h.session, std::string("node-bench")); }
  void Open(Handle& h) {
    Decision<WriteView> response;
    Request(Op::OpenWrite, h, response, h.id, h.session.session_id);
    const auto& view = std::get<WriteView>(response);
    Require(!view.append_offset, "incorrect initial EOF");
    if (view.grant) {
      h.grant = *view.grant;
      h.writer.unpublished.emplace();
      Require(!h.grant.groups.empty(), "missing private grant");
    } else {
      Require(view.candidate.has_value(), "missing first group");
      h.candidate = *view.candidate;
    }
    h.writer.position = {view.owner, view.view.state.map_version, 0};
  }
  void Prepare(Handle& h) {
    if (h.writer.unpublished) {
      h.writer.unpublished->completed.push_back(std::move(*h.writer.tail));
      h.writer.tail.reset();
      if (h.next == h.grant.groups.size()) {
        const std::optional cursor{h.grant.groups.back().plan.key};
        Request(Op::RefillGroups, h, h.grant, h.writer, cursor);
        ++h.refills;
        h.next = 0;
        h.writer.unpublished.emplace();
      }
      return;
    }
    const PrepareChunkGroupRequest request{h.writer.position, h.writer.tail->key};
    Request(Op::PrepareChunkGroup, h, h.candidate, request);
    Require(h.candidate.predecessor == request.predecessor, "incorrect successor");
  }
  void Commit(Handle& h) {
    if (h.writer.unpublished) {
      const auto& p = h.grant.groups.at(h.next++).plan;
      h.writer.unpublished->started = h.next;
      h.writer.tail = TailProgress{p.key, kGroup, {}, ReadyDisks::Proof(p, kGroup)};
      h.groups.push_back(p.key.chunk_id);
      return;
    }
    const auto& c = h.candidate;
    const CommitChunkGroupRequest request{h.writer, c.plan.key, c.predecessor, ReadyDisks::Proof(c.plan, 0), true};
    CommittedChunkGroup reply;
    Request(Op::CommitChunkGroup, h, reply, request);
    const auto end = h.groups.size() * kGroup;
    Require(reply.active.key == c.plan.key && reply.old_adopted_end == end && reply.append_offset == end &&
                reply.active.blob_start == end,
            "incorrect published end");
    h.groups.push_back(reply.active.key.chunk_id);
    h.writer.position.map_version = reply.map_version;
    h.writer.position.sealed_prefix_end = end;
    h.writer.tail = TailProgress{reply.active.key, kGroup, {}, ReadyDisks::Proof(reply.active, kGroup)};
  }
  void Close(Handle& h, bool release_session = true) {
    Decision<AdoptedEnd> end;
    if (release_session) {
      WriterCloseReply closed;
      Request(Op::CloseHandle, h, closed, h.writer);
      end = std::move(closed.decision);
    } else {
      Request(Op::Close, h, end, h.writer);
    }
    Require(std::get<AdoptedEnd>(end).adopted_end == h.groups.size() * kGroup, "incorrect closed EOF");
  }
  void FillGrant(Handle& h) {
    Commit(h);
    for (unsigned group = 1; group < groups_; ++group) {
      Prepare(h);
      Commit(h);
    }
  }
  void Sync(Handle& h) {
    const auto start = (h.groups.size() - 1) * kGroup;
    const auto end = start + h.writer.tail->confirmed_length;
    Decision<PublishedEnd> decision;
    Request(Op::Sync, h, decision, h.writer, end);
    const auto& published = std::get<PublishedEnd>(decision);
    Require(published.published_end == end, "incorrect synced EOF");
    h.writer.position.map_version = published.map_version;
    // The SDK retains the last active tail after Sync. Earlier private Groups are already published.
    if (h.writer.unpublished) {
      h.writer.unpublished.emplace();
      h.writer.unpublished->started = 1;
      h.writer.position.sealed_prefix_end = start;
    }
  }
  void Publish(Handle& h, unsigned tail_syncs) {
    if (tail_syncs == 1) {
      Sync(h);
      return;
    }
    // The first call publishes all predecessors. Each later call certifies new stripes on the same tail.
    const auto& plan = h.grant.groups.at(h.next - 1).plan;
    for (unsigned step = 1; step <= tail_syncs; ++step) {
      const auto end = step * (kGroup / tail_syncs);
      h.writer.tail = TailProgress{plan.key, end, {}, ReadyDisks::Proof(plan, end)};
      Sync(h);
    }
  }
  void Lifecycle(Handle& h, size_t name) {
    Create(h, name);
    Session(h);
    Open(h);
    FillGrant(h);
    if (sync_before_close_) Sync(h);
    Close(h);
  }
  void ReadPublished(Handle& h, memory::InstanceBudget& budget) {
    BlobReadMap map;
    blob::BlobDirectory::Lease retained(budget);
    const auto begin = Clock::now();
    Check(directory_.OpenRead(h.id, map, retained));
    h.rpc_us["rpc_read_open"].push_back(Micros(begin));
    Require(
        map.info.eof == kGroup * h.groups.size() && map.info.blob.high == h.id.high && map.info.blob.low == h.id.low,
        "reader saw a different published Blob or EOF");
    size_t i = 0;
    for (const auto& block : map.blocks) {
      for (const auto& group : block.groups) {
        Require(i < h.groups.size() && group.start == i * kGroup && group.group_id == h.groups[i],
                "reader saw an incorrect Group");
        ++i;
      }
    }
    Require(i == h.groups.size(), "reader saw an incomplete map");
  }
  void EndSession(Handle& h) {
    std::monostate ack;
    Request(Op::EndSession, h, ack, h.session.session_id);
  }

 private:
  static double Micros(Clock::time_point begin) {
    return std::chrono::duration<double, std::micro>(Clock::now() - begin).count();
  }
  template <class Out, class... In>
  void Request(Op op, Handle& h, Out& reply, const In&... input) {
    OperationId id{};
    const auto begin = Clock::now();
    const auto limit = begin + std::chrono::seconds(10);
    for (;;) {
      auto s = directory_.RequestWithId(id, op, h.id, reply, input...);
      if (s.code != KYTESTORE_BUSY || Clock::now() >= limit) {
        if (!s.ok()) throw std::runtime_error("MS RPC " + std::to_string(static_cast<unsigned>(op)) + ": " + s.message);
        if (op == Op::OpenWrite) h.rpc_us["rpc_open"].push_back(Micros(begin));
        if (op == Op::Sync) h.rpc_us["rpc_sync"].push_back(Micros(begin));
        if (op == Op::Close || op == Op::CloseHandle) h.rpc_us["rpc_close"].push_back(Micros(begin));
        if (op == Op::RefillGroups) h.rpc_us["rpc_refill"].push_back(Micros(begin));
        return;
      }
      std::this_thread::sleep_for(std::chrono::microseconds(250));
    }
  }
  blob::BlobDirectory& directory_;
  uint32_t stripe_;
  uint64_t expected_;
  unsigned groups_;
  const bool sync_before_close_;
};

static double CpuSeconds(clockid_t clock) {
  timespec time{};
  if (clock_gettime(clock, &time) != 0) throw std::runtime_error("cannot sample benchmark CPU");
  return time.tv_sec + time.tv_nsec * 1e-9;
}

// A paced run measures latency from the scheduled arrival, including time waiting for a free client.
static double Measure(std::string_view phase, size_t callers, size_t count, auto action,
                      unsigned arrivals_per_sec = 0) {
  std::vector<std::thread> workers;
  std::vector<std::exception_ptr> errors(callers);
  std::vector<uint64_t> us(count);
  std::vector<double> driver_cpu(callers);
  Clock::time_point start;
  std::barrier gate(callers + 1);
  std::atomic<size_t> next{0};
  for (size_t t = 0; t != callers; ++t) {
    workers.emplace_back([&, t] {
      pthread_setname_np(pthread_self(), "ms-bench-driver");
      const auto cpu = CpuSeconds(CLOCK_THREAD_CPUTIME_ID);
      gate.arrive_and_wait();
      try {
        for (size_t i; (i = next.fetch_add(1)) < count;) {
          auto begin = Clock::now();
          if (arrivals_per_sec) {
            begin = start + std::chrono::nanoseconds(UINT64_C(1'000'000'000) * i / arrivals_per_sec);
            std::this_thread::sleep_until(begin);
          }
          action(i);
          us[i] = std::chrono::duration_cast<std::chrono::microseconds>(Clock::now() - begin).count();
        }
      } catch (...) {
        errors[t] = std::current_exception();
      }
      driver_cpu[t] = CpuSeconds(CLOCK_THREAD_CPUTIME_ID) - cpu;
    });
  }
  start = Clock::now();
  gate.arrive_and_wait();
  for (auto& worker : workers) worker.join();
  for (const auto& error : errors)
    if (error) std::rethrow_exception(error);
  double sec = std::chrono::duration<double>(Clock::now() - start).count();
  if (!phase.empty()) {
    std::ranges::sort(us);
    std::cout << phase << ',' << count << ',' << sec << ',' << count / sec << ',' << us[(count - 1) / 2] << ','
              << us[(99 * count - 1) / 100] << std::endl;
  }
  return std::accumulate(driver_cpu.begin(), driver_cpu.end(), 0.0);
}

static void PrintRpcTimes(std::span<const Handle> writers) {
  std::map<std::string_view, std::vector<double>> samples;
  for (const auto& h : writers)
    for (const auto& [op, times] : h.rpc_us) samples[op].insert(samples[op].end(), times.begin(), times.end());
  for (auto& [op, times] : samples) {
    std::ranges::sort(times);
    const double seconds = std::accumulate(times.begin(), times.end(), 0.0) / 1e6;
    std::cout << op << ',' << times.size() << ',' << seconds << ",," << times[(times.size() - 1) / 2] << ','
              << times[(99 * times.size() - 1) / 100] << '\n';
  }
}

// Publish and Seal the victims before timing. Short foreground writers close pre-opened handles. Full writers
// publish every Group while a second client releases victims at the requested fraction of the offered writer rate.
static void MeasureReclamation(Workload& writers, SqlMetadataStore& store, Service& service, ReadyDisks& disks,
                               const Call& call, const kyte::metastore::MetaStoreOptions& options, bool prefix,
                               size_t released, unsigned clients, unsigned foreground, unsigned rate) {
  const bool full = std::getenv("KYTE_BENCH_RECLAIM_FULL_WRITERS") != nullptr;
  Require(!full || rate, "full writer reclamation requires a paced workload");
  std::vector<Handle> victims(released), others(foreground);
  Measure("", clients, released, [&](size_t i) { writers.Lifecycle(victims[i], i); });
  if (!full)
    Measure("", clients, foreground, [&](size_t i) {
      auto& h = others[i];
      writers.Create(h, i + released);
      writers.Session(h);
      writers.Open(h);
    });
  std::set<uint64_t> expected;
  size_t groups = 0;
  Check(store.ReadMapSnapshot(call, [&](Transaction& tx) -> Status {
    for (const auto& h : victims) {
      for (const auto& g : tx.ReadGroups(h.groups)) {
        ++groups;
        for (const auto& slot : g.chunk.plan.replicas)
          Require(slot.unique_id == ReadyDisks::Uid(slot) && expected.insert(slot.unique_id).second,
                  "initial bindings must be unique");
      }
    }
    return {};
  }));
  auto timeout = Clock::now() + std::chrono::minutes(3);
  while (service.PhysicalSnapshot().seal_receipts != expected.size()) {
    Require(Clock::now() < timeout, "setup did not confirm every Seal");
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
  }
  kyte::metastore::SqlPool observer(options);
  std::unique_ptr<kyte::metastore::SqlSession> db;
  Check(observer.Acquire(db));
  const auto start = Clock::now();
  auto seconds = [&] { return std::chrono::duration<double>(Clock::now() - start).count(); };
  unsigned release_retries = 0;
  auto submit = [&] {
    for (size_t i = 0; i < victims.size(); ++i) {
      if (full) {
        const auto delay = std::chrono::duration<double>((i + 0.5) * foreground / (double(released) * rate));
        std::this_thread::sleep_until(start + delay);
      }
      TailCutGuard guard;
      const Mutation m{call, {UINT64_MAX - 5, i + 1}};
      // Keep the operation ID stable when PG aborts a serializable transaction under foreground load.
      const auto deadline = Clock::now() + std::chrono::microseconds(call.timeout_us);
      for (;;) {
        kyte::meta::Status status;
        if (prefix) {
          Decision<std::monostate> result;
          status = service.DeleteBlob(m, victims[i].id, result);
          if (status.ok())
            Require(std::holds_alternative<std::monostate>(result), "closed Blob deletion should be final");
        } else {
          Decision<AdoptedEnd> result;
          if (!guard.map_version) status = service.GetTailCutGuard(call, victims[i].id, guard);
          if (status.ok()) status = service.TruncateBlob(m, victims[i].id, 0, guard, result);
          if (status.ok())
            Require(std::get<AdoptedEnd>(result).adopted_end == 0, "suffix cut did not publish an empty Blob");
        }
        if (status.ok()) break;
        if (status.code != KYTESTORE_BUSY || Clock::now() >= deadline) Check(status);
        ++release_retries;
        std::this_thread::sleep_for(std::chrono::microseconds(250));
      }
    }
  };
  if (!full) submit();
  // Observe both queues in one PG snapshot. GC may already have removed a completed ticket. An empty
  // due index and the exact set of independently observed CS UIDs remain valid after catalog collection.
  auto background = std::async(std::launch::async, [&] {
    if (full) submit();
    double retired = 0, oldest = 0;
    do {
      kyte::metastore::SqlRows rows;
      Check(
          db->Query("SELECT EXISTS(SELECT 1 FROM ms_task_catalog_maintenance WHERE cluster_id=? AND action=?),"
                    "min(available_at_us),floor(extract(epoch from clock_timestamp())*1000000) "
                    "FROM ms_task_chunk_lifecycle WHERE cluster_id=? AND action=? AND available_at_us IS NOT NULL",
                    {call.cluster_id, uint64_t(prefix ? Table::Reclaim : Table::Detached), call.cluster_id,
                     uint64_t(ReplicaWork::Delete)},
                    rows));
      const auto& row = rows.at(0);
      if (!retired && row[0] == "0") retired = seconds();
      if (row[1]) oldest = std::max(oldest, (std::stod(*row[2]) - std::stod(*row[1])) / 1e6);
      if (retired && !row[1] && disks.Deleted(expected)) return std::array{retired, seconds(), oldest};
      std::this_thread::sleep_for(std::chrono::milliseconds(10));
    } while (Clock::now() < timeout);
    throw std::runtime_error("reclamation failed to confirm all original disk instances");
  });
  std::cout << "phase,completed,seconds,per_second,p50_us,p99_us" << std::endl;
  if (full) {
    Measure(
        "foreground_lifecycle", clients, foreground, [&](size_t i) { writers.Lifecycle(others[i], i + released); },
        rate);
    PrintRpcTimes(others);
  } else {
    Measure(
        "foreground_close", clients, foreground, [&](size_t i) { writers.Close(others[i]); }, rate);
  }
  const auto [retired, complete, oldest] = background.get();
  Check(store.ReadMapSnapshot(call, [&](Transaction& tx) -> Status {
    for (const auto& h : victims) {
      for (const auto id : h.groups) {
        const auto* g = tx.Get<GroupRecord>({Table::Group, id});
        Require(!g || (g->state == GroupState::Retired && std::ranges::none_of(g->delete_revisions, std::identity{})),
                "completed Delete left a live Group binding");
      }
    }
    return {};
  }));
  if (full) {
    const auto target = expected.size() + foreground * (expected.size() / released);
    while (service.PhysicalSnapshot().seal_receipts != target) {
      Require(Clock::now() < timeout, "foreground writer Seal drain timed out");
      std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    std::cout << "confirmed_writer_seals," << target - expected.size() << ",,,,\n";
  }
  std::cout << "retire_groups," << groups << ',' << retired << ',' << groups / retired << ",,\n"
            << "complete_deletes," << expected.size() << ',' << complete << ',' << expected.size() / complete << ",,\n"
            << "release_busy_retries," << release_retries << ",,,,\n"
            << "oldest_due_sample_seconds,," << oldest << ",,,\n";
}

// Drive only the Session RPCs against an independently launched MS so the same client can compare
// two server revisions without physical Seal traffic. Check that every acknowledged lease is distinct.
static int RunSessions(std::string_view coordinator_endpoints, unsigned clients, unsigned count, unsigned rate) {
  std::vector<ChunkServerEndpoint> seeds;
  Check(kyte::coordinator::MembershipPolicy::ParseEndpoints(coordinator_endpoints, seeds));
  kyte::coordinator::CoordinatorClient coordinator(seeds);
  kyte::coordinator::ServiceDirectory membership;
  Check(coordinator.Discover(membership));
  Require(membership.metaservers.size() == 1, "Session benchmark requires one live MS");
  memory::InstanceBudget memory(256u << 20);
  blob::BlobDirectory directory(memory, seeds, 5000);
  Workload work(directory, 512, 0, 1, false);
  std::vector<uint64_t> ids(count);
  std::vector<double> close_us(count);
  std::cout << "phase,completed,seconds,per_second,p50_us,p99_us" << std::endl;
  Measure(
      "session_lifecycle", clients, count,
      [&](size_t i) {
        Handle handle;
        handle.id = {membership.cluster_id, 0};
        work.Session(handle);
        ids[i] = handle.session.session_id;
        const auto start = Clock::now();
        work.EndSession(handle);
        close_us[i] = std::chrono::duration<double, std::micro>(Clock::now() - start).count();
      },
      rate);
  std::ranges::sort(ids);
  Require(ids.front() && std::ranges::adjacent_find(ids) == ids.end(), "duplicate or empty Session lease");
  std::ranges::sort(close_us);
  std::cout << "session_close," << count << ",,," << close_us[(count - 1) / 2] << ','
            << close_us[(99ULL * count - 1) / 100] << std::endl;
  return 0;
}

// Bind each MS to the same empty catalog and wait for Coordinator discovery before starting the clock. Mixed workloads
// drive complete Blobs, including all MS-owned physical Seal completions.
static int Run(std::string_view coordinator_endpoints, std::string_view workload, unsigned clients, unsigned count,
               unsigned stripe_kib, unsigned workers, unsigned window, uint64_t expected) {
  const bool publication = workload == "publish";
  const bool parallel_writers = workload != "phases";
  uint64_t tail_syncs = 1;
  if (const auto* value = std::getenv("KYTE_BENCH_TAIL_SYNCS"))
    Require(publication && SystemUtil::ParseUnsigned(value, tail_syncs) && tail_syncs && tail_syncs <= 512 &&
                kGroup % (tail_syncs * stripe_kib * 1024) == 0,
            "tail Sync steps must evenly divide the Group into complete stripes");
  uint64_t groups_per_blob = kDefaultGroupCount;
  if (const auto* value = std::getenv("KYTE_BENCH_GROUPS_PER_BLOB"))
    Require(parallel_writers && SystemUtil::ParseUnsigned(value, groups_per_blob) && groups_per_blob &&
                groups_per_blob <= KYTESTORE_BLOB_MAX_CAPACITY_BYTES / kGroup,
            "writer capacity must contain between one Group and the public Blob size limit");
  const auto capacity = groups_per_blob * kGroup;
  uint64_t arrivals_per_sec = 0;
  if (const auto* value = std::getenv("KYTE_BENCH_BLOB_ARRIVALS_PER_SECOND"))
    Require(parallel_writers && SystemUtil::ParseUnsigned(value, arrivals_per_sec) && arrivals_per_sec > 0 &&
                arrivals_per_sec <= UINT32_MAX,
            "paced writer workloads require a positive 32-bit arrival rate");
  kyte::metastore::MetaStoreOptions options;
  Check(kyte::metastore::MetaStoreOptions::FromEnvironment(options));
  Require(options.backend == "postgres", "requires a private PostgreSQL database");
  std::vector<ChunkServerEndpoint> seeds;
  Check(kyte::coordinator::MembershipPolicy::ParseEndpoints(coordinator_endpoints, seeds));
  kyte::coordinator::CoordinatorClient coordinator(seeds);
  kyte::coordinator::ServiceDirectory membership;
  Check(coordinator.Discover(membership));
  Require(membership.metaservers.empty(), "benchmark cluster already has a MetaServer");
  const Call call{membership.cluster_id, 3000000};
  ServiceOptions service;
  const bool reclaim = workload == "reclaim-prefix" || workload == "reclaim-suffix";
  uint64_t reclaim_blobs = 4, reclaim_lease_ms = 2000;
  if (reclaim) {
    if (const auto* value = std::getenv("KYTE_BENCH_RECLAIM_BLOBS"))
      Require(SystemUtil::ParseUnsigned(value, reclaim_blobs) && reclaim_blobs && reclaim_blobs <= 128,
              "expected 1..128 reclamation victims");
    if (const auto* value = std::getenv("KYTE_BENCH_RECLAIM_LEASE_MS"))
      Require(SystemUtil::ParseUnsigned(value, reclaim_lease_ms) && reclaim_lease_ms && reclaim_lease_ms <= 86400000,
              "invalid benchmark claim lease");
    service.claim_lease_us = reclaim_lease_ms * 1000;
  }
  service.physical_max_inflight = workers;
  service.writer_group_window = window;
  if (const auto* value = std::getenv("KYTE_BENCH_MS_CLAIM_WORKERS")) {
    uint64_t n = 0;
    Require(SystemUtil::ParseUnsigned(value, n) && n && n <= GroupClaimPolicy::kBuckets, "invalid claim workers");
    service.physical_claim_workers = n;
  }
  SqlMetadataStore store(options, call.cluster_id, service.ClaimWorkers());
  Check(store.ApplySchema());
  Check(store.Run(call, false, [](Transaction& tx) -> Status {
    Require(tx.Keys({Table::Blob}, {Table::Blob, UINT64_MAX}, 1).empty() &&
                tx.Keys({Table::Work}, {Table::Work, UINT64_MAX}, 1).empty(),
            "benchmark requires a private empty catalog");
    return {};
  }));
  uint64_t disk_delay_us = 0;
  if (const auto* value = std::getenv("KYTE_BENCH_DISK_DELAY_US"))
    Require(SystemUtil::ParseUnsigned(value, disk_delay_us) && disk_delay_us <= 1000000, "invalid disk latency");
  ReadyDisks disks(disk_delay_us);
  uint64_t instances = 1;
  if (const auto* value = std::getenv("KYTE_BENCH_MS_INSTANCES"))
    Require(SystemUtil::ParseUnsigned(value, instances) && instances >= 1 && instances <= 4, "expected 1..4 MS hosts");
  std::vector<std::unique_ptr<kyte::v2::MetaServer>> hosts;
  kyte::v2::MetaServerNetworkOptions network;
  if (const auto* value = std::getenv("KYTE_BENCH_MS_RPC_WORKERS")) {
    uint64_t parsed = 0;
    Require(kytestore::SystemUtil::ParseUnsigned(value, parsed) && parsed > 0 && parsed <= 128,
            "MS needs between 1 and 128 RPC workers");
    network.workers = static_cast<unsigned>(parsed);
  }
  network.coordinator_endpoints = seeds;
  network.port = 0;
  // The publication-only fixture opens all writers before timing and verifies them before Close.
  if (publication) service.session_lease_us = 600'000'000;
  for (unsigned i = 0; i < instances; ++i) {
    auto& host = hosts.emplace_back(std::make_unique<kyte::v2::MetaServer>());
    // Each coordinator claims work from the same Ready index through its own connection and service identity.
    Check(host->Initialize(options, network, disks, service, i == 0 ? &store : nullptr));
    Check(host->Start());
  }
  const auto startup = Clock::now() + std::chrono::seconds(20);
  do {
    if (Clock::now() >= startup) throw std::runtime_error("MS failed to register");
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
    Check(coordinator.Discover(membership));
  } while (membership.metaservers.size() < hosts.size());
  Require(membership.metaservers.size() == hosts.size(), "unexpected MS in benchmark cluster");
  for (const auto& host : hosts)
    Require(std::ranges::any_of(membership.metaservers, [&](const auto& ms) { return ms.port == host->port(); }),
            "benchmark MS failed to register its endpoint");
  auto work_metrics = [&] {
    std::vector<std::string> nodes;
    for (const auto& endpoint : membership.metaservers)
      Check(BlobRpc::ReadWorkMetrics(call.cluster_id, endpoint, nodes.emplace_back()));
    return nodes;
  };
  memory::InstanceBudget memory(256u << 20);
  blob::BlobDirectory directory(memory, seeds, 5000);
  Workload work(directory, stripe_kib, expected, static_cast<unsigned>(groups_per_blob),
                publication || std::getenv("KYTE_BENCH_SYNC_BEFORE_CLOSE") != nullptr);
  if (reclaim) {
    Require(instances == 1, "reclamation benchmark requires one MS");
    MeasureReclamation(work, store, *hosts.front()->Api(), disks, call, options, workload == "reclaim-prefix",
                       reclaim_blobs, clients, count, arrivals_per_sec);
    for (auto& host : hosts) {
      host->Stop();
      host->Close();
    }
    return 0;
  }
  Handle warm;
  work.Create(warm, count);
  // The listener, SQL coordinator and Photon worker are running on the MS CPUs. Timed load threads inherit
  // the caller's new mask, so restricting MS CPU does not also starve the loopback clients.
  if (const auto* cpus = std::getenv("KYTE_BENCH_DRIVER_CPUS")) {
    cpu_set_t mask{};
    std::istringstream ids(cpus);
    std::string item;
    while (std::getline(ids, item, ',')) {
      uint64_t cpu = 0;
      Require(SystemUtil::ParseUnsigned(item, cpu) && cpu < CPU_SETSIZE, "invalid driver CPU");
      CPU_SET(cpu, &mask);
    }
    Require(sched_setaffinity(0, sizeof(mask), &mask) == 0, "cannot pin benchmark driver");
  }
  // Warm every ID allocator and the writer/receipt paths before measuring parallel publication.
  // Count only completed work in the measured window, even when the warmup used the same MS.
  uint64_t read_opens = 0;
  if (const auto* value = std::getenv("KYTE_BENCH_READ_OPENS"))
    Require(parallel_writers && SystemUtil::ParseUnsigned(value, read_opens) && read_opens <= 256,
            "invalid reader count");
  uint64_t warmups = 0;
  if (const auto* value = std::getenv("KYTE_BENCH_WARMUP_BLOBS"))
    Require(parallel_writers && SystemUtil::ParseUnsigned(value, warmups) && warmups <= 128, "invalid writer warmup");
  const auto* map_manifest = std::getenv("KYTE_BENCH_CONCURRENT_MAP_MANIFEST");
  uint64_t warm_groups = groups_per_blob;
  if (map_manifest) {
    const auto* value = std::getenv("KYTE_BENCH_CONCURRENT_MAP_GROUPS");
    Require(value && SystemUtil::ParseUnsigned(value, warm_groups) && warm_groups && warm_groups <= 512 && warmups &&
                workload == "mixed" && instances == 1,
            "concurrent map reads require one mixed MS and warm writer maps");
  }
  if (warmups) {
    // Warm the ordinary writer path or seed larger independent maps for the concurrent reader.
    Workload seed(directory, stripe_kib, warm_groups * kGroup, static_cast<unsigned>(warm_groups), false);
    auto& warm_work = map_manifest ? seed : work;
    std::vector<Handle> maps(warmups);
    warm_work.Lifecycle(maps.front(), count + 1);
    if (warmups > 1)
      Measure({}, std::min<uint64_t>(clients, warmups - 1), warmups - 1,
              [&](size_t i) { warm_work.Lifecycle(maps[i + 1], count + i + 2); });
    if (map_manifest) WriteManifest(map_manifest, maps);
  }
  constexpr std::string_view kReceipts = "kytestore_metaserver_batched_seal_receipts_total";
  auto initial_metrics = work_metrics();
  const auto warm_tickets = warmups * warm_groups * 8;
  const auto warm_deadline = Clock::now() + std::chrono::seconds(30 + warm_tickets / 5000);
  while (Counter(initial_metrics, kReceipts) != warm_tickets) {
    Require(Clock::now() < warm_deadline, "warmup Seal drain timed out");
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
    initial_metrics = work_metrics();
  }
  const auto delta = [&](const auto& nodes, std::string_view metric) {
    return Counter(nodes, metric) - Counter(initial_metrics, metric);
  };
  std::vector<Handle> writers(count);
  if (publication) {
    Require(window && !read_opens, "publication requires private Groups and a write-only timed phase");
    // Keep independent catalog setup outside the measurement. A confirmed Create is required for every input.
    for (size_t i = 0; i < writers.size(); ++i) work.Create(writers[i], i);
    Measure({}, std::min(8u, clients), count, [&](size_t i) {
      work.Session(writers[i]);
      work.Open(writers[i]);
      work.FillGrant(writers[i]);
    });
    // Allocator startup and grant acquisition can retry independently of Sync. Attribute only timed RPCs here.
    initial_metrics = work_metrics();
  }
  if (map_manifest) {
    // The reader checks its warm responses before the writer clock starts. Keep this endpoint alive until both finish.
    std::cout << "map_server_ready," << hosts.front()->port() << std::endl;
    WaitForMapDriver("start");
  }
  std::cout << "phase,completed,seconds,per_second,p50_us,p99_us" << std::endl;
  const auto process_cpu = CpuSeconds(CLOCK_PROCESS_CPUTIME_ID), coordinator_cpu = CpuSeconds(CLOCK_THREAD_CPUTIME_ID);
  double driver_cpu = 0;
  const auto start = Clock::now();
  if (publication) {
    driver_cpu = Measure(
        "publish_groups", clients, count,
        [&](size_t i) { work.Publish(writers[i], static_cast<unsigned>(tail_syncs)); },
        static_cast<unsigned>(arrivals_per_sec));
  } else if (parallel_writers) {
    driver_cpu = Measure(
        "blob_lifecycle", clients, count,
        [&](size_t i) {
          work.Lifecycle(writers[i], i);
          for (uint64_t j = 0; j < read_opens; ++j) work.ReadPublished(writers[i], memory);
        },
        static_cast<unsigned>(arrivals_per_sec));
  } else {
    driver_cpu += Measure("create_blob", clients, count, [&](size_t i) { work.Create(writers[i], i); });
    driver_cpu += Measure("session", clients, count, [&](size_t i) { work.Session(writers[i]); });
    driver_cpu += Measure("open_first", clients, count, [&](size_t i) { work.Open(writers[i]); });
    driver_cpu += Measure("commit_first", clients, count, [&](size_t i) { work.Commit(writers[i]); });
    driver_cpu += Measure("prepare_next", clients, count, [&](size_t i) { work.Prepare(writers[i]); });
    driver_cpu += Measure("commit_next", clients, count, [&](size_t i) { work.Commit(writers[i]); });
    driver_cpu += Measure("close", clients, count, [&](size_t i) { work.Close(writers[i], false); });
    driver_cpu += Measure("end_session", clients, count, [&](size_t i) { work.EndSession(writers[i]); });
  }
  const auto ms_cpu = [&] {
    return CpuSeconds(CLOCK_PROCESS_CPUTIME_ID) - process_cpu - driver_cpu -
           (CpuSeconds(CLOCK_THREAD_CPUTIME_ID) - coordinator_cpu);
  };
  const auto foreground_end = Clock::now();
  const double foreground_seconds = std::chrono::duration<double>(foreground_end - start).count();
  const double foreground_cpu = ms_cpu();
  const double foreground_driver_cpu = driver_cpu;
  const auto foreground_metrics = work_metrics();
  // Let the external sampler separate PostgreSQL CPU before and after the last foreground reply.
  std::cout << "foreground_finished," << count << ',' << foreground_seconds << ",,," << std::endl;
  // Only healthy Seals can retire tickets in this private workload. Subtract committed receipts to
  // sample backlog without fetching the entire Ready index. Verify every Group and slot after drain.
  const size_t groups = count * (parallel_writers ? groups_per_blob : 2), tickets = groups * 8;
  uint64_t max_due_age_us = 0;
  size_t ready_samples = 0;
  auto ready = [&] {
    size_t n = 0;
    Check(store.ReadMapSnapshot(call, [&](Transaction& tx) -> Status {
      const auto keys = tx.Keys({Table::Ready}, {Table::Ready, UINT64_MAX}, 1);
      n = keys.size();
      ++ready_samples;
      if (n && keys.front().owner <= tx.NowMicros())
        max_due_age_us = std::max(max_due_age_us, tx.NowMicros() - keys.front().owner);
      return {};
    }));
    return n;
  };
  const auto receipts = delta(foreground_metrics, kReceipts);
  const size_t published_tickets = publication ? tickets - count * 8 : tickets;
  Require(receipts <= published_tickets, "unpublished physical tickets were acknowledged");
  const auto pending_at_barrier = published_tickets - receipts;
  std::cout << "pending_after_foreground," << pending_at_barrier << ",,,,\n";
  if (publication) {
    // Check every map through an independent OpenRead before Close can publish any missing state.
    driver_cpu += Measure("verify_sync_and_close", std::min(8u, clients), count, [&](size_t i) {
      work.ReadPublished(writers[i], memory);
      work.Close(writers[i]);
    });
  }
  const auto dispatched = publication ? delta(work_metrics(), kReceipts) : receipts;
  Require(dispatched <= tickets, "unexpected receipt after Close");
  const auto remaining = tickets - dispatched;
  const auto after_foreground = Clock::now();
  while (ready()) {
    if (Clock::now() - after_foreground > std::chrono::seconds(180 + tickets / 5000))
      throw std::runtime_error("Seal drain timed out");
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
  }
  auto end = Clock::now();
  const auto drained_metrics = work_metrics();
  const double total = std::chrono::duration<double>(end - start).count();
  const double server_cpu = ms_cpu();
  const double tail_seconds = std::chrono::duration<double>(end - foreground_end).count();
  const double drain = std::chrono::duration<double>(end - after_foreground).count();
  std::cout << "complete_groups," << groups << ',' << total << ',' << groups / total << ",,\n"
            << "complete_seals," << tickets << ',' << total << ',' << tickets / total << ",,\n"
            << "ms_cpu_cores,," << server_cpu << ',' << server_cpu / total << ",,\n"
            << "ms_foreground_cpu_cores,," << foreground_cpu << ',' << foreground_cpu / foreground_seconds << ",,\n"
            << "driver_foreground_cpu_cores,," << foreground_driver_cpu << ','
            << foreground_driver_cpu / foreground_seconds << ",,\n"
            << (publication ? "ms_post_publication_cpu_cores,," : "ms_drain_cpu_cores,,") << server_cpu - foreground_cpu
            << ',' << (server_cpu - foreground_cpu) / tail_seconds << ",," << std::endl;
  std::cout << "drain_elapsed,," << drain << ",,," << std::endl;
  if (remaining) std::cout << "drain_backlog," << remaining << ',' << drain << ',' << remaining / drain << ",,\n";
  std::cout << "max_sampled_due_age," << ready_samples << ',' << max_due_age_us / 1e6 << ",,,\n";
  for (const auto& w : writers) {
    Check(store.Run(call, false, [&](Transaction& tx) -> Status {
      const auto& b = tx.Required<BlobRecord>({Table::Blob, w.id.low});
      Require(b.grants.empty() && !b.staged && !b.private_writer, "private grant survived Close");
      if (window) {
        uint64_t granted = 0, batches = 0;
        while (granted < w.groups.size()) {
          const auto end = granted * kGroup;
          const auto hint = expected > end ? expected - end : GroupGrantPolicy::kHorizonBytes;
          const auto horizon = std::min({capacity - end, hint, GroupGrantPolicy::kHorizonBytes});
          granted += std::min<uint64_t>({window, GroupGrant::kMaxTargets / 8, 1 + (horizon - 1) / kGroup});
          ++batches;
        }
        Require(w.refills + 1 == batches, "unexpected private refill count");
      }
      Require(b.state.sealed_prefix_end == w.groups.size() * kGroup && !b.active && !b.prepared,
              "published Blob incomplete");
      for (auto id : w.groups) {
        const auto& g = tx.Required<GroupRecord>({Table::Group, id});
        Require(g.state == GroupState::Sealed && g.durable.size() == 8 &&
                    std::ranges::all_of(g.durable, [](bool x) { return x; }),
                "missing durable Seal");
      }
      return {};
    }));
  }
  // Export the writers' original bindings only after every Group and physical Seal has been verified.
  // A separate load process can use these facts to check what the restarted MS publishes.
  if (const auto* path = std::getenv("KYTE_BENCH_MAP_MANIFEST")) WriteManifest(path, writers);
  PrintRpcTimes(writers);
  std::cout << "sync_conflicts,"
            << delta(foreground_metrics,
                     "kytestore_metaserver_rpc_requests_total{operation=\"sync\",outcome=\"busy_conflict\"}")
            << ",,,,\n";
  std::cout << "close_conflicts,"
            << delta(foreground_metrics,
                     "kytestore_metaserver_rpc_requests_total{operation=\"close_handle\",outcome=\"busy_conflict\"}")
            << ",,,,\n";
  for (const auto* state : {"40001", "40P01"}) {
    const auto key =
        std::string("kytestore_metaserver_postgres_rejections_total{pool=\"foreground\",sqlstate=\"") + state + "\"}";
    std::cout << "foreground_sqlstate_" << state << ',' << delta(foreground_metrics, key) << ",,,,\n";
  }
  const auto metrics = work_metrics();
  const auto confirmed = delta(metrics, kReceipts);
  Require(confirmed == tickets, "inconsistent MS receipt accounting");
  const auto depth = Counter(metrics, "kytestore_metaserver_physical_inflight_limit");
  Require(depth == instances * service.PhysicalDepth() && disks.Peak() <= depth,
          "physical work exceeded its configured depth");
  for (size_t i = 0; i != hosts.size(); ++i) {
    const auto node_limit = NodeCounter(metrics[i], "kytestore_metaserver_physical_inflight_limit");
    Require(node_limit == service.PhysicalDepth(), "unexpected per-MS physical limit");
    Require(NodeCounter(metrics[i], "kytestore_metaserver_physical_claim_workers") == service.ClaimWorkers(),
            "unexpected per-MS claim concurrency");
    Require(NodeCounter(metrics[i], "kytestore_metaserver_physical_peak_inflight_packets") <= node_limit,
            "one MS exceeded its physical limit");
    std::cout << "node_" << i + 1 << "_seals,"
              << (NodeCounter(metrics[i], kReceipts) - NodeCounter(initial_metrics[i], kReceipts)) << ",,,,\n";
  }
  std::cout << "physical_inflight_limit," << depth << ",,,,\n"
            << "worker_seals," << confirmed << ",,,,\n"
            << "seal_rpc_batches," << delta(metrics, "kytestore_metaserver_physical_seal_rpc_batches_total") << ",,,,\n"
            << "seal_batched_slots," << delta(metrics, "kytestore_metaserver_physical_seal_batched_slots_total")
            << ",,,,\n";
  for (const auto* stage : {"claim", "execute", "report"}) {
    const auto label = std::string("{stage=\"") + stage + "\"}";
    const auto timer = "kytestore_metaserver_physical_stage_microseconds_total" + label;
    const auto drain_us = Counter(drained_metrics, timer) - Counter(foreground_metrics, timer);
    std::cout << "drain_stage_" << stage << ",," << drain_us / 1e6 << ",,,\n";
    std::cout << "stage_" << stage << ',' << delta(metrics, "kytestore_metaserver_physical_stage_calls_total" + label)
              << ',' << delta(metrics, "kytestore_metaserver_physical_stage_microseconds_total" + label) / 1e6
              << ",,,\n";
  }
  if (disk_delay_us) std::cout << "peak_disk_packets," << disks.Peak() << ",,,,\n";
  for (const auto& node : metrics) std::cerr << node;
  if (map_manifest) {
    std::cout << "writer_verified" << std::endl;
    WaitForMapDriver("done");
  }
  if (std::getenv("KYTE_BENCH_VERIFY_SESSION_GC")) {
    // All writers have closed. Keep the real MS loops running until both due indexes and their
    // Session bodies disappear, including grants whose original expiry lies after the last Close.
    const auto check_start = Clock::now();
    for (;;) {
      bool pending = false;
      Check(store.ReadMapSnapshot(call, [&](Transaction& tx) -> Status {
        for (auto table : {Table::Session, Table::SessionExpiry, Table::GcDue})
          pending |= !tx.Keys({table}, {table, UINT64_MAX, UINT64_MAX}, 1).empty();
        return {};
      }));
      if (!pending) break;
      Require(Clock::now() - check_start < std::chrono::minutes(4), "writer Session GC did not drain");
      std::this_thread::sleep_for(std::chrono::seconds(1));
    }
    std::cout << "session_gc_after_verification,," << std::chrono::duration<double>(Clock::now() - check_start).count()
              << ",,," << std::endl;
  }
  for (auto& host : hosts) host->Close();
  return 0;
}
}  // namespace kytestore::benchmarks::ms_node

int main(int argc, char** argv) try {
  if (argc == 6 && std::string_view(argv[2]) == "session-clients") {
    uint64_t clients, count, rate;
    if (!kytestore::SystemUtil::ParseUnsigned(argv[3], clients) || !clients || clients > 128 ||
        !kytestore::SystemUtil::ParseUnsigned(argv[4], count) || count < clients || count > 1'000'000 ||
        !kytestore::SystemUtil::ParseUnsigned(argv[5], rate) || !rate || rate > UINT32_MAX)
      throw std::invalid_argument("expected COORDINATOR_ENDPOINT session-clients CLIENTS COUNT RATE");
    return kytestore::benchmarks::ms_node::RunSessions(argv[1], clients, count, rate);
  }
  const kyte::meta::ServiceOptions defaults;
  uint64_t callers = 0, count = 0, stripe = 0, workers = defaults.physical_max_inflight,
           window = defaults.writer_group_window, expected_mib = 0;
  if ((argc < 6 || argc > 9) ||
      (std::string_view(argv[2]) != "phases" && std::string_view(argv[2]) != "mixed" &&
       std::string_view(argv[2]) != "publish" && std::string_view(argv[2]) != "reclaim-prefix" &&
       std::string_view(argv[2]) != "reclaim-suffix") ||
      !kytestore::SystemUtil::ParseUnsigned(argv[3], callers) || !callers || callers > 128 ||
      !kytestore::SystemUtil::ParseUnsigned(argv[4], count) || !count || count > 16384 ||
      !kytestore::SystemUtil::ParseUnsigned(argv[5], stripe) || (stripe != 256 && stripe != 512) ||
      (argc >= 7 && (!kytestore::SystemUtil::ParseUnsigned(argv[6], workers) || !workers ||
                     workers > kyte::meta::ServiceOptions::kMaxPhysicalInflight)) ||
      (argc >= 8 &&
       (!kytestore::SystemUtil::ParseUnsigned(argv[7], window) || window > kyte::meta::GroupGrant::kMaxWindow)) ||
      (argc == 9 && (!kytestore::SystemUtil::ParseUnsigned(argv[8], expected_mib) || expected_mib > (128U << 10))))
    throw std::invalid_argument(
        "expected COORDINATOR_ENDPOINT phases|mixed|publish|reclaim-prefix|reclaim-suffix CALLERS BLOBS "
        "STRIPE_KIB(256|512) "
        "[PHYSICAL_MAX_INFLIGHT "
        "[GROUP_WINDOW "
        "[EXPECTED_MIB]]]");
  return kytestore::benchmarks::ms_node::Run(argv[1], std::string_view(argv[2]), callers, count, stripe, workers,
                                             window, expected_mib << 20);
} catch (const std::exception& e) {
  std::cerr << e.what() << '\n';
  return 1;
}
