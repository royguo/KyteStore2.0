#include <set>

#include "common/io_deadline.h"
#include "metastore/fdb/catalog.h"
#include "metastore/options.h"
#include "metastore_bench_backend.h"
#include "metastore_create_batch.h"
#include "metastore_create_snapshot.h"
#include "metastore_profile.h"
namespace kytestore::benchmarks::metaserver {
using namespace kyte::meta;
using namespace kyte::metastore::fdb;
enum class CreateCheck { FourKeys, TwoKeys, Snapshot, Issuer };
class FdbBenchStore final : public Catalog {
 public:
  FdbBenchStore(uint64_t ns, std::string prefix, const char* file) : Catalog(ns, std::move(prefix), file, 30, false) {
    const auto env = [](const char* key) -> std::string_view {
      const auto* value = std::getenv(key);
      return value ? value : "";
    };
    model_.ready = ReadyIndex::Ordered;
    auto ready = env("KYTE_BENCH_FDB_READY");
    if (ready == "window")
      model_.ready = ReadyIndex::Window;
    else if (ready == "sharded")
      model_.ready = ReadyIndex::Sharded;
    else if (!ready.empty() && ready != "ordered")
      throw std::invalid_argument("unknown FDB ready index");
    model_.prefetch = env("KYTE_BENCH_FDB_PREFETCH") == "1";
    model_.batch_create = env("KYTE_BENCH_FDB_BATCH_CREATE") == "1";
    use_create_version_ = env("KYTE_BENCH_FDB_CREATE_VERSION") == "1";
    const auto checks = env("KYTE_BENCH_FDB_CREATE_CHECK");
    if (checks == "four")
      create_check_ = CreateCheck::FourKeys;
    else if (checks == "snapshot")
      create_check_ = CreateCheck::Snapshot;
    else if (checks == "two")
      create_check_ = CreateCheck::TwoKeys;
    else if (!checks.empty() && checks != "issuer")
      throw std::invalid_argument("unknown FDB Create checks");
    model_.bulk_window = env("KYTE_BENCH_FDB_BULK_WINDOW") == "1";
    model_.split_group = env("KYTE_BENCH_FDB_SPLIT_GROUP") == "1";
  }
  std::optional<Status> TryCreateBlob(const Call& call, const BlobCreateRows& rows) override {
    if (model_.batch_create) {
      if (call.cluster_id != cluster_id_ || !call.timeout_us)
        return Status{KYTESTORE_INVALID_ARGUMENT, "invalid create call"};
      return creates_.Create(call, rows, [&](auto batch) { PublishCreates(call, batch); });
    }
    if (create_check_ == CreateCheck::Issuer) return CreateWithIssuer(call, rows);
    Call attempt = call;
    std::string name, operation;
    int64_t proof = 0;
    if (create_check_ == CreateCheck::Snapshot) {
      const kyte::v2::local::IoDeadline deadline(call.timeout_us);
      name = RowCodec::Key(rows.name.first);
      operation = RowCodec::Key(rows.operation.first);
      if (auto snapshot = CreateSnapshot(call)) proof = snapshot->AbsentAt(name, operation);
      if (!(attempt.timeout_us = deadline.Remaining()))
        return Status{KYTESTORE_DEADLINE_EXCEEDED, "FDB Create snapshot deadline"};
    }
    const auto hint = proof ? proof : (use_create_version_ ? create_version_.load(std::memory_order_relaxed) : 0);
    bool collision = false;
    int64_t committed = 0;
    auto s = Execute(
        attempt, Access::Write,
        [&](FdbBatch& tx) -> Status {
          if (proof) {
            // Absence was established at exactly this read version. Native read conflicts fence all later
            // changes, including operations from another MS, rename, unlink and idempotent retries.
            tx.Protect(name);
            tx.Protect(operation);
            if (current_stage) ++current_stage->certified_creates;
          } else {
            // Only committed, never-reissued allocator IDs reach this service fast path. The primary and
            // reverse alias are private to this ID. Name and receipt remain independently contestable.
            std::array keys{rows.operation.first, rows.name.first, rows.blob.first, rows.alias.first};
            const auto existing =
                tx.ExistingKeys(std::span(keys).first(create_check_ == CreateCheck::FourKeys ? 4 : 2));
            collision = std::find(existing.begin(), existing.end(), true) != existing.end();
          }
          if (!collision) tx.InsertBlob(rows, proof != 0);
          return {};
        },
        hint, use_create_version_ ? &committed : nullptr);
    if (use_create_version_) {
      if (s.ok() && committed > 0) {
        auto prior = create_version_.load(std::memory_order_relaxed);
        while (prior < committed &&
               !create_version_.compare_exchange_weak(prior, committed, std::memory_order_relaxed)) {
        }
      } else if (!proof && hint > 0 && (!s.ok() || collision)) {
        auto old = hint;
        create_version_.compare_exchange_strong(old, 0, std::memory_order_relaxed);
      }
    }
    // A definite abort or a historical hit may be resolved at a fresh version. An unknown commit is returned
    // to the caller, which can replay the same operation ID and recover the durable decision on either MS.
    if ((s.ok() && collision) || (hint > 0 && s.code == KYTESTORE_BUSY)) return std::nullopt;
    return s;
  }

 private:
  std::shared_ptr<const FdbCreateSnapshot> CreateSnapshot(const Call& call) {
    using Clock = FdbCreateSnapshot::Clock;
    auto cached = std::atomic_load(&snapshot_);
    if (cached && cached->Current(Clock::now())) return cached;
    // One caller pays for a refresh. Concurrent creates can use the ordinary two-key transaction immediately.
    std::unique_lock lock(snapshot_refresh_, std::try_to_lock);
    if (!lock.owns_lock()) return {};
    cached = std::atomic_load(&snapshot_);
    if (cached && cached->Current(Clock::now())) return cached;
    auto fresh = std::make_shared<FdbCreateSnapshot>(Clock::now());
    if (current_stage) ++current_stage->snapshot_refreshes;
    const auto s = Execute(call, Access::Read, [&](FdbBatch& tx) -> Status {
      tx.CaptureCreateKeys(*fresh);
      return {};
    });
    if (!s.ok()) return {};
    std::atomic_store(&snapshot_, std::shared_ptr<const FdbCreateSnapshot>(fresh));
    if (!fresh->Current(Clock::now())) return {};
    return fresh;
  }

  bool PublishCertifiedBatch(const Call& call, std::span<FdbCreateBatch::Request*> requests,
                             const FdbCreateSnapshot& snapshot) {
    std::set<std::string> guards;
    int64_t version = 0;
    for (const auto* request : requests) {
      const auto name = RowCodec::Key(request->rows.name.first);
      const auto operation = RowCodec::Key(request->rows.operation.first);
      version = snapshot.AbsentAt(name, operation);
      // Native read conflicts only guard against other transactions. Use checked, read-your-writes admission
      // when two operations in this same local batch touch the same name or receipt.
      if (!version || !guards.insert(name).second || !guards.insert(operation).second) return false;
    }
    const auto status = Execute(
        call, Access::Write,
        [&](FdbBatch& tx) -> Status {
          for (const auto& key : guards) tx.Protect(key);
          for (const auto* request : requests) tx.InsertBlob(request->rows, true);
          if (current_stage) current_stage->certified_creates += requests.size();
          return {};
        },
        version);
    for (auto* request : requests) {
      if (status.code == KYTESTORE_BUSY)
        request->result.reset();
      else
        request->result = status;
    }
    return true;
  }

  void PublishCreates(Call call, std::span<FdbCreateBatch::Request*> requests) {
    // Expired waiters have made no changes. All admitted requests share the shortest remaining native timeout.
    const auto now = FdbCreateBatch::Clock::now();
    auto active = std::partition(requests.begin(), requests.end(), [&](auto* request) {
      if (request->deadline > now) return true;
      request->result = Status{KYTESTORE_DEADLINE_EXCEEDED, "create queue deadline"};
      return false;
    });
    requests = requests.first(active - requests.begin());
    if (requests.empty()) return;
    auto earliest = (*std::min_element(requests.begin(), requests.end(), [](auto* a, auto* b) {
                      return a->deadline < b->deadline;
                    }))->deadline;
    call.timeout_us =
        std::max<int64_t>(1, std::chrono::duration_cast<std::chrono::microseconds>(earliest - now).count());
    if (create_check_ == CreateCheck::Snapshot) {
      const kyte::v2::local::IoDeadline budget(call.timeout_us);
      auto snapshot = CreateSnapshot(call);
      if (!(call.timeout_us = budget.Remaining())) {
        for (auto* r : requests) r->result = Status{KYTESTORE_DEADLINE_EXCEEDED, "FDB Create batch snapshot deadline"};
        return;
      }
      if (snapshot && PublishCertifiedBatch(call, requests, *snapshot)) return;
    }
    const size_t checked_count = create_check_ == CreateCheck::FourKeys ? 4 : 2;
    std::vector<StoreKey> keys;
    keys.reserve(requests.size() * checked_count);
    for (auto* request : requests) {
      const auto& r = request->rows;
      std::array rows{&r.operation, &r.name, &r.blob, &r.alias};
      for (auto* row : std::span(rows).first(checked_count)) keys.push_back(row->first);
    }
    auto status = Run(call, true, [&](Transaction& tx) -> Status {
      // Issue all conflict-protected point reads together. A staged winner is visible to later requests
      // in this batch. Replays and occupied names return to the normal service transaction after commit.
      tx.ExistingKeys(keys);
      for (auto* request : requests) {
        const auto& r = request->rows;
        std::array rows{&r.operation, &r.name, &r.blob, &r.alias};
        if (std::ranges::any_of(std::span(rows).first(checked_count), [&](auto* row) { return tx.Find(row->first); })) {
          request->result.reset();
        } else {
          for (auto* row : rows) tx.Put(row->first, row->second);
          request->result = Status{};
        }
      }
      return {};
    });
    if (!status.ok())
      for (auto* request : requests) request->result = status;
  }

  FdbCreateBatch creates_;                          // Independent creates waiting for a durable publication on this MS.
  CreateCheck create_check_ = CreateCheck::Issuer;  // Uniqueness checks for a fresh allocator-issued ID.
  std::mutex snapshot_refresh_;                     // At most one native index scan per MS at a time.
  std::shared_ptr<const FdbCreateSnapshot> snapshot_;  // Atomically published, immutable filter for this namespace.
  bool use_create_version_ = false;  // Allow a local confirmed version only for the conditional Create fast path.
  std::atomic<int64_t> create_version_{
      0};  // Latest known committed Create version of this MS. Zero requests a fresh GRV.
};

static std::unique_ptr<MetadataStore> OpenBenchmarkFdb(uint64_t cluster_id, bool primary) {
  const char* file = std::getenv("KYTE_BENCH_FDB_CLUSTER_FILE");
  const char* run = std::getenv("KYTE_BENCH_FDB_RUN_ID");
  if (!file || !*file || !run || std::string_view(run).size() != 32 ||
      std::string_view(run).find_first_not_of("0123456789abcdef") != std::string_view::npos)
    throw std::invalid_argument("run the local metastore comparison driver to provision a private FDB keyspace");
  try {
    auto scope = std::string("kyte-benchmark/") + run;
    const auto* live = std::getenv("KYTE_BENCH_FDB_LIVE");
    if (!live || std::string_view(live) != "1") return std::make_unique<FdbBenchStore>(cluster_id, scope + "/", file);

    // Use the production transactions and lease clock in a private scope. The first MS applies the
    // schema, then its peer verifies the same catalog. Reopening after preload preserves this scope.
    auto store = std::make_unique<Catalog>(cluster_id, scope, file,
                                           kyte::metastore::MetaStoreOptions{}.io_timeout_seconds, true);
    auto status = primary ? store->ApplySchema() : store->CheckSchema();
    if (!status.ok()) throw std::runtime_error(status.message);
    return store;
  } catch (const Failure& error) {
    throw std::runtime_error(error.status.message);
  } catch (const StoreFailure& error) {
    throw std::runtime_error(error.status.message);
  }
}
BenchStores OpenBenchStores(unsigned, uint64_t cluster_id) {
  return {OpenBenchmarkFdb(cluster_id, true), OpenBenchmarkFdb(cluster_id, false), {}, true};
}
}  // namespace kytestore::benchmarks::metaserver
