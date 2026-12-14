#pragma once

#include "common/log.h"
#include "metaserver/group_claim_policy.h"
#include "metaserver/store.h"
#include "metastore/sql.h"

namespace kyte::meta {
// Each instance uses one authoritative SQL primary and serves one cluster.
// ApplySchema is an explicit deployment step. Serving a different or missing schema fails closed.
class SqlMetadataStore final : public MetadataStore {
 public:
  static constexpr uint32_t kCatalogSchemaVersion = 33;
  static constexpr uint32_t kPostgresSchemaVersion = 36;  // Blob name keys include their business namespace.
  SqlMetadataStore(metastore::MetaStoreOptions options, uint64_t cluster_id,
                   unsigned claim_workers = GroupClaimPolicy::kDefaultWorkers);
  Status ReserveIds(const Call&, IdKind, uint64_t count, IdRange&) override;
  std::optional<Status> TryCreateBlob(const Call&, const BlobCreateRows&) override;
  Status ApplySchema() override;
  Status CheckSchema() override;
  Status Run(const Call&, bool writable, const std::function<Status(Transaction&)>&) override;
  Status Background(const Call&, bool writable, const std::function<Status(Transaction&)>&) override;
  Status RunGcPage(const Call&, const std::function<Status(Transaction&)>&) override;
  Status RunWriterPublication(const Call&, const std::function<Status(Transaction&)>&) override;
  Status RunUnitReceipts(const Call&, const std::function<Status(Transaction&)>&) override;
  bool ForegroundBusy() const override { return pool_.Saturated(); }
  void Metrics(protocol::OpenMetricsCounters&) const override;
  std::array<metastore::PoolStats, 3> PoolStats() const override {
    return {pool_.Stats(), physical_pool_.Stats(), background_pool_.Stats()};
  }
  Status RunCatalogMaintenance(const Call&, const std::function<Status(Transaction&)>&) override;
  Status RunWorkResult(const Call&, const std::function<Status(Transaction&)>&) override;
  Status RunWorkClaim(const Call&, const std::function<Status(Transaction&)>&) override;
  bool PreferPointReads() const override { return postgres_; }
  Status ReadOne(const Call&, const StoreKey&, std::optional<StoreRow>&) override;
  Status ReadMapSnapshot(const Call&, const std::function<Status(Transaction&)>&) override;

 private:
  template <class Action>
  Status Execute(const Call&, Access, const Action&,
                 metastore::SqlSession::Isolation = metastore::SqlSession::Isolation::SessionDefault);
  metastore::SqlPool& PoolFor(Access);
  Status Schema(bool apply);
  void LogFailure(const Call&, bool writable, const char* stage, const StoreFailure&);
  std::string endpoint_;
  bool postgres_;
  metastore::SqlPool pool_;
  metastore::SqlPool physical_pool_;
  metastore::SqlPool background_pool_;
  uint64_t cluster_id_;
  std::array<kytestore::logging::RateLimit, 3> warnings_;
};
}  // namespace kyte::meta
