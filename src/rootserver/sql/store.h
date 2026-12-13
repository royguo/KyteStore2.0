#pragma once

#include "metastore/sql.h"
#include "rootserver/store.h"

namespace kyte::root {
class SqlRootStore final : public RootStore {
 public:
  SqlRootStore(const metastore::MetaStoreOptions& options, uint64_t cluster_id)
      : RootStore(cluster_id), pool_(options) {}
  Result PublishService(std::string_view, const ControlServiceReport&) override;
  Result Inventory(const InventoryPage&, std::vector<InventoryEntry>&) const override;
  Result ListMeta(const ChunkServerEndpoint&, uint64_t, std::vector<ChunkServerEndpoint>&) const override;
  RootHeartbeatReply ManageDisk(const DiskPolicyRequest&) override;
  Result Schema(SchemaAction) override;
  Result PluginTopology(const topology::Request&, topology::Reply&) override;
  Result ResourceTopology(const resources::Request&, resources::Reply&) override;
  metastore::PoolStats PoolStats() const override { return pool_.Stats(); }
  RootHeartbeatReply Report(const ChunkServerReport&, uint64_t session) override;
  Result ListDisks(const DiskPage&, std::vector<LiveDisk>&, uint64_t timeout_us) const override;
  Result Resolve(std::string_view node, std::string_view disk, ChunkServerEndpoint&, uint64_t timeout_us,
                 uint64_t* session = nullptr) const override;

 private:
  template <class Action>
  Result TopologyTransaction(const std::string& prefix, metastore::SqlSession::Isolation isolation, Action action);
  RootHeartbeatReply ReportTransaction(const ChunkServerReport&, uint64_t session);
  RootHeartbeatReply Register(metastore::SqlSession&, const ChunkServerReport&);
  RootHeartbeatReply Renew(metastore::SqlSession&, const ChunkServerReport&, uint64_t session);
  static bool DecodePolicy(const std::optional<std::string>&, const std::optional<std::string>&, DiskPolicy&);
  static Result StorageStatus(Result);
  static Result ReadClock(metastore::SqlSession&, uint64_t& now);
  mutable metastore::SqlPool pool_;
};
}  // namespace kyte::root
