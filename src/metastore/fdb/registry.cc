#include "common/io_deadline.h"
#include "common/log.h"
#include "common/system_util.h"
#include "coordinator/store.h"
#include "coordinator/topology/fdb_rows.h"
#include "metastore/fdb/provider.h"
#include "metastore/fdb/registry_record.h"

namespace kyte::metastore::fdb {
using namespace kyte::coordinator;
class Registry final : public CoordinatorStore {
 public:
  // The FDB subspace is part of the on-disk layout, independent of the executable name.
  Registry(const MetaStoreOptions& o, uint64_t cluster)
      : CoordinatorStore(cluster), db_(o.cluster_file, Database::Scope(cluster), "rs", "2", o.io_timeout_seconds) {}
  Result Schema(SchemaAction a) override { return db_.Schema(a == SchemaAction::Apply); }
  Result PluginTopology(const topology::Request& r, topology::Reply& out) override {
    if (r.cluster != cluster_id_) return {Code::kClusterMismatch};
    topology::Reply committed;
    auto status = Run<Result>(r.op != topology::Op::List, LeasePolicy::kRpcTimeoutUs, [&](auto* tx, uint64_t now) {
      TopologyRows rows(tx, Key("plugins-v1", topology::Directory::Prefix(r)));
      return topology::Directory::Apply(rows, now, r, committed);
    });
    if (status.ok()) out = std::move(committed);
    return status;
  }
  Result ResourceTopology(const resources::Request& r, resources::Reply& out) override {
    if (r.cluster != cluster_id_) return {Code::kClusterMismatch};
    resources::Reply decided;
    auto s = Run<Result>(!r.id.empty(), LeasePolicy::kRpcTimeoutUs, [&](auto* tx, uint64_t) {
      TopologyRows rows(tx, Key("plugins-v1", resources::Directory::Prefix(r)));
      return resources::Directory::Apply(rows, r, decided);
    });
    if (s.ok()) {
      out = std::move(decided);
      return out.Outcome();
    }
    return s;
  }
  CoordinatorHeartbeatReply Report(const ChunkServerReport&, uint64_t) override;
  CoordinatorHeartbeatReply ManageDisk(const DiskPolicyRequest&) override;
  Result Resolve(std::string_view, std::string_view, ChunkServerEndpoint&, uint64_t, uint64_t*) const override;
  Result ListDisks(const DiskPage&, std::vector<LiveDisk>&, uint64_t) const override;
  Result PublishService(std::string_view, const ControlServiceReport&) override;
  Result ListMeta(const ChunkServerEndpoint&, uint64_t, std::vector<ChunkServerEndpoint>&) const override;
  Result Inventory(const InventoryPage&, std::vector<InventoryEntry>&) const override;

 private:
  template <class Reply, class Action>
  Reply Run(bool write, uint64_t timeout, Action fn) const {
    const kyte::v2::local::IoDeadline deadline(timeout);
    for (unsigned attempt = 1;; ++attempt) try {
        auto tx = db_.Begin(deadline.Remaining());
        auto marker = db_.Verify(tx.get());
        auto now = db_.Now(tx.get());
        db_.CheckSchema(marker);
        Reply reply = fn(tx.get(), now);
        if (write) {
          if constexpr (std::is_same_v<Reply, Result>) {
            if (reply.ok()) Database::Commit(tx.get());
          } else if (reply.status.ok())
            Database::Commit(tx.get());
        }
        return reply;
      } catch (const Failure& error) {
        if (error.status.cause == Code::kConflict && attempt < 4 && deadline.Remaining()) continue;
        auto s = error.status;
        s.control_hint.scope = control::FailureScope::Dependency;
        return Reply{std::move(s)};
      }
  }
  std::string Key(std::string_view family, std::string_view id = {}) const {
    auto k = db_.prefix();
    k.append(family);
    k.push_back('/');
    k.append(id);
    return k;
  }
  static std::string Endpoint(const ChunkServerEndpoint& ep) { return ep.ip + char(0) + Database::Number(ep.port); }
  // One reverse claim per protocol. Distinct transports may share an IP and port number.
  std::vector<std::string> ListenerKeys(const ChunkServerEndpoint& ep) const {
    std::vector<std::string> keys;
    if (ep.port) keys.push_back(Key("endpoint", Endpoint(ep)));
    if (ep.rdma_port) keys.push_back(Key("rdma_endpoint", Endpoint({ep.ip, ep.rdma_port})));
    return keys;
  }
  static std::optional<RegistryRecord> Read(FDBTransaction* t, const std::string& k) {
    auto value = Database::Get(t, k);
    if (!value) return {};
    return RegistryRecord::Decode(k, *value);
  }
  static void Save(FDBTransaction* t, const std::string& k, const RegistryRecord& r) {
    Database::Set(t, k, r.Encode(k));
  }
  CoordinatorHeartbeatReply Renew(const ChunkServerReport&, uint64_t session);
  static CoordinatorHeartbeatReply UpdateLease(const ChunkServerReport&, uint64_t session, uint64_t now,
                                               RegistryRecord&);
  void Retire(FDBTransaction*, const std::string&, RegistryRecord);
  CoordinatorHeartbeatReply Register(FDBTransaction*, uint64_t, const ChunkServerReport&);
  template <class Accept>
  void Scan(FDBTransaction* t, const std::string& prefix, std::string_view after, size_t limit, Accept accept) const {
    auto cursor = prefix;
    if (!after.empty()) {
      cursor.append(after);
      cursor.push_back(0);
    }
    const auto end = Database::End(prefix);
    while (limit) {
      const auto n = std::min<size_t>(limit, 256);
      const auto rows = Database::Range(t, cursor, end, n);
      for (const auto& [key, raw] : rows)
        if (accept(key.substr(prefix.size()), RegistryRecord::Decode(key, raw))) --limit;
      if (rows.size() < n || !limit) break;
      cursor = rows.back().first + char(0);
    }
  }
  Database db_;
};
void Registry::Retire(FDBTransaction* t, const std::string& disk, RegistryRecord r) {
  if (!r.session) return;
  for (const auto& route : ListenerKeys(r.route)) Database::Erase(t, route);
  Database::Erase(t, Key("node", r.owner + "/" + disk));
  r.session = 0;
  r.route = {};
  Save(t, Key("disk", disk), r);
}
CoordinatorHeartbeatReply Registry::Register(FDBTransaction* t, uint64_t now, const ChunkServerReport& r) {
  const auto& disk = r.disk_ids.front();
  const auto dk = Key("disk", disk), ak = Key("attempt", r.attempt_id);
  auto binding = Read(t, dk);
  if (binding && binding->owner != r.node_id) return {{Code::kConflict, "disk belongs to another node"}};
  if (auto replay = Database::Get(t, ak)) {
    if (replay->size() != disk.size() + 8) return {{Code::kCorruption, "invalid registration receipt"}};
    if (!replay->starts_with(disk)) return {{Code::kConflict, "registration attempt belongs to another disk"}};
    const auto session = Database::DecodeNumber(std::string_view(*replay).substr(disk.size()));
    if (!session) return {{Code::kCorruption, "invalid registration session"}};
    if (!binding) return {{Code::kNotFound, "unregistered disk"}};
    const auto previous = binding->heartbeat;
    auto reply = UpdateLease(r, session, now, *binding);
    if (reply.status.ok() && r.heartbeat_sn != previous) Save(t, dk, *binding);
    return reply;
  }
  // The non-snapshot sibling range fences a concurrent first registration or node address change.
  auto prefix = Key("node", r.node_id + "/");
  uint64_t wait = 0;
  std::vector<std::pair<std::string, RegistryRecord>> retired;
  for (const auto& [key, _] : Database::Range(t, prefix, Database::End(prefix), SIZE_MAX)) {
    auto id = key.substr(prefix.size());
    auto other = Read(t, Key("disk", id));
    if (!other || !other->session || other->owner != r.node_id)
      return {{Code::kCorruption, "invalid node route index"}};
    if (other->route.ip == r.endpoint.ip && (id != disk || other->route == r.endpoint)) continue;
    wait = std::max(wait, Observe(id, other->session, other->heartbeat, other->period));
    if (other->expiry >= now) wait = std::max(wait, other->expiry - now + 1);
    retired.emplace_back(std::move(id), std::move(*other));
  }
  if (wait) return {{Code::kBusy, "previous endpoint has a live or unconfirmed lease"}, 0, wait};
  for (auto& [id, other] : retired) Retire(t, id, std::move(other));
  const auto routes = ListenerKeys(r.endpoint);
  for (const auto& route : routes) {
    if (auto prior = Database::Get(t, route); prior && *prior != disk) {
      auto other = Read(t, Key("disk", *prior));
      if (!other || !other->route.SharesListener(r.endpoint)) return {{Code::kCorruption, "invalid endpoint index"}};
      Retire(t, *prior, std::move(*other));
    }
  }
  const auto seq = Key("next");
  auto high = Database::Get(t, seq);
  auto last = high ? Database::DecodeNumber(*high) : 0;
  if (last == UINT64_MAX) return {{Code::kOutOfRange, "Coordinator session IDs exhausted"}};
  const auto session = last + 1;
  Database::Set(t, seq, Database::Number(session));
  Database::Set(t, ak, disk + Database::Number(session));
  for (const auto& route : routes) Database::Set(t, route, disk);
  Database::Set(t, prefix + disk, "");
  auto& row = binding ? *binding : binding.emplace();
  const auto duration = LeasePolicy::LeaseMicros(r.interval_seconds);
  row.owner = r.node_id;
  row.route = r.endpoint;
  row.session = session;
  row.period = r.interval_seconds;
  row.heartbeat = r.heartbeat_sn;
  row.accepts = r.accepts_new_groups;
  row.dashboard = r.dashboard;
  row.expiry = now + duration;
  Save(t, dk, row);
  return {{}, session, 0, duration, {}, row.policy};
}
CoordinatorHeartbeatReply Registry::UpdateLease(const ChunkServerReport& r, uint64_t session, uint64_t now,
                                                RegistryRecord& row) {
  if (row.owner.empty()) return {{Code::kNotFound, "unregistered disk"}};
  if (row.owner != r.node_id) return {{Code::kConflict, "disk belongs to another node"}};
  auto s = MembershipPolicy::CheckSession(session, row.session, row.route == r.endpoint);
  if (s.ok()) s = MembershipPolicy::CheckHeartbeat(r, row.heartbeat, row.period, row.accepts, row.dashboard);
  if (!s.ok()) return {s};
  if (row.expiry < now) return {{Code::kNotFound, "membership session expired"}};
  if (r.heartbeat_sn != row.heartbeat) {
    row.period = r.interval_seconds;
    row.heartbeat = r.heartbeat_sn;
    row.accepts = r.accepts_new_groups;
    row.dashboard = r.dashboard;
    row.expiry = now + LeasePolicy::LeaseMicros(row.period);
  }
  return {{}, session, 0, row.expiry - now, {}, row.policy};
}

CoordinatorHeartbeatReply Registry::Renew(const ChunkServerReport& r, uint64_t session) {
  const auto key = Key("disk", r.disk_ids.front());
  const kyte::v2::local::IoDeadline deadline(LeasePolicy::kRpcTimeoutUs);
  for (unsigned attempt = 1;; ++attempt) try {
      auto tx = db_.Begin(deadline.Remaining());
      // Submit the only three required reads at once. The disk and schema conflict ranges fence
      // concurrent takeover or isolation. A duplicate observes the stored expiry without extending it.
      auto marker = db_.Verify(tx.get());
      auto clock = db_.ReadClock(tx.get(), true);
      auto disk = Database::Read(tx.get(), key);
      db_.CheckSchema(marker);
      const auto now = Database::ClockValue(clock);
      auto value = Database::Value(disk);
      if (!value) return {{Code::kNotFound, "unregistered disk"}};
      auto row = RegistryRecord::Decode(key, *value);
      const auto previous = row.heartbeat;
      auto reply = UpdateLease(r, session, now, row);
      if (reply.status.ok() && previous != r.heartbeat_sn) {
        Save(tx.get(), key, row);
        Database::Commit(tx.get());
      }
      return reply;
    } catch (const Failure& e) {
      if (e.status.cause == Code::kConflict && attempt < 4 && deadline.Remaining()) continue;
      auto s = e.status;
      s.control_hint.scope = control::FailureScope::Dependency;
      return {std::move(s)};
    }
}

CoordinatorHeartbeatReply Registry::Report(const ChunkServerReport& r, uint64_t session) {
  if (auto s = MembershipPolicy::Validate(r); !s.ok()) return {s};
  if (session) return Renew(r, session);
  if (r.attempt_id.empty()) return {{Code::kInvalidArgument, "registration requires attempt_id"}};
  return Run<CoordinatorHeartbeatReply>(true, LeasePolicy::kRpcTimeoutUs,
                                        [&](auto* t, auto now) { return Register(t, now, r); });
}
Result Registry::Resolve(std::string_view node, std::string_view disk, ChunkServerEndpoint& ep, uint64_t timeout,
                         uint64_t* session) const {
  if (!kytestore::SystemUtil::ValidStorageId(node) || !kytestore::SystemUtil::ValidStorageId(disk))
    return {Code::kInvalidArgument, "invalid disk identity"};
  return Run<Result>(false, timeout, [&](auto* t, auto now) -> Result {
    auto r = Read(t, Key("disk", disk));
    if (!r || r->owner != node) return {Code::kNotFound, "unknown disk on node"};
    if (r->policy.access == DiskAccess::Offline)
      return {r->fence >= now ? Code::kBusy : Code::kUnavailable, "disk is administratively offline"};
    if (!r->session || r->expiry < now) return {Code::kUnavailable, "disk has no live endpoint"};
    ep = r->route;
    if (session) *session = r->session;
    return {};
  });
}
Result Registry::ListDisks(const DiskPage& p, std::vector<LiveDisk>& out, uint64_t timeout) const {
  if (auto s = MembershipPolicy::Validate(p); !s.ok()) return s;
  return Run<Result>(false, timeout, [&](auto* t, auto now) -> Result {
    std::vector<LiveDisk> rows;
    Scan(t, Key("disk"), p.after_disk_id, p.limit, [&](const auto& id, const auto& r) {
      bool live = r.session && r.expiry >= now;
      if (p.view == DiskPage::View::Restricted
              ? r.policy.access == DiskAccess::Active
              : !live && !(p.view == DiskPage::View::WithOffline && r.policy.access == DiskAccess::Offline))
        return false;
      rows.push_back({r.owner, id, live ? r.route : ChunkServerEndpoint{}, live ? r.session : 0,
                      live && r.accepts && r.policy.access == DiskAccess::Active, live ? r.expiry - now : 0,
                      r.policy.access, r.policy.revision});
      return true;
    });
    out = std::move(rows);
    return {};
  });
}
CoordinatorHeartbeatReply Registry::ManageDisk(const DiskPolicyRequest& req) {
  if (auto s = MembershipPolicy::Validate(req); !s.ok()) return {s};
  bool changed = false;
  std::string owner;
  auto result = Run<CoordinatorHeartbeatReply>(
      true, LeasePolicy::kRpcTimeoutUs, [&](auto* t, auto now) -> CoordinatorHeartbeatReply {
        changed = false;
        auto key = Key("disk", req.disk_id);
        auto row = Read(t, key);
        if (!row) return {{Code::kNotFound, "unknown disk ID"}};
        if ((!req.node_id.empty() && req.node_id != row->owner) || (!req.ip.empty() && req.ip != row->route.ip))
          return {{Code::kConflict, "disk identity mismatch"}};
        auto& policy = row->policy;
        changed = req.desired && *req.desired != policy.access;
        if (req.desired && req.expected_revision != policy.revision &&
            (changed || !policy.revision || req.expected_revision != policy.revision - 1))
          return {{Code::kConflict, "disk policy revision changed"}};
        if (changed) {
          if (policy.revision >= INT64_MAX) return {{Code::kOutOfRange, "disk policy revision exhausted"}};
          policy = {*req.desired, policy.revision + 1};
          row->fence = policy.access == DiskAccess::Active ? 0 : row->expiry;
          Save(t, key, *row);
          owner = row->owner;
        }
        return {{}, 0, row->fence > now ? row->fence - now : 0, 0, {}, policy};
      });
  if (result.status.ok() && changed)
    LOG(INFO, (kytestore::logging::Fields{0, owner, req.disk_id}),
        "event=disk_policy cluster_id=%llu access=%s revision=%llu", (unsigned long long)cluster_id_,
        DiskPolicy::Name(result.policy.access).data(), (unsigned long long)result.policy.revision);
  return result;
}
Result Registry::PublishService(std::string_view role, const ControlServiceReport& m) {
  if (role != kCoordinatorRole && role != "ms") return {Code::kInvalidArgument, "unknown service role"};
  if (auto s = MembershipPolicy::Validate(m); !s.ok()) return s;
  return Run<Result>(true, LeasePolicy::kRpcTimeoutUs, [&](auto* t, auto now) -> Result {
    auto key = Key(role, Endpoint(m.endpoint));
    auto prior = Read(t, key);
    if (prior && prior->owner == m.instance_id) {
      if (prior->heartbeat > m.heartbeat_sn ||
          (prior->heartbeat == m.heartbeat_sn &&
           (prior->period != m.interval_seconds || prior->dashboard != m.dashboard)))
        return {Code::kConflict, "stale control heartbeat"};
      if (prior->heartbeat == m.heartbeat_sn)
        return prior->expiry >= now ? Result{} : Result{Code::kNotFound, "control lease expired"};
    } else if (prior && prior->expiry >= now)
      return {Code::kBusy, "another control service holds this endpoint"};
    RegistryRecord r;
    r.owner = m.instance_id;
    r.route = m.endpoint;
    r.dashboard = m.dashboard;
    r.heartbeat = m.heartbeat_sn;
    r.period = m.interval_seconds;
    r.expiry = now + LeasePolicy::LeaseMicros(m.interval_seconds);
    Save(t, key, r);
    return {};
  });
}
Result Registry::ListMeta(const ChunkServerEndpoint& after, uint64_t limit,
                          std::vector<ChunkServerEndpoint>& out) const {
  return Run<Result>(false, LeasePolicy::kRpcTimeoutUs, [&](auto* t, auto now) -> Result {
    std::vector<ChunkServerEndpoint> rows;
    Scan(t, Key("ms"), after.ip.empty() ? std::string{} : Endpoint(after), limit, [&](const auto&, const auto& r) {
      if (r.expiry < now) return false;
      rows.push_back(r.route);
      return true;
    });
    out = std::move(rows);
    return {};
  });
}
Result Registry::Inventory(const InventoryPage& p, std::vector<InventoryEntry>& out) const {
  if (auto s = MembershipPolicy::Validate(p); !s.ok()) return s;
  return Run<Result>(false, LeasePolicy::kRpcTimeoutUs, [&](auto* t, auto now) -> Result {
    bool disk = p.role == "cs";
    std::vector<InventoryEntry> rows;
    Scan(t, Key(disk ? "disk" : p.role), disk || p.after.empty() ? p.after : Endpoint({p.after, p.after_port}), p.limit,
         [&](const auto& id, const auto& r) {
           InventoryEntry e;
           if (disk) {
             e.node = r.owner;
             e.disk = id;
             e.access = DiskPolicy::Name(r.policy.access);
             e.accepts = r.accepts;
           }
           e.rpc = r.route;
           e.dashboard = r.dashboard;
           e.remaining_us = (!disk || r.session) && r.expiry > now ? r.expiry - now : 0;
           e.seen_us = r.expiry - LeasePolicy::LeaseMicros(r.period);
           rows.push_back(std::move(e));
           return true;
         });
    out = std::move(rows);
    return {};
  });
}
Result OpenCoordinator(const MetaStoreOptions& o, uint64_t cluster, std::unique_ptr<CoordinatorStore>& out) try {
  out = std::make_unique<Registry>(o, cluster);
  return {};
} catch (const Failure& e) {
  return e.status;
}
}  // namespace kyte::metastore::fdb
