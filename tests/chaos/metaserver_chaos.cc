#include <algorithm>
#include <charconv>
#include <iostream>
#include <random>
#include <stdexcept>
#include <thread>

#include "../ut/common/metaserver_fixture.h"
#include "../ut/common/read_map_snapshot.h"
#include "frozen_placement_chaos.h"
#include "metaserver/tail_verification.h"
#include "protocol/read_sources.h"
#include "protocol/rs_codec.h"

namespace kytestore::tests::meta_chaos {
using namespace meta_fixture;

class Scenario {
 public:
  explicit Scenario(uint64_t seed) : rng_(seed) {}
  uint64_t restarts = 0, retries = 0, verified_bytes = 0, business_namespace_trials = 0;
  void Trial(unsigned trial);

 private:
  static void Check(bool condition, std::string_view message) {
    if (!condition) throw std::runtime_error(std::string(message));
  }
  template <class Action>
  void Run(std::string_view step, Action action) {
    Status last;
    for (unsigned attempt = 0; attempt < 500; ++attempt) {
      if (rng_() % 6 == 0) {
        f_.Restart();
        ++restarts;
      }
      auto& service = rng_() % 2 ? *f_.a : *f_.b;
      auto status = action(service);
      if (status.ok()) return;
      if (status.code != KYTESTORE_BUSY && status.code != KYTESTORE_UNAVAILABLE &&
          status.code != KYTESTORE_DEADLINE_EXCEEDED && status.code != KYTESTORE_OUTCOME_UNKNOWN &&
          status.code != KYTESTORE_IO_TIMEOUT && status.code != KYTESTORE_IO_ERROR)
        throw std::runtime_error(std::string(step) + ": " + status.message + " (" + std::to_string(status.code) + ")");
      last = std::move(status);
      ++retries;
    }
    throw std::runtime_error(std::string(step) + " exceeded retry budget: " + last.message);
  }
  template <class T, class Action>
  T Wait(std::string_view step, Action action) {
    Decision<T> d;
    bool retry = false;
    Run(step, [&](Service& server) {
      // The maintainer keeps running while a caller loses transaction or RPC replies.
      if (retry) f_.Pump();
      retry = true;
      auto status = action(server, d);
      if (!status.ok() || !std::holds_alternative<Pending>(d)) return status;
      return Status{KYTESTORE_BUSY, "decision still pending"};
    });
    return std::get<T>(d);
  }
  void CollectHistory();
  void CheckRead(BlobId id, std::string_view expected);
  std::string ReadExtent(const ChunkPlan&, const ReadSlice&, uint64_t local);
  void RaceName(BlobId id, const std::string& name);
  Fixture f_;
  std::mt19937_64 rng_;
};
void Scenario::CollectHistory() {
  // Race collection against service restarts, lost commits and retention of offline private units.
  for (unsigned turn = 0; turn < 4; ++turn) {
    GcRound round;
    Run("metadata garbage collection",
        [&](Service& service) { return service.Collector().Run(f_.call, "chaos-collector", round); });
    if (!round.busy) break;
  }
}
void Scenario::RaceName(BlobId id, const std::string& name) {
  const auto alias = name + "-alias";
  const auto left = f_.Mut(), right = f_.Mut();
  Status answers[2];
  std::thread other([&] { answers[1] = f_.b->HardLinkBlob(right, id, alias); });
  answers[0] = f_.a->HardLinkBlob(left, id, alias);
  other.join();
  unsigned winners = 0;
  for (size_t i = 0; i < 2; ++i) {
    const auto& original = answers[i];
    Run("replay competing link", [&](Service& ms) {
      auto decided = ms.HardLinkBlob(i ? right : left, id, alias);
      if (decided.ok() || decided.code == KYTESTORE_ALREADY_EXISTS) {
        if (original.ok() || original.code == KYTESTORE_ALREADY_EXISTS)
          Check(original.code == decided.code, "committed name decision changed");
        winners += decided.ok();
        return Status{};
      }
      return decided;
    });
  }
  Check(winners == 1, "competing name operations had the wrong number of winners");
  const auto rename = f_.Mut();
  auto renamed = alias + "-moved";
  Wait<std::monostate>("rename winning alias", [&](Service& ms, auto& out) {
    return ms.RenameBlob(rename, id, alias, renamed, RenameMode::NoReplace, out);
  });
  BlobNamePage names;
  Run("enumerate live aliases", [&](Service& ms) { return ms.ListBlobNames(f_.call, id, "", 4, names); });
  Check(names.names == std::vector<std::string>{name, renamed} && !names.has_more,
        "inconsistent forward and reverse names");
  const auto unlink = f_.Mut();
  Wait<std::monostate>("remove alias", [&](Service& ms, auto& out) { return ms.UnlinkBlob(unlink, id, renamed, out); });
}
std::string Scenario::ReadExtent(const ChunkPlan& plan, const ReadSlice& route, uint64_t local) {
  const auto source = [&](size_t i) -> const ChunkClient::Unit* {
    if (!(route.eligible_slots & (UINT64_C(1) << i))) return nullptr;
    const auto bound = route.Source(i);
    const auto it = f_.chunks.units.find({bound.id, static_cast<uint16_t>(i)});
    Check(it != f_.chunks.units.end() && bound.uid == it->second.slot.unique_id &&
              bound.target == it->second.slot.target && it->second.group == plan.key,
          "published an absent or stale unit");
    return &it->second;
  };
  const auto bytes = [&](const ChunkClient::Unit& unit) {
    Check(route.offset + route.length <= unit.length && route.offset + route.length <= unit.data.size(),
          "published a short data unit");
    return unit.data.substr(route.offset, route.length);
  };
  if (const auto* direct = source(route.slot)) return bytes(*direct);
  if (plan.replica_type == ReplicaType::Replica) {
    for (size_t i = 0; i < plan.replicas.size(); ++i)
      if (const auto* copy = source(i)) return bytes(*copy);
    throw std::runtime_error("replicated extent has no eligible copy");
  }
  const auto [k, m, stripe] = plan.ec;
  const auto packet = plan.packet_bytes;
  const bool partial = route.tail && local >= route.tail->parity_prefix;
  const size_t used = partial ? route.tail->protected_end - route.tail->parity_prefix : stripe;
  std::vector<uint16_t> rows;
  std::vector<std::string> pieces;
  for (uint16_t row = 0; row < k + m && rows.size() < k; ++row) {
    std::string piece(route.length, '\0');
    const bool implied_zero = partial && row < k && size_t(row) * packet >= used;
    if (!implied_zero) {
      const bool redo = partial && row >= k;
      const auto* unit = source(redo ? row + m : row);
      if (!unit) continue;
      if (redo) {
        // The fake CS keeps the logical redo window plus its version record.
        const auto& cut = *route.tail;
        const auto rec = unit->redo_records.find(cut.redo_end);
        Check(rec != unit->redo_records.end() && rec->second.version == cut.version &&
                  rec->second.digest == cut.digest && TailVerification::Hash(unit->data) == cut.digest,
              "stale fixture redo window");
        piece = TailVerification::Parity(unit->data, packet, k, row - k).substr(route.offset % packet, route.length);
      } else if (partial) {
        const auto from = size_t(row) * packet + route.offset % packet;
        const auto n = std::min<size_t>(route.length, used - std::min(used, from));
        Check(!n || route.offset + n <= unit->data.size(), "short partial data source");
        if (n) piece.replace(0, n, unit->data, route.offset, n);
      } else
        piece = bytes(*unit);
    }
    rows.push_back(row);
    pieces.push_back(std::move(piece));
  }
  kyte::protocol::RsDecoder decoder;
  Check(rows.size() == k && decoder.Prepare(k, m, rows, route.slot), "published EC extent is undecodable");
  std::string result(route.length, '\0');
  for (size_t i = 0; i < rows.size(); ++i)
    decoder.Accumulate(i, reinterpret_cast<const uint8_t*>(pieces[i].data()), reinterpret_cast<uint8_t*>(result.data()),
                       result.size());
  return result;
}

void Scenario::CheckRead(BlobId id, std::string_view expected) {
  BlobReadMap snapshot;
  uint64_t next_inspection = 0;
  Run("open reader", [&](Service& ms) {
    if (next_inspection) {
      f_.store.now = std::max(f_.store.now.load(), next_inspection);
      f_.Pump();
    }
    auto status = ms.OpenRead(f_.call, id, snapshot);
    if (!status.ok() || snapshot.info.replica_type != ReplicaType::Replica) return status;
    for (const auto& block : snapshot.blocks) {
      for (const auto& route : block.groups) {
        if (route.start >= snapshot.info.eof || route.eligible_slots) continue;
        // A failed direct probe can temporarily isolate the last copy. Only an actual, pending MS check
        // permits waiting. Open a new map after its retry timer and still verify every byte against the writer.
        return f_.store.Run(f_.call, false, [&](Transaction& tx) -> Status {
          const auto& group = tx.Required<GroupRecord>({Table::Group, route.group_id});
          uint64_t due = UINT64_MAX;
          for (const auto& incident : group.incidents) {
            const auto& task = tx.Required<TaskRecord>({Table::Work, incident.task_id});
            if (!task.Completed()) due = std::min(due, task.expires);
          }
          Check(group.isolated_slots && due != UINT64_MAX, "unreadable retained group has no pending inspection");
          next_inspection = std::max<uint64_t>(1, due);
          return {KYTESTORE_BUSY, "waiting for an isolated copy to be verified"};
        });
      }
    }
    return Status{};
  });
  Check(snapshot.Valid(id) && snapshot.info.eof == expected.size(), "incorrect complete read map");
  ReadView v;
  Run("first mapping page", [&](Service& ms) { return ms.GetChunks(f_.call, id, {0, UINT64_MAX}, v); });
  std::string actual;
  auto read = [&](const ChunkPlan& plan, uint64_t size) {
    Check(plan.blob_start == actual.size(), "gap or overlap in published map");
    for (uint64_t offset = 0; offset < size;) {
      const bool ec = plan.replica_type == ReplicaType::EcUaw || plan.replica_type == ReplicaType::EcAw;
      size_t index = ec ? (offset / plan.packet_bytes) % plan.ec.data_units : 0;
      uint64_t unit_offset =
          ec ? offset / (plan.ec.stripe_size_bytes) * plan.packet_bytes + offset % plan.packet_bytes : offset;
      size_t n = ec ? std::min<uint64_t>(size - offset, plan.packet_bytes - offset % plan.packet_bytes) : size - offset;
      const auto& slot = plan.replicas.at(index);
      const auto route = snapshot.Locate(plan.blob_start + offset, size - offset);
      Check(route.target && *route.target == slot.target && route.chunk_id == slot.unit_chunk_id &&
                route.offset == unit_offset && route.length == n,
            "compact read map selected a different extent");
      actual += ReadExtent(plan, route, offset);
      offset += n;
    }
  };
  while (true) {
    for (const auto& chunk : v.chunks) read(chunk.plan, chunk.mapped_length);
    if (!v.next) break;
    auto cursor = v.next;
    const uint64_t capacity = v.state.capacity_bytes;
    Run("mapping page", [&](Service& ms) { return ms.GetChunks(f_.call, id, {0, capacity, 0, cursor}, v); });
  }
  if (v.state.open_tail) read(v.state.open_tail->plan, v.state.open_tail->checkin_length);
  Check(actual == expected, "published bytes disagree with independent append history");
  verified_bytes += actual.size();
}
void Scenario::Trial(unsigned trial) {
  constexpr std::array modes{ReplicaType::EcUaw, ReplicaType::Replica, ReplicaType::EcAw, ReplicaType::Replica};
  constexpr std::array<uint16_t, 6> copies{1, 2, 3, 4, 5, 8};
  const auto type = modes[trial % modes.size()];
  const uint16_t count = type == ReplicaType::Replica ? copies[(trial / 2) % copies.size()] : 0;
  const bool uaw = type == ReplicaType::EcUaw;
  const bool aw = type == ReplicaType::EcAw;
  const EcLayout geometry = !uaw && !aw ? EcLayout{} : (trial / 4) % 2 ? EcLayout{4, 2, 4096} : EcLayout{5, 2, 5120};
  const auto name = "blob-" + std::to_string(trial);
  constexpr uint16_t business = 42;
  if (trial == 0) {
    const auto op = f_.Mut();
    Run("register business namespace", [&](Service& ms) { return ms.CreateNamespace(op, business, "orders", {}); });
  } else if (trial == 2) {
    const auto op = f_.Mut();
    Run("rename business namespace", [&](Service& ms) { return ms.RenameNamespace(op, business, "billing"); });
  } else if (trial == 4) {
    const auto op = f_.Mut();
    Run("retire business namespace", [&](Service& ms) { return ms.SoftDeleteNamespace(op, business); });
  }
  const auto create = f_.Mut();
  const uint16_t ns = (trial + trial / modes.size()) % 2 ? KYTESTORE_DEFAULT_NAMESPACE_ID : business;
  BlobCreateOptions options{200000, type, name, geometry, count, 0, ns};
  BlobId id{};
  Run("create", [&](Service& ms) { return ms.CreateBlob(create, options, id); });
  if (ns == business) ++business_namespace_trials;
  Check(kytestore_blob_namespace_id(id) == ns, "create returned a different business namespace");
  Run("verify name isolation", [&](Service& ms) {
    BlobId sibling{};
    auto status = ms.LookupBlobId(f_.call, name, sibling, ns == business ? KYTESTORE_DEFAULT_NAMESPACE_ID : business);
    if (status.code == KYTESTORE_NOT_FOUND && !sibling.low) return Status{};
    Check(!status.ok(), "name leaked into the sibling namespace");
    return status;
  });
  OperationState result;
  OperationQuery lookup{create.operation_id, MutationMethod::CreateBlob, std::nullopt, Arguments().Add(options).Hash()};
  Run("recover create decision", [&](Service& ms) { return ms.QueryOperation(f_.call, lookup, result); });
  Check(std::get<BlobId>(std::get<CompletedOperation>(result).value).low == id.low, "create replay changed blob ID");
  RaceName(id, name);
  auto m = f_.Mut();
  SessionLease lease;
  Run("session", [&](Service& ms) { return ms.CreateSession(m, "chaos writer", lease); });
  const auto session = lease.session_id;
  Run("renew writer session", [&](Service& ms) { return ms.RenewSession(f_.call, id, session, 2, lease); });
  auto open = f_.Mut();
  auto w =
      Wait<WriteView>("open writer", [&](Service& ms, auto& d) { return ms.OpenWrite(open, id, lease.session_id, d); });
  WriterPosition pos{w.owner, w.view.state.map_version, w.view.state.sealed_prefix_end};
  ChunkPlan active;
  auto install = [&](const PreparedChunkGroup& candidate, const WriterProgress& writer) {
    CommitChunkGroupRequest req{writer, candidate.plan.key, candidate.predecessor, f_.chunks.CreateUnits(candidate),
                                true};
    CommittedChunkGroup installed;
    auto commit = f_.Mut();
    Run("activate group", [&](Service& ms) { return ms.CommitChunkGroup(commit, req, installed); });
    return installed;
  };
  auto prepare_next = [&](const WriterProgress& writer, ChunkKey old) {
    PreparedChunkGroup candidate;
    auto op = f_.Mut();
    Run("prepare group", [&](Service& ms) { return ms.PrepareChunkGroup(op, {writer.position, old, {}}, candidate); });
    return install(candidate, writer);
  };
  Check(w.candidate.has_value() && !w.view.state.open_tail, "first candidate leaked");
  Check(w.view.state.replica_count == count && w.candidate->plan.replica_count == count &&
            (!count || w.candidate->plan.replicas.size() == count),
        "placement lost the replication factor");
  auto installed = install(*w.candidate, {pos, {}});
  active = installed.active;
  pos.map_version = installed.map_version;
  const size_t length = aw ? 2 * geometry.stripe_size_bytes : 8300 + rng_() % 5000;
  std::string bytes(length, '\0');
  for (auto& byte : bytes) byte = static_cast<char>(rng_());
  auto tail = f_.chunks.Write(active, bytes, 1);
  uint64_t checked = 0;
  Run("checkin", [&](Service& ms) { return ms.CheckinChunk(f_.call, pos, tail, checked); });
  Check(checked == bytes.size(), "checkin lost confirmed tail");
  m = f_.Mut();
  auto first = Wait<RetainedStart>("observe open tail",
                                   [&](Service& ms, auto& d) { return ms.FTruncateBlob(m, id, bytes.size(), d); });
  Check(first.first_valid_offset == 0, "first group incorrectly reclaimed");
  auto beyond = f_.Mut();
  Run("reject a front cut beyond the live EOF", [&](Service& ms) {
    Decision<RetainedStart> rejected;
    auto s = ms.FTruncateBlob(beyond, id, bytes.size() + 1, rejected);
    return s.code == KYTESTORE_OUT_OF_RANGE ? Status{}
           : s.ok()                         ? Status{KYTESTORE_INTERNAL, "accepted an invalid front cut"}
                                            : s;
  });
  CheckRead(id, bytes);
  auto original = active;
  std::string carried;
  if (uaw) {
    auto prepare = f_.Mut();
    PreparedChunkGroup p;
    Run("prepare successor", [&](Service& ms) { return ms.PrepareChunkGroup(prepare, {pos, active.key, {}}, p); });
    CheckRead(id, bytes);
    const auto cut = tail.uaw->parity_prefix;
    carried = bytes.substr(cut);
    auto staged = f_.chunks.Write(p.plan, carried, 1, true);
    auto commit = f_.Mut();
    CommitChunkGroupRequest r{{pos, tail}, p.plan.key, active.key, *staged.uaw};
    CommittedChunkGroup added;
    Run("publish moved tail", [&](Service& ms) { return ms.CommitChunkGroup(commit, r, added); });
    Check(added.append_offset == bytes.size() && added.old_adopted_end == cut, "UAW remap changed EOF");
    active = added.active;
    pos.map_version = added.map_version;
    pos.sealed_prefix_end = cut;
  } else {
    auto added = prepare_next({pos, tail}, active.key);
    Check(added.old_adopted_end == bytes.size(), "rotation lost bytes");
    active = added.active;
    pos.map_version = added.map_version;
    pos.sealed_prefix_end = bytes.size();
  }
  ReadMapStamp prior{id};
  Run("observe successor before growth", [&](Service& ms) {
    BlobReadMap map;
    auto status = ms.OpenRead(f_.call, id, map);
    if (status.ok()) {
      Check(map.Valid(id) && map.info.eof == bytes.size(), "successor changed the read boundary");
      prior = {id, map.info.first, map.info.eof, map.info.map_version};
    }
    return status;
  });
  std::string suffix(aw ? geometry.stripe_size_bytes : 1 + rng_() % 500, char(rng_()));
  auto next = f_.chunks.Write(active, carried + suffix, 2);
  bytes += suffix;
  auto sync = f_.Mut();
  auto durable = Wait<PublishedEnd>("sync", [&](Service& ms, auto& d) {
    return ms.SyncWriter(sync, {pos, next}, bytes.size(), d);
  });
  Check(durable.published_end == bytes.size(), "Sync advanced to wrong byte");
  // The same MS must agree with a fresh catalog snapshot after retries or a restart.
  // No writer or repair runs between the three reads of a successful attempt.
  Run("verify grown read map", [&](Service& ms) {
    BlobReadMap refreshed, hot, forced;
    bool same = true;
    auto s = ms.ReadMapIfChanged(f_.call, prior, refreshed, same);
    if (!s.ok()) return s;
    Check(!same && refreshed.Valid(id) && refreshed.info.eof == bytes.size(), "old EOF survived Sync");
    if (auto open = ms.OpenRead(f_.call, id, hot); !open.ok()) return open;
    if (auto fresh = ms.ReadMapIfChanged(f_.call, prior, forced, same, true); !fresh.ok()) return fresh;
    const auto expected = EncodeReadMap(forced);
    Check(!same && EncodeReadMap(refreshed) == expected && EncodeReadMap(hot) == expected,
          "cached routes differ from forced read after Sync");
    return Status{};
  });
  CheckRead(id, bytes);

  const auto& original_slot = original.replicas.front();
  const auto disk = f_.coordinator.SessionFor(original_slot.target);
  Run("disk heartbeat", [&](Service& ms) { return ms.Heartbeat(f_.call, disk); });
  InventoryCursor cursor;
  bool observed = false;
  do {
    ChunkInventoryPage page;
    Run("physical inventory", [&](Service& ms) { return ms.InspectInventory(f_.call, disk, cursor, 32, page); });
    observed = std::ranges::any_of(page.units, [&](const auto& u) {
      return u.id == original_slot.unit_chunk_id && u.uid == original_slot.unique_id;
    });
    cursor = page.cursor;
  } while (!observed && cursor.position < cursor.ceiling);
  auto original_observation = f_.chunks.Observe(original_slot);
  RepairView view;
  Run("sealed topology",
      [&](Service& ms) { return ms.GetRepairTopology(f_.call, original.key.chunk_id, 0, {}, view); });
  Check(view.chunk.plan.key == original.key && view.chunk.seal_length == length,
        "repair returned wrong sealed version");

  // Die before another Checkin. A new MS/worker must fence the old writer and recover the unpublished suffix.
  pos.map_version = durable.map_version;
  active = prepare_next({pos, next}, active.key).active;
  std::string last(aw ? geometry.stripe_size_bytes : 1 + rng_() % 255, char(rng_()));
  f_.chunks.Write(active, last, 1);
  bytes += last;
  m = f_.Mut();
  // No CloseSession and no competing OpenWrite. Only the expiry index can discover this writer.
  f_.store.now += f_.options.session_lease_us + 1;
  Run("automatically recover lost writer", [&](Service& ms) {
    f_.Pump();
    BlobState state;
    auto status = ms.StatBlob(f_.call, id, state);
    if (!status.ok()) return status;
    if (state.open_tail) return Status{KYTESTORE_BUSY, "lease closer is collecting frozen units"};
    Check(state.sealed_prefix_end == bytes.size(), "automatic lease closer lost the unpublished suffix");
    return Status{};
  });
  f_.Restart();
  ++restarts;
  m = f_.Mut();
  Run("replacement session", [&](Service& ms) { return ms.CreateSession(m, "new writer", lease); });
  m = f_.Mut();
  auto replacement =
      Wait<WriteView>("takeover", [&](Service& ms, auto& d) { return ms.OpenWrite(m, id, lease.session_id, d); });
  Check(replacement.append_offset == bytes.size(), "writer takeover adopted wrong EOF");
  CheckRead(id, bytes);
  if (count >= 3) {
    Check(observed, "sealed replica absent from inventory");
    auto damaged = original_observation;
    Check(damaged.info.id == original_slot.unit_chunk_id && damaged.info.unique_id == original_slot.unique_id,
          "unexpected physical replica");
    damaged.info.disposition.health = ReplicaHealth::BrokenReadOnly;
    damaged.info.damage_range_count = 1;
    damaged.info.damage_reasons = KYTESTORE_DAMAGE_PAGE_CRC;
    damaged.info.damaged_pages[0] = {0, 1};
    uint64_t accepted = 0;
    Run("report damaged page", [&](Service& ms) {
      return ms.ReportReplicaState(f_.call, disk, trial + 1, {&damaged, 1}, accepted);
    });
    Check(accepted == trial + 1, "incorrect report watermark");
    Run("refresh repair sources",
        [&](Service& ms) { return ms.GetRepairTopology(f_.call, original.key.chunk_id, 1, {}, view); });
    const auto donor_mask = [&] {
      uint64_t sources = 0;
      for (const auto& source : view.sources) {
        const auto bit = UINT64_C(1) << source.replica.slot;
        Check(source.replica.slot != 1 && !(sources & bit) && (view.chunk.eligible_slots & bit),
              "duplicate, target or excluded repair donor");
        sources |= bit;
      }
      return sources;
    };
    // Faults can isolate additional healthy disks while the expired writer is fenced. Verify every
    // eligible, durably sealed donor and keep the newly reported damaged slot out of both routes.
    Run("verify sealed donors", [&](Service&) {
      return f_.store.Run(f_.call, false, [&](Transaction& tx) -> Status {
        const auto& g = tx.Required<GroupRecord>({Table::Group, original.key.chunk_id});
        uint64_t expected = view.chunk.eligible_slots & ~UINT64_C(2);
        for (size_t i = 0; i < g.durable.size(); ++i)
          if (!g.durable[i]) expected &= ~(UINT64_C(1) << i);
        Check(donor_mask() == expected && !(expected & 1), "damaged or missing repair donor");
        return {};
      });
    });
    const auto check_routes = [&](bool readable) {
      BlobReadMap map;
      Run("refresh reads after a health decision", [&](Service& ms) { return ms.OpenRead(f_.call, id, map); });
      const auto route = map.Locate(original.blob_start, 1);
      Check(route.group_id == original.key.chunk_id && route.eligible_slots == view.chunk.eligible_slots &&
                bool(route.eligible_slots & (UINT64_C(1) << damaged.slot)) == readable,
            "published read and repair routes disagree on the reported slot");
    };
    check_routes(false);
    TailCutGuard guard;
    Run("observe discard map", [&](Service& ms) { return ms.GetTailCutGuard(f_.call, id, guard); });
    const BlobRange range{0, 1};
    Decision<AdoptedEnd> result;
    m = f_.Mut();
    Run("record authoritative discard", [&](Service& ms) {
      return ms.DiscardBlob(m, id, guard.map_version, {&range, 1}, result);
    });
    Run("repair with a partial cluster", [&](Service& ms) {
      auto status = ms.GetRepairTopology(f_.call, original.key.chunk_id, 1, {}, view);
      if (!status.ok()) return status;
      Check(view.chunk.trim.ranges.empty() && view.chunk.discarded.size() == 1,
            "repair lost byte discard or authorized a partial cluster");
      if (donor_mask() & (UINT64_C(1) << damaged.slot)) return Status{};
      f_.Pump();
      return Status{KYTESTORE_BUSY, "waiting for repair installation"};
    });
    check_routes(true);
  }
  if (count == 1) {
    WriterPosition next_pos{replacement.owner, replacement.view.state.map_version, replacement.append_offset};
    auto installed = install(*replacement.candidate, {next_pos, {}});
    next_pos.map_version = installed.map_version;
    const auto& empty = installed.active;
    f_.chunks.Write(empty, "ending");
    const auto close = f_.Mut();
    // The SDK retains the active Group key even when the first Append reply is lost. A repair to an older
    // Group can advance the Blob map while this writer still owns the same tail.
    const WriterProgress uncertain{next_pos, TailProgress{empty.key}, true};
    auto closed = Wait<AdoptedEnd>("close after lost append reply",
                                   [&](Service& ms, auto& d) { return ms.CloseWriter(close, uncertain, d); });
    Check(closed.adopted_end == bytes.size() + 6, "close guessed the wrong uncertain tail");
    TailCutGuard guard;
    Run("observe detached truncate", [&](Service& ms) { return ms.GetTailCutGuard(f_.call, id, guard); });
    const auto cut = f_.Mut();
    auto previous = Wait<AdoptedEnd>(
        "truncate sealed tail", [&](Service& ms, auto& d) { return ms.TruncateBlob(cut, id, bytes.size(), guard, d); });
    Check(previous.adopted_end == bytes.size(), "truncate changed an earlier byte");
    CheckRead(id, bytes);
  } else if (trial % 3 && replacement.candidate) {
    // A foreign client cuts at the last published EOF. A physical inspection can be lost while the old owner
    // has additional acknowledged bytes. The pending fence still has to protect the entire retained prefix.
    WriterPosition next_pos{replacement.owner, replacement.view.state.map_version, replacement.append_offset};
    auto new_group = install(*replacement.candidate, {next_pos, {}});
    const std::string extra(aw ? geometry.stripe_size_bytes : 23, 'z');
    f_.chunks.Write(new_group.active, extra);
    TailCutGuard guard;
    Run("observe detached truncate", [&](Service& ms) { return ms.GetTailCutGuard(f_.call, id, guard); });
    auto cut = f_.Mut();
    auto adopted = Wait<AdoptedEnd>("fence foreign suffix at published EOF", [&](Service& ms, auto& d) {
      auto status = ms.TruncateBlob(cut, id, bytes.size(), guard, d);
      if (status.code != KYTESTORE_CONFLICT) return status;
      // The maintainer may have published this writer's tail while an uncommitted attempt was being retried.
      // Only the test application can authorize another cut, after reading back the exact newly visible contents.
      TailCutGuard current;
      status = ms.GetTailCutGuard(f_.call, id, current);
      if (!status.ok()) return status;
      Check(current.writer_epoch == guard.writer_epoch &&
                (current.map_version != guard.map_version || current.published_end != guard.published_end),
            "detached cut conflicted without a new observation of the same writer");
      Check(current.published_end == bytes.size() || current.published_end == bytes.size() + extra.size(),
            "foreign cut observed an unexpected extent");
      CheckRead(id, current.published_end == bytes.size() ? bytes : bytes + extra);
      guard = current;
      cut = f_.Mut();
      return Status{KYTESTORE_BUSY, "caller verified the changed extent and authorized a fresh cut"};
    });
    Check(adopted.adopted_end == bytes.size(), "foreign cut changed the retained extent");
    CheckRead(id, bytes);
  }
  // The new replica may not have been physically created when Delete fences its creation.
  m = f_.Mut();
  Wait<std::monostate>("delete", [&](Service& ms, auto& d) { return ms.DeleteBlob(m, id, d); });
  BlobId missing{};
  Run("verify removed binding", [&](Service& ms) {
    auto s = ms.LookupBlobId(f_.call, name, missing, ns);
    if (s.code == KYTESTORE_NOT_FOUND) return Status{};
    Check(!s.ok(), "deleted binding is still visible");
    return s;
  });
  CollectHistory();
  uint64_t next_cleanup = 0;
  Run("drain retired physical instances", [&](Service&) {
    // The virtual clock advances through durable retry timers after the last writer closes.
    f_.store.now = std::max(f_.store.now.load(), next_cleanup);
    f_.Pump();
    return f_.store.Run(f_.call, false, [&](Transaction& tx) {
      if (!tx.Range({Table::Reclaim}, {Table::Reclaim, UINT64_MAX}, 1).empty() ||
          !tx.Range({Table::Detached}, {Table::Detached, UINT64_MAX, UINT64_MAX}, 1).empty())
        return Status{KYTESTORE_BUSY, "range reclamation is still queued"};
      // A missing private Create might still arrive. Only a positively inspected
      // UID can be deleted. Verify every remaining ticket against the physical oracle.
      for (const auto& [key, row] : tx.Range({Table::Ready}, {Table::Ready, UINT64_MAX, UINT64_MAX}, SIZE_MAX)) {
        const auto task = tx.Required<TaskRecord>({Table::Work, std::get<uint64_t>(row)});
        const auto& w = task.work;
        const auto& slot = w.target.replica;
        if (w.Operation() != ReplicaWork::InspectCreation || !task.failures || slot.unique_id ||
            f_.chunks.units.contains({slot.unit_chunk_id, slot.slot})) {
          next_cleanup = key.owner + 1;
          return Status{KYTESTORE_BUSY, "pending " + std::string(ReplicaWork::kNames[w.Operation()]) +
                                            " group=" + std::to_string(w.target.chunk.chunk_id) +
                                            " last=" + kytestore_status_label(task.last_error)};
        }
        const auto group = tx.Required<GroupRecord>({Table::Group, w.target.chunk.chunk_id});
        Check(group.state == GroupState::Retired && group.creation_tag &&
                  group.creation_tag == std::get<DeleteWork>(w.action).creation_tag,
              "pending absence lacks a retired private placement");
      }
      Check(f_.chunks.units.empty(), "cleanup completed with a leaked physical instance");
      return Status{};
    });
  });
  CollectHistory();
}
int Run(int argc, char** argv) {
  if (argc != 4) return 2;
  uint64_t values[3]{};
  for (int i = 0; i < 3; ++i) {
    std::string_view v = argv[i + 1];
    auto [end, ec] = std::from_chars(v.begin(), v.end(), values[i]);
    if (ec != std::errc{} || end != v.end()) return 2;
  }
  if (!values[1] || values[1] > 100000 || values[2] > 300000) return 2;
  const auto ppm = static_cast<uint32_t>(values[2]);
  const std::vector<fault::Rule> rules{{"ms.store.read", ppm, 0, UINT64_MAX, client::Code::kUnavailable},
                                       {"ms.store.begin", ppm, 0, UINT64_MAX, client::Code::kUnavailable},
                                       {"ms.store.before_commit", ppm, 0, UINT64_MAX, client::Code::kIoError},
                                       {"ms.store.after_commit", ppm, 0, UINT64_MAX, client::Code::kOutcomeUnknown},
                                       {"ms.ids.before_commit", ppm, 0, UINT64_MAX, client::Code::kUnavailable},
                                       {"ms.ids.after_commit", ppm, 0, UINT64_MAX, client::Code::kOutcomeUnknown},
                                       {"ms.coordinator.resolve", ppm, 0, UINT64_MAX, client::Code::kUnavailable},
                                       {"ms.coordinator.list", ppm, 0, UINT64_MAX, client::Code::kDeadlineExceeded},
                                       {"ms.cs.inspect", ppm, 0, UINT64_MAX, client::Code::kIoTimeout},
                                       {"ms.cs.inventory", ppm, 0, UINT64_MAX, client::Code::kUnavailable},
                                       {"ms.cs.apply", ppm, 0, UINT64_MAX, client::Code::kIoError},
                                       {"ms.cs.after_apply", ppm, 0, UINT64_MAX, client::Code::kOutcomeUnknown},
                                       {"ms.cs.fence", ppm, 0, UINT64_MAX, client::Code::kUnavailable},
                                       {"ms.cs.after_fence", ppm, 0, UINT64_MAX, client::Code::kOutcomeUnknown}};
  const auto placement_cases = uint32_t(std::clamp<uint64_t>(values[1] * 64, 256, 65536));
  ExerciseFrozenPlacement(values[0], placement_cases);
  // Run the terminal creation-probe handoff with its controlled store and lost-reply schedule
  // before arming probabilistic faults for the ordinary mixed lifecycle.
  {
    Fixture handoff;
    metaserver_service::CreationProbeHandoff(handoff, handoff.store);
  }
  fault::Configure(values[0], rules);
  Scenario scenario(values[0]);
  unsigned trial = 0;
  try {
    for (; trial < values[1]; ++trial) scenario.Trial(trial);
  } catch (const std::exception& e) {
    std::cerr << "seed=" << values[0] << " trial=" << trial << " failure=" << e.what() << '\n';
    return 1;
  }
  std::cout
      << "{\"seed\":" << values[0] << ",\"trials\":" << trial
      << ",\"creation_probe_handoff\":true,\"modeled_nodes\":8192,\"modeled_disks\":131072,\"frozen_placement_cases\":"
      << placement_cases << ",\"service_restarts\":" << scenario.restarts << ",\"retries\":" << scenario.retries
      << ",\"business_namespace_trials\":" << scenario.business_namespace_trials
      << ",\"verified_bytes\":" << scenario.verified_bytes << ",\"sites\":{";
  bool first = true;
  for (const auto& s : fault::Snapshot()) {
    if (!first) std::cout << ',';
    first = false;
    std::cout << '"' << s.site << "\":{\"calls\":" << s.calls << ",\"hits\":" << s.hits << '}';
  }
  std::cout << "}}\n";
  return 0;
}
}  // namespace kytestore::tests::meta_chaos
int main(int argc, char** argv) { return kytestore::tests::meta_chaos::Run(argc, argv); }
