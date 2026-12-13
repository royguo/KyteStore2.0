#include <cassert>

#include "kytestore/chunk_sdk.h"
#include "metaserver/chunk_control.h"

namespace kytestore::tests::physical_disk_contract {
using namespace kyte::meta;
// A private tagged unit has to prove ownership before maintenance can bind or delete its UID.
void Run(ChunkControl& control, const kyte::coordinator::LiveDisk& member) {
  const Call call{7, 3'000'000};
  const ChunkServerTarget target{member.node_id, member.disk_id};
  ChunkSdkOptions opts;
  opts.host = member.endpoint.ip;
  opts.port = member.endpoint.port;
  opts.target = target;
  ChunkSdk client;
  assert(client.Open(opts).ok());
  const uint64_t id = 90'001, tag = 7521;
  uint64_t uid = 0;
  assert(client.CreateUnit(id, 16384, ReplicaType::Replica, KYTESTORE_NO_EC_SHARD, uid, tag).ok() && uid);
  assert(client.AppendChunk(id, uid, 0, "abc").ok());
  ReplicaWork work;
  work.target = {{id, 0, 9}, {0, target, 0, UnitRole::Replica, 0, id, member.endpoint}};
  work.ticket = {5, 2, 9};
  WorkEvidence evidence;
  work.action = DeleteWork{};
  assert(control.ApplyWork(call, work, evidence).code == KYTESTORE_CONFLICT);
  work.action = DeleteWork{tag + 1};
  assert(control.ApplyWork(call, work, evidence).code == KYTESTORE_CONFLICT);
  work.action = DeleteWork{tag};
  assert(control.ApplyWork(call, work, evidence).ok());
  const auto proof = std::get<UnitWorkReceipt>(evidence);
  assert(proof.target.replica.unique_id == uid && proof.creation_tag == tag && proof.durable);
  work.target.replica.unique_id = uid;
  assert(control.ApplyWork(call, work, evidence).code == KYTESTORE_CONFLICT);
  work.target.replica.unique_id = 0;
  FenceRequest fence{work.target, {11, 72}};
  fence.writer.digest_from = 0;
  FenceReceipt frozen;
  assert(control.FenceTail(call, fence, frozen).code == KYTESTORE_CONFLICT);
  fence.writer.creation_tag = tag;
  assert(control.FenceTail(call, fence, frozen).ok());
  assert(frozen.stable.unique_id == uid && frozen.stable.length == 3 && frozen.fence_revision && !frozen.absent);
  SealWork seal{3, 123, {11, 72}, true, FrozenRange{0, {}}, {}, {}, tag};
  work.action = seal;
  assert(control.ApplyWork(call, work, evidence).code == KYTESTORE_CRC_FAILED);
  seal.proof->digest = frozen.content_digest;
  assert(seal.proof->digest != Digest{});
  work.action = seal;
  assert(control.ApplyWork(call, work, evidence).ok());
  auto sealed = std::get<UnitWorkReceipt>(evidence);
  assert(sealed.physical_end == 3 && sealed.target.replica.unique_id == uid && sealed.creation_tag == tag);
  work.target.replica.unique_id = uid;
  assert(control.ApplyWork(call, work, evidence).ok());
  work.action = DeleteWork{};
  assert(control.ApplyWork(call, work, evidence).ok() && !std::get<UnitWorkReceipt>(evidence).absent);

  // A frozen, detached instance survives a stale cleanup token. Retrying with its original decision removes it.
  uint64_t orphan = 0;
  assert(client.CreateUnit(id + 1, 16384, ReplicaType::Replica, KYTESTORE_NO_EC_SHARD, orphan, tag + 1).ok());
  ChunkInfo info{};
  assert(client.FreezeChunk(id + 1, orphan, {12, 73}, info).ok());
  work.target.replica.unit_chunk_id = id + 1;
  work.target.replica.unique_id = orphan;
  work.action = CleanupWork{};
  assert(control.ApplyWork(call, work, evidence).code == KYTESTORE_CONFLICT);
  seal = {0, 124, {12, 73}};
  work.action = CleanupWork{seal, 10, tag + 1};
  assert(control.ApplyWork(call, work, evidence).ok() && !std::get<UnitWorkReceipt>(evidence).absent);
  assert(control.ApplyWork(call, work, evidence).ok() && std::get<UnitWorkReceipt>(evidence).absent);

  assert(client.CreateUnit(id + 2, 16384, ReplicaType::Replica, KYTESTORE_NO_EC_SHARD, orphan, tag + 2).ok());
  assert(client.FreezeChunk(id + 2, orphan, {15, 78}, info).ok());
  DiskSession registration{target, member.session};
  ChunkInventoryPage page;
  assert(control.ListReplicaInventory(call, registration, member.endpoint, {}, 128, page).ok() && page.Done());
  auto entry = std::ranges::find(page.units, id + 2, &InventoryUnit::id);
  assert(entry != page.units.end() && entry->uid == orphan && entry->creation_tag == tag + 2);
  assert(control.RemoveInventoryUnit(call, {target, registration.session_id + 1}, *entry).code == KYTESTORE_CONFLICT);
  assert(client.GetChunkInfo(id + 2, info).ok() && info.phase == KYTESTORE_PHASE_FROZEN);
  assert(control.RemoveInventoryUnit(call, registration, *entry).ok());
  assert(control.RemoveInventoryUnit(call, registration, *entry).ok());
  const auto after_delete = client.GetChunkInfo(id + 2, info);
  assert(after_delete.code == KYTESTORE_NOT_FOUND || after_delete.code == KYTESTORE_CHUNK_DELETED ||
         (after_delete.ok() && info.phase == KYTESTORE_PHASE_LOGICAL_DELETED));

  // Only the matching conditional seal contributes a bit to the disk's acknowledgement mask.
  assert(client.CreateUnit(id + 3, 16384, ReplicaType::Replica, KYTESTORE_NO_EC_SHARD, uid, tag + 3).ok());
  std::array<protocol::DiskSeal, 2> batch{{{41, id + 3, uid, 18, 200, 0}, {42, id + 4, uid, 18, 200, 0}}};
  uint64_t mask = 17;
  assert(control.SealBatch(call, work.target.replica, batch, mask).ok() && mask == 1);
  assert(control.SealBatch(call, work.target.replica, batch, mask).ok() && mask == 1);
  assert(client.GetChunkInfo(id + 3, info).ok() && info.seal_revision == 18);
}
}  // namespace kytestore::tests::physical_disk_contract
