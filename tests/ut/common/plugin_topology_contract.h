#pragma once
#include <cassert>

#include "coordinator/store.h"
namespace kytestore::tests {
inline void PluginTopologyContract(kyte::coordinator::CoordinatorStore& first,
                                   kyte::coordinator::CoordinatorStore& second) {
  using namespace kyte::coordinator::topology;
  Request r{};
  r.cluster = first.cluster_id();
  r.ns = 6;
  r.group = "backend-test";
  r.shards = UINT16_MAX;
  r.op = Op::Join;
  r.incarnation = std::string(32, 'a');
  r.member = {0, 0x7f000001, 12400, 0, 0, 0};
  r.ttl_ms = 60000;
  Reply reply;
  assert(first.PluginTopology(r, reply).ok() && reply.member.sdk_id == 1 && !reply.member.shard_id);
  assert(second.PluginTopology(r, reply).ok() && reply.member.sdk_id == 1);
  auto other = r;
  other.incarnation.assign(32, 'b');
  other.member.port++;
  other.member.shard_id = 1;
  assert(second.PluginTopology(other, reply).ok() && reply.member.sdk_id == 2 && reply.member.shard_id == 1);
  other.op = Op::List;
  assert(first.PluginTopology(other, reply).ok() && reply.members.size() == 2);
  r.member.sdk_id = 1;
  r.op = Op::Renew;
  r.sequence = 1;
  assert(second.PluginTopology(r, reply).ok() && first.PluginTopology(r, reply).ok());
  r.op = Op::Leave;
  assert(first.PluginTopology(r, reply).ok() && second.PluginTopology(r, reply).ok());
  assert(first.PluginTopology(other, reply).ok() && reply.members.size() == 1 && reply.members[0].sdk_id == 2);
  auto pin = other;
  pin.op = Op::Join;
  pin.incarnation.assign(32, 'c');
  pin.member = {0, 0x7f000001, 12402, UINT16_MAX, 0, 1};
  assert(first.PluginTopology(pin, reply).code == Code::kInvalidArgument);
  pin.member.shard_id = UINT16_MAX - 1;
  assert(second.PluginTopology(pin, reply).ok() && reply.member.shard_id == UINT16_MAX - 1);
  assert(first.PluginTopology(pin, reply).ok() && reply.member.sdk_id == 3);
  pin.member.capabilities = 0;
  assert(first.PluginTopology(pin, reply).code == Code::kConflict);
  assert(second.PluginTopology(other, reply).ok() && reply.members.size() == 2);
  assert(reply.members[1].capabilities == 1 && reply.members[1].shard_id == UINT16_MAX - 1);
  auto multi = pin;
  multi.member.shard_id = 0;
  multi.incarnation.assign(32, 'd');
  ++multi.member.port;
  multi.mask.assign(MaskBytes(multi.shards), 0);
  multi.mask.front() = 1;
  assert(first.PluginTopology(multi, reply).code == Code::kInvalidArgument);
  multi.mask.back() = char(0x80);
  assert(first.PluginTopology(multi, reply).code == Code::kInvalidArgument);
  multi.mask.back() = char(0x40);
  assert(first.PluginTopology(multi, reply).code == Code::kConflict);
  multi.member.read_only = 1;
  assert(first.PluginTopology(multi, reply).ok() && reply.member.sdk_id == 4);
  assert(second.PluginTopology(other, reply).ok() && reply.masks.size() == 3 && reply.masks.back() == multi.mask);
  multi.mask.front() = 5;
  assert(second.PluginTopology(multi, reply).code == Code::kConflict);
  other.cluster ^= 1;
  assert(second.PluginTopology(other, reply).code == Code::kClusterMismatch);
}
}  // namespace kytestore::tests
