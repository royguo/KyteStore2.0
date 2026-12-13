#pragma once

#include "client/coordinator_client.h"
#include "common/io_deadline.h"
#include "protocol/coordinator_rpc.h"

namespace kyte::coordinator {
struct CoordinatorCall {
  const CoordinatorWire::Request& request;  // Membership request being sent.
  const CoordinatorWire::Frame& frame;      // Encoded frame borrowed for the exchange.
  v2::local::IoDeadline deadline;           // Absolute attempt deadline.
  CoordinatorWire::Reply reply{};           // Decoded membership reply.
  std::vector<LiveDisk> disks;              // Disks returned by a directory query.
  std::vector<ChunkServerEndpoint> metas;   // MetaServer addresses returned by discovery.
  bool submitted = false;                   // Request has crossed the submission boundary.

  template <class Reader>
  Result Receive(Reader read) {
    CoordinatorWire::Frame data;
    if (!read(data)) return {Code::kUnavailable, "incomplete Coordinator reply"};
    auto result = CoordinatorWire::Decode(data, reply);
    if (!result.ok()) return result;
    if (reply.heartbeat.status.code == Code::kClusterMismatch) return {};
    if (request.cluster_id && reply.cluster_id != request.cluster_id &&
        (reply.cluster_id || reply.heartbeat.status.code != Code::kUnavailable ||
         reply.heartbeat.status.control_hint.scope != control::FailureScope::Endpoint))
      return {Code::kClusterMismatch, "foreign Coordinator reply"};
    if (!reply.heartbeat.status.ok()) return {};
    if (reply.count &&
        ((request.op != CoordinatorWire::Request::List && request.op != CoordinatorWire::Request::Discover) ||
         reply.count > request.page.limit))
      return {Code::kProtocolError, "unexpected directory record count"};
    if (request.op == CoordinatorWire::Request::Resolve &&
        (!MembershipPolicy::ValidEndpoint(reply.endpoint) || !reply.heartbeat.session))
      return {Code::kProtocolError, "invalid Coordinator route"};
    if (request.op == CoordinatorWire::Request::Report &&
        (!reply.heartbeat.session || (request.session && request.session != reply.heartbeat.session) ||
         reply.heartbeat.remaining_lease_us > LeasePolicy::LeaseMicros(request.report.interval_seconds)))
      return {Code::kProtocolError, "invalid Coordinator lease"};
    if (request.op == CoordinatorWire::Request::Discover) {
      metas.reserve(reply.count);
      for (size_t i = 0; i < reply.count; ++i) {
        if (!read(data)) return {Code::kUnavailable, "incomplete MetaServer directory"};
        ChunkServerEndpoint endpoint;
        result = CoordinatorWire::Decode(data, endpoint);
        if (!result.ok()) return result;
        const auto& last = metas.empty() ? request.after : metas.back();
        if (endpoint.ip < last.ip || (endpoint.ip == last.ip && endpoint.port <= last.port))
          return {Code::kProtocolError, "unordered MetaServer directory"};
        metas.push_back(std::move(endpoint));
      }
      return {};
    }
    if (!reply.count) return {};
    std::vector<CoordinatorWire::Frame> frames(reply.count);
    auto bytes = CoordinatorWire::PageBytes(frames);
    if (!read(bytes)) return {Code::kUnavailable, "incomplete Coordinator disk page"};
    disks.reserve(reply.count);
    for (const auto& record : frames) {
      LiveDisk disk;
      result = CoordinatorWire::Decode(record, disk);
      if (!result.ok()) return result;
      if ((request.page.view == DiskPage::View::Restricted && disk.access == DiskAccess::Active) ||
          (!disk.session && request.page.view != DiskPage::View::Restricted &&
           (request.page.view == DiskPage::View::Live || disk.access != DiskAccess::Offline)))
        return {Code::kProtocolError, "disk record is outside the requested directory view"};
      if (disk.disk_id <= (disks.empty() ? request.page.after_disk_id : disks.back().disk_id))
        return {Code::kProtocolError, "unordered Coordinator disk page"};
      disks.push_back(std::move(disk));
    }
    return {};
  }
};
}  // namespace kyte::coordinator
