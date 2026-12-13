#include "client/meta_repair_topology.h"

#include <photon/photon.h>

#include <atomic>
#include <cassert>

#include "protocol/control_listener.h"
#include "protocol/meta_io.h"
#include "ut/common/metaserver_fixture.h"

namespace kytestore::tests::meta_repair_topology {
using namespace kyte::meta;
using namespace kyte::v2::local;
using Wire = kyte::protocol::MetaIoWire;
using Socket = kyte::protocol::ControlSocket;

enum class Fault {
  None,
  ClusterId,
  Seal,
  Target,
  Duplicate,
  Ineligible,
  Moved,
  Slot,
  Disconnected,
  Missing,
  Trailing,
  Reject
};
static RepairView Decision() {
  RepairView view;
  view.revisions = {7, 42, 3, 4, 5, 6};
  auto& c = view.chunk;
  c.seal_revision = 3;
  c.seal_time = 22;
  c.seal_length = 170;
  c.trim.revision = 5;
  c.eligible_slots = 7;
  auto& p = c.plan;
  p.key.chunk_id = 42;
  p.writer_epoch = 1;
  p.replica_count = 3;
  p.capacity_bytes = p.unit_capacity_bytes = 8192;
  for (unsigned i = 0; i < 3; ++i) {
    ReplicaSlot slot{};
    slot.ordinal = slot.slot = i;
    slot.unit_chunk_id = 42;
    slot.unique_id = 50 + i;
    slot.target = {"unit", std::string(32, char('a' + i))};
    slot.endpoint = {"127.0.0.1", static_cast<uint16_t>(9900 + i)};
    p.replicas.push_back(slot);
    if (i) view.sources.push_back({42, slot});
  }
  return view;
}
int Entry(int, char**) {
  const auto original = Decision();
  const auto target = original.chunk.plan.replicas[0].target;
  std::atomic<Fault> fault{Fault::None};
  std::atomic<unsigned> watches{0}, installs{0};
  kyte::protocol::ControlListener meta;
  assert(meta.Start("127.0.0.1", 0, 2,
                    [&](int fd, unsigned) {
                      IoDeadline limit(2'000'000);
                      kyte::protocol::ControlFrame::Frame frame;
                      Wire::Header h;
                      assert(Socket::Transfer(fd, frame, false, limit) && Wire::Decode(frame, h));
                      std::string data;
                      assert(h.cluster_id == 7 && Wire::Receive(fd, h, data, limit));
                      RowReader read(data);
                      uint64_t id = 0;
                      ChunkServerTarget bound;
                      read(id, bound);
                      assert(id == 42 && bound == target);
                      const auto injected = fault.load();
                      RowWriter out;
                      kyte::meta::Status status;
                      if (injected == Fault::Reject) status.code = KYTESTORE_NOT_FOUND;
                      out(status, uint32_t(0));
                      if (h.op == Wire::Op::RepairTopology) {
                        auto view = original;
                        auto& source = view.sources[0].replica;
                        switch (injected) {
                          case Fault::ClusterId:
                            ++view.revisions.cluster_id;
                            break;
                          case Fault::Seal:
                            ++view.revisions.seal;
                            break;
                          case Fault::Target:
                            view.install_missing = true;
                            break;
                          case Fault::Duplicate:
                            view.sources.push_back(view.sources[0]);
                            break;
                          case Fault::Ineligible:
                            view.chunk.eligible_slots = 1;
                            break;
                          case Fault::Moved:
                            ++source.unique_id;
                            break;
                          case Fault::Slot:
                            source.slot = 17;
                            break;
                          case Fault::Disconnected:
                            source.endpoint.port = 0;
                            break;
                          case Fault::Missing:
                            view.install_missing = true;
                            view.chunk.plan.replicas[0].unique_id = 0;
                            break;
                          default:
                            break;
                        }
                        if (status.ok()) out(view);
                      } else {
                        uint64_t uid = 0;
                        ReplicaRevisions revision;
                        read(uid, revision);
                        assert(revision == original.revisions);
                        if (h.op == Wire::Op::WatchInstallation) {
                          assert(uid == 50);
                          ++watches;
                        } else {
                          assert(h.op == Wire::Op::AuthorizeInstall && uid == 94);
                          ++installs;
                        }
                      }
                      assert(read.bytes.empty());
                      if (injected == Fault::Trailing) out.data += "!";
                      Wire::Encode(h, out.data, frame);
                      assert(Socket::Transfer(fd, frame, true, limit) && Socket::Transfer(fd, out.data, true, limit));
                    })
             .ok());
  meta_fixture::Faults failures;
  meta_fixture::CoordinatorClient coordinators(failures);
  coordinators.metaservers = {{"127.0.0.1", meta.port()}};
  assert(photon::init(photon::INIT_EVENT_EPOLL, photon::INIT_IO_NONE) == 0);
  {
    MetaRepairTopologyClient client(coordinators, target);
    RepairTopology plan;
    const auto resolve = [&] { return client.Resolve(42, plan, IoDeadline(700'000)); };
    assert(resolve().ok() && plan.target_uid == 50 && plan.length == 170 && plan.sources.size() == 2 &&
           plan.sources[0].unique_id != plan.sources[1].unique_id && plan.revision == 3 && plan.source_revision == 6);
    for (const auto injected : {Fault::Seal, Fault::Target, Fault::Duplicate, Fault::Ineligible, Fault::Moved,
                                Fault::Disconnected, Fault::Reject, Fault::Slot, Fault::ClusterId, Fault::Trailing}) {
      fault = injected;
      const auto s = resolve();
      auto expected = injected == Fault::Slot || injected == Fault::ClusterId || injected == Fault::Trailing
                          ? Code::kProtocolError
                      : injected == Fault::Reject ? Code::kNotFound
                                                  : Code::kConflict;
      assert(s.code == expected && plan.target_uid == 50 && plan.sources.size() == 2);
    }
    fault = Fault::None;
    assert(client.CheckInstallation(42, plan, {}).ok() && watches == 1);
    auto stale = plan;
    ++stale.cluster_id;
    assert(client.CheckInstallation(42, stale, {}).code == Code::kClusterMismatch && watches == 1);
    fault = Fault::Missing;
    assert(resolve().ok() && !plan.target_uid);
    assert(client.AuthorizeInstall(42, plan, 94, {}).ok() && installs == 1);
  }
  photon::fini();
  return 0;
}
}  // namespace kytestore::tests::meta_repair_topology
