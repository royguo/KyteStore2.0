#include <atomic>
#include <cassert>

#include "kytestore/cpp/sdk.h"
#include "metaserver/blob_rpc.h"
#include "metaserver/foreground_rpc_metrics.h"
#include "protocol/control_listener.h"
#include "protocol/coordinator_rpc.h"
#include "ut/common/metaserver_fixture.h"

namespace kytestore::tests::metaserver_service {
using namespace meta_fixture;

// Run the public SDK and both real MS service instances against each catalog backend. Only discovery and the
// lost response are scripted. The peer resolves the original operation after the committing MS releases the name.
void SdkCreateReceiptContract(Fixture& f) {
  // Fixture::Mut owns prefix one. Keep the scripted service caller and the real SDK in separate ID ranges.
  uint64_t fixture_issuer = 0;
  RequireCatalogSuccess(f.a->AcquireOperationIssuer(f.call, fixture_issuer));
  constexpr uint16_t ns = 612;
  RequireCatalogSuccess(f.a->CreateNamespace(f.Mut(), ns, "sdk-receipts", {}));
  using Catalog = kyte::protocol::MetaCatalogWire;
  using Binary = kyte::protocol::MetaIoWire;
  using Coordinator = kyte::coordinator::CoordinatorWire;
  using Socket = kyte::protocol::ControlSocket;
  using Deadline = kyte::v2::local::IoDeadline;
  std::atomic<unsigned> creates{0}, queries{0}, ranges{0};
  ForegroundRpcMetrics metrics;
  kyte::protocol::ControlListener meta, coordinator;
  assert(meta.Start("127.0.0.1", 0, 1,
                    [&](int fd, unsigned) {
                      Deadline deadline(f.call.timeout_us);
                      Catalog::Frame frame;
                      if (!Socket::Transfer(fd, frame, false, deadline)) return;
                      if (Binary::Matches(frame)) {
                        Binary::Header h;
                        assert(Binary::Decode(frame, h) && h.op == Binary::Op::AcquireOperationIssuer);
                        ++ranges;
                        BlobRpc::Serve(fd, frame, f.a.get(), f.call.cluster_id, deadline, metrics);
                        return;
                      }
                      Catalog::Request req;
                      Catalog::NameBuffer name;
                      auto body = Catalog::NameBody(frame, name);
                      assert(Socket::Transfer(fd, body, false, deadline) && Catalog::Decode(frame, body, req).ok());
                      const bool resolve = req.op == Catalog::Op::ResolveCreate;
                      auto reply =
                          BlobRpc::Catalog(req, resolve ? f.b.get() : f.a.get(), f.call.cluster_id, deadline, metrics);
                      if (resolve) ++queries;
                      if (req.op == Catalog::Op::Create) {
                        ++creates;
                        if (req.blob.blob_name == "sdk-receipt/lost" && reply.status.ok()) {
                          Decision<std::monostate> decision;
                          f.SeedMutation([&](const Mutation& m) {
                            return f.a->RenameBlob(m, reply.id, req.blob.blob_name, "sdk-receipt/moved",
                                                   RenameMode::NoReplace, decision);
                          });
                          return;  // Commit and rename succeeded. Drop the acknowledgement before sending any bytes.
                        }
                      }
                      Catalog::Encode(reply, frame);
                      Socket::Transfer(fd, frame, true, deadline);
                    })
             .ok());
  assert(coordinator
             .Start("127.0.0.1", 0, 1,
                    [&](int fd, unsigned) {
                      Deadline deadline(f.call.timeout_us);
                      Coordinator::Request request;
                      Coordinator::Frame frame;
                      if (!Socket::Transfer(fd, frame, false, deadline)) return;
                      assert(Coordinator::Decode(frame, request).ok() && request.op == Coordinator::Request::Discover);
                      Coordinator::Reply reply{};
                      reply.count = 1;
                      reply.cluster_id = f.call.cluster_id;
                      Coordinator::Encode(reply, frame);
                      if (!Socket::Transfer(fd, frame, true, deadline)) return;
                      Coordinator::Encode(ChunkServerEndpoint{"127.0.0.1", meta.port()}, frame);
                      Socket::Transfer(fd, frame, true, deadline);
                    })
             .ok());
  const auto address = "127.0.0.1:" + std::to_string(coordinator.port());
  Sdk sdk;
  assert(sdk.Initialize({address, 3000}).ok() && ranges == 1);
  BlobId first, duplicate, recovered, bound;
  BlobCreateOptions spec{65536, ReplicaType::Replica, "sdk-receipt/normal", {}, 3};
  assert(sdk.CreateBlob(spec, first).ok() && first.low && creates == 1 && queries == 0);
  assert(sdk.CreateBlob(spec, duplicate).code == KYTESTORE_ALREADY_EXISTS && !duplicate.low && creates == 2 &&
         queries == 1);
  spec.blob_name = "sdk-receipt/lost";
  spec.namespace_id = ns;
  assert(sdk.CreateBlob(spec, recovered).ok() && recovered.low && recovered.low != first.low && creates == 3 &&
         queries == 2);
  assert(kytestore_blob_namespace_id(recovered) == ns);
  assert(sdk.LookupBlobId(spec.blob_name, bound, ns).code == KYTESTORE_NOT_FOUND);
  assert(sdk.LookupBlobId("sdk-receipt/moved", bound).code == KYTESTORE_NOT_FOUND);
  assert(sdk.LookupBlobId("sdk-receipt/moved", bound, ns).ok() && bound.high == recovered.high &&
         bound.low == recovered.low);
  assert(ranges == 1);
}
}  // namespace kytestore::tests::metaserver_service
