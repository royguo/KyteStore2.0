#include <iostream>

#include "blob_chaos.h"
#include "kytestore/chunk_sdk.h"
#include "sdk/core/blob_directory.h"

namespace kytestore::chaos {
class BindingProbe {
 public:
  static void Routes(char** argv, std::string_view action) {
    using namespace kyte::meta;
    using Wire = kyte::protocol::MetaIoWire;
    std::vector<ChunkServerEndpoint> coordinators;
    Require(kyte::coordinator::MembershipPolicy::ParseEndpoints(argv[2], coordinators).ok(),
            "invalid Coordinator endpoint");
    memory::InstanceBudget memory(8U << 20);
    blob::BlobDirectory ms(memory, std::move(coordinators), 2500);
    BlobId id{};
    Check(ParseBlobId(argv[3], id), "parse Blob ID");
    const auto at = std::stoull(argv[4]);
    ReadView view;
    Check(ms.Request(Wire::Op::GetChunks, id, view, id, ChunkRange{at, 1}), "fetch published bindings");
    const auto* tail = view.state.open_tail ? &*view.state.open_tail : nullptr;
    const auto* group = view.chunks.empty() ? nullptr : &view.chunks.front();
    Require(group || (tail && at >= tail->plan.blob_start), "group missing from MS response");
    const auto& plan = group ? group->plan : tail->plan;
    const auto mask = group ? group->eligible_slots : tail->eligible_slots;
    if (action == "donors") {
      Require(group && plan.replicas.size() >= 2, "donor probe needs a published redundant Group");
      uint64_t mask = 0;
      // A repair view excludes its own target. Two different targets suffice to observe every admitted binding.
      for (size_t i = 0; i < 2; ++i) {
        const auto& target = plan.replicas[i];
        RepairView repair;
        Check(ms.Request(Wire::Op::RepairTopology, id, repair, target.unit_chunk_id, target.target),
              "fetch repair donors");
        Require(repair.chunk.plan.key == plan.key, "repair view identifies another Group");
        for (const auto& source : repair.sources) {
          const auto& expected = plan.replicas.at(source.replica.slot);
          Require(expected.target == source.replica.target && expected.unit_chunk_id == source.chunk_id &&
                      expected.unique_id == source.replica.unique_id,
                  "repair donor changed incarnation");
          mask |= UINT64_C(1) << expected.slot;
        }
      }
      std::cout << mask << '\n';
      return;
    }
    if (action == "hint") {
      const auto& slot = plan.replicas.at(std::stoul(argv[5]));
      std::monostate out;
      Check(
          ms.Request(Wire::Op::RequestChunkCheck, id, out,
                     ChunkCheckHint{id, plan.key.chunk_id, slot.slot, slot.target, slot.unit_chunk_id, slot.unique_id}),
          "request MS inspection");
      return;
    }
    for (const auto& slot : plan.replicas) {
      std::cout << plan.key.chunk_id << ' ' << plan.writer_epoch << ' ' << slot.slot << ' ' << slot.target.node_id
                << ' ' << slot.target.disk_id << ' ' << slot.endpoint.ip << ' ' << slot.endpoint.port << ' '
                << slot.unit_chunk_id << ' ' << slot.unique_id << ' ' << ((mask >> slot.slot) & 1) << '\n';
    }
  }

  static void Physical(char** argv) {
    ChunkSdk cs;
    ChunkSdkOptions options;
    options.target = {argv[2], argv[3]};
    options.host = argv[4];
    options.port = static_cast<uint16_t>(std::stoul(argv[5]));
    Check(cs.Open(options), "open original CS");
    ChunkInfo info{};
    auto status = cs.GetChunkInfo(std::stoull(argv[6]), info);
    if (status.code == KYTESTORE_NOT_FOUND) {
      std::cout << "absent\n";
      return;
    }
    if (status.code == KYTESTORE_CHUNK_DELETED) {
      std::cout << "deleted\n";
      return;
    }
    Check(status, "inspect original physical unit");
    if (std::string_view(argv[1]) == "physical-sealed") {
      std::cout << (info.phase == KYTESTORE_PHASE_SEALED ? "sealed " : "pending ") << info.unique_id << '\n';
      return;
    }
    std::cout << (info.phase == KYTESTORE_PHASE_LOGICAL_DELETED ? "deleted " : "present ") << info.unique_id << '\n';
  }
};
}  // namespace kytestore::chaos

int main(int argc, char** argv) {
  using kytestore::chaos::BindingProbe;
  try {
    if (argc == 5 && (std::string_view(argv[1]) == "routes" || std::string_view(argv[1]) == "donors"))
      BindingProbe::Routes(argv, argv[1]);
    else if (argc == 6 && std::string_view(argv[1]) == "hint")
      BindingProbe::Routes(argv, argv[1]);
    else if (argc == 7 && (std::string_view(argv[1]) == "physical" || std::string_view(argv[1]) == "physical-sealed"))
      BindingProbe::Physical(argv);
    else
      return 2;
    return 0;
  } catch (const std::exception& e) {
    std::cerr << e.what() << '\n';
    return 1;
  }
}
