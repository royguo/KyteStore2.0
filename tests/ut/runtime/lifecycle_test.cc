#include <iostream>
#include <stdexcept>

#include "chunkserver/chunkserver.h"
#include "coordinator/coordinator.h"
#include "metaserver/metaserver.h"
namespace kytestore::tests::lifecycle {
using namespace kyte::v2;
void Require(bool value) {
  if (!value) throw std::runtime_error("stage1 test failed");
}
template <class Module, class Options>
void CheckLifecycle(const Options& valid) {
  Module module;
  Require(module.state() == ModuleState::kCreated);
  Require(module.Start().code == ErrorCode::kInvalidState);
  module.Stop();
  Require(module.state() == ModuleState::kCreated);
  Require(module.Initialize(valid).ok());
  Require(module.Initialize(valid).code == ErrorCode::kInvalidState);
  Require(module.Start().ok());
  Require(module.state() == ModuleState::kRunning);
  Require(module.Start().code == ErrorCode::kInvalidState);
  module.Stop();
  module.Stop();
  Require(module.state() == ModuleState::kStopped);
  Require(!module.Start().ok());
  module.Close();
  module.Close();
  Require(module.state() == ModuleState::kClosed);
  Require(!module.Initialize(valid).ok());
  Module early;
  early.Close();
  Require(!early.Start().ok());
}
int Entry(int, char**) {
  try {
    ControlPlaneOptions meta;
    meta.backend = "postgres";
    meta.database = "control";
    meta.user = "tester";
    CoordinatorOptions coordinator;
    coordinator.metastore = meta;
    coordinator.port = 0;
    coordinator.cluster_id = 7;
    ChunkServerOptions chunk{"node1", {{"disk1", "/unused/disk1"}}, 4096};
    CheckLifecycle<MetaServer>(meta);
    CheckLifecycle<ChunkServer>(chunk);
    Coordinator retry;
    Require(!retry.Initialize({}).ok());
    Require(retry.state() == ModuleState::kCreated);
    Require(retry.Initialize(coordinator).ok());
    Require(!retry.Initialize(coordinator).ok());
    retry.Close();
    Require(!retry.Start().ok());
    auto invalid = meta;
    invalid.backend = "unknown";
    Require(!Validate(invalid).ok());
    const auto valid_chunk = chunk;
    chunk.disks.clear();
    Require(!Validate(chunk).ok());
    chunk = valid_chunk;
    // Distinct disks are invalid too: a process must not own multiple disks.
    chunk.disks.push_back({"disk2", "/unused/second"});
    Require(!Validate(chunk).ok());
    chunk.disks.back() = {"disk1", "/unused/second"};
    Require(!Validate(chunk).ok());
    chunk.disks.back() = {"disk2", "/unused/a/../disk1"};
    Require(!Validate(chunk).ok());
    ChunkServer single_disk_retry;
    Require(single_disk_retry.Initialize(chunk).code == ErrorCode::kInvalidConfig);
    Require(single_disk_retry.state() == ModuleState::kCreated);
    Require(single_disk_retry.Initialize(valid_chunk).ok());
    chunk = valid_chunk;
    chunk.disks.front().id.clear();
    Require(!Validate(chunk).ok());
    chunk = valid_chunk;
    chunk.disks.front().directory.clear();
    Require(!Validate(chunk).ok());
    chunk = valid_chunk;
    chunk.disks.front().directory = "relative/disk";
    Require(!Validate(chunk).ok());
    chunk = valid_chunk;
    chunk.node_id.clear();
    Require(!Validate(chunk).ok());
    chunk = valid_chunk;
    chunk.minimum_io_bytes = 512;
    Require(!Validate(chunk).ok());
    Require(Validate(valid_chunk).ok());
    std::cout << "stage1 module lifecycle and config tests passed\n";
    return 0;
  } catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
  }
  return 0;
}
}  // namespace kytestore::tests::lifecycle
