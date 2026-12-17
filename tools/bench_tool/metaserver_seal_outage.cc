#include <algorithm>
#include <chrono>
#include <iostream>
#include <thread>

#include "kytestore/cpp/sdk.h"
#include "metaserver/sql_store.h"

namespace kytestore::benchmarks::seal {
static void Check(const auto& status) {
  if (!status.ok()) throw std::runtime_error(status.message);
}
static void Barrier(std::string_view signal) {
  std::cout << signal << std::endl;
  std::string ack;
  if (!std::getline(std::cin, ack) || ack != "go") throw std::runtime_error("lost outage coordinator");
}
// The runner suspends the process holding slot zero before logical Close and resumes it only after PG has both
// healthy receipts. The probe reads production catalog records in read-only transactions and verifies public PRead.
static int Run(std::string seeds) {
  using namespace kyte::meta;
  Sdk sdk;
  Check(sdk.Initialize({seeds}));
  BlobId id{};
  BlobHandle writer;
  const std::string payload(4096, 'z');
  Check(sdk.CreateBlob({131072, ReplicaType::Replica, "isolated-seal"}, id));
  Check(sdk.OpenBlob(id, BlobOpenMode::Append, writer));
  BlobAppendResult result;
  Check(writer.Append(payload, result));
  if (result.offset || result.length != payload.size()) throw std::runtime_error("unexpected Append receipt");
  // Publish the writer's private Group before consulting the catalog to identify the disk to pause.
  uint64_t published_end = 0;
  Check(writer.SyncBlobMeta(published_end));
  if (published_end != payload.size()) throw std::runtime_error("unexpected Sync position");
  kyte::metastore::MetaStoreOptions options;
  Check(kyte::metastore::MetaStoreOptions::FromEnvironment(options));
  const Call call{id.high, 2'000'000};
  SqlMetadataStore store(options, call.cluster_id);
  uint64_t group = 0;
  std::string disk;
  Check(store.ReadMapSnapshot(call, [&](Transaction& tx) -> Status {
    group = tx.Required<BlobRecord>({Table::Blob, id.low}).active;
    disk = tx.Required<GroupRecord>({Table::Group, group}).chunk.plan.replicas.at(0).target.disk_id;
    return {};
  }));
  Barrier("pause " + disk);
  auto start = std::chrono::steady_clock::now();
  Check(writer.Close());
  for (bool resumed : {false, true}) {
    const std::vector<bool> expected{resumed, true, true};
    for (;;) {
      std::vector<bool> actual;
      Check(store.ReadMapSnapshot(call, [&](Transaction& tx) -> Status {
        actual = tx.Required<GroupRecord>({Table::Group, group}).durable;
        return {};
      }));
      if (actual == expected) break;
      if ((!resumed && actual.at(0)) || std::chrono::steady_clock::now() - start > std::chrono::seconds(22))
        throw std::runtime_error("incorrect or missing physical seal receipts");
      std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    const auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - start);
    if (!resumed) {
      Barrier("resume " + std::to_string(ms.count()));
      start = std::chrono::steady_clock::now();
    } else {
      BlobHandle reader;
      size_t got = 0;
      std::string bytes(payload.size(), 0);
      Check(sdk.OpenBlob(id, BlobOpenMode::ReadOnly, reader));
      Check(reader.PRead(0, bytes.data(), bytes.size(), got));
      if (got != bytes.size() || bytes != payload) throw std::runtime_error("post-outage data mismatch");
      Check(reader.Close());
      std::cout << "verified " << ms.count() << std::endl;
    }
  }
  return 0;
}
}  // namespace kytestore::benchmarks::seal
int main(int argc, char** argv) try {
  if (argc != 2) throw std::invalid_argument("expected private Coordinator endpoint");
  return kytestore::benchmarks::seal::Run(argv[1]);
} catch (const std::exception& error) {
  std::cerr << error.what() << '\n';
  return 1;
}
