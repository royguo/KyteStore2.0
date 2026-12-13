#include <iostream>

#include "inspection.h"
#include "kytestore_rocksdb/database.h"
#include "namespace_args.h"

int main(int argc, char** argv) {
  kytestore_rocksdb::Connection connection;
  const int first = kytestore_rocksdb::ReadNamespaceArgs(argc, argv, connection);
  if (first < 0 || argc - first < 3) {
    std::cerr << "Usage: kyte-rocksdb-admin [--namespace-id ID [--namespace-name NAME]] "
                 "COORDINATOR_SEEDS DB_DIRECTORY owners|collect|release-fenced|inspect [ARGS]\n";
    return 2;
  }
  connection.endpoints = argv[first];
  connection.directory = argv[first + 1];
  std::string command(argv[first + 2]);
  const int args = first + 3;
  if (command == "inspect") return kytestore_rocksdb::Inspect(connection, argc - args, argv + args);
  rocksdb::Status status;
  if (command == "owners" && argc == args) {
    std::vector<kytestore_rocksdb::Owner> owners;
    status = kytestore_rocksdb::ListOwners(connection, &owners);
    if (status.ok())
      for (const auto& owner : owners) std::cout << owner.name << ' ' << owner.id << '\n';
  } else if (command == "collect" && argc == args) {
    status = kytestore_rocksdb::CollectRetired(connection);
  } else if (command == "release-fenced" && argc == args + 2) {
    status = kytestore_rocksdb::ReleaseFencedOwner(connection, {argv[args], argv[args + 1]});
  } else {
    std::cerr << "Unknown operation or wrong argument count\n";
    return 2;
  }
  if (!status.ok()) std::cerr << status.ToString() << '\n';
  return status.ok() ? 0 : 1;
}
