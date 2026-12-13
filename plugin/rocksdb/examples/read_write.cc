#include <iostream>

#include "kytestore_rocksdb/database.h"
#include "namespace_args.h"

int main(int argc, char** argv) {
  kytestore_rocksdb::OpenOptions options;
  const int first = kytestore_rocksdb::ReadNamespaceArgs(argc, argv, options.connection);
  if (first < 0 || argc - first < 5) {
    std::cerr << "Usage: " << argv[0]
              << " [--namespace-id ID [--namespace-name NAME]] "
                 "COORDINATOR_SEEDS DB_DIRECTORY LOCAL_LOG_DIR get KEY | put-stable KEY VALUE\n";
    return 2;
  }
  options.connection.endpoints = argv[first];
  options.connection.directory = argv[first + 1];
  options.log_directory = argv[first + 2];
  std::string command = argv[first + 3];
  if (command == "put-stable" && argc - first == 6) {
    options.mode = kytestore_rocksdb::Mode::Primary;
    options.create_if_missing = true;
    options.stable_writes = true;
  } else if (command != "get" || argc - first != 5) {
    return 2;
  }
  std::unique_ptr<kytestore_rocksdb::Database> database;
  auto s = kytestore_rocksdb::Database::Open(options, &database);
  if (s.ok() && options.mode == kytestore_rocksdb::Mode::Primary) {
    rocksdb::WriteOptions write;
    write.sync = true;
    s = database->db().Put(write, argv[first + 4], argv[first + 5]);
  } else if (s.ok()) {
    std::string value;
    s = database->db().TryCatchUpWithPrimary();
    if (s.ok()) s = database->db().Get({}, argv[first + 4], &value);
    if (s.ok()) std::cout << value << '\n';
  }
  if (s.ok()) s = database->Close();
  if (!s.ok()) std::cerr << s.ToString() << '\n';
  return s.ok() ? 0 : 1;
}
