#include <iostream>
#include <sstream>

#include "kytestore_rocksdb/database.h"
#include "namespace_args.h"

namespace kytestore_rocksdb::test {
static rocksdb::Status Command(rocksdb::DB& db, std::unique_ptr<rocksdb::Iterator>& held, const std::string& line,
                               std::string* result) {
  std::istringstream in(line);
  std::string command, key, value;
  in >> command >> key >> value;
  if (command == "put" || command == "batch") {
    rocksdb::WriteOptions opts;
    opts.sync = true;
    rocksdb::WriteBatch batch;
    if (command == "batch") {
      for (int i = 0; i < 160; ++i) batch.Put("data/" + std::to_string(i), std::string(8192, value.at(0)));
    }
    batch.Put(key, value);
    return db.Write(opts, &batch);
  }
  if (command == "get") return db.Get({}, key, result);
  if (command == "catchup") return db.TryCatchUpWithPrimary();
  if (command == "flush") return db.Flush(rocksdb::FlushOptions());
  if (command == "compact") return db.CompactRange({}, nullptr, nullptr);
  if (command == "hold") {
    held.reset(db.NewIterator({}));
    held->SeekToFirst();
    return held->status();
  }
  if (command == "held" && held) {
    held->Seek(key);
    if (!held->status().ok()) return held->status();
    if (!held->Valid() || held->key().ToString() != key) return rocksdb::Status::NotFound();
    *result = std::to_string(held->value().size()) + "-" + held->value().ToString().substr(0, 1);
    return rocksdb::Status::OK();
  }
  if (command == "ssts") {
    std::vector<rocksdb::LiveFileMetaData> files;
    db.GetLiveFilesMetaData(&files);
    for (const auto& f : files) *result += f.relative_filename + ",";
    return rocksdb::Status::OK();
  }
  return rocksdb::Status::InvalidArgument("unknown command", command);
}
}  // namespace kytestore_rocksdb::test

int main(int argc, char** argv) {
  using namespace kytestore_rocksdb;
  if (argc == 2 && std::string(argv[1]) == "contract") {
    std::unique_ptr<Database> db;
    OpenOptions opts;
    opts.mode = Mode::Primary;
    opts.connection = {"127.0.0.1:1", "contract"};
    opts.log_directory = ".";
    if (!Database::Open(opts, &db).IsNotSupported() || db) return 1;
    opts.mode = static_cast<Mode>(2);
    if (!Database::Open(opts, &db).IsInvalidArgument() || db) return 1;
    opts.mode = Mode::Secondary;
    opts.create_if_missing = true;
    if (!Database::Open(opts, &db).IsInvalidArgument() || db) return 1;
    opts.create_if_missing = false;
    opts.connection.directory.assign(193, 'x');
    return Database::Open(opts, &db).IsInvalidArgument() && !db ? 0 : 1;
  }
  OpenOptions opts;
  const int first = ReadNamespaceArgs(argc, argv, opts.connection);
  if (first < 0 || argc - first != 4) return 2;
  opts.connection.endpoints = argv[first];
  opts.connection.directory = argv[first + 1];
  opts.log_directory = argv[first + 3];
  opts.manifest_roll_bytes = 1024;
  if (std::string(argv[first + 2]) == "primary") {
    opts.mode = Mode::Primary;
    opts.create_if_missing = true;
    opts.stable_writes = true;
  }
  std::unique_ptr<Database> db;
  auto s = Database::Open(opts, &db);
  if (!s.ok()) {
    std::cout << "ERR " << s.ToString() << std::endl;
    return 1;
  }
  if (db->GetConfigJson().find("manifest-roll-bytes") == std::string::npos) return 1;
  std::cout << "READY" << std::endl;
  std::unique_ptr<rocksdb::Iterator> held;
  std::string line;
  while (std::getline(std::cin, line) && line != "close") {
    std::string result;
    s = test::Command(db->db(), held, line, &result);
    std::cout << (s.ok() ? "OK " + result : "ERR " + s.ToString()) << std::endl;
  }
  held.reset();
  s = db->Close();
  std::cout << (s.ok() ? "CLOSED" : "ERR " + s.ToString()) << std::endl;
  return s.ok() ? 0 : 1;
}
