#pragma once
#include "coordinator/topology/directory.h"
#include "metastore/fdb/database.h"
namespace kyte::metastore::fdb {
class TopologyRows final : public coordinator::topology::Rows {
 public:
  TopologyRows(FDBTransaction* tx, std::string prefix) : tx_(tx), prefix_(std::move(prefix)) {}
  std::optional<std::string> Get(std::string_view key) override {
    return Database::Get(tx_, prefix_ + std::string(key));
  }
  void Put(std::string_view key, std::string_view value) override {
    Database::Set(tx_, prefix_ + std::string(key), value);
  }
  void Erase(std::string_view key) override { Database::Erase(tx_, prefix_ + std::string(key)); }
  Records Scan(std::string_view lower, std::string_view upper, size_t limit) override {
    auto rows = Database::Range(tx_, prefix_ + std::string(lower), prefix_ + std::string(upper), limit);
    for (auto& [key, value] : rows) key.erase(0, prefix_.size());
    return rows;
  }

 private:
  FDBTransaction* tx_;  // Transaction owned and retried by the Coordinator registry.
  std::string prefix_;  // Physical cluster, namespace and plugin group.
};
}  // namespace kyte::metastore::fdb
