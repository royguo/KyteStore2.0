#pragma once
#include <map>
#include <mutex>

#include "coordinator/topology/assignments.h"

namespace kytestore::tests {
class TopologyFixture {
 public:
  using Request = kyte::coordinator::topology::Request;
  using Reply = kyte::coordinator::topology::Reply;
  client::Result Apply(const kyte::coordinator::resources::Request& req, kyte::coordinator::resources::Reply& reply) {
    std::lock_guard lock(mutex_);
    auto& table = tables_[kyte::coordinator::resources::Directory::Prefix(req)];
    Transaction rows(table);
    auto status = kyte::coordinator::resources::Directory::Apply(rows, req, reply);
    if (!status.ok()) return status;
    table = std::move(rows.records);
    return reply.Outcome();
  }
  client::Result Apply(const Request& req, Reply& reply, uint64_t now) {
    std::lock_guard lock(mutex_);
    auto key = kyte::coordinator::topology::Directory::Prefix(req);
    auto& table = tables_[key];
    Transaction rows(table);
    auto result = kyte::coordinator::topology::Directory::Apply(rows, now, req, reply);
    if (result.ok()) table = std::move(rows.records);
    return result;
  }

 private:
  using Table = std::map<std::string, std::string, std::less<>>;
  struct Transaction final : kyte::coordinator::topology::Rows {
    explicit Transaction(const Table& input) : records(input) {}
    std::optional<std::string> Get(std::string_view key) override {
      auto it = records.find(key);
      if (it == records.end()) return std::nullopt;
      return it->second;
    }
    void Put(std::string_view key, std::string_view value) override { records[std::string(key)] = value; }
    void Erase(std::string_view key) override { records.erase(std::string(key)); }
    Records Scan(std::string_view lower, std::string_view upper, size_t limit) override {
      Records out;
      for (auto i = records.lower_bound(lower); i != records.end() && i->first < upper && out.size() < limit; ++i)
        out.emplace_back(i->first, i->second);
      return out;
    }
    Table records;  // Writable snapshot, committed only on a successful decision.
  };
  std::mutex mutex_;
  std::map<std::string, Table> tables_;
};
}  // namespace kytestore::tests
