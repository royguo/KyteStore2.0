#pragma once
#include "catalog.h"

struct pg_conn;
struct pg_result;
namespace kyte::admin {
// One discovery thread owns this connection. Request handlers only see
// immutable snapshots and never acquire a PostgreSQL connection.
class Store {
 public:
  explicit Store(std::string uri) : uri_(std::move(uri)) {}
  Catalog Load();
  void Save(const Catalog&);

 private:
  std::string uri_;
  std::shared_ptr<::pg_conn> db_;
  std::shared_ptr<::pg_result> Query(const char* sql, std::initializer_list<const char*> params = {});
};
}  // namespace kyte::admin
