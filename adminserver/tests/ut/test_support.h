#pragma once

#include <cassert>
#include <future>

#include "api.h"

namespace kyte::admin::tests {
inline std::string Id(unsigned i) {
  char hex[33];
  snprintf(hex, sizeof(hex), "%032x", i);
  return hex;
}
inline Target Disk(Time at, unsigned disk = 1, unsigned node = 2) {
  return {"cs", Id(node), Id(disk), "127.0.0.1:9999", "", "127.0.0.1:9000/" + Id(3), at + 8s, at, "active", true};
}
inline Catalog Directory(Time at, const Target& t) {
  Catalog cat;
  cat.at = at;
  cat.cluster = "7411";
  cat.Add(t);
  return cat;
}
inline std::string Body(const Target& t) {
  return json::serialize(json::object{{"role", RoleName(t.role)},
                                      {"node_id", t.node},
                                      {"disk_id", t.disk},
                                      {"phase", "serving"},
                                      {"sample_current", true},
                                      {"sample_ms", 1},
                                      {"used_bytes", 2},
                                      {"usable_bytes", 10},
                                      {"other", "private"}});
}
inline void Reject(auto action) {
  try {
    action();
  } catch (const std::exception&) {
    return;
  }
  assert(false && "expected rejection");
}
inline Response Get(Api& api, std::string target) { return api.Handle({"GET", std::move(target), {}, {}}); }
void TestNetwork();
void TestDeployment();
}  // namespace kyte::admin::tests
