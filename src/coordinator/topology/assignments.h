#pragma once
#include "coordinator/topology/directory.h"
#include "protocol/topology/resources.h"

namespace kyte::coordinator::resources {
class Directory {
 public:
  // The provider commits the revision, owner changes and request receipt in one serializable transaction.
  static std::string Prefix(const Request&);
  static Result Apply(topology::Rows&, const Request&, Reply&);
};
}  // namespace kyte::coordinator::resources
