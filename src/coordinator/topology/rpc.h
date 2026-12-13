#pragma once
#include "common/io_deadline.h"
#include "coordinator/store.h"
#include "protocol/topology/resource_wire.h"
#include "protocol/topology/wire.h"
namespace kyte::coordinator::topology {
void Serve(int fd, const Wire::Frame&, CoordinatorStore*, uint64_t cluster, const v2::local::IoDeadline&);
}  // namespace kyte::coordinator::topology
namespace kyte::coordinator::resources {
void Serve(int fd, const Wire::Frame&, CoordinatorStore*, uint64_t cluster, const v2::local::IoDeadline&);
}  // namespace kyte::coordinator::resources
