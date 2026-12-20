#pragma once
#include "service/cpu/placement.h"

namespace kyte::v2::local::cpu {
// A single open file description owns all the CS's CPU locks. Closing it (including
// on process death) frees the whole allocation. Never remove or replace a live lock file.
class Reservation {
 public:
  Reservation() = default;
  ~Reservation();
  Reservation(const Reservation&) = delete;
  Reservation& operator=(const Reservation&) = delete;
  // Preview observes existing claims without creating files or taking any locks.
  static Result Preview(const std::string& path, const Topology&, const Request&, Placement&);
  Result Acquire(const std::string& path, const Topology&, const Request&, Placement&);

 private:
  int fd_ = -1;  // Open until every RTC, helper and backend library thread has exited.
};
}  // namespace kyte::v2::local::cpu
