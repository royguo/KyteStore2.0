#include "coordinator/store.h"

#include "common/system_util.h"
namespace kyte::coordinator {
uint64_t CoordinatorStore::Observe(const std::string& disk, uint64_t session, uint64_t renewals, uint64_t period) {
  // Only competing address changes enter this cache. Forgetting an observation can only delay takeover.
  std::lock_guard lock(mutex_);
  if (observations_.size() >= kMaxObservations && !observations_.contains(disk)) observations_.clear();
  auto& previous = observations_[disk];
  const auto now = kytestore::SystemUtil::MonotonicMicros();
  if (previous.session != session || previous.renewals != renewals) previous = {session, renewals, now};
  const auto elapsed = now - previous.since;
  const auto duration = LeasePolicy::LeaseMicros(period);
  return elapsed > duration ? 0 : duration - elapsed + 1;
}
}  // namespace kyte::coordinator
