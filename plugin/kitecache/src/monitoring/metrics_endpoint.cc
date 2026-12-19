#include "kytestore/kitecache/metrics_endpoint.h"

#include "../../../common/metrics_listener.h"
#include "kytestore/kitecache/kitecache.h"

namespace kytestore::kitecache {
struct MetricsEndpoint::Listener : plugin::MetricsListener {};

MetricsEndpoint::MetricsEndpoint() = default;
MetricsEndpoint::~MetricsEndpoint() = default;
Status MetricsEndpoint::Start(const KiteCache& cache, uint32_t ip, uint16_t port) try {
  std::lock_guard lock(mutex_);
  if (listener_) return {KYTESTORE_ALREADY_EXISTS, {}};
  auto next = std::make_unique<Listener>();
  auto s = next->Start([&cache](std::string& body) { return cache.GetMetricsText(body); }, ip, port);
  if (!s.ok()) return s;
  listener_ = std::move(next);
  return {};
} catch (const std::bad_alloc&) {
  return {KYTESTORE_OUT_OF_MEMORY, {}};
} catch (...) {
  return {KYTESTORE_INTERNAL, {}};
}

uint16_t MetricsEndpoint::Port() const {
  std::lock_guard lock(mutex_);
  return listener_ ? listener_->port : 0;
}
void MetricsEndpoint::Stop() {
  std::lock_guard lock(mutex_);
  listener_.reset();
}
}  // namespace kytestore::kitecache
