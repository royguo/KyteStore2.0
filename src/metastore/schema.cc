#include "metastore/schema.h"

#include <algorithm>
#include <string>

namespace kyte::metastore {
Result SchemaManager::Run(SchemaBackend& backend, const SchemaPlan& plan, bool migrate) {
  const auto valid = [](char c) { return (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '_'; };
  if (plan.component.empty() || plan.component.size() > 64 ||
      !std::all_of(plan.component.begin(), plan.component.end(), valid) || plan.steps.empty() || !plan.first_version ||
      plan.steps.size() - 1 > UINT32_MAX - plan.first_version)
    return {Code::kInvalidArgument, "invalid component or schema version"};
  for (const auto& step : plan.steps)
    if (!step.verify || !step.apply) return {Code::kInvalidArgument, "incomplete schema step"};
  if (migrate) {
    auto result = backend.Lock(plan.component);
    if (!result.ok()) return result;
  }
  const auto latest = plan.first_version + static_cast<uint32_t>(plan.steps.size() - 1);
  uint32_t version = 0;
  auto result = backend.Version(plan.component, version);
  if (result.ok() &&
      ((version && version < plan.first_version) || version > latest || (!migrate && version != latest))) {
    result = {Code::kConflict, "schema " + std::string(plan.display_name) + " found version " +
                                   std::to_string(version) + ", expected " + std::to_string(latest)};
  } else if (result.ok() && version == latest) {
    result = plan.steps.back().verify();
  } else {
    while (result.ok() && version < latest) {
      const auto next = version ? version + 1 : plan.first_version;
      const auto& step = plan.steps[next - plan.first_version];
      result = step.apply();
      if (result.ok()) result = step.verify();
      if (result.ok()) result = backend.Publish(plan.component, version, next);
      version = next;
    }
  }
  if (migrate) {
    auto released = backend.Unlock();
    if (result.ok()) result = std::move(released);
  }
  return result;
}
Result SchemaManager::Check(SchemaBackend& backend, const SchemaPlan& plan) { return Run(backend, plan, false); }
Result SchemaManager::Apply(SchemaBackend& backend, const SchemaPlan& plan) { return Run(backend, plan, true); }
}  // namespace kyte::metastore
