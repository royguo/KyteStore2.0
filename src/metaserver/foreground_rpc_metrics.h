#pragma once

#include <array>
#include <atomic>

#include "protocol/meta_catalog.h"
#include "protocol/meta_io.h"

namespace kyte::protocol {
class OpenMetricsCounters;
}

namespace kyte::meta {
// One instance per MS. Only decoded Blob RPCs contribute; heartbeats and scrapes have independent traffic patterns.
class ForegroundRpcMetrics {
 public:
  struct TotalsSnapshot {
    uint64_t requests = 0;    // Completed service dispatches, including attempts whose replies were lost.
    uint64_t failures = 0;    // Dispatches whose returned status was not OK.
    uint64_t conflicts = 0;   // Subset of failures returning Busy with an underlying transaction Conflict.
    uint64_t elapsed_us = 0;  // Cumulative dispatch time in microseconds, excluding network delivery.
  };
  void Record(protocol::MetaIoWire::Op, kytestore_status_t code, kytestore_status_t cause,
              uint64_t elapsed_us) noexcept;
  void Record(protocol::MetaCatalogWire::Op, kytestore_status_t code, kytestore_status_t cause,
              uint64_t elapsed_us) noexcept;
  TotalsSnapshot Totals() const noexcept;
  void Metrics(protocol::OpenMetricsCounters&) const;

 private:
  enum Outcome : size_t { Ok, BusyConflict, Busy, Timeout, Unavailable, Unknown, Error, OutcomeCount };
  static constexpr size_t kCreate = static_cast<size_t>(protocol::MetaIoWire::Op::Last) + 1;
  static constexpr size_t kLookup = kCreate + 1;
  static constexpr size_t kResolveCreate = kLookup + 1;
  struct alignas(64) Operation {
    std::array<std::atomic<uint64_t>, OutcomeCount> outcomes{};  // Completed attempts indexed by bounded Outcome.
    std::atomic<uint64_t> elapsed_us{0};                         // Sum of dispatch time for this operation.
  };
  static Outcome Classify(kytestore_status_t code, kytestore_status_t cause) noexcept;
  void Record(size_t index, kytestore_status_t code, kytestore_status_t cause, uint64_t elapsed_us) noexcept;
  std::array<Operation, kResolveCreate + 1> operations_{};
};
}  // namespace kyte::meta
