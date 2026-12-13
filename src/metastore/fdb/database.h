#pragma once

#define FDB_API_VERSION 730
#include <foundationdb/fdb_c.h>

#include <chrono>
#include <condition_variable>
#include <memory>
#include <mutex>
#include <optional>
#include <thread>
#include <vector>

#include "metastore/options.h"

namespace kyte::metastore::fdb {
enum class TransactionPhase { kBeforeCommit, kCommitSubmitted };

struct Failure {
  Result status;  // Classified native or format error. An ambiguous commit must escape to its original caller.
};

class Database {
 public:
  using Future = std::unique_ptr<FDBFuture, decltype(&fdb_future_destroy)>;
  using Transaction = std::unique_ptr<FDBTransaction, decltype(&fdb_transaction_destroy)>;
  using Rows = std::vector<std::pair<std::string, std::string>>;
  Database(const std::string& cluster_file, std::string scope, std::string_view role, std::string_view schema_version,
           unsigned timeout_seconds);
  ~Database();
  Database(const Database&) = delete;
  FDBDatabase* native() const { return db_; }
  const std::string& prefix() const { return prefix_; }
  Transaction Begin(uint64_t budget_us) const;
  Result Schema(bool apply);
  Future Verify(FDBTransaction*) const;
  void CheckSchema(Future&) const;
  static void Protect(FDBTransaction*, std::string_view key);
  void ProtectSchema(FDBTransaction* t) const { Protect(t, marker_); }
  Future ReadClock(FDBTransaction* t, bool snapshot) const { return Read(t, clock_, snapshot); }
  static uint64_t ClockValue(Future&);
  uint64_t Now(FDBTransaction*) const;
  // Reconcile a publisher's monotonic estimate with the last committed cluster clock, in microseconds.
  static uint64_t AdvanceClock(uint64_t estimate, uint64_t committed, std::chrono::microseconds elapsed);
  static void StartNetwork();
  static Result Error(fdb_error_t, TransactionPhase phase = TransactionPhase::kBeforeCommit);
  static void Check(fdb_error_t, TransactionPhase phase = TransactionPhase::kBeforeCommit);
  static void Ready(FDBFuture*, TransactionPhase phase = TransactionPhase::kBeforeCommit);
  static std::optional<std::string> Value(Future&);
  static Future Read(FDBTransaction*, std::string_view, bool snapshot = false);
  static std::optional<std::string> Get(FDBTransaction*, std::string_view, bool snapshot = false);
  static Rows Range(FDBTransaction*, std::string lower, std::string_view end, size_t limit);
  static void Set(FDBTransaction*, std::string_view, std::string_view);
  static void Erase(FDBTransaction*, std::string_view);
  static void Commit(FDBTransaction*);
  static std::string Scope(uint64_t);
  static std::string Number(uint64_t);
  static uint64_t DecodeNumber(std::string_view);
  static std::string End(std::string prefix);

 private:
  void Tick();
  FDBDatabase* db_ = nullptr;   // Owned cluster handle. The process shares one FDB network thread.
  std::string prefix_;          // Versioned component and cluster key prefix.
  std::string marker_;          // Schema version key inside this component's prefix.
  std::string schema_version_;  // Expected marker value for this role.
  std::string clock_;           // Committed lease clock, shared by Coordinator and MS using this cluster scope.
  uint64_t timeout_us_;         // Maximum native operation duration in microseconds.
  std::mutex mutex_;
  std::condition_variable wake_;
  bool stop_ = false;
  std::thread ticker_;  // Advances shared time only after this process observed the previous tick.
};
}  // namespace kyte::metastore::fdb
