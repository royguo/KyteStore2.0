// Link-time C ABI stubs drive the real BlobBackend without opening a cluster.
#include <chrono>
#include <cstring>
#include <deque>
#include <thread>

#include "check.h"
#include "storage/blob.h"

namespace neofs::test {
using Result = kytestore_blob_status_t;
static constexpr uint64_t kId = (uint64_t{1} << KYTESTORE_BLOB_SEQUENCE_BITS) | 42;
static constexpr Result kAborted{KYTESTORE_BUSY, KYTESTORE_CONFLICT};
static constexpr Result kAmbiguous{KYTESTORE_OUTCOME_UNKNOWN, KYTESTORE_IO_ERROR};

struct Calls {
  std::deque<Result> acquire;              // Ordered MS responses while registering the owner.
  std::deque<Result> release;              // Ordered MS responses while relinquishing the same grant.
  std::deque<Result> stats;                // Stat responses when reopening a prior head.
  kytestore_blob_stat_t published{};       // Visible metadata of that head after successful Stat.
  std::deque<Result> append;               // Scripted CS results for a single writer.
  Result reject_publication{};             // Admission failure while chaining the next operation.
  Result publication{};                    // Final status for async SyncBlobMeta or Close.
  unsigned async_syncs = 0;                // Requests to publish and continue writing.
  unsigned async_closes = 0;               // Terminal publication requests.
  bool defer = false;                      // Return to the sequencer before delivering the scripted callback.
  kytestore_blob_completion_t pending{};   // Outstanding callback borrowed from BlobWrite.
  Result reply{};                          // Result for the outstanding callback.
  BlobBackend* lose_on_publish = nullptr;  // Expire while the MS reply is outstanding.
  BlobBackend* lose_on_list = nullptr;     // Expire with a valid deletion candidate on the way.
  Result head_status = kAmbiguous;         // Only acknowledged heads permit a sweep.
  unsigned lists = 0;                      // First sweep fails to list.
  unsigned unlinks = 0;                    // First unlink fails before reaching MS.
  unsigned publishes = 0;                  // Unconfirmed head changes must never be repeated here.
  unsigned opened = 0;                     // A fresh placement retry must reuse the original handle.
  unsigned closed = 0;                     // The old writer must be closed on retirement.
  unsigned destroyed = 0;                  // Each opened handle releases its SDK resources.
  uint64_t eof = 0;                        // End of accepted bytes in the simulated Blob.
  bool wrong_offset = false;               // Inject a bad append acknowledgement.
  bool wrong_end = false;                  // Inject a mismatched Sync watermark.
};
static Calls calls;

static Result Take(std::deque<Result>& script) {
  CHECK(!script.empty());
  auto next = script.front();
  script.pop_front();
  return next;
}
extern "C" Result __wrap_kytestore_blob_change_lease(kytestore_blob_client_t*, uint16_t ns,
                                                     kytestore_blob_string_view_t name, kytestore_lease_action_t op,
                                                     uint64_t owner, uint64_t fence, uint32_t ttl_ms,
                                                     kytestore_blob_id_t head, kytestore_lease_state_t* state) {
  CHECK(ns == 1 && std::string_view(name.data, name.size) == "neofs.shard.0");
  CHECK(owner == 7);
  if (op == KYTESTORE_LEASE_ACQUIRE) {
    CHECK(fence == 0 && ttl_ms == 15000);
    auto result = Take(calls.acquire);
    // The caller must not retain output bytes from a failed attempt.
    if (!calls.stats.empty()) state->head = {1, kId};
    state->owner = result.code ? 99 : owner;
    state->fence = result.code ? 101 : 11;
    return result;
  }
  CHECK(fence == 11);
  if (op == KYTESTORE_LEASE_RELEASE) return Take(calls.release);
  CHECK(op == KYTESTORE_LEASE_PUBLISH && head.low == kId);
  ++calls.publishes;
  if (calls.lose_on_publish) calls.lose_on_publish->Invalidate();
  return calls.head_status;
}

extern "C" Result __wrap_kytestore_blob_list_in_namespace(kytestore_blob_client_t*, uint16_t ns,
                                                          kytestore_blob_string_view_t prefix,
                                                          kytestore_blob_string_view_t after, uint32_t limit,
                                                          kytestore_blob_binding_t* rows, uint32_t* count,
                                                          uint8_t* more) {
  CHECK(ns == 1 && std::string_view(prefix.data, prefix.size) == "neofs.shard.0.segment." && !after.size && limit >= 3);
  CHECK(calls.publishes && !calls.head_status.code);
  *more = *count = 0;
  if (calls.lose_on_list) calls.lose_on_list->Invalidate();
  if (!calls.lists++) return {KYTESTORE_UNAVAILABLE, 0};
  auto add = [&](std::string_view name, uint64_t id) {
    auto& row = rows[(*count)++];
    row.id = {1, id};
    row.name.size = static_cast<uint16_t>(name.size());
    std::memcpy(row.name.data, name.data(), name.size());
    row.name.data[name.size()] = 0;
  };
  add("neofs.shard.0.segment.10.1.data", kId - 2);
  add("neofs.shard.0.segment.10.2", kId - 1);
  add("neofs.shard.0.segment.11.1", kId);
  return {};
}

extern "C" Result __wrap_kytestore_blob_unlink(kytestore_blob_client_t*, kytestore_blob_id_t id,
                                               kytestore_blob_string_view_t name) {
  CHECK(id.high == 1 && id.low == kId - 2 &&
        std::string_view(name.data, name.size) == "neofs.shard.0.segment.10.1.data");
  if (!calls.unlinks++) return {KYTESTORE_UNAVAILABLE, 0};
  return {};
}

extern "C" Result __wrap_kytestore_blob_create(kytestore_blob_client_t*, kytestore_blob_create_options_t options,
                                               kytestore_blob_id_t* id) {
  CHECK(options.namespace_id == 1 && options.replica_count == 3);
  auto name = std::string_view(options.blob_name.data, options.blob_name.size);
  CHECK(name == "neofs.shard.0.segment.11.1" || name == "neofs.shard.0.segment.11.1.data");
  *id = {1, kId};
  return {};
}
extern "C" Result __wrap_kytestore_blob_stat(kytestore_blob_client_t*, kytestore_blob_id_t id,
                                             kytestore_blob_stat_t* out) {
  CHECK(id.low == kId);
  auto result = Take(calls.stats);
  if (!result.code) *out = calls.published;
  return result;
}
extern "C" Result __wrap_kytestore_blob_open(kytestore_blob_client_t*, kytestore_blob_id_t id, uint32_t mode,
                                             kytestore_blob_handle_t** handle) {
  CHECK(id.low == kId && mode == KYTESTORE_BLOB_APPEND);
  *handle = reinterpret_cast<kytestore_blob_handle_t*>(&calls);
  ++calls.opened;
  return {};
}
extern "C" void __wrap_kytestore_blob_handle_release(kytestore_blob_handle_t* handle) {
  if (handle) ++calls.destroyed;
}
extern "C" Result __wrap_kytestore_blob_close(kytestore_blob_handle_t*) {
  ++calls.closed;
  return {};
}
static Result Complete(kytestore_blob_completion_t done, Result result) {
  CHECK(done.done && !calls.pending.done);
  if (calls.defer) {
    calls.pending = done;
    calls.reply = result;
  } else {
    done.done(done.context, result);
  }
  return {};
}
static void Deliver() {
  auto done = std::exchange(calls.pending, {});
  CHECK(done.done);
  done.done(done.context, calls.reply);
}
extern "C" Result __wrap_kytestore_blob_close_async(kytestore_blob_handle_t*, kytestore_blob_completion_t done) {
  ++calls.async_closes;
  if (calls.reject_publication.code) return calls.reject_publication;
  return Complete(done, calls.publication);
}
extern "C" Result __wrap_kytestore_blob_sync_meta_async(kytestore_blob_handle_t*, uint64_t* end,
                                                        kytestore_blob_completion_t done) {
  ++calls.async_syncs;
  if (calls.reject_publication.code) return calls.reject_publication;
  *end = calls.eof + calls.wrong_end;
  return Complete(done, calls.publication);
}
extern "C" Result __wrap_kytestore_blob_append_with_timeout(kytestore_blob_handle_t*, const void*, size_t bytes,
                                                            kytestore_blob_append_result_t* receipt, uint32_t,
                                                            kytestore_blob_completion_t done) {
  CHECK(!done.done);
  auto s = Take(calls.append);
  if (!s.code) {
    *receipt = {calls.eof + calls.wrong_offset, bytes};
    calls.eof += bytes;
  }
  return s;
}
extern "C" Result __wrap_kytestore_blob_sync_meta(kytestore_blob_handle_t*, uint64_t* end) {
  *end = calls.eof + calls.wrong_end;
  return {};
}

static void DataPublication() {
  kytestore::Sdk sdk;
  CHECK(sdk.Initialize({"127.0.0.1:1"}).ok());
  ShardLeases leases(sdk, 1, 15000);
  for (bool has_suffix : {false, true}) {
    calls = {};
    calls.acquire = calls.release = {{}};
    calls.append = {{KYTESTORE_UNAVAILABLE, 0}, {}};
    calls.defer = true;
    {
      BlobBackend backend(sdk, leases, {});
      OK(backend.Acquire(7));
      std::unique_ptr<Segment> segment;
      OK(backend.CreateData(segment));
      OK(segment->StartWrite("bytes", false));
      // A fresh placement can retry once. The submitted physical extent is still private.
      CHECK(segment->Size() == 5 && calls.pending.done && calls.async_syncs == 1 && calls.append.empty());
      std::string bytes;
      CHECK(segment->ReadOnce(0, 1, bytes).code == KYTESTORE_BUSY);
      CHECK(segment->StartWrite("overlap", false).code == KYTESTORE_BUSY);
      std::thread worker(Deliver);
      OK(segment->FinishWrite());
      worker.join();
      CHECK(segment->Size() == 5 && calls.opened == 1);
      calls.defer = false;
      if (has_suffix) calls.append.push_back({});
      OK(segment->StartWrite(has_suffix ? "tail" : "", true));
      OK(segment->FinishWrite());
      CHECK(segment->Size() == (has_suffix ? 9 : 5));
      CHECK(segment->Append("late").code == KYTESTORE_CLOSED);
      CHECK(calls.async_syncs == 1 && calls.async_closes == 1 && calls.append.empty());
    }
    CHECK(!calls.closed && calls.destroyed == 1);
  }
}

static void FailedDataPublication() {
  kytestore::Sdk sdk;
  CHECK(sdk.Initialize({"127.0.0.1:1"}).ok());
  ShardLeases leases(sdk, 1, 15000);
  enum class Fault { Admission, Unconfirmed, Offset, Rejected, Lost, End };
  for (bool terminal : {false, true}) {
    for (auto fault : {Fault::Admission, Fault::Unconfirmed, Fault::Offset, Fault::Rejected, Fault::Lost, Fault::End}) {
      if (terminal && fault == Fault::End) continue;
      calls = {};
      calls.acquire = calls.release = {{}};
      if (fault == Fault::Admission)
        calls.append.push_back({KYTESTORE_BUSY, 0});
      else
        calls.append.push_back(fault == Fault::Unconfirmed ? kAmbiguous : Result{});
      if (fault == Fault::Rejected) calls.reject_publication = {KYTESTORE_OUT_OF_MEMORY, 0};
      if (fault == Fault::Lost) calls.publication = kAmbiguous;
      calls.wrong_offset = fault == Fault::Offset;
      calls.wrong_end = fault == Fault::End;
      BlobBackend backend(sdk, leases, {});
      OK(backend.Acquire(7));
      std::unique_ptr<Segment> segment;
      OK(backend.CreateData(segment));
      auto s = segment->StartWrite("bytes", terminal);
      if (fault == Fault::Lost || fault == Fault::End) {
        OK(s);
        s = segment->FinishWrite();
      }
      if (fault == Fault::Lost || fault == Fault::Unconfirmed)
        CHECK(s.code == kAmbiguous.code && s.cause_code == kAmbiguous.cause_code);
      else if (fault == Fault::Rejected)
        CHECK(s.code == KYTESTORE_OUT_OF_MEMORY);
      else if (fault == Fault::Admission)
        CHECK(s.code == KYTESTORE_BUSY);
      else
        CHECK(s.code == KYTESTORE_OFFSET_MISMATCH);
      const bool appended = fault == Fault::Lost || fault == Fault::Rejected || fault == Fault::End;
      CHECK(calls.async_syncs == (appended && !terminal) && calls.async_closes == (appended && terminal));
      CHECK(segment->Size() == (appended ? 5 : 0) && calls.append.empty() && !calls.pending.done);
    }
  }
}

// Hold a real batch in flight while retiring one grant. Neither a success
// for the old incarnation nor a mismatch in another row may revive it.
static kytestore::BlobSdkEvent sent, deliver;
static std::atomic<unsigned> batches{0};
static std::atomic<bool> fail_batch{false};
extern "C" Result __wrap_kytestore_blob_batch_renew_leases(kytestore_blob_client_t*, uint16_t ns,
                                                           const kytestore_lease_renewal_t* rows, size_t count,
                                                           uint32_t ttl_ms, uint32_t timeout,
                                                           kytestore_lease_renewal_result_t* results) {
  CHECK(ns == 1 && ttl_ms == 3000 && timeout && timeout <= 1000 && count > 0 && count <= 256);
  const auto call = ++batches;
  if (fail_batch) return {KYTESTORE_IO_TIMEOUT, KYTESTORE_OK};
  if (call == 1) {
    CHECK(count == 256);
    sent.Signal();
    CHECK(deliver.WaitFor(std::chrono::seconds(5)).ok());
  }
  for (size_t i = 0; i < count; ++i) {
    results[i] = {};
    results[i].state.owner = rows[i].owner;
    results[i].state.fence = rows[i].fence;
    if (rows[i].fence == 12) results[i].code = KYTESTORE_CONFLICT;
    if (rows[i].fence == 13) ++results[i].state.fence;
    if (rows[i].fence == 14) ++results[i].state.owner;
  }
  return {};
}
static void MultiShardRenewal() {
  kytestore::Sdk sdk;
  CHECK(sdk.Initialize({"127.0.0.1:1"}).ok());
  {
    kytestore::Sdk closed;
    ShardLeases unavailable(closed, 1, 3000);
    CHECK(!unavailable.Watch(1, "1", {7, 11, 0, {}}, ShardLeases::Now() + 3000));
  }
  ShardLeases leases(sdk, 1, 3000);
  const auto limit = ShardLeases::Now() + 3000;
  std::vector<ShardLeases::Token> active;
  for (unsigned i = 0; i < 257; ++i) active.push_back(leases.Watch(i, std::to_string(i), {7, i + 11, 0, {}}, limit));
  CHECK(sent.WaitFor(std::chrono::seconds(3)).ok());
  active.front()->expires = 0;
  // Let a different row expire after the RPC was sent, before its
  // successful response arrives. Neighbors in this batch must still renew.
  active[5]->expires = ShardLeases::Now();
  auto replacement = leases.Watch(0, "0", {8, 999, 0, {}}, limit);
  deliver.Signal();
  while (active.back()->expires.load() == limit && ShardLeases::Now() < limit) std::this_thread::yield();
  CHECK(batches >= 2 && active.back()->expires > limit);
  for (unsigned i = 0; i < 4; ++i) CHECK(!active[i]->Live());
  CHECK(active[5]->expires == 0 && active[6]->expires > limit);
  CHECK(active[4]->Live() && replacement->Live() && replacement->state.fence == 999);
  CHECK(!leases.Failure());
  fail_batch = true;
  const auto until = ShardLeases::Now() + 3000;
  while (!leases.Failure() && ShardLeases::Now() < until) std::this_thread::sleep_for(std::chrono::milliseconds(5));
  CHECK(leases.Failure() == KYTESTORE_IO_TIMEOUT);
  CHECK(!leases.Watch(3, "3", {7, 22, 0, {}}, until));
  fail_batch = false;
}
static void LeaseAcquisition() {
  kytestore::Sdk sdk;
  CHECK(sdk.Initialize({"127.0.0.1:1"}).ok());
  ShardLeases leases(sdk, 1, 15000);
  for (auto reject : {Result{KYTESTORE_BUSY, 0}, Result{KYTESTORE_CONFLICT, 0}, kAmbiguous}) {
    calls = {};
    calls.acquire = {reject};
    BlobBackend backend(sdk, leases, {});
    auto s = backend.Acquire(7);
    CHECK(s.code == reject.code && s.cause_code == reject.cause_code && !backend.Live());
    CHECK(calls.acquire.empty());
    // A spurious release from the destructor also fails the empty script.
  }
  calls = {};
  calls.acquire = {kAborted, kAborted, {}};
  calls.release = {kAborted, {}};
  {
    BlobBackend backend(sdk, leases, {});
    OK(backend.Acquire(7));
    CHECK(calls.acquire.empty() && backend.Live());
  }
  CHECK(calls.release.empty());
}

static void PublishedHead() {
  kytestore::Sdk sdk;
  CHECK(sdk.Initialize({"127.0.0.1:1"}).ok());
  ShardLeases leases(sdk, 1, 15000);
  calls = {};
  calls.acquire = {{}};
  calls.release = {{}};
  calls.stats = {{KYTESTORE_UNAVAILABLE, 0}, {}, {}, {}, {}};
  Config config;
  BlobBackend backend(sdk, leases, config);
  OK(backend.Acquire(7));
  std::unique_ptr<Segment> prior;
  CHECK(backend.Previous(prior).code == KYTESTORE_UNAVAILABLE && !prior);
  calls.published.used_size_bytes = 816;
  calls.published.replica_count = 3;
  CHECK(backend.Previous(prior).code == KYTESTORE_CONFLICT && !prior);
  calls.published.capacity_bytes = config.capacity;
  calls.published.replica_count = 1;
  CHECK(backend.Previous(prior).code == KYTESTORE_CONFLICT && !prior);
  calls.published.replica_count = 3;
  calls.published.first_valid_offset = 1;
  CHECK(backend.Previous(prior).code == KYTESTORE_CONFLICT && !prior);
  calls.published.first_valid_offset = 0;
  OK(backend.Previous(prior));
  CHECK(prior && prior->Size() == 816 && calls.stats.empty());
  CHECK(!calls.opened && !calls.publishes);
}

// Replay a confirmed publication with a retained old Meta Blob. Cleanup
// failures must keep the head authoritative and the stale name retryable.
static void SweepRetry() {
  kytestore::Sdk sdk;
  CHECK(sdk.Initialize({"127.0.0.1:1"}).ok());
  ShardLeases leases(sdk, 1, 15000);
  calls = {};
  calls.acquire = {{}};
  calls.release = {{}};
  calls.head_status = {};
  gc::Activity activity;
  BlobBackend backend(sdk, leases, {});
  backend.ObserveGC(activity);
  OK(backend.Acquire(7));
  std::unique_ptr<Segment> head;
  OK(backend.Create(head));
  for (unsigned i = 1; i <= 3; ++i) {
    OK(backend.Publish(*head, {{1, kId - 1}}));
    const auto stats = backend.Sweeps();
    CHECK(backend.HeadConfirmed() && calls.lists == i && calls.unlinks == i - 1);
    CHECK(stats.errors == (i == 1 ? 1 : 2) && stats.unlinks == (i == 3 ? 1 : 0));
    CHECK(activity.sweep_calls == i && !activity.sweep_active && activity.sweep_lists == i);
    CHECK(activity.sweep_entries == 3 * (i - 1) && activity.sweep_unlinks == stats.unlinks);
    CHECK(activity.sweep_errors == stats.errors);
  }
}

static void LoseGrantDuringCheckpoint() {
  kytestore::Sdk sdk;
  CHECK(sdk.Initialize({"127.0.0.1:1"}).ok());
  ShardLeases leases(sdk, 1, 15000);
  for (bool during_list : {false, true}) {
    calls = {};
    calls.acquire = calls.release = {{}};
    calls.head_status = {};
    gc::Activity activity;
    BlobBackend backend(sdk, leases, {});
    backend.ObserveGC(activity);
    OK(backend.Acquire(7));
    std::unique_ptr<Segment> head;
    OK(backend.Create(head));
    if (during_list) {
      calls.lose_on_list = &backend;
      calls.lists = 1;  // Return the page with a real retired candidate.
    } else {
      calls.lose_on_publish = &backend;
    }
    CHECK(backend.Publish(*head, {}).code == KYTESTORE_OUTCOME_UNKNOWN);
    CHECK(!backend.Live() && !backend.HeadConfirmed());
    CHECK(calls.lists == (during_list ? 2 : 0) && !calls.unlinks);
    CHECK(!activity.sweep_active && activity.sweep_calls == during_list);
    CHECK(!activity.sweep_unlinks && activity.sweep_lists == during_list);
    CHECK(backend.Publish(*head, {}).code == KYTESTORE_UNAVAILABLE);
    CHECK(calls.publishes == 1 && !calls.unlinks);
    std::unique_ptr<Segment> candidate;
    CHECK(backend.Create(candidate).code == KYTESTORE_UNAVAILABLE && !candidate);
    CHECK(backend.CreateData(candidate).code == KYTESTORE_UNAVAILABLE && !candidate);
    CHECK(backend.RecoverData(head->Id(), candidate).code == KYTESTORE_UNAVAILABLE && !candidate);
  }
}

static void FailedWriter() {
  kytestore::Sdk sdk;
  CHECK(sdk.Initialize({"127.0.0.1:1"}).ok());
  ShardLeases leases(sdk, 1, 15000);
  for (auto error :
       {kAmbiguous, Result{KYTESTORE_CLOSED, 0}, Result{KYTESTORE_CONFLICT, 0}, Result{KYTESTORE_UNAVAILABLE, 0}}) {
    calls = {};
    calls.acquire = {{}};
    calls.release = {{}};
    calls.append = {{KYTESTORE_UNAVAILABLE, 0}, {}, error};
    {
      BlobBackend backend(sdk, leases, {});
      OK(backend.Acquire(7));
      std::unique_ptr<Segment> segment;
      OK(backend.Create(segment));
      OK(segment->Append("checkpoint"));
      OK(segment->Sync());
      CHECK(segment->Size() == 10 && calls.append.size() == 1);
      auto s = segment->Append("mutation");
      CHECK(s.code == error.code && s.cause_code == error.cause_code);
      CHECK(segment->Size() == 10 && calls.append.empty() && calls.opened == 1);
    }
    CHECK(calls.closed == 1 && calls.destroyed == 1 && calls.release.empty());
  }
}

static void BadReceipts() {
  kytestore::Sdk sdk;
  CHECK(sdk.Initialize({"127.0.0.1:1"}).ok());
  ShardLeases leases(sdk, 1, 15000);
  for (unsigned fault = 0; fault < 4; ++fault) {
    calls = {};
    calls.acquire = {{}};
    calls.release = {{}};
    calls.append = {fault == 0 ? kAmbiguous : Result{}};
    calls.wrong_offset = fault == 1;
    calls.wrong_end = fault == 2;
    BlobBackend backend(sdk, leases, {});
    OK(backend.Acquire(7));
    std::unique_ptr<Segment> segment;
    OK(backend.Create(segment));
    auto s = segment->Append("new");
    CHECK(calls.append.empty());
    if (fault < 2) {
      CHECK(s.code == (fault ? KYTESTORE_OFFSET_MISMATCH : KYTESTORE_OUTCOME_UNKNOWN));
      CHECK(segment->Size() == 0);
    } else {
      OK(s);
      if (fault == 2) {
        CHECK(segment->Sync().code == KYTESTORE_OFFSET_MISMATCH);
      } else {
        OK(segment->Sync());
        CHECK(backend.Publish(*segment, {}).code == KYTESTORE_OUTCOME_UNKNOWN);
        CHECK(!backend.HeadConfirmed() && calls.publishes == 1 && !calls.lists && !calls.unlinks);
      }
    }
  }
}
}  // namespace neofs::test

int main() {
  neofs::test::MultiShardRenewal();
  neofs::test::LeaseAcquisition();
  neofs::test::PublishedHead();
  neofs::test::SweepRetry();
  neofs::test::LoseGrantDuringCheckpoint();
  neofs::test::FailedWriter();
  neofs::test::BadReceipts();
  neofs::test::DataPublication();
  neofs::test::FailedDataPublication();
}
