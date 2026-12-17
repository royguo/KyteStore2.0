// Link-time C ABI stubs drive the real BlobBackend without opening a cluster.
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
  std::deque<Result> acquire;             // Ordered MS responses while registering the owner.
  std::deque<Result> release;             // Ordered MS responses while relinquishing the same grant.
  std::deque<Result> stats;               // Stat responses when reopening a prior head.
  kytestore_blob_stat_t published{};      // Visible metadata of that head after successful Stat.
  std::deque<Result> append;              // Scripted CS results for a single writer.
  Result reject_publication{};            // Admission failure while chaining the next operation.
  Result publication{};                   // Final status for async SyncBlobMeta or Close.
  unsigned async_syncs = 0;               // Requests to publish and continue writing.
  unsigned async_closes = 0;              // Terminal publication requests.
  bool defer = false;                     // Return to the sequencer before delivering the scripted callback.
  kytestore_blob_completion_t pending{};  // Outstanding callback borrowed from BlobWrite.
  Result reply{};                         // Result for the outstanding callback.
  unsigned publishes = 0;                 // Unconfirmed head changes must never be repeated here.
  unsigned opened = 0;                    // A fresh placement retry must reuse the original handle.
  unsigned closed = 0;                    // The old writer must be closed on retirement.
  unsigned destroyed = 0;                 // Each opened handle releases its SDK resources.
  uint64_t eof = 0;                       // End of accepted bytes in the simulated Blob.
  bool wrong_offset = false;              // Inject a bad append acknowledgement.
  bool wrong_end = false;                 // Inject a mismatched Sync watermark.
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
  return kAmbiguous;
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
  for (bool has_suffix : {false, true}) {
    calls = {};
    calls.acquire = calls.release = {{}};
    calls.append = {{KYTESTORE_UNAVAILABLE, 0}, {}};
    calls.defer = true;
    {
      BlobBackend backend(sdk, {});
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
      BlobBackend backend(sdk, {});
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

static void LeaseAcquisition() {
  kytestore::Sdk sdk;
  for (auto reject : {Result{KYTESTORE_BUSY, 0}, Result{KYTESTORE_CONFLICT, 0}, kAmbiguous}) {
    calls = {};
    calls.acquire = {reject};
    BlobBackend backend(sdk, {});
    auto s = backend.Acquire(7);
    CHECK(s.code == reject.code && s.cause_code == reject.cause_code && !backend.Live());
    CHECK(calls.acquire.empty());
    // A spurious release from the destructor also fails the empty script.
  }
  calls = {};
  calls.acquire = {kAborted, kAborted, {}};
  calls.release = {kAborted, {}};
  {
    BlobBackend backend(sdk, {});
    OK(backend.Acquire(7));
    CHECK(calls.acquire.empty() && backend.Live());
  }
  CHECK(calls.release.empty());
}

static void PublishedHead() {
  kytestore::Sdk sdk;
  calls = {};
  calls.acquire = {{}};
  calls.release = {{}};
  calls.stats = {{KYTESTORE_UNAVAILABLE, 0}, {}, {}, {}, {}};
  Config config;
  BlobBackend backend(sdk, config);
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

static void FailedWriter() {
  kytestore::Sdk sdk;
  for (auto error :
       {kAmbiguous, Result{KYTESTORE_CLOSED, 0}, Result{KYTESTORE_CONFLICT, 0}, Result{KYTESTORE_UNAVAILABLE, 0}}) {
    calls = {};
    calls.acquire = {{}};
    calls.release = {{}};
    calls.append = {{KYTESTORE_UNAVAILABLE, 0}, {}, error};
    {
      BlobBackend backend(sdk, {});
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
  for (unsigned fault = 0; fault < 4; ++fault) {
    calls = {};
    calls.acquire = {{}};
    calls.release = {{}};
    calls.append = {fault == 0 ? kAmbiguous : Result{}};
    calls.wrong_offset = fault == 1;
    calls.wrong_end = fault == 2;
    BlobBackend backend(sdk, {});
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
        CHECK(!backend.HeadConfirmed() && calls.publishes == 1);
      }
    }
  }
}
}  // namespace neofs::test

int main() {
  neofs::test::LeaseAcquisition();
  neofs::test::PublishedHead();
  neofs::test::FailedWriter();
  neofs::test::BadReceipts();
  neofs::test::DataPublication();
  neofs::test::FailedDataPublication();
}
