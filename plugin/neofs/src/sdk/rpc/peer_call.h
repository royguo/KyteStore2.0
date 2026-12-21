#pragma once

#include "kytestore/cpp/peer.h"
#include "kytestore/cpp/runtime.h"

namespace neofs::sdk::internal {
// Keep ordinary synchronous callers on the direct path. On a shared worker,
// even a synchronous lookup or retry must let sibling coroutines make progress.
inline kytestore::Status PeerCall(const kytestore::BlobSdkRuntime& runtime, const kytestore::PeerConnection& peer,
                                  uint64_t owner, std::string_view wire, kytestore::PeerResponse& out) {
  if (runtime.CurrentWorker() == kytestore::BlobSdkRuntime::kAnyWorker) return peer.Call(owner, wire, out);
  struct Call final : kytestore::PeerCompletion {
    kytestore::BlobSdkEvent ready;     // Includes an inline completion before CallAsync returns.
    kytestore::Status status;          // Transport result, consumed by the submitting coroutine.
    kytestore::PeerResponse response;  // Transfer the response buffer without copying its payload.
    void Done(kytestore::Status s, kytestore::PeerResponse bytes) noexcept override {
      status = std::move(s);
      response = std::move(bytes);
      auto signal = ready;
      signal.Signal();
    }
  } call;
  auto status = peer.CallAsync(owner, wire, call);
  if (!status.ok()) return status;
  call.ready.Wait();
  out = std::move(call.response);
  return std::move(call.status);
}
}  // namespace neofs::sdk::internal
