#pragma once

#include "kytestore/cpp/peer.h"
#include "kytestore/cpp/runtime.h"

namespace neofs::components {
// Submit to the peer reactor from either environment. Native callers wait
// on the event while a runtime caller suspends only its current coroutine.
inline kytestore::Status PeerCall(const kytestore::PeerConnection& peer, uint64_t owner, std::string_view wire,
                                  kytestore::PeerResponse& out) {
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
inline kytestore::Status PeerCall(const kytestore::PeerConnection& peer, uint64_t owner, std::string_view wire,
                                  std::string& out) {
  kytestore::PeerResponse response;
  auto status = PeerCall(peer, owner, wire, response);
  if (status.ok()) out = response.View();
  return status;
}
}  // namespace neofs::components
