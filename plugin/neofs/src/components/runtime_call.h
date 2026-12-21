#pragma once
#include "kytestore/cpp/runtime.h"

namespace neofs::components {
// Bridge the blocking application boundary exactly once. An internal caller
// already on this runtime keeps its worker and stack, including on retries.
template <class F>
kytestore::Status RuntimeCall(const kytestore::BlobSdkRuntime& runtime, F&& operation) {
  if (runtime.CurrentWorker() != kytestore::BlobSdkRuntime::kAnyWorker) return operation();
  kytestore::BlobSdkEvent done;
  kytestore::Status result;
  auto accepted = runtime.Post([&, done](auto code) noexcept {
    try {
      result = code ? kytestore::Status{code, {}} : operation();
    } catch (const std::bad_alloc&) {
      result.code = KYTESTORE_OUT_OF_MEMORY;
    } catch (...) {
      result.code = KYTESTORE_INTERNAL;
    }
    done.Signal();
  });
  if (!accepted.ok()) return accepted;
  done.Wait();
  return result;
}
}  // namespace neofs::components
