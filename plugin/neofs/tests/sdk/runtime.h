#pragma once
#include "../check.h"
#include "kytestore/cpp/sdk.h"

namespace neofs::test {
// Use a single real Photon worker even for mocked path resolution. A blocking
// condition in any read lane would prevent every other lane from making progress.
inline kytestore::BlobSdkRuntime OneWorker() {
  kytestore::Sdk sdk;
  kytestore::SdkOptions options{"127.0.0.1:1"};
  options.cpu_budget = 1;
  options.max_memory_bytes = 128ull << 20;
  kytestore::BlobSdkRuntime runtime;
  CHECK(sdk.Initialize(options).ok() && sdk.GetRuntime(runtime).ok());
  return runtime;
}

}  // namespace neofs::test
