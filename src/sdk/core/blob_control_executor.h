#pragma once
#ifdef KYTE_BLOB_DATA_CLIENT
#include "client/native_control.h"
#endif
#include "blob_deadline.h"

namespace kytestore::blob {
// A synchronous control transport may block on DNS, polling or backoff. Run
// them on the reserved worker when available. Inline mode must not recursively offload.
class BlobControlExecutor {
 public:
  static bool Offload() {
#ifdef KYTE_BLOB_DATA_CLIENT
    const auto* task = kytestore_io_current();
    return task && !task->inline_control;
#else
    return false;
#endif
  }
  template <class Fn>
  static auto Call(Fn fn) -> decltype(fn()) {
#ifdef KYTE_BLOB_DATA_CLIENT
    if (Offload()) {
      const auto deadline = BlobDeadline::Current();
      return client::NativeControl::Call([&] {
        BlobDeadline scope(deadline);
        return fn();
      });
    }
#endif
    return fn();
  }
};
}  // namespace kytestore::blob
