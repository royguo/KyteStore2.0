#include "sdk/rpc/read_rpc.h"

#include <algorithm>
#include <memory>
#include <mutex>

#include "kytestore/cpp/runtime.h"

namespace neofs::sdk::internal {
Status ReadWindow::Run(std::span<const Plan::Part> parts, const Build& build, const Apply& apply) {
  if (parts.empty()) return {};
  auto available = spare_.load();
  size_t extra;
  do {
    extra = std::min(available, parts.size() - 1);
  } while (!spare_.compare_exchange_weak(available, available - extra));
  struct Credits {
    std::atomic<size_t>& spare;  // Returned even if constructing a request fails.
    size_t extra;                // Borrowed lanes in addition to the caller.
    ~Credits() { spare.fetch_add(extra); }
  } credits{spare_, extra};

  struct Slot {
    ReadRpc rpc;       // Remains at this address until every admitted call has drained.
    size_t index = 0;  // Original plan order, independent of completion order.
  };
  const auto width = extra + 1;
  auto slots = std::make_unique<Slot[]>(width);
  std::vector<Slot*> completed;
  completed.reserve(width);
  std::mutex mutex;
  kytestore::BlobSdkCondition wake;
  size_t issued = 0, outstanding = 0, first = parts.size();
  Status result;
  auto submit = [&](Slot& slot) {
    slot.index = issued++;
    auto& rpc = slot.rpc;
    const auto& part = parts[slot.index];
    rpc.shard = part.key;
    rpc.request = build(part);
    rpc.ready = [&, ptr = &slot] {
      std::lock_guard lock(mutex);
      completed.push_back(ptr);
      wake.notify_all();
    };
    auto status = transport_->Start(rpc);
    ++outstanding;
    if (!status.ok()) rpc.Done(std::move(status), {});
  };
  auto take = [&] {
    std::unique_lock lock(mutex);
    wake.wait(lock, [&] { return !completed.empty(); });
    auto* slot = completed.back();
    completed.pop_back();
    --outstanding;
    return slot;
  };
  try {
    for (size_t i = 0; i < width; ++i) submit(slots[i]);
    // On a fully mapped window Start completed inline. Finishing one
    // slot at a time here would serialize the actual Blob reads. Reuse
    // idle SDK workers within the credits already acquired. Keep Apply
    // and error selection on the caller in the original plan order.
    if (width > 1 && width == parts.size() &&
        std::all_of(slots.get(), slots.get() + width, [](const Slot& slot) { return slot.rpc.ticket.hit; })) {
      while (outstanding) take();
      std::vector<Reply> replies(width);
      helpers_.Run(width, width, [&](size_t i) {
        auto& rpc = slots[i].rpc;
        rpc.status = transport_->Finish(rpc, replies[i]);
      });
      for (size_t i = 0; i < width; ++i) {
        auto& rpc = slots[i].rpc;
        auto status = apply(parts[i], rpc.request, std::move(rpc.status), replies[i]);
        if (result.ok()) result = std::move(status);
      }
      return result;
    }
    while (outstanding) {
      auto& slot = *take();
      auto& rpc = slot.rpc;
      Reply reply;
      auto status = transport_->Finish(rpc, reply);
      rpc.response = {};
      status = apply(parts[slot.index], rpc.request, std::move(status), reply);
      if (!status.ok() && slot.index < first) {
        first = slot.index;
        result = std::move(status);
      }
      if (issued < parts.size()) submit(slot);
    }
  } catch (...) {
    // Never destroy a borrowed send buffer or completion during unwinding.
    while (outstanding) take();
    throw;
  }
  return result;
}
}  // namespace neofs::sdk::internal
