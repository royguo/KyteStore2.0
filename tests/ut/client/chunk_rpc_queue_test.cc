#include "client/chunk_rpc_queue.h"

#include <cassert>
#include <vector>

namespace kytestore::tests::chunk_rpc_queue {
struct Request {
  uint64_t id;                                  // Scheduling Chunk.
  uint64_t offset;                              // Beginning of the physical range.
  size_t length = 4;                            // Consecutive bytes requested.
  unsigned deadline = 10;                       // Absolute simulated time.
  unsigned uid = 1;                             // Incarnation required by the request.
  client::ChunkRpcQueue<Request>::Link link{};  // Owned by the disk while pending.
};
int Entry(int, char**) {
  client::ChunkRpcQueue<Request> queue;
  std::array<Request*, 8> out{};
  size_t expired = 0;
  auto take = [&](unsigned now = 0) {
    return queue.Take(
        now, out, [](const Request& a, const Request& b, size_t) { return a.uid == b.uid; },
        [&](Request&) { ++expired; });
  };
  // Read offsets arrive out of order. One contiguous turn goes to A, then B and C precede A's overlap.
  Request a{1, 4}, before{1, 0}, after{1, 8}, overlap{1, 6}, b{2, 0}, c{3, 0};
  for (auto* r : {&a, &before, &after, &overlap, &b, &c}) queue.Push(*r, false);
  assert(take() == 2 && out[0] == &before && out[1] == &a);
  assert(take() == 1 && out[0] == &b);
  assert(take() == 1 && out[0] == &c);
  assert(take() == 1 && out[0] == &after);
  assert(take() == 1 && out[0] == &overlap);
  Request write{1, 0}, next{1, 4}, read{1, 128}, peer{2, 0}, stale{3, 0, 4, 2};
  queue.Push(write, true);
  assert(take() == 1 && out[0] == &write);
  queue.Push(next, true);
  queue.Push(peer, true);
  queue.Push(stale, false);
  queue.Push(read, false);
  assert(take(2) == 1 && out[0] == &peer);
  assert(take(2) == 1 && out[0] == &read && expired == 1);
  assert(!take());
  queue.FinishWrite(1);
  assert(take() == 1 && out[0] == &next);
  queue.FinishWrite(1);
  queue.FinishWrite(2);
  // Cancellation, address reuse, UID changes and a mutation barrier preserve independent lifetimes.
  Request old{1, 0}, fresh{1, 4, 4, 10, 2};
  queue.Push(old, false);
  queue.Push(fresh, false);
  assert(take() == 1 && out[0] == &old);
  queue.Cancel(fresh);
  queue.Push(old, false);
  queue.Push(write, true);
  queue.Push(fresh, false);
  assert(take() == 1);
  queue.Drain([&](Request&) { ++expired; });
  assert(!queue.Size() && !take());
  // A hot Chunk can requeue thousands of nonmergeable reads while sparse peers get exactly one turn each.
  std::vector<Request> flood(1024, Request{1, 0});
  for (auto& r : flood) queue.Push(r, false);
  queue.Push(b, false);
  queue.Push(c, false);
  assert(take() == 1 && out[0]->id == 1);
  assert(take() == 1 && out[0] == &b);
  assert(take() == 1 && out[0] == &c);
  while (queue.Size()) assert(take() == 1);
  // A writer at the head keeps its turn. Skip expired items and keep mismatched resources in place.
  Request busy{5, 0}, blocked{5, 1}, x{6, 0}, other{7, 0}, y{8, 0}, again{6, 9};
  queue.Push(busy, true);
  for (auto* r : {&blocked, &x, &other, &y, &stale, &again}) queue.Push(*r, false);
  assert(queue.GatherReads(2U, out, [](auto& r) { return r.id != 7; }) == 2);
  assert(out[0] == &x && out[1] == &y && queue.Size() == 5);
  assert(take(2) == 1 && out[0] == &busy);
  queue.FinishWrite(5);
  assert(take(2) == 1 && out[0] == &other);
  assert(take(2) == 1 && out[0] == &again);
  assert(take(2) == 1 && out[0] == &blocked && !queue.Size());
  return 0;
}
}  // namespace kytestore::tests::chunk_rpc_queue
