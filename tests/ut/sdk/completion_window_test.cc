#include "sdk/core/scheduling/completion_window.h"

#include <cassert>
#include <cstdint>

namespace kytestore::tests::completion_window {
using namespace kytestore::scheduling;
using Outputs = OutputRanges<4>;

static void Exercise(CompletionOrder order) {
  char bytes[64];
  Outputs a, b, c, overlap, barrier;
  a.Add(bytes + 24, 8);
  a.Add(bytes, 8);
  a.Sort();
  b.Add(bytes + 8, 16);
  c.Add(bytes + 32, 32);
  overlap.Add(bytes + 4, 12);
  barrier.Exclusive();
  CompletionWindow<Outputs, 2> window(4, order);
  assert(window.Limit() == 2 && window.Available(a));
  auto first = window.Start(a);
  assert(!window.Available(overlap) && window.Available(b) && !window.Available(barrier));
  auto second = window.Start(b);
  assert(!window.Available(c));
  auto t2 = window.Ready(second);
  auto t1 = window.Ready(first);
  const bool fifo = order == CompletionOrder::Submission;
  assert(window.Turn(t1) == fifo && window.Turn(t2) != fifo);
  window.Release(fifo ? a : b);
  assert(!window.Available(overlap) && window.Available(c));
  auto t3 = window.Ready(window.Start(c));
  assert(!window.Turn(t3) && window.Turn(fifo ? t2 : t1));
  window.Release(fifo ? b : a);
  assert(window.Turn(t3) && window.Available(overlap));
  window.Release(c);
  assert(window.Size() == 0 && window.Available(barrier));
  auto t4 = window.Ready(window.Start(barrier));
  assert(window.Turn(t4) && !window.Available(a));
  window.Release(barrier);
}
int Entry(int, char**) {
  Exercise(CompletionOrder::Ready);
  Exercise(CompletionOrder::Submission);
  OutputRanges<1> single;
  char x, y;
  single.Add(&x, 0);
  single.Add(&x, 1);
  assert(!single.ExclusiveAccess());
  single.Add(&y, 1);
  assert(single.ExclusiveAccess());
  return 0;
}
}  // namespace kytestore::tests::completion_window
