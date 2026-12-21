#include <cassert>
#include <string>

#include "client/rpc/dispatcher_selection.h"
#include "client/rpc/pipeline.h"

namespace kytestore::tests::rpc_dispatch {
int Entry(int, char**) {
  using namespace kytestore::rpc;
  // All 768 requests arrive while the first socket is binding. A shared cold bind must
  // never concentrate more work than one dispatcher can admit when another slot is free.
  using Load = DispatcherLoad;
  std::array<Load, 4> pool{};
  const auto pick = [&] { return SelectDispatcher(pool.size(), 2, 256, [&](auto i) { return pool[i]; }); };
  assert(pick() == 2);
  for (size_t i = 0; i < 768; ++i) {
    auto& d = pool[pick()];
    d.state = Load::Connecting;
    assert(++d.requests <= 256);
  }
  assert(pool[0].requests == 256 && pool[1].requests == 256 && pool[2].requests == 256 && !pool[3].requests);
  assert(pick() == 3);
  pool[0] = {Load::Ready, 1, 2};
  assert(pick() == 0);
  pool[0].requests = 2;
  assert(pick() == 0);  // Others are already connecting.
  pool[0].requests = 256;
  pool[1].requests = 12;
  assert(pick() == 1);
  pool[3] = {Load::Ready, 3, 4};
  assert(pick() == 3);
  pool[1] = pool[2] = {Load::Ready, 4, 4};
  pool[3] = {};
  assert(pick() == 3);  // Expand only once every warm dispatcher is busy.
  pool.fill({Load::Ready, 256, 4});
  assert(pick() < pool.size());  // The selected queue still enforces admission.
  // Caller supplies resource identity: this can include both a connection generation and an owner index.
  using Key = std::pair<unsigned, unsigned>;
  constexpr Key owner{7, 1};
  for (auto mode : {Mode::Batch, Mode::Pipeline}) {
    Limits limits{mode, 4, 12, 3};
    Dispatch blocked(owner, limits, 0);
    assert(blocked.Full() && !blocked.Offer(owner, {1}));
    Dispatch ready(owner, limits, 1);
    assert(!ready.Offer({6, 1}, {1}) && !ready.Offer({7, 2}, {1}));
    assert(!ready.Offer(owner, {SIZE_MAX}) && !ready.Offer(owner, {1, 4}));
    assert(ready.Offer(owner, {4, 2}) && ready.Count() == 1);
    assert(ready.Offer(owner, {8, 1}) == (mode == Mode::Batch));
    assert(ready.Full() && !ready.Offer(owner, {1}));
  }
  // Replay every possible short write, including a stop in the middle of any header or body.
  const std::string all = "123ab456789cde";
  for (size_t split = 0; split <= all.size(); ++split) {
    size_t a = 0, b = 0, c = 0;
    auto gather = [&] {
      PipelineWrite<3, Key> stream(owner);
      auto add = [&](std::string_view h, std::string_view body, size_t& sent) {
        return stream.Offer(owner, h, body, sent);
      };
      assert(add("123", "ab", a));
      assert(!stream.Offer({7, 2}, std::string_view("456"), {}, b));
      assert(add("456", "", b));
      assert(add("789", "cde", c));
      return stream;
    };
    auto write = gather();
    write.Advance(split);
    auto rest = gather();
    std::string bytes;
    for (auto v : rest.Vectors()) bytes.append(static_cast<const char*>(v.iov_base), v.iov_len);
    assert(bytes == all.substr(split) && rest.Bytes() == bytes.size());
    rest.Advance(rest.Bytes());
    assert(a == 5 && b == 3 && c == 6 && gather().Vectors().empty());
  }
  return 0;
}
}  // namespace kytestore::tests::rpc_dispatch
