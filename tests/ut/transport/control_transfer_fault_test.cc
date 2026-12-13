#include <sys/socket.h>

#include <array>
#include <cassert>
#include <future>

#include "chunkserver/io_util.h"
#include "protocol/control_listener.h"
#include "protocol/control_socket.h"
#include "protocol/native_control.h"
#include "ut/common/random.h"

namespace kytestore::tests::control_transfer_fault {
using kyte::protocol::ControlSocket;
using kyte::v2::local::IoDeadline;
using kyte::v2::local::IoUtil;
using namespace std::chrono_literals;

static void FragmentedReceive() {
  int pair[2];
  assert(socketpair(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0, pair) == 0);
  IoUtil::Fd source(pair[0]), sink(pair[1]);
  std::array<char, 20> expected{}, output{};
  std::mt19937_64 engine(927);
  FillRandomBytes(expected, engine);
  assert(send(source.value, expected.data(), 3, 0) == 3);
  auto reader = std::async(std::launch::async, [&] { return ControlSocket::Transfer(sink.value, output, false, {}); });
  // The first three bytes are available. An unlimited read must wait for the rest of the frame.
  assert(reader.wait_for(25ms) == std::future_status::timeout);
  assert(send(source.value, expected.data() + 3, 17, 0) == 17);
  assert(reader.wait_for(3s) == std::future_status::ready && reader.get() && output == expected);
  assert(!ControlSocket::Transfer(sink.value, output, false, IoDeadline(0)));
  assert(send(source.value, expected.data(), 1, 0) == 1);
  assert(shutdown(source.value, SHUT_WR) == 0);
  output.fill(0);
  assert(!ControlSocket::Transfer(sink.value, output, false, IoDeadline(1'000'000)));
  assert(output.front() == expected.front() && output[1] == 0);
}
static void Backpressure() {
  int pair[2];
  assert(socketpair(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0, pair) == 0);
  IoUtil::Fd sender(pair[0]), receiver(pair[1]);
  const int small = 4096;
  assert(setsockopt(sender.value, SOL_SOCKET, SO_SNDBUF, &small, sizeof(small)) == 0);
  std::string body(1 << 20, 'x');
  auto writer = std::async(std::launch::async,
                           [&] { return ControlSocket::Transfer(sender.value, body, true, IoDeadline(40'000)); });
  assert(writer.wait_for(3s) == std::future_status::ready && !writer.get());
  assert(shutdown(sender.value, SHUT_WR) == 0);
  std::array<char, 4096> part;
  size_t received = 0;
  ssize_t n;
  while ((n = recv(receiver.value, part.data(), part.size(), 0)) > 0) received += n;
  assert(n == 0 && received && received < body.size());
  assert(!ControlSocket::Transfer(sender.value, body, true, IoDeadline(1'000'000)));
}
static void NativeDeadlines() {
  using kyte::protocol::ControlFrame;
  using kyte::protocol::NativeControl;
  kyte::protocol::ControlListener listener;
  assert(listener
             .Start("127.0.0.1", 0, 1,
                    [](int fd, unsigned) {
                      ControlFrame::Frame packet;
                      assert(ControlSocket::Transfer(fd, packet, false, IoDeadline(1'000'000)) && packet[0] == 'q');
                      packet[0] = 'a';
                      assert(ControlSocket::Transfer(fd, packet, true, IoDeadline(1'000'000)));
                    })
             .ok());
  const kyte::coordinator::ChunkServerEndpoint endpoint{"127.0.0.1", listener.port()};
  ControlFrame::Frame request{};
  request[0] = 'q';
  for (auto deadline : {IoDeadline(0), IoDeadline{}, IoDeadline(1'000'000)}) {
    const bool expired = deadline.Expired();
    bool submitted = false, received = false;
    auto reply = NativeControl::Send(endpoint, request, deadline, submitted, [&](int fd) -> kyte::coordinator::Result {
      ControlFrame::Frame packet;
      assert(ControlSocket::Transfer(fd, packet, false, deadline) && packet[0] == 'a');
      received = true;
      return {};
    });
    if (expired)
      assert(reply.code == kytestore::client::Code::kDeadlineExceeded && !submitted);
    else
      assert(reply.ok() && submitted && received);
  }
}
int Entry(int, char**) {
  FragmentedReceive();
  Backpressure();
  NativeDeadlines();
  return 0;
}
}  // namespace kytestore::tests::control_transfer_fault
