#include <span>

#include "client/photon_control_stream.h"
#include "client/sdk_runtime.h"

bool kytestore_io_control(const char* host, uint16_t port, uint64_t expires_us, kytestore_io_connected use, void* arg) {
  using Stream = kyte::protocol::PhotonControlStream;
  if (!host || !port || !use || !kytestore_io_current()) return false;
  Stream stream(Stream::Deadline::Until(expires_us));
  kytestore::ChunkServerEndpoint target{};
  target.ip = host;
  target.port = port;
  if (!stream.Connect(target)) return false;
  use(arg, &stream, [](void* opaque, char* data, size_t size, bool send) {
    auto& socket = *static_cast<Stream*>(opaque);
    std::span<char> bytes(data, size);
    return send ? socket.Send(bytes) : socket.Receive(bytes);
  });
  return true;
}
