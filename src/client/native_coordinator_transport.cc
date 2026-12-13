#include <curl/curl.h>

#include <memory>

#include "common/text.h"
#include "coordinator_call.h"
#include "protocol/control_socket.h"
#include "protocol/native_control.h"

namespace kyte::protocol {
using coordinator::Code;
using coordinator::Result;
Result NativeControl::Send(const coordinator::ChunkServerEndpoint& target, const ControlFrame::Frame& request,
                           const v2::local::IoDeadline& deadline, bool& submitted,
                           const std::function<Result(int)>& receive) {
  // Connect-only uses libcurl's bounded asynchronous resolver. The stream carries control frames.
  static const auto initialized = curl_global_init(CURL_GLOBAL_DEFAULT);
  if (initialized != CURLE_OK || !(curl_version_info(CURLVERSION_NOW)->features & CURL_VERSION_ASYNCHDNS))
    return {Code::kUnsupported, "native control client requires libcurl with asynchronous DNS"};
  std::unique_ptr<CURL, decltype(&curl_easy_cleanup)> conn(curl_easy_init(), curl_easy_cleanup);
  const auto url = kytestore::text::Concat({"http://", target.ip, ":", std::to_string(target.port)});
  const auto remaining = deadline.Remaining();
  if (!conn) return {Code::kOutOfMemory, "cannot allocate control connection"};
  if (!remaining) return {Code::kDeadlineExceeded, "control connection deadline expired"};
  // libcurl uses zero for no transfer timeout. Round finite microsecond budgets up without overflowing.
  const long timeout = remaining == UINT64_MAX ? 0L : static_cast<long>(remaining / 1000 + (remaining % 1000 != 0));
  auto* c = conn.get();
  if (curl_easy_setopt(c, CURLOPT_URL, url.c_str()) != CURLE_OK || curl_easy_setopt(c, CURLOPT_PROXY, "") != CURLE_OK ||
      curl_easy_setopt(c, CURLOPT_CONNECT_ONLY, 1L) != CURLE_OK ||
      curl_easy_setopt(c, CURLOPT_NOSIGNAL, 1L) != CURLE_OK ||
      curl_easy_setopt(c, CURLOPT_TIMEOUT_MS, timeout) != CURLE_OK || curl_easy_perform(c) != CURLE_OK)
    return {Code::kUnavailable, "control connection failed"};
  curl_socket_t fd = CURL_SOCKET_BAD;
  if (curl_easy_getinfo(c, CURLINFO_ACTIVESOCKET, &fd) != CURLE_OK || fd == CURL_SOCKET_BAD)
    return {Code::kUnavailable, "control connection has no socket"};
  submitted = true;
  auto frame = request;
  if (!ControlSocket::Transfer(fd, frame, true, deadline)) return {Code::kUnavailable, "control frame send failed"};
  return receive(fd);
}
}  // namespace kyte::protocol

namespace kyte::coordinator {
Result NativeCoordinatorTransport(const ChunkServerEndpoint& target, CoordinatorCall& call) {
  return protocol::NativeControl::Send(target, call.frame, call.deadline, call.submitted, [&](int fd) {
    return call.Receive([&](auto& data) { return protocol::ControlSocket::Transfer(fd, data, false, call.deadline); });
  });
}
}  // namespace kyte::coordinator
