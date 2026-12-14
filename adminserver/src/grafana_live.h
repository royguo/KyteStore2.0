#pragma once
#include <boost/beast/core/tcp_stream.hpp>

#include "http_client.h"

namespace kyte::admin {
// The aliasing pointer retains the listener session for the entire upgrade.
void ProxyGrafanaLive(std::shared_ptr<boost::beast::tcp_stream> client, int port, const Request& request);
}  // namespace kyte::admin
