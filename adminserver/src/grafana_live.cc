#include "grafana_live.h"

#include <boost/beast/core.hpp>
#include <boost/beast/http.hpp>

namespace kyte::admin {
namespace asio = boost::asio;
namespace beast = boost::beast;
namespace http = beast::http;

// Grafana Live uses an upgraded, full-duplex connection. Keep both sockets
// on the listener loop instead of occupying a blocking worker for each tab.
class LiveProxy : public std::enable_shared_from_this<LiveProxy> {
 public:
  explicit LiveProxy(std::shared_ptr<beast::tcp_stream> client)
      : client_(std::move(client)), grafana_(client_->get_executor()) {}
  void Start(int port, const Request& req) {
    request_.target(req.target);
    for (auto& [key, value] : req.headers) {
      if (key == "host" || key == "origin" || key == "cookie" || key == "authorization" ||
          key.starts_with("sec-websocket-"))
        request_.insert(key, value);
    }
    request_.set(http::field::connection, "Upgrade");
    request_.set(http::field::upgrade, "websocket");
    grafana_.expires_after(5s);
    grafana_.async_connect({asio::ip::address_v4::loopback(), static_cast<unsigned short>(port)},
                           [self = shared_from_this()](beast::error_code ec) {
                             if (!ec) self->Handshake();
                           });
  }

 private:
  void Handshake() {
    http::async_write(grafana_, request_, [self = shared_from_this()](beast::error_code ec, size_t) {
      if (ec) return;
      http::async_read_header(self->grafana_, self->down_, self->response_, [self](beast::error_code error, size_t) {
        // Only the configured Grafana service can authorize the switch.
        // Keep any frames read alongside its handshake for the first write.
        if (error || self->response_.get().result() != http::status::switching_protocols) return;
        self->client_->expires_after(5s);
        http::async_write(*self->client_, self->response_.get(), [self](beast::error_code err, size_t) {
          if (err) return;
          self->Relay(*self->client_, self->grafana_, self->up_);
          self->Relay(self->grafana_, *self->client_, self->down_);
        });
      });
    });
  }
  void Relay(beast::tcp_stream& from, beast::tcp_stream& to, beast::flat_buffer& buffer) {
    from.expires_after(90s);
    if (!buffer.size()) {
      from.async_read_some(buffer.prepare(16384),
                           [self = shared_from_this(), &from, &to, &buffer](beast::error_code ec, size_t n) {
                             if (ec) return self->Close();
                             buffer.commit(n);
                             self->Relay(from, to, buffer);
                           });
      return;
    }
    // Each direction waits for its previous write, bounding memory even
    // when a client stops consuming events.
    to.expires_after(90s);
    asio::async_write(to, buffer.data(),
                      [self = shared_from_this(), &from, &to, &buffer](beast::error_code ec, size_t n) {
                        if (ec) return self->Close();
                        buffer.consume(n);
                        self->Relay(from, to, buffer);
                      });
  }
  void Close() {
    beast::error_code ignored;
    client_->socket().close(ignored);
    grafana_.socket().close(ignored);
  }
  std::shared_ptr<beast::tcp_stream> client_;
  beast::tcp_stream grafana_;
  http::request<http::empty_body> request_{http::verb::get, "/grafana/api/live/ws", 11};
  http::response_parser<http::empty_body> response_;
  beast::flat_buffer up_, down_;
};
void ProxyGrafanaLive(std::shared_ptr<beast::tcp_stream> client, int port, const Request& request) {
  std::make_shared<LiveProxy>(std::move(client))->Start(port, request);
}
}  // namespace kyte::admin
