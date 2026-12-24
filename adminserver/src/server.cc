#include "server.h"

#include <boost/asio/signal_set.hpp>
#include <boost/asio/thread_pool.hpp>
#include <boost/beast/core.hpp>
#include <boost/beast/http.hpp>
#include <boost/beast/websocket/rfc6455.hpp>
#include <iostream>

#include "api.h"
#include "assets.h"
#include "grafana_live.h"
#include "monitoring.h"

namespace kyte::admin {
namespace asio = boost::asio;
namespace beast = boost::beast;
namespace http = beast::http;
using asio::ip::tcp;

// One Asio loop owns the sockets and read/write deadlines. Only completed
// requests are dispatched to blocking workers, independently of sampling.
class Session : public std::enable_shared_from_this<Session> {
 public:
  Session(tcp::socket socket, Api& api, asio::thread_pool& workers)
      : stream_(std::move(socket)), api_(api), workers_(workers) {}
  void Read() {
    parser_.emplace();
    parser_->header_limit(32 << 10);
    parser_->body_limit(4 << 20);
    stream_.expires_after(3s);
    http::async_read(stream_, buffer_, *parser_, [self = shared_from_this()](beast::error_code ec, size_t) {
      if (!ec)
        self->Dispatch();
      else if (ec == http::error::body_limit)
        self->Write({413, "Request too large"});
      else if (ec == http::error::header_limit)
        self->Write({431, "Headers too large"});
    });
  }

 private:
  void Dispatch() {
    auto msg = parser_->release();
    keep_alive_ = msg.keep_alive();
    head_ = msg.method() == http::verb::head;
    Request req{std::string(msg.method_string()), std::string(msg.target()), {}, std::move(msg.body())};
    for (auto& h : msg) req.headers.emplace(Lower(std::string(h.name_string())), std::string(h.value()));
    if (api_.LivePort() && (req.target == "/grafana/api/live/ws" || req.target.starts_with("/grafana/api/live/ws?")) &&
        beast::websocket::is_upgrade(msg) && req.body.empty() && !buffer_.size()) {
      ProxyGrafanaLive({shared_from_this(), &stream_}, api_.LivePort(), req);
      return;
    }
    auto executor = stream_.get_executor();
    asio::post(workers_, [self = shared_from_this(), executor, req = std::move(req)] {
      auto reply = self->api_.Handle(req);
      asio::post(executor, [self, reply = std::move(reply)]() mutable { self->Write(std::move(reply)); });
    });
  }
  void Write(Response r) {
    reply_ = {};
    reply_.version(11);
    reply_.result(static_cast<unsigned>(r.status));
    reply_.keep_alive(keep_alive_);
    reply_.set(http::field::content_type, r.type);
    for (auto& [k, v] : r.headers) reply_.insert(k, v);
    if (r.status != 204 && r.status != 304) {
      reply_.content_length(r.body.size());
      if (!head_) reply_.body() = std::move(r.body);
    }
    stream_.expires_after(10s);
    http::async_write(stream_, reply_, [self = shared_from_this()](beast::error_code ec, size_t) {
      if (!ec && self->keep_alive_) self->Read();
    });
  }
  beast::tcp_stream stream_;
  Api& api_;
  asio::thread_pool& workers_;
  beast::flat_buffer buffer_;
  std::optional<http::request_parser<http::string_body>> parser_;
  http::response<http::string_body> reply_;
  bool head_ = false;
  bool keep_alive_ = false;
};

class Listener {
 public:
  Listener(asio::io_context& io, Api& api, const std::string& address) : acceptor_(io), api_(api) {
    auto [host, port] = SplitAddress(address);
    auto endpoint = tcp::resolver(io).resolve(host, port)->endpoint();
    acceptor_.open(endpoint.protocol());
    acceptor_.set_option(tcp::acceptor::reuse_address(true));
    boost::system::error_code ec;
    acceptor_.bind(endpoint, ec);
    if (ec) throw std::runtime_error("cannot bind console: " + Lower(ec.message()));
    acceptor_.listen();
  }
  void Accept() {
    acceptor_.async_accept([this](beast::error_code ec, tcp::socket socket) {
      if (ec == asio::error::operation_aborted) return;
      if (!ec) {
        std::erase_if(pending_, [](auto& weak) { return weak.expired(); });
        if (pending_.size() < 128) {
          auto session = std::make_shared<Session>(std::move(socket), api_, workers_);
          pending_.push_back(session);
          session->Read();
        }
      }
      Accept();
    });
  }
  ~Listener() {
    workers_.stop();
    workers_.join();
  }

 private:
  tcp::acceptor acceptor_;
  Api& api_;
  std::vector<std::weak_ptr<Session>> pending_;
  asio::thread_pool workers_{24};
};
void Serve(const Config& cfg, const Path& state, const Path& save_to) {
  Console console(cfg);
  Api api(console, state);
  asio::io_context io;
  asio::signal_set signals(io, SIGTERM, SIGINT);
  Listener server(io, api, cfg.listen);
  // Retain the bound listener throughout preflight. Only a live deployment
  // requires immediate PG access. Restarts retry discovery in the background.
  auto home = fs::canonical("/proc/self/exe").parent_path().parent_path();
  auto dir = fs::absolute(state);
  if (cfg.monitoring) CheckMonitoring(cfg, home, dir);
  if (!save_to.empty()) console.Bootstrap();
  std::vector<Child> plan;
  if (cfg.monitoring) plan = PrepareMonitoring(cfg, home, dir);
  if (!save_to.empty()) cfg.Save(save_to);
  Supervisor supervisor;
  supervisor.Start(std::move(plan));
  console.Start();
  signals.async_wait([&](auto, int) { io.stop(); });
  server.Accept();
  std::cerr << "KyteStore AdminServer " << Trim(kAssets.at("VERSION")) << " listening on " << cfg.listen
            << " (monitoring=" << cfg.monitoring << ")\n";
  io.run();
}
}  // namespace kyte::admin
