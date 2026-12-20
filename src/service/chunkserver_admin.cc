#include "service/chunkserver_admin.h"

#include <photon/net/socket.h>
#include <photon/thread/thread.h>
#include <sys/syscall.h>
#include <unistd.h>

#include <cctype>
#include <cerrno>
#include <charconv>
#include <cmath>
#include <cstring>
#include <map>
#include <set>
#include <sstream>

#include "common/memory_budget.h"
#include "common/photon_memory.h"
#include "common/system_util.h"
#include "common/text.h"
#include "protocol/admin_http.h"
#include "service/metrics.h"
#include "service/partition/layout.h"
namespace kyte::v2::local {
class AdminTransport {
 public:
  static Result Error() { return {kytestore::client::IoCode(errno), std::string("admin: ") + std::strerror(errno)}; }
};
struct ChunkServerAdminEndpoint::Impl {
  PhotonChunkServer& service;                               // ChunkServer used by administrative operations.
  ChunkServerAdminOptions options;                          // Administrative connection limits.
  ChunkServerConfig config;                                 // Effective configuration exposed by the endpoint.
  std::function<void(const ChunkServerConfig&)> committed;  // Publishes a fully applied configuration to observers.
  HostUpdate update_host;                                   // Callback that applies host configuration changes.
  ChunkServerMetricsReporter* metrics = nullptr;            // Optional source of published metrics.
  long owner = kytestore::SystemUtil::ThreadId();           // Owning RTC thread ID.
  photon::mutex lifecycle;                                  // Serializes listener lifecycle transitions.
  std::unique_ptr<photon::net::ISocketServer> listener;     // Administrative HTTP listener.
  std::set<photon::net::ISocketStream*> active;             // Connections currently served.
  photon::thread* accept_thread = nullptr;                  // Accept-loop coroutine.
  photon::join_handle* accept_join = nullptr;               // Join handle for the accept loop.
  bool stopping = false;                                    // Shutdown has been requested.
  uint16_t bound_port = 0;                                  // Actual bound TCP port.
  uint64_t next_accept = 0;                                 // Earliest permitted time to accept another connection.
  explicit Impl(PhotonChunkServer& value, ChunkServerAdminOptions settings, ChunkServerMetricsReporter* reporter)
      : service(value), options(settings), metrics(reporter) {
    config.rpc = service.Options();
    if (metrics) {
      config.metrics.interval_seconds = metrics->IntervalSeconds();
      config.metrics.timeout_ms = metrics->TimeoutMs();
    }
  }
  std::string ConfigText() const {
    return ChunkServerConfigLoader::OnlineText(config, bool(update_host), metrics != nullptr);
  }
  std::string Execute(std::string_view command) {
    if (kytestore::SystemUtil::ThreadId() != owner) return "ERR owner thread required\n";
    if (command.size() > AdminHttpProtocol::kCommandBytes || command.find('\0') != std::string_view::npos ||
        command.find('\n') != std::string_view::npos || command.find('\r') != std::string_view::npos)
      return "ERR malformed command\n";
    std::istringstream input{std::string(command)};
    std::string verb, token;
    input >> verb;
    if (verb == "GET") {
      if (input >> token) return "ERR GET takes no arguments\n";
      return ConfigText();
    }
    if (verb == "STATS") {
      if (input >> token) return "ERR STATS takes no arguments\n";
      const auto state = service.GetAdmissionSnapshot();
      const auto rpc = service.GetRpcAdmissionStats();
      const auto connections = service.GetConnectionStats();
      const auto memory = kytestore::memory::GetBudgetSnapshot();
      std::ostringstream output;
      output << "OK accepted=" << state.accepted << " rejected=" << state.rejected << " completed=" << state.completed
             << " failed=" << state.failed << " inflight=" << state.inflight
             << " inflight_bytes=" << state.inflight_bytes << " samples=" << state.samples << " avg_us=" << state.avg_us
             << " variance_us2=" << state.variance_us2 << " p99_us=" << state.p99_us
             << " jitter_ratio=" << state.jitter_ratio << " oldest_age_us=" << state.oldest_age_us
             << " backpressure=" << kytestore::admission::Name(service.GetAdmissionConfig().backpressure)
             << " pressure_limit=" << state.pressure.limit << " pressure_bytes=" << state.pressure.bytes
             << " pressure_queued=" << state.pressure.queued << " pressure_waits=" << state.pressure.waits
             << " pressure_expired=" << state.pressure.expired << " pressure_overflow=" << state.pressure.overflow
             << " sdk_requests=" << rpc.sdk_requests << " internal_requests=" << rpc.internal_requests
             << " rpc_successful=" << rpc.successful << " business_errors=" << rpc.business_errors
             << " service_errors=" << rpc.service_errors << " transport_errors=" << rpc.transport_errors
             << " large_io_requests=" << rpc.large_io_requests << " rpc_crc_failures=" << rpc.rpc_crc_failures
             << " connection_rejections=" << rpc.connection_rejections << " connections=" << connections.active
             << " tcp_connections=" << connections.active - connections.rdma_active
             << " rdma_connections=" << connections.rdma_active
             << " tcp_accepted=" << connections.created + connections.reused - connections.rdma_accepted
             << " rdma_accepted=" << connections.rdma_accepted
             << " connection_stack_reserved_bytes=" << connections.stack_bytes
             << " connection_limit=" << connections.limit
             << " connection_socket_estimated_bytes=" << connections.socket_bytes
             << " connection_limit_rejections=" << connections.count_rejections
             << " connection_cached_bytes=" << connections.cached_bytes << " handlers_created=" << connections.created
             << " handlers_reused=" << connections.reused
             << " connection_memory_rejections=" << connections.memory_rejections
             << " connection_fd_rejections=" << connections.fd_rejections << " memory_limit=" << memory.limit
             << " memory_used=" << memory.used << " memory_heap=" << memory.heap << " memory_stacks=" << memory.stacks
             << " memory_external=" << memory.external << " memory_peak=" << memory.peak
             << " memory_rejected=" << memory.rejected << '\n';
      return output.str();
    }
    if (verb != "SET") return "ERR expected GET, STATS or SET key=value ...\n";
    auto candidate = config;
    std::set<std::string> seen;
    while (input >> token) {
      const auto separator = token.find('=');
      if (separator == std::string::npos) return "ERR expected key=value\n";
      const auto name = token.substr(0, separator);
      const std::string_view value(token.data() + separator + 1, token.size() - separator - 1);
      if (!seen.insert(name).second) return "ERR duplicate parameter\n";
      auto result =
          ChunkServerConfigLoader::AssignOnline(candidate, name, value, bool(update_host), metrics != nullptr);
      if (!result.ok()) return "ERR " + result.message + "\n";
    }
    if (seen.empty()) return "ERR SET requires parameters\n";
    auto result = ChunkServerConfigLoader::ValidateOnline(candidate);
    if (!result.ok()) return "ERR " + result.message + "\n";
    if (candidate.rpc.admission.max_inflight_bytes > config.rpc.admission_byte_ceiling)
      return "ERR online admission exceeds startup resource ceiling\n";
    if (candidate.rpc.admission.max_inflight < candidate.placement.rtc_workers ||
        candidate.rpc.admission.max_inflight_bytes < candidate.placement.rtc_workers)
      return "ERR insufficient budget for all RTC workers\n";
    const bool period_changed = metrics && candidate.metrics.interval_seconds != config.metrics.interval_seconds;
    if (period_changed) {
      result = metrics->SetIntervalSeconds(candidate.metrics.interval_seconds);
      if (!result.ok()) return "ERR " + result.message + "\n";
    }
    if (update_host) {
      result = update_host(config, candidate);
      if (!result.ok()) {
        if (period_changed) metrics->SetIntervalSeconds(config.metrics.interval_seconds);
        return "ERR " + result.message + "\n";
      }
    }
    if (candidate.rpc.admission != config.rpc.admission) {
      // All ranges and startup ceilings were validated on this owner before rearming any timers.
      result = service.UpdateAdmissionConfig(DiskLayout::Rpc(candidate.rpc, 0).admission);
      if (!result.ok()) {
        if (update_host) update_host(candidate, config);
        if (period_changed) metrics->SetIntervalSeconds(config.metrics.interval_seconds);
        return "ERR " + result.message + "\n";
      }
    }
    service.UpdateRpcTuning(candidate.rpc);
    if (metrics) metrics->SetTimeoutMs(candidate.metrics.timeout_ms);
    config = std::move(candidate);
    if (committed) committed(config);
    return ConfigText();
  }
  bool ReceiveByte(photon::net::ISocketStream* stream, uint64_t expires, char& byte) {
    if (stopping || photon::now >= expires) return false;
    stream->timeout(expires - photon::now);
    return stream->read(&byte, 1) == 1;
  }
  static int Hex(char value) {
    if (value >= '0' && value <= '9') return value - '0';
    if (value >= 'a' && value <= 'f') return value - 'a' + 10;
    if (value >= 'A' && value <= 'F') return value - 'A' + 10;
    return -1;
  }
  static bool FormCommand(std::string_view form, std::string& command) {
    command = "SET ";
    for (size_t i = 0; i < form.size(); ++i) {
      const char byte = form[i];
      if (byte == '&')
        command.push_back(' ');
      else if (byte == '+')
        command.push_back(' ');
      else if (byte == '%') {
        if (i + 2 >= form.size() || Hex(form[i + 1]) < 0 || Hex(form[i + 2]) < 0) return false;
        command.push_back(static_cast<char>(Hex(form[i + 1]) * 16 + Hex(form[i + 2])));
        i += 2;
      } else
        command.push_back(byte);
    }
    return true;
  }
  std::string HandleHttp(photon::net::ISocketStream* stream, uint64_t expires, int& status) {
    std::string header;
    char byte = 0;
    while (header.size() < AdminHttpProtocol::kHeaderBytes && !header.ends_with("\r\n\r\n")) {
      if (!ReceiveByte(stream, expires, byte)) {
        status = 408;
        return "request timeout or incomplete header\n";
      }
      header.push_back(byte);
    }
    if (!header.ends_with("\r\n\r\n")) {
      status = 431;
      return "header exceeds 4096 bytes\n";
    }
    if (header.find('\0') != std::string::npos) {
      status = 400;
      return "invalid header\n";
    }
    const auto first = header.find("\r\n");
    std::istringstream request(header.substr(0, first));
    std::string method, path, version, extra;
    if (!(request >> method >> path >> version) || (request >> extra) ||
        (version != "HTTP/1.1" && version != "HTTP/1.0")) {
      status = 400;
      return "invalid request line\n";
    }
    std::map<std::string, std::string> fields;
    size_t offset = first + 2;
    while (offset < header.size() - 2) {
      const auto end = header.find("\r\n", offset);
      const auto colon = header.find(':', offset);
      if (colon == std::string::npos || colon >= end || colon == offset) {
        status = 400;
        return "invalid header field\n";
      }
      std::string name = header.substr(offset, colon - offset);
      for (char& ch : name) {
        if (!std::isalnum(static_cast<unsigned char>(ch)) && ch != '-') {
          status = 400;
          return "invalid header name\n";
        }
        ch = static_cast<char>(std::tolower(static_cast<unsigned char>(ch)));
      }
      std::string value = header.substr(colon + 1, end - colon - 1);
      const auto begin = value.find_first_not_of(" \t");
      const auto last = value.find_last_not_of(" \t");
      value = begin == std::string::npos ? "" : value.substr(begin, last - begin + 1);
      if (value.find_first_of("\r\n") != std::string::npos || !fields.emplace(name, value).second) {
        status = 400;
        return "duplicate or malformed header\n";
      }
      offset = end + 2;
    }
    if (version == "HTTP/1.1" && (!fields.contains("host") || fields.at("host").empty())) {
      status = 400;
      return "Host required\n";
    }
    if (fields.contains("transfer-encoding")) {
      status = 501;
      return "Transfer-Encoding unsupported\n";
    }
    if (fields.contains("expect")) {
      status = 417;
      return "Expect unsupported\n";
    }
    uint64_t length = 0;
    if (fields.contains("content-length") &&
        !kytestore::SystemUtil::ParseUnsigned(fields.at("content-length"), length)) {
      status = 400;
      return "invalid Content-Length\n";
    }
    if (length > AdminHttpProtocol::kBodyBytes) {
      status = 413;
      return "body too large\n";
    }
    if (method == "GET") {
      if (length != 0) {
        status = 400;
        return "GET body unsupported\n";
      }
      if (path == "/config") return Execute("GET");
      if (path == "/stats") return Execute("STATS");
      if (path == "/metrics" && metrics) {
        const auto text = metrics->OpenMetrics();
        if (!text) {
          status = 503;
          return "metrics snapshot unavailable\n";
        }
        return *text;
      }
      status = 404;
      return "unknown path\n";
    }
    if (method != "PUT") {
      status = 405;
      return "use GET or PUT\n";
    }
    if (path != "/config") {
      status = 404;
      return "unknown path\n";
    }
    if (!fields.contains("content-length")) {
      status = 411;
      return "Content-Length required\n";
    }
    if (!fields.contains("content-type") || fields.at("content-type") != "application/x-www-form-urlencoded") {
      status = 415;
      return "use application/x-www-form-urlencoded\n";
    }
    std::string body;
    body.reserve(length);
    while (body.size() < length) {
      if (!ReceiveByte(stream, expires, byte)) {
        status = 408;
        return "request timeout or incomplete body\n";
      }
      body.push_back(byte);
    }
    std::string command;
    if (!FormCommand(body, command)) {
      status = 400;
      return "invalid form encoding\n";
    }
    auto response = Execute(command);
    if (response.starts_with("ERR")) status = 400;
    return response;
  }
  void Serve(photon::net::ISocketStream* stream) noexcept {
    struct Guard {
      Impl& self;                          // Owning endpoint tracking this connection.
      photon::net::ISocketStream* stream;  // Stream removed and closed at scope exit.
      ~Guard() {
        self.active.erase(stream);
        delete stream;
      }
    } guard{*this, stream};
    try {
      ServeRequest(stream);
    } catch (...) {
    }
  }
  void ServeRequest(photon::net::ISocketStream* stream) {
    const uint64_t expires = photon::now + options.timeout_us;
    int status = 200;
    const auto body = HandleHttp(stream, expires, status);
    const bool openmetrics = body.starts_with("# TYPE ");
    const auto response = kytestore::text::Concat(
        {"HTTP/1.1 ", std::to_string(status), status == 200 ? " OK\r\n" : " Error\r\n",
         openmetrics ? "Content-Type: application/openmetrics-text; version=1.0.0; charset=utf-8\r\n"
                     : "Content-Type: text/plain; charset=utf-8\r\n",
         "Connection: close\r\nContent-Length: ", std::to_string(body.size()), "\r\n\r\n", body});
    size_t offset = 0;
    while (!stopping && offset < response.size() && photon::now < expires) {
      stream->timeout(expires - photon::now);
      const auto written = stream->write(response.data() + offset, response.size() - offset);
      if (written <= 0) break;
      offset += static_cast<size_t>(written);
    }
  }
  void Accept() {
    while (!stopping) {
      // Throttle accepts as well as handlers; malicious loopback traffic cannot
      // busy-spin this owner with endless accept-and-close work.
      if (photon::now < next_accept) photon::thread_usleep(next_accept - photon::now);
      if (stopping) break;
      try {
        std::unique_ptr<photon::net::ISocketStream> accepted(listener->accept());
        auto* stream = accepted.get();
        next_accept = photon::now + options.min_accept_interval_us;
        if (!stream) {
          if (!stopping) photon::thread_usleep(1000);
          continue;
        }
        if (active.size() >= options.max_connections) continue;
        active.insert(stream);
        try {
          if (!PhotonMemory::Create([this, stream] { Serve(stream); })) {
            active.erase(stream);
            photon::thread_usleep(1000);
            continue;
          }
        } catch (...) {
          active.erase(stream);
          throw;
        }
        accepted.release();
      } catch (...) {
        photon::thread_usleep(1000);
      }
    }
  }
};
ChunkServerAdminEndpoint::ChunkServerAdminEndpoint(PhotonChunkServer& service, ChunkServerAdminOptions options,
                                                   ChunkServerMetricsReporter* metrics)
    : impl_(std::make_unique<Impl>(service, options, metrics)) {}
void ChunkServerAdminEndpoint::BindHost(const ChunkServerConfig& config, HostUpdate update,
                                        std::function<void(const ChunkServerConfig&)> committed) {
  impl_->committed = std::move(committed);
  impl_->config = config;
  impl_->update_host = std::move(update);
}
ChunkServerAdminEndpoint::~ChunkServerAdminEndpoint() { Stop(); }
Result ChunkServerAdminEndpoint::Start(uint16_t port) try {
  if (kytestore::SystemUtil::ThreadId() != impl_->owner) return {Code::kInvalidArgument, {}};
  photon::scoped_lock guard(impl_->lifecycle);
  if (impl_->listener) return {Code::kInvalidArgument, {}};
  if (!impl_->options.max_connections || impl_->options.max_connections > ChunkServerAdminOptions::kMaxConnections ||
      !impl_->options.timeout_us || impl_->options.timeout_us > RuntimeDefaults::kMaxTimeoutUs ||
      !impl_->options.min_accept_interval_us)
    return {Code::kInvalidArgument, "invalid admin options"};
  impl_->listener.reset(photon::net::new_tcp_socket_server());
  if (!impl_->listener) return AdminTransport::Error();
  const int reuse_address = 1;
  if (impl_->listener->setsockopt(SOL_SOCKET, SO_REUSEADDR, &reuse_address, sizeof(reuse_address)) < 0 ||
      impl_->listener->bind_v4localhost(port) < 0 || impl_->listener->listen(16) < 0) {
    const auto result = AdminTransport::Error();
    impl_->listener.reset();
    return result;
  }
  photon::net::EndPoint endpoint;
  if (impl_->listener->getsockname(endpoint) < 0) {
    const auto result = AdminTransport::Error();
    impl_->listener.reset();
    return result;
  }
  impl_->bound_port = endpoint.port;
  impl_->stopping = false;
  impl_->accept_thread = PhotonMemory::Create([self = impl_.get()] { self->Accept(); });
  if (!impl_->accept_thread) {
    impl_->listener.reset();
    return {Code::kOutOfMemory, {}};
  }
  impl_->accept_join = photon::thread_enable_join(impl_->accept_thread);
  return {};
} catch (const std::bad_alloc&) {
  Stop();
  return {Code::kOutOfMemory, {}};
} catch (...) {
  Stop();
  return {Code::kInternal, {}};
}
void ChunkServerAdminEndpoint::Stop() {
  if (kytestore::SystemUtil::ThreadId() != impl_->owner) std::terminate();
  photon::scoped_lock guard(impl_->lifecycle);
  if (!impl_->listener) return;
  impl_->stopping = true;
  if (impl_->accept_thread) {
    photon::thread_interrupt(impl_->accept_thread);
    photon::thread_join(impl_->accept_join);
  }
  impl_->accept_thread = nullptr;
  impl_->accept_join = nullptr;
  for (auto* stream : impl_->active) stream->shutdown(ShutdownHow::ReadWrite);
  while (!impl_->active.empty()) photon::thread_usleep(1000);
  impl_->listener.reset();
}
uint16_t ChunkServerAdminEndpoint::port() const { return impl_->bound_port; }
std::string ChunkServerAdminEndpoint::Execute(std::string_view command) { return impl_->Execute(command); }
}  // namespace kyte::v2::local
