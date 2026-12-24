#include "common/dashboard.h"

#include <arpa/inet.h>
#include <poll.h>
#include <sys/resource.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <charconv>
#include <condition_variable>
#include <fstream>
#include <mutex>
#include <span>

#include "common/log.h"
#include "common/system_util.h"
#include "common/thread_placement.h"
#include "dashboard_assets.h"
#include "dashboard_log.h"
#include "protocol/control_listener.h"

namespace kyte::dashboard {
using kytestore::SystemUtil;

bool Options::Assign(std::string_view key, std::string_view value) {
  if (value.find('\0') != value.npos) return false;
  if (key == kPort) {
    uint64_t n;
    if (!SystemUtil::ParseUnsigned(value, n) || n > UINT16_MAX) return false;
    port = static_cast<uint16_t>(n);
  } else if (key == kAddress) {
    in_addr addr{};
    if (inet_pton(AF_INET, std::string(value).c_str(), &addr) != 1) return false;
    address = value;
  } else if (key == kLog) {
    log_file = value;
  } else
    return false;
  return true;
}
Queue Queue::Tracked(const char* name, const char* source, const kytestore::metrics::QueueSnapshot& q,
                     std::optional<uint64_t> limit) {
  return {name, source, q.depth, limit, q.peak, q.bytes, q.oldest_us};
}
std::string ProcessDashboard::Quote(std::string_view value) {
  static constexpr char hex[] = "0123456789abcdef";
  std::string out;
  out.reserve(value.size() + 2);
  out += '"';
  for (size_t i = 0; i < value.size();) {
    const auto ch = static_cast<unsigned char>(value[i++]);
    if (ch == '"' || ch == '\\') {
      out += '\\';
      out += char(ch);
    } else if (ch < 32) {
      out += "\\u00";
      out += hex[ch >> 4];
      out += hex[ch & 15];
    } else if (ch < 128)
      out += char(ch);
    else {
      const size_t n = ch >= 0xc2 && ch <= 0xdf ? 1 : ch >= 0xe0 && ch <= 0xef ? 2 : ch >= 0xf0 && ch <= 0xf4 ? 3 : 0;
      bool valid = n && n <= value.size() - i;
      if (valid) {
        const auto second = static_cast<unsigned char>(value[i]);
        valid = !(ch == 0xe0 && second < 0xa0) && !(ch == 0xed && second >= 0xa0) && !(ch == 0xf0 && second < 0x90) &&
                !(ch == 0xf4 && second >= 0x90);
        for (size_t j = 0; j < n; ++j) valid &= (static_cast<unsigned char>(value[i + j]) & 0xc0) == 0x80;
      }
      if (valid) {
        out.append(value.substr(i - 1, n + 1));
        i += n;
      } else
        out += "\\ufffd";
    }
  }
  out += '"';
  return out;
}

static std::string Number(std::optional<uint64_t> n) { return n ? std::to_string(*n) : "null"; }
static std::string SettingsJson(std::span<const Setting> settings) {
  std::string s = "[";
  for (const auto& row : settings) {
    if (s.size() > 1) s += ',';
    s += "[" + ProcessDashboard::Quote(row.name) + "," + ProcessDashboard::Quote(row.value) + "," +
         ProcessDashboard::Quote(row.source) + "," + (row.dynamic ? "true" : "false") + "]";
  }
  return s + "]";
}
// All header reads and response writes on one connection share the same absolute deadline.
static bool Ready(int fd, short event, uint64_t until) {
  for (;;) {
    const auto now = SystemUtil::MonotonicMillis();
    if (now >= until) return false;
    pollfd p{fd, event, 0};
    const int rc = poll(&p, 1, static_cast<int>(until - now));
    if (rc < 0 && errno == EINTR) continue;
    return rc > 0;
  }
}
static bool Send(int fd, std::string_view data, uint64_t until) {
  while (!data.empty() && Ready(fd, POLLOUT, until)) {
    const auto n = send(fd, data.data(), data.size(), MSG_NOSIGNAL);
    if (n < 0 && (errno == EINTR || errno == EAGAIN)) continue;
    if (n <= 0) return false;
    data.remove_prefix(static_cast<size_t>(n));
  }
  return data.empty();
}
struct ProcessDashboard::Impl {
  struct Point {
    uint64_t at = 0;                                                // Collection time in Unix milliseconds.
    std::array<std::optional<uint64_t>, Sample::kQueues> depths{};  // Depths in the corresponding Sample queue order.
  };
  Options options;                                   // Immutable HTTP and log source settings.
  std::string role, phase = "starting", node, disk;  // Display identity and lifecycle state, protected by state_mutex.
  std::mutex state_mutex;                            // Isolates state replacement from management reads.
  Sample latest;                                     // Last finite snapshot offered by the storage owner.
  std::array<Point, kHistorySamples> history{};      // The sampler alone owns the bounded ring.
  uint64_t points = 0;                               // Total distinct samples accepted by the ring.
  std::shared_ptr<const std::string> config, details, overview,
      metrics;            // Immutable HTTP responses held until sends finish.
  Inspect inspect;        // Owned by the process listener until all HTTP workers stop.
  std::mutex inspecting;  // Leave at least one HTTP worker available for status, logs and metrics.
  Collect collect;        // Control-plane collector, called only by the sampler.
  std::atomic_flag reading = ATOMIC_FLAG_INIT;     // One log reader per process.
  uint64_t log_window_ms = 0;                      // Monotonic beginning of the current one-second log read budget.
  unsigned log_reads = 0;                          // Pages admitted in that window, protected by reading.
  protocol::ControlListener http;                  // Dedicated fixed-size management connection pool.
  std::thread sampler;                             // Formats snapshots away from storage and RPC workers.
  std::condition_variable stopped;                 // Wakes the sampler during shutdown.
  std::mutex stop_mutex;                           // Protects stopping and its condition variable.
  bool stopping = false;                           // Set after admission ends and before joining the sampler.
  std::string boot_id;                             // Generated once before the HTTP workers start.
  uint64_t started_ms = SystemUtil::UnixMillis();  // Time the process dashboard started.
  uint64_t last_cpu_us = 0;                        // Process CPU time consumed at the previous collection.
  uint64_t last_wall_us = 0;                       // Monotonic time of the previous CPU sample.
  std::string UsageJson() {
    std::optional<uint64_t> resident, threads, cpu_milli;
    std::ifstream status("/proc/self/status");
    std::string line;
    while (std::getline(status, line)) {
      const bool rss = line.starts_with("VmRSS:");
      if (!rss && !line.starts_with("Threads:")) continue;
      auto first = line.find_first_of("0123456789");
      uint64_t n;
      if (first == line.npos || std::from_chars(line.data() + first, line.data() + line.size(), n).ec != std::errc{})
        continue;
      if (rss)
        resident = n * 1024;
      else
        threads = n;
    }
    rusage usage{};
    const auto now = SystemUtil::MonotonicMicros();
    if (getrusage(RUSAGE_SELF, &usage) == 0) {
      const auto micros = [](timeval v) { return uint64_t(v.tv_sec) * 1000000 + v.tv_usec; };
      const auto cpu = micros(usage.ru_utime) + micros(usage.ru_stime);
      if (last_wall_us && now > last_wall_us && cpu >= last_cpu_us)
        cpu_milli = (cpu - last_cpu_us) * 1000 / (now - last_wall_us);
      last_wall_us = now;
      last_cpu_us = cpu;
    }
    return ",\"rss_bytes\":" + Number(resident) + ",\"threads\":" + Number(threads) +
           ",\"cpu_millicores\":" + Number(cpu_milli);
  }
  void SampleOnce() {
    Sample s;
    std::string current_phase, n, d, raw;
    {
      std::lock_guard lock(state_mutex);
      s = latest;
      current_phase = phase;
      n = node;
      d = disk;
    }
    if (current_phase == "serving" && s.writes_fenced) current_phase = "storage fenced";
    if (collect) {
      collect(s, current_phase, raw);
      s.timestamp_ms = SystemUtil::UnixMillis();
      std::atomic_store(&metrics, std::make_shared<const std::string>(std::move(raw)));
    }
    if (s.timestamp_ms && (!points || history[(points - 1) % kHistorySamples].at != s.timestamp_ms)) {
      auto& p = history[points++ % kHistorySamples];
      p.at = s.timestamp_ms;
      for (size_t i = 0; i < s.queues.size(); ++i)
        p.depths[i] = s.queues[i].name ? std::optional<uint64_t>{s.queues[i].depth} : std::nullopt;
    }
    const auto now = SystemUtil::UnixMillis();
    const bool sample_current =
        s.timestamp_ms && s.timestamp_ms <= now && now - s.timestamp_ms <= 3 * kIntervalSeconds * 1000ULL;
    std::string json =
        "{\"role\":" + Quote(role) + ",\"phase\":" + Quote(current_phase) + ",\"node_id\":" + Quote(n) +
        ",\"disk_id\":" + Quote(d) + ",\"pid\":" + std::to_string(getpid()) +
        ",\"started_ms\":" + std::to_string(started_ms) + ",\"sample_ms\":" + std::to_string(s.timestamp_ms) +
        ",\"sample_current\":" + (sample_current ? "true" : "false") + ",\"usable_bytes\":" + Number(s.usable_bytes) +
        ",\"free_bytes\":" + Number(s.free_bytes) + ",\"logical_bytes\":" + Number(s.logical_bytes) +
        ",\"allocation_bytes\":" + Number(s.allocation_bytes) + ",\"reclaim_pending\":" + Number(s.reclaim_pending) +
        ",\"reclaim_bytes\":" + Number(s.reclaim_bytes) + ",\"used_bytes\":" + Number(s.used_bytes) + UsageJson() +
        ",\"queues\":[";
    size_t count = 0;
    for (const auto& q : s.queues) {
      if (!q.name) continue;
      if (count++) json += ',';
      json += "[" + Quote(q.name) + "," + Quote(q.source) + "," + Number(q.depth) + "," + Number(q.limit) + "," +
              Number(q.peak) + "," + Number(q.bytes) + "," + Number(q.oldest_us) + "]";
    }
    json += "],\"history\":[";
    const auto length = std::min<uint64_t>(points, kHistorySamples);
    bool first = true;
    for (uint64_t i = 0; i < length; ++i) {
      const auto& p = history[(points - length + i) % kHistorySamples];
      if (p.at > now || now - p.at >= kHistorySamples * kIntervalSeconds * 1000ULL) continue;
      if (!first) json += ',';
      first = false;
      json += "[" + std::to_string(p.at);
      for (size_t j = 0; j < s.queues.size(); ++j)
        if (s.queues[j].name) json += "," + Number(p.depths[j]);
      json += "]";
    }
    json += "]}";
    std::atomic_store(&overview, std::make_shared<const std::string>(std::move(json)));
  }
  void Run() {
    kytestore::ThreadPlacement::BindHelper("kyte-dash-snap");
    for (;;) {
      {
        std::unique_lock lock(stop_mutex);
        if (stopped.wait_for(lock, std::chrono::seconds(kIntervalSeconds), [this] { return stopping; })) return;
      }
      try {
        SampleOnce();
      } catch (const std::exception& e) {
        LOG_EVERY_N_SECONDS(WARNING, 30, "dashboard_snapshot_failed: %s", e.what());
      }
    }
  }
  LogPage Logs(std::string_view before) {
    if (reading.test_and_set(std::memory_order_acquire)) return {429, "A log read is already running."};
    struct Release {
      std::atomic_flag& flag; /* Scoped admission to the log reader. */
      ~Release() { flag.clear(std::memory_order_release); }
    } guard{reading};
    auto now = SystemUtil::MonotonicMillis();
    if (now - log_window_ms >= 1000) {
      log_window_ms = now;
      log_reads = 0;
    }
    if (log_reads >= 10) return {429, "Please retry the log page shortly."};
    ++log_reads;
    return ProcessLog::Read(options.log_file, before);
  }
  int InspectOne(std::string_view target, std::string& body) {
    std::unique_lock guard(inspecting, std::try_to_lock);
    if (!guard) return 429;
    return inspect(target, body);
  }
  void Handle(int fd) {
    const auto deadline = SystemUtil::MonotonicMillis() + 1500;
    char header[4096];
    size_t size = 0;
    while (size < sizeof(header) && std::string_view(header, size).find("\r\n\r\n") == std::string_view::npos) {
      if (!Ready(fd, POLLIN, deadline)) return;
      const auto n = recv(fd, header + size, sizeof(header) - size, 0);
      if (n < 0 && (errno == EINTR || errno == EAGAIN)) continue;
      if (n <= 0) return;
      size += static_cast<size_t>(n);
    }
    const std::string_view request(header, size);
    const auto end = request.find("\r\n");
    const auto line = request.substr(0, end);
    int code = 200;
    std::string body;
    std::shared_ptr<const std::string> cached;
    std::string_view type = "application/json; charset=utf-8", content;
    if (end == request.npos || request.find("\r\n\r\n") == request.npos)
      code = 400;
    else if (!line.starts_with("GET "))
      code = 405;
    else if (line.size() < 14 || (!line.ends_with(" HTTP/1.1") && !line.ends_with(" HTTP/1.0")))
      code = 400;
    else {
      const auto target = line.substr(4, line.size() - 13);
      if (target == "/dashboard" || target == "/" || target == "/dashboard/") {
        type = "text/html; charset=utf-8";
        content = kDashboardHtml;
      } else if (target == "/api/status")
        cached = std::atomic_load(&overview);
      else if (inspect && target.starts_with("/api/blob/"))
        code = InspectOne(target, body);
      else if (target == "/api/config/details")
        cached = std::atomic_load(&details);
      else if (target == "/api/config")
        cached = std::atomic_load(&config);
      else if (target == "/metrics" || target.starts_with("/metrics?instance=")) {
        if (target != "/metrics" && target.substr(sizeof("/metrics?instance=") - 1) != boot_id)
          code = 409;
        else
          cached = std::atomic_load(&metrics);
        type = "application/openmetrics-text; version=1.0.0; charset=utf-8";
      } else if (target == "/api/logs" || target.starts_with("/api/logs?before=")) {
        auto cursor = target == "/api/logs" ? std::string_view{} : target.substr(sizeof("/api/logs?before=") - 1);
        if (cursor.size() > 2048 ||
            cursor.find_first_not_of("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789.-=_;:") !=
                cursor.npos)
          code = 400;
        else {
          auto page = Logs(cursor);
          code = page.code;
          body = "{\"text\":" + Quote(page.text) + ",\"before\":" + Quote(page.before) +
                 ",\"source\":" + Quote(page.source) + ",\"clipped\":" + (page.clipped ? "true" : "false") + "}";
        }
      } else
        code = 404;
    }
    if (cached) content = *cached;
    if (!body.empty()) content = body;
    if (content.empty() && code == 200) code = 503;
    if (content.empty()) content = "{\"text\":\"Resource unavailable\"}";
    std::string_view reason = code == 200   ? "OK"
                              : code == 503 ? "Service Unavailable"
                              : code == 405 ? "Method Not Allowed"
                              : code == 409 ? "Conflict"
                              : code == 429 ? "Too Many Requests"
                              : code == 404 ? "Not Found"
                                            : "Bad Request";
    std::string response = "HTTP/1.1 " + std::to_string(code) + " " + std::string(reason) +
                           "\r\nContent-Type: " + std::string(type) + "\r\nX-Kyte-Dashboard-Instance: " + boot_id +
                           "\r\nContent-Length: " + std::to_string(content.size()) +
                           "\r\nCache-Control: no-store\r\nX-Content-Type-Options: nosniff\r\n"
                           "Content-Security-Policy: default-src 'none'; script-src 'unsafe-inline'; style-src "
                           "'unsafe-inline'; connect-src 'self'; frame-ancestors 'none'; base-uri 'none'\r\n"
                           "Connection: close\r\n\r\n";
    if (Send(fd, response, deadline)) Send(fd, content, deadline);
  }
};
ProcessDashboard::ProcessDashboard() = default;
ProcessDashboard::~ProcessDashboard() { Stop(); }
v2::Status ProcessDashboard::Start(const Options& o, std::string role, std::vector<Setting> settings, Collect collect,
                                   Inspect inspect) {
  if (!o.port) return {};
  if (impl_) return v2::Status::InvalidState("dashboard already started");
  impl_ = std::make_unique<Impl>();
  auto& d = *impl_;
  if (!SystemUtil::RandomStorageId(d.boot_id)) {
    impl_.reset();
    return {v2::ErrorCode::kStartupFailed, "cannot generate dashboard boot identity"};
  }
  d.options = o;
  d.role = std::move(role);
  d.collect = std::move(collect);
  d.inspect = std::move(inspect);
  d.SampleOnce();
  auto status = d.http.Start(
      o.address, *o.port, Options::kHttpWorkers, [&d](int fd, unsigned) { d.Handle(fd); },
      protocol::ControlListener::Mode::Management);
  if (!status.ok()) {
    Stop();
    return status;
  }
  SetSettings(std::move(settings));
  try {
    d.sampler = std::thread(&Impl::Run, &d);
  } catch (...) {
    Stop();
    throw;
  }
  LOG(INFO, "dashboard_ready role=%s address=%s port=%u", d.role.c_str(), o.address.c_str(), unsigned(d.http.port()));
  return {};
}
std::string ProcessDashboard::Advertisement(std::string_view advertised_ip) const {
  if (!impl_) return {};
  const auto ip = impl_->options.address == "0.0.0.0" ? advertised_ip : std::string_view(impl_->options.address);
  if (ip.empty() || ip == "0.0.0.0") return {};
  return std::string(ip) + ":" + std::to_string(impl_->http.port()) + "/" + impl_->boot_id;
}
void ProcessDashboard::Stop() noexcept {
  if (!impl_) return;
  auto& d = *impl_;
  {
    std::lock_guard lock(d.stop_mutex);
    d.stopping = true;
  }
  d.stopped.notify_all();
  d.http.Stop();
  if (d.sampler.joinable()) d.sampler.join();
  impl_.reset();
}
void ProcessDashboard::SetIdentity(std::string node, std::string disk) {
  if (!impl_) return;
  std::lock_guard lock(impl_->state_mutex);
  impl_->node = std::move(node);
  impl_->disk = std::move(disk);
}
void ProcessDashboard::SetPhase(std::string phase) {
  if (!impl_) return;
  std::lock_guard lock(impl_->state_mutex);
  impl_->phase = std::move(phase);
}
void ProcessDashboard::SetSettings(std::vector<Setting> settings) {
  if (!impl_) return;
  settings.push_back({"dashboard-bound-port", std::to_string(impl_->http.port()), "runtime"});
  std::atomic_store(&impl_->details, std::make_shared<const std::string>(kytestore::config::Json(settings)));
  std::atomic_store(&impl_->config, std::make_shared<const std::string>(SettingsJson(settings)));
}
void ProcessDashboard::Offer(const Sample& sample) noexcept {
  if (!impl_) return;
  std::unique_lock lock(impl_->state_mutex, std::try_to_lock);
  if (lock.owns_lock()) impl_->latest = sample;
}
void ProcessDashboard::PublishMetrics(std::shared_ptr<const std::string> metrics) {
  if (impl_) std::atomic_store(&impl_->metrics, std::move(metrics));
}
}  // namespace kyte::dashboard
