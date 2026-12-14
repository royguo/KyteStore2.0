#include "http_client.h"

#include <curl/curl.h>

namespace kyte::admin {
std::string Response::Header(const std::string& key) const {
  auto i = headers.find(key);
  return i == headers.end() ? "" : i->second;
}
std::string Escape(std::string_view value) {
  std::unique_ptr<char, decltype(&curl_free)> encoded(
      curl_easy_escape(nullptr, value.data(), static_cast<int>(value.size())), curl_free);
  if (!encoded) throw std::bad_alloc();
  return encoded.get();
}
struct Download {
  size_t limit;             // Maximum accepted body bytes, including chunked responses.
  Response response{};      // Response accumulated for one request.
  size_t header_bytes = 0;  // Cumulative header budget across interim responses.
  bool overflow = false;    // Distinguish oversized responses from connection failure.
  static size_t Write(char* data, size_t size, size_t count, void* arg) noexcept try {
    auto& d = *static_cast<Download*>(arg);
    size_t bytes = size * count;
    if (bytes > d.limit - d.response.body.size()) {
      d.overflow = true;
      return 0;
    }
    d.response.body.append(data, bytes);
    return bytes;
  } catch (...) {
    return 0;
  }
  static size_t Header(char* data, size_t size, size_t count, void* arg) noexcept try {
    auto& d = *static_cast<Download*>(arg);
    std::string_view line(data, size * count);
    if ((d.header_bytes += line.size()) > 65536) return 0;
    auto pos = line.find(':');
    if (line.starts_with("HTTP/"))
      d.response.headers.clear();
    else if (pos != line.npos)
      d.response.headers.emplace(Lower(Trim(line.substr(0, pos))), Trim(line.substr(pos + 1)));
    return line.size();
  } catch (...) {
    return 0;
  }
};
Response Fetch(const std::string& url, size_t limit, Millis timeout, const Request* grafana) {
  Download d{limit};
  std::unique_ptr<CURL, decltype(&curl_easy_cleanup)> handle(curl_easy_init(), curl_easy_cleanup);
  auto* c = handle.get();
  if (!c) throw HttpError(503, "HTTP transport unavailable");
  curl_easy_setopt(c, CURLOPT_URL, url.c_str());
  curl_easy_setopt(c, CURLOPT_PROXY, "");
  curl_easy_setopt(c, CURLOPT_PROTOCOLS_STR, "http");
  curl_easy_setopt(c, CURLOPT_NOSIGNAL, 1L);
  curl_easy_setopt(c, CURLOPT_TIMEOUT_MS, std::max(1L, static_cast<long>(timeout.count())));
  curl_easy_setopt(c, CURLOPT_WRITEFUNCTION, &Download::Write);
  curl_easy_setopt(c, CURLOPT_WRITEDATA, &d);
  curl_easy_setopt(c, CURLOPT_HEADERFUNCTION, &Download::Header);
  curl_easy_setopt(c, CURLOPT_HEADERDATA, &d);
  // Only the fixed loopback Grafana backend receives browser headers or a body.
  // Never forward client framing, hop-by-hop headers or an arbitrary destination.
  std::unique_ptr<curl_slist, decltype(&curl_slist_free_all)> headers(nullptr, curl_slist_free_all);
  if (grafana) {
    for (auto& [name, value] : grafana->headers) {
      if (name != "host" && name != "cookie" && name != "origin" && name != "referer" && name != "content-type" &&
          name != "accept" && name != "accept-language" && name != "authorization" && !name.starts_with("x-grafana-"))
        continue;
      auto* list = curl_slist_append(headers.get(), (name + ": " + value).c_str());
      if (!list) throw std::bad_alloc();
      headers.release();
      headers.reset(list);
    }
    curl_easy_setopt(c, CURLOPT_HTTPHEADER, headers.get());
    curl_easy_setopt(c, CURLOPT_CUSTOMREQUEST, grafana->method.c_str());
    if (grafana->method == "HEAD")
      curl_easy_setopt(c, CURLOPT_NOBODY, 1L);
    else if (!grafana->body.empty() || grafana->method == "POST") {
      curl_easy_setopt(c, CURLOPT_POSTFIELDSIZE_LARGE, static_cast<curl_off_t>(grafana->body.size()));
      curl_easy_setopt(c, CURLOPT_POSTFIELDS, grafana->body.data());
    }
  }
  auto rc = curl_easy_perform(c);
  if (d.overflow) throw HttpError(502, "process response exceeds size limit");
  if (rc != CURLE_OK) throw HttpError(503, "upstream unavailable");
  long status = 0;
  curl_easy_getinfo(c, CURLINFO_RESPONSE_CODE, &status);
  d.response.status = static_cast<int>(status);
  d.response.type = d.response.Header("content-type");
  return std::move(d.response);
}
Response Remote(const Target& t, const std::string& path, size_t limit, Millis timeout) {
  if (t.expires <= Clock::now() || t.route.empty()) throw HttpError(503, "process lease expired or dashboard disabled");
  Response r;
  try {
    r = Fetch("http://" + t.Address() + path, limit, timeout);
  } catch (const HttpError& e) {
    if (e.status == 502) throw;
    throw HttpError(502, "process dashboard unreachable");
  }
  if (r.headers.count("x-kyte-dashboard-instance") != 1 || r.Header("x-kyte-dashboard-instance") != t.Instance())
    throw HttpError(502, "process changed since inventory refresh");
  r.headers.clear();
  return r;
}
}  // namespace kyte::admin
