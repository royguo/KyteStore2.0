#pragma once
#include <map>

#include "catalog.h"

namespace kyte::admin {
using Headers = std::multimap<std::string, std::string>;
struct Request {
  std::string method;  // HTTP verb from the console listener.
  std::string target;  // Origin-form request including query.
  Headers headers;     // Lowercase names, forwarded only on the Grafana route.
  std::string body;    // Bounded Grafana request body.
};
struct Response {
  int status = 200;                                // HTTP response code.
  std::string body;                                // Complete bounded response, potentially binary.
  std::string type = "text/plain; charset=utf-8";  // MIME type returned to the caller.
  Headers headers{};                               // Explicit response headers excluding connection framing.
  static Response Json(const json::value& v) { return {200, json::serialize(v), "application/json"}; }
  std::string Header(const std::string& key) const;
};
struct HttpError : std::runtime_error {
  int status;  // Status for an expected request failure.
  HttpError(int code, const std::string& reason) : std::runtime_error(reason), status(code) {}
};
std::string Escape(std::string_view);
Response Fetch(const std::string& url, size_t limit, Millis timeout = 2s, const Request* grafana = nullptr);
Response Remote(const Target&, const std::string& path, size_t limit, Millis timeout = 2s);
}  // namespace kyte::admin
