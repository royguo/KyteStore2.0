#include "coordinator/consul.h"

#include <curl/curl.h>

#include <memory>

#include "protocol/http_token.h"

namespace kyte::coordinator {
Result ConsulRegistration::Validate(const std::string& listen_address) const {
  if (url.empty()) return {};
  std::string_view authority(url);
  if (authority.starts_with("https://"))
    authority.remove_prefix(8);
  else if (authority.starts_with("http://"))
    authority.remove_prefix(7);
  else
    return {Code::kInvalidArgument, "discovery-consul-url requires an HTTP(S) agent origin"};
  if (authority.ends_with('/')) authority.remove_suffix(1);
  std::unique_ptr<CURLU, decltype(&curl_url_cleanup)> parsed(curl_url(), curl_url_cleanup);
  if (!parsed || authority.empty() || authority.find_first_of("/?#@ \t\r\n") != authority.npos ||
      url.find('\0') != url.npos || curl_url_set(parsed.get(), CURLUPART_URL, url.c_str(), CURLU_DISALLOW_USER))
    return {Code::kInvalidArgument, "invalid discovery-consul-url"};
  if (!service_name.empty() &&
      (service_name.size() > 63 || service_name.front() == '-' || service_name.back() == '-' ||
       service_name.find_first_not_of("abcdefghijklmnopqrstuvwxyz0123456789-") != service_name.npos))
    return {Code::kInvalidArgument, "invalid discovery-service-name"};
  if (!MembershipPolicy::ValidEndpoint({advertise_address.empty() ? listen_address : advertise_address, 1}))
    return {Code::kInvalidArgument, "Consul requires a reachable IPv4 advertise-address"};
  if (!refresh_seconds || refresh_seconds > 86400) return {Code::kInvalidArgument, "invalid discovery-refresh-seconds"};
  return {};
}

static size_t DiscardBody(char*, size_t size, size_t count, void*) { return size * count; }

Result ConsulRegistration::Update(uint64_t cluster_id, const std::string& listen_address, uint16_t bound_port,
                                  bool deregister) const {
  static const auto initialized = curl_global_init(CURL_GLOBAL_DEFAULT);
  if (initialized != CURLE_OK || !(curl_version_info(CURLVERSION_NOW)->features & CURL_VERSION_ASYNCHDNS))
    return {Code::kUnsupported, "Consul requires libcurl with asynchronous DNS"};
  std::unique_ptr<CURL, decltype(&curl_easy_cleanup)> http(curl_easy_init(), curl_easy_cleanup);
  if (!http) return {Code::kOutOfMemory, {}};
  const std::string& ip = advertise_address.empty() ? listen_address : advertise_address;
  const std::string port = std::to_string(bound_port), cluster = std::to_string(cluster_id);
  const auto id = "kyte-coordinator-" + cluster + "-" + ip + "-" + port;
  const auto target =
      url + (url.back() == '/' ? "" : "/") + "v1/agent/service/" + (deregister ? "deregister/" + id : "register");
  // All interpolated strings are validated IPv4, decimal numbers or a DNS label. Keep a stable ID across renewals.
  const auto body = deregister
                        ? std::string{}
                        : "{\"ID\":\"" + id + "\",\"Name\":\"" + ServiceName(cluster_id) + "\",\"Address\":\"" + ip +
                              "\",\"Port\":" + port + ",\"Meta\":{\"cluster_id\":\"" + cluster +
                              "\"},\"Check\":{\"TCP\":\"" + ip + ":" + port +
                              "\",\"Interval\":\"10s\",\"Timeout\":\"2s\",\"DeregisterCriticalServiceAfter\":\"2m\"}}";
  std::unique_ptr<curl_slist, decltype(&curl_slist_free_all)> headers(
      curl_slist_append(nullptr, "Content-Type: application/json"), curl_slist_free_all);
  if (!headers) return {Code::kOutOfMemory, {}};
  if (!token_file.empty()) {
    std::string token;
    auto result = protocol::ReadHttpToken(token_file, token);
    if (!result.ok()) return result;
    if (!curl_slist_append(headers.get(), ("X-Consul-Token: " + token).c_str())) return {Code::kOutOfMemory, {}};
  }
  auto* handle = http.get();
  if (curl_easy_setopt(handle, CURLOPT_URL, target.c_str()) ||
      curl_easy_setopt(handle, CURLOPT_PROTOCOLS_STR, "http,https") ||
      curl_easy_setopt(handle, CURLOPT_CUSTOMREQUEST, "PUT") ||
      curl_easy_setopt(handle, CURLOPT_HTTPHEADER, headers.get()) ||
      curl_easy_setopt(handle, CURLOPT_POSTFIELDS, body.c_str()) || curl_easy_setopt(handle, CURLOPT_NOSIGNAL, 1L) ||
      curl_easy_setopt(handle, CURLOPT_TIMEOUT_MS, 1500L) || curl_easy_setopt(handle, CURLOPT_PROXY, "") ||
      curl_easy_setopt(handle, CURLOPT_WRITEFUNCTION, DiscardBody) ||
      (!ca_file.empty() && curl_easy_setopt(handle, CURLOPT_CAINFO, ca_file.c_str())))
    return {Code::kInternal, "cannot configure Consul registration"};
  auto sent = curl_easy_perform(handle);
  if (sent != CURLE_OK) return {Code::kUnavailable, curl_easy_strerror(sent)};
  long code = 0;
  if (curl_easy_getinfo(handle, CURLINFO_RESPONSE_CODE, &code) || code < 200 || code >= 300)
    return {Code::kUnavailable, "Consul returned HTTP " + std::to_string(code)};
  return {};
}
}  // namespace kyte::coordinator
