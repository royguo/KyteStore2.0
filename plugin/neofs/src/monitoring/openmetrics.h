#pragma once

#include "neofs/sdk/types.h"

namespace neofs::monitoring {
// Labels are fixed at the exporter, never derived from file paths or users.
// IDs stay in decimal strings to preserve all 64 bits through Prometheus.
class OpenMetrics {
 public:
  OpenMetrics(const sdk::FilesystemInfo& info, bool server, uint64_t peer)
      : labels_("{cluster_id=\"" + std::to_string(info.cluster_id) + "\",filesystem_id=\"" +
                std::to_string(info.filesystem_id) + "\",namespace_id=\"" + std::to_string(info.namespace_id) +
                (server ? "\",nm_id=\"" : "\",sdk_id=\"") + std::to_string(peer) + "\"") {}
  void Type(std::string_view name, bool counter) {
    out_.append("# TYPE kytestore_neofs_").append(name).append(counter ? " counter\n" : " gauge\n");
  }
  void Sample(std::string_view name, uint64_t value, std::string_view suffix = {}) {
    out_.append("kytestore_neofs_")
        .append(name)
        .append(labels_)
        .append(suffix)
        .append("} ")
        .append(std::to_string(value))
        .push_back('\n');
  }
  void Gauge(std::string_view name, uint64_t value) {
    Type(name, false);
    Sample(name, value);
  }
  void Counter(std::string name, uint64_t value) {
    Type(name, true);
    Sample(name + "_total", value);
  }
  void Finish(std::string& text) {
    out_ += "# EOF\n";
    text.swap(out_);
  }

 private:
  const std::string labels_;  // Filesystem and process identity, common to the entire scrape.
  std::string out_;           // Owned until the completed document is handed to the caller.
};
}  // namespace neofs::monitoring
