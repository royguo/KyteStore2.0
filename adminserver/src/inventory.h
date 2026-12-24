#pragma once
#include <map>
#include <optional>

#include "catalog.h"

namespace kyte::admin {
struct Sample {
  Time received{};                        // Local first observation of this owner sample timestamp.
  int64_t at = 0;                         // Owner clock in milliseconds, used only for duplicate detection.
  std::string phase;                      // Process lifecycle phase from the status page.
  std::optional<uint64_t> used;           // Allocated physical backend bytes if reported.
  std::optional<uint64_t> usable;         // Total usable physical bytes if reported.
  std::optional<uint64_t> logical;        // Live lengths on this CS, including protection units.
  std::optional<uint64_t> reclaim;        // Tombstones awaiting physical removal.
  std::optional<uint64_t> pending_bytes;  // Former logical lengths of those tombstones.
  json::object fields;                    // Bounded selection of status fields exposed on a directory page.
  static Sample Parse(const Target&, std::string_view body, const Sample* previous, Time now);
};
struct History {
  uint64_t losses = 0;  // Observed live-to-expired changes outside planned offline periods.
  double seconds = 0;   // Exposure between consecutive live directory observations.
};
using Samples = std::unordered_map<std::string, Sample>;
using Histories = std::unordered_map<std::string, History>;
struct Snapshot {
  std::shared_ptr<const Catalog> catalog = std::make_shared<Catalog>();  // Last complete walk or saved snapshot.
  Samples samples;           // Owner-checked status measurements by public process key.
  Histories leases;          // Exposure and losses by persistent disk ID.
  bool live = false;         // A complete discovery has succeeded since the last interruption.
  uint64_t interrupted = 0;  // Changes on withdrawal to invalidate outstanding probes.
  std::string problem = "Waiting for PostgreSQL and Coordinator";  // Sanitized discovery failure.
  bool Confirmed(Time now, Millis age) const { return live && catalog->at != Time{} && now < catalog->at + age; }
  const Sample* FindSample(const std::string&) const;
  Histories NextHistory(const Catalog&, Millis age) const;
  const Target& Route(const std::string& key, Time now, Millis age) const;
  json::array ScrapeTargets(Time now, Millis age) const;
};
using Publication = std::shared_ptr<const Snapshot>;
using Query = std::map<std::string, std::string>;

struct Totals {
  uint64_t registered = 0;     // Processes in the most recent complete directory.
  uint64_t live = 0;           // Leases valid at the evaluation timestamp.
  uint64_t expired = 0;        // Expirations confirmed by the Coordinator.
  uint64_t pending = 0;        // Local deadlines awaiting Coordinator confirmation.
  uint64_t serving = 0;        // Live processes reporting a fresh serving phase.
  uint64_t unknown = 0;        // Live processes without a fresh status.
  uint64_t sampled = 0;        // Disks contributing to both physical byte sums.
  uint64_t used = 0;           // Allocated physical bytes.
  uint64_t usable = 0;         // Total usable physical bytes.
  uint64_t accounted = 0;      // Disks with all four comparable space and queue measurements.
  uint64_t logical = 0;        // Live bytes on those disks, including protection.
  uint64_t allocated = 0;      // Backend allocations for the same set of disks.
  uint64_t reclaim = 0;        // Pending physical removals for the same set.
  uint64_t pending_bytes = 0;  // Logical bytes in those pending removals.
  uint64_t paused = 0;         // Live disks not accepting new allocations.
  uint64_t offline = 0;        // Disks administratively offline.
  uint64_t issues = 0;         // Unavailable or unmeasured processes outside planned outages.
  void Add(const Totals&);
  json::object Json() const;
};

class Inventory {
 public:
  Inventory(Publication, Time now, Millis age);
  Inventory(const Inventory&) = delete;
  Inventory& operator=(const Inventory&) = delete;
  bool Valid(const Publication& p, Time now) const { return p == source_ && now < until_; }
  json::object Page(Query query) const;
  std::string Metrics() const;
  const Snapshot& Source() const { return *source_; }

 private:
  struct Group {
    Totals totals;             // All matching rows, including off-page disks.
    std::vector<size_t> rows;  // Catalog indices in cursor order.
  };
  struct Node {
    Group disks;       // All processes sharing a persistent CS node identity.
    std::string host;  // Most recently advertised host with a usable endpoint.
    Time seen{};       // Latest heartbeat across disks.
  };
  void Expire(Time);
  Totals Measure(const Target&) const;
  Publication source_;
  Time at_, until_ = Time::max();
  Millis age_;
  bool live_;
  std::vector<Totals> measurements_;
  std::map<std::string, Group> roles_{{"cs", {}}, {"coordinator", {}}, {"ms", {}}};
  Group all_;
  std::map<std::string, Node> nodes_;
  std::vector<const std::pair<const std::string, Node>*> ordered_;
  size_t affected_ = 0;
};
}  // namespace kyte::admin
