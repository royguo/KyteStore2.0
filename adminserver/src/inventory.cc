#include "inventory.h"

#include "common/system_util.h"
#include "http_client.h"

namespace kyte::admin {
using kytestore::SystemUtil;
const Sample* Snapshot::FindSample(const std::string& key) const {
  auto i = samples.find(key);
  return i == samples.end() ? nullptr : &i->second;
}
Histories Snapshot::NextHistory(const Catalog& next, Millis age) const {
  Histories result;
  if (next.cluster != catalog->cluster) return result;
  auto interval = next.at - catalog->at;
  for (auto& target : next.targets) {
    if (target.role != "cs") continue;
    auto& h = result[target.disk];
    auto last = leases.find(target.disk);
    if (last != leases.end()) h = last->second;
    auto* prev = catalog->Find(target.Key());
    // A local timeout, an interrupted walk or planned downtime cannot
    // establish a live-to-expired transition.
    if (live && interval > 0s && interval <= age && prev && prev->policy != "offline" && target.policy != "offline" &&
        prev->expires > catalog->at) {
      h.seconds += std::chrono::duration<double>(interval).count();
      if (target.expires <= next.at) ++h.losses;
    }
  }
  return result;
}

const Target& Snapshot::Route(const std::string& key, Time now, Millis age) const {
  auto* t = catalog->Find(key);
  std::string reason;
  if (!Confirmed(now, age))
    reason = "Coordinator directory unconfirmed";
  else if (!t)
    throw HttpError(404, "Process no longer registered");
  else if (t->expires <= now)
    reason = t->expires > catalog->at ? "awaiting lease confirmation from Coordinator" : "process lease expired";
  else if (t->route.empty())
    reason = "process dashboard disabled";
  else
    return *t;
  throw HttpError(503, "No current management route: " + reason);
}
json::array Snapshot::ScrapeTargets(Time now, Millis age) const {
  json::array targets;
  // HTTP service discovery retains the last list on 503. An explicit empty
  // list revokes all routes when the only remaining directory is historical.
  if (Confirmed(now, age))
    for (auto& t : catalog->targets) {
      if (t.expires <= now || t.route.empty()) continue;
      json::object labels{{"kyte_cluster", catalog->cluster},
                          {"kyte_role", t.role},
                          {"kyte_node", t.node},
                          {"kyte_disk", t.disk},
                          {"instance", t.Endpoint()},
                          {"__param_instance", t.Instance()}};
      targets.emplace_back(json::object{{"targets", json::array{t.Address()}}, {"labels", std::move(labels)}});
    }
  return targets;
}

void Totals::Add(const Totals& t) {
  registered += t.registered;
  live += t.live;
  expired += t.expired;
  pending += t.pending;
  serving += t.serving;
  unknown += t.unknown;
  sampled += t.sampled;
  used += t.used;
  usable += t.usable;
  accounted += t.accounted;
  logical += t.logical;
  allocated += t.allocated;
  reclaim += t.reclaim;
  pending_bytes += t.pending_bytes;
  paused += t.paused;
  offline += t.offline;
  issues += t.issues;
}
json::object Totals::Json() const {
  return {{"registered", registered},
          {"live", live},
          {"expired", expired},
          {"pending", pending},
          {"serving", serving},
          {"unknown", unknown},
          {"sampled", sampled},
          {"used_bytes", used},
          {"usable_bytes", usable},
          {"accounted", accounted},
          {"logical_bytes", logical},
          {"allocated_bytes", allocated},
          {"reclaim_pending", reclaim},
          {"reclaim_bytes", pending_bytes},
          {"paused", paused},
          {"offline", offline},
          {"issues", issues}};
}
Totals Inventory::Measure(const Target& t) const {
  Totals s;
  s.registered = 1;
  s.offline = t.policy == "offline";
  if (!live_) return s;
  if (t.expires <= at_) {
    s.pending = t.expires > source_->catalog->at;
    s.expired = !s.pending;
  } else {
    s.live = 1;
    auto* sample = source_->FindSample(t.Key());
    s.unknown = !sample || sample->received + age_ <= at_;
    s.serving = !s.unknown && sample->phase == "serving";
    if (t.role == "cs") {
      s.paused = !s.offline && (t.policy == "no-allocate" || !t.accepts);
      if (!s.unknown && sample->used && sample->usable && *sample->usable && *sample->used <= *sample->usable) {
        s.sampled = 1;
        s.used = *sample->used;
        s.usable = *sample->usable;
        // Never divide a cluster-wide allocation by live bytes sampled from only some disks.
        if (sample->logical && sample->reclaim && sample->pending_bytes) {
          s.accounted = 1;
          s.logical = *sample->logical;
          s.allocated = *sample->used;
          s.reclaim = *sample->reclaim;
          s.pending_bytes = *sample->pending_bytes;
        }
      }
    }
  }
  s.issues = !s.offline && (!s.serving || (t.role == "cs" && !s.sampled));
  return s;
}
void Inventory::Expire(Time time) {
  if (time > at_) until_ = std::min(until_, time);
}
Inventory::Inventory(Publication p, Time now, Millis age)
    : source_(std::move(p)), at_(now), age_(age), live_(source_->Confirmed(now, age)) {
  if (live_) Expire(source_->catalog->at + age_);
  auto& rows = source_->catalog->targets;
  measurements_.reserve(rows.size());
  for (size_t i = 0; i < rows.size(); ++i) {
    auto& t = rows[i];
    auto s = Measure(t);
    measurements_.push_back(s);
    if (live_) {
      Expire(t.expires);
      if (s.live && !s.unknown) Expire(source_->FindSample(t.Key())->received + age_);
    }
    auto add = [&](Group& group) {
      group.rows.push_back(i);
      group.totals.Add(s);
    };
    add(all_);
    add(roles_.at(t.role));
    if (t.role != "cs") continue;
    auto& node = nodes_[t.node];
    if (!node.disks.totals.issues && s.issues) ++affected_;
    add(node.disks);
    if (!t.Endpoint().empty() && (node.host.empty() || t.seen > node.seen))
      node.host = t.Endpoint().substr(0, t.Endpoint().rfind(':'));
    node.seen = std::max(node.seen, t.seen);
  }
  for (auto& n : nodes_) ordered_.push_back(&n);
}

struct Filter {
  std::string role;     // Optional public process role.
  std::string node;     // Optional exact persistent CS node ID.
  std::string state;    // Health or policy filter.
  std::string text;     // Case-insensitive identity or endpoint search.
  std::string mode;     // Default process page, nodes or summary.
  uint64_t offset = 0;  // Number of matching rows to skip.
  explicit Filter(Query& q)
      : role(q["role"]), node(q["node"]), state(q["state"]), text(Lower(q["q"])), mode(q["view"]) {
    bool disk = role.empty() || role == "cs";
    bool valid = (role.empty() || !RoleName(role).empty()) && text.size() <= 128 &&
                 (q["offset"].empty() || SystemUtil::ParseUnsigned(q["offset"], offset)) &&
                 (state.empty() || state == "issues" || state == "pending" || state == "expired" ||
                  state == "unavailable" || (disk && (state == "missing" || state == "paused" || state == "offline")));
    if (mode == "summary")
      valid &= role.empty() && node.empty() && state.empty() && text.empty() && !offset;
    else if (mode == "nodes")
      valid &= disk && node.empty();
    else
      valid &= mode.empty() && (node.empty() || (disk && SystemUtil::ValidStorageId(node)));
    if (!valid) throw HttpError(400, "invalid directory filter");
  }
  bool Accept(const Totals& t) const {
    if (state == "issues") return t.issues;
    if (state == "expired") return t.expired;
    if (state == "pending") return t.pending;
    if (state == "unavailable") return t.live > t.serving;
    if (state == "missing") return t.live > t.sampled;
    if (state == "paused") return t.paused;
    if (state == "offline") return t.offline;
    return true;
  }
  bool Matches(const Target& t) const {
    return text.empty() || t.node.find(text) != std::string::npos || t.disk.find(text) != std::string::npos ||
           t.rpc.find(text) != std::string::npos || t.rdma.find(text) != std::string::npos ||
           Lower(RoleName(t.role)).find(text) != std::string::npos;
  }
};

json::object Inventory::Page(Query query) const {
  constexpr size_t kPage = 100;
  const Filter f(query);
  const auto& cat = *source_->catalog;
  json::array nodes, targets;
  json::object samples, roles;
  Totals filtered;
  size_t matches = 0;
  // Unfiltered pages use precomputed totals and direct offsets. A search
  // scans only its scope and includes matches beyond the returned page.
  auto page = [&](size_t count, const Totals& totals, auto match, auto append) {
    if (f.state.empty() && f.text.empty()) {
      matches = count;
      filtered = totals;
      for (size_t i = std::min<size_t>(count, f.offset); i < count && i - f.offset < kPage; ++i) append(i);
      return;
    }
    for (size_t i = 0; i < count; ++i) {
      auto* s = match(i);
      if (!s || !f.Accept(*s)) continue;
      if (matches >= f.offset && matches - f.offset < kPage) append(i);
      ++matches;
      filtered.Add(*s);
    }
  };
  const auto& cs = roles_.at("cs").totals;
  json::value process;
  if (f.mode == "summary") {
    if (!query["process"].empty()) {
      try {
        process = json::object{{"instance", source_->Route(query["process"], at_, age_).Instance()}};
      } catch (const HttpError& e) {
        process = json::object{{"problem", e.what()}};
      }
    }
  } else if (f.mode == "nodes") {
    page(
        ordered_.size(), cs,
        [&](size_t i) -> const Totals* {
          auto& [id, n] = *ordered_[i];
          if (id.find(f.text) != std::string::npos || n.host.find(f.text) != std::string::npos ||
              std::any_of(n.disks.rows.begin(), n.disks.rows.end(),
                          [&](size_t r) { return f.Matches(cat.targets[r]); }))
            return &n.disks.totals;
          return nullptr;
        },
        [&](size_t i) {
          auto& [id, n] = *ordered_[i];
          auto row = n.disks.totals.Json();
          row["node"] = id;
          row["host"] = n.host;
          row["seen"] = Timestamp(n.seen);
          nodes.emplace_back(std::move(row));
        });
  } else {
    const Group* g = f.role.empty() ? &all_ : &roles_.at(f.role);
    if (!f.node.empty()) {
      auto it = nodes_.find(f.node);
      g = it == nodes_.end() ? nullptr : &it->second.disks;
    }
    if (g)
      page(
          g->rows.size(), g->totals,
          [&](size_t i) {
            auto row = g->rows[i];
            return f.Matches(cat.targets[row]) ? &measurements_[row] : nullptr;
          },
          [&](size_t i) {
            auto row = g->rows[i];
            auto& t = cat.targets[row];
            targets.emplace_back(t.Json());
            if (measurements_[row].live && !measurements_[row].unknown)
              samples[t.Key()] = source_->FindSample(t.Key())->fields;
          });
  }
  for (auto& [role, g] : roles_) roles[role] = g.totals.Json();
  json::object counts{{"nodes", nodes_.size()},
                      {"cs", cs.registered},
                      {"ms", roles_.at("ms").totals.registered},
                      {"coordinator", roles_.at("coordinator").totals.registered},
                      {"live_disks", cs.live},
                      {"sampled_disks", cs.sampled},
                      {"affected_nodes", affected_}};
  auto problem = !live_ && source_->problem.empty() ? "Waiting for a current Coordinator directory" : source_->problem;
  return {{"catalog", cat.Json(std::move(targets))},
          {"samples", std::move(samples)},
          {"nodes", std::move(nodes)},
          {"filtered", filtered.Json()},
          {"matches", matches},
          {"page_size", kPage},
          {"live", live_},
          {"problem", problem},
          {"process", std::move(process)},
          {"roles", std::move(roles)},
          {"counts", std::move(counts)},
          {"as_of", Timestamp(at_)},
          {"used_bytes", cs.used},
          {"usable_bytes", cs.usable}};
}
}  // namespace kyte::admin
