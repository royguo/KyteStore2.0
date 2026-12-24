#include <curl/curl.h>

#include "test_support.h"

namespace kyte::admin::tests {
static void SavedCatalog() {
  auto now = Clock::now();
  auto disk = Disk(now);
  auto cat = Directory(now, disk);
  cat.cluster = std::to_string(UINT64_MAX);
  cat.Add({"coordinator", "", "", "127.0.0.1:9700", "", "", now + 1s, now, "", false});
  Reject([&] { cat.Add(disk); });
  auto saved = cat.Serialize();
  assert(saved.find("\"role\":\"rs\"") != saved.npos);
  auto loaded = Catalog::Restore(saved, cat.cluster);
  assert(loaded.Find(disk.Key())->route == disk.route);
  assert(loaded.Find("coordinator/127.0.0.1:9700"));
  assert(loaded.Serialize() == saved);
  Reject([&] { Catalog::Restore(saved, "8"); });
  auto legacy = R"({"cluster":"7","at":"2026-12-01T01:02:03.123456789Z","targets":[
    {"role":"rs","rpc":"127.0.0.1:12","seen":"1970-01-01T00:00:00Z",
     "expires":"2026-12-01T01:02:10Z","accepts":true}]})";
  assert(Timestamp(Catalog::Restore(legacy, "7").at) == "2026-12-01T01:02:03.123456Z");
  Console c({});
  c.Install(std::move(loaded), false);
  Api api(c);
  assert(!c.Summary({}).at("live").as_bool());
  assert(Get(api, "/api/v1/prometheus/targets").body == "[]");
  assert(Get(api, "/api/v1/process/" + disk.Key() + "/logs").status == 503);
  assert(Get(api, "/metrics").body.find("disk_lease_live{") == std::string::npos);
}

static void SpaceSamples() {
  auto now = Clock::now();
  auto s = std::make_shared<Snapshot>();
  auto catalog = std::make_shared<Catalog>();
  catalog->cluster = "7";
  catalog->at = now;
  for (unsigned i = 1; i <= 6; ++i) {
    auto t = Disk(now, i);
    auto doc = json::parse(Body(t));
    auto& fields = doc.as_object();
    if (i != 3) fields["logical_bytes"] = i == 2 ? 0 : 1;
    if (i != 4) fields["reclaim_bytes"] = 3;
    fields["reclaim_pending"] = 1;
    fields["allocation_bytes"] = 1048576;
    if (i == 5) t.expires = now;
    catalog->Add(t);
    s->samples[t.Key()] = Sample::Parse(t, json::serialize(doc), nullptr, i == 6 ? now - 15s : now);
  }
  s->catalog = catalog;
  s->live = true;
  s->problem.clear();
  auto summary = Inventory(s, now, 10s).Page({{"view", "summary"}});
  const auto& cs = summary.at("roles").at("cs");
  // Disks with missing gauges are valid for the global capacity summary only.
  assert(cs.at("sampled") == 4 && cs.at("accounted") == 2);
  assert(cs.at("allocated_bytes") == 4 && cs.at("logical_bytes") == 1);
  assert(cs.at("reclaim_pending") == 2 && cs.at("reclaim_bytes") == 6);
}

static void DirectoryPages() {
  auto now = Clock::now();
  auto s = std::make_shared<Snapshot>();
  auto cat = std::make_shared<Catalog>();
  cat->at = now;
  cat->cluster = "7";
  // Interleave many nodes across process page boundaries. Node totals must
  // still include every disk, even for an exact match on just one disk.
  for (unsigned i = 0; i < 303; ++i) {
    auto t = Disk(now, i + 1, i % 101 + 1);
    if (i == 0) t.expires = now;
    if (i == 1) t.accepts = false;
    if (i == 2) {
      t.rpc.clear();
      t.rdma = "127.0.0.2:4040";
      t.seen += 1s;
    }
    cat->Add(t);
    if (i != 3) s->samples[t.Key()] = Sample::Parse(t, Body(t), nullptr, now);
  }
  s->catalog = cat;
  s->live = true;
  s->problem.clear();
  Inventory view(s, now, 15s);
  auto summary = view.Page({{"view", "summary"}});
  auto cs = summary.at("roles").at("cs");
  assert(cs.at("registered") == 303 && cs.at("sampled") == 301 && cs.at("used_bytes") == 602 &&
         cs.at("usable_bytes") == 3010);
  assert(cs.at("unknown") == 1 && cs.at("expired") == 1 && cs.at("paused") == 1 &&
         summary.at("counts").at("affected_nodes") == 2);
  auto first = view.Page({{"view", "nodes"}});
  assert(first.at("matches") == 101 && first.at("nodes").as_array().size() == 100);
  auto last = view.Page({{"view", "nodes"}, {"offset", "100"}});
  assert(last.at("nodes").as_array().size() == 1 && last.at("filtered") == cs);
  assert(last.at("nodes").at(0).at("registered") == 3);
  auto hosts = view.Page({{"view", "nodes"}, {"q", ":4040"}});
  assert(hosts.at("matches") == 1 && hosts.at("nodes").at(0).at("host") == "127.0.0.2");
  assert(hosts.at("filtered").at("registered") == 3);
  auto disks = view.Page({{"role", "cs"}, {"node", Id(3)}});
  assert(disks.at("matches") == 3 && disks.at("samples").as_object().size() == 3);
  assert(view.Page({{"state", "missing"}}).at("matches") == 1);
  assert(view.Page({{"state", "expired"}}).at("matches") == 1);
  assert(view.Page({{"state", "unavailable"}}).at("matches") == 1);
  assert(view.Page({{"state", "issues"}}).at("matches") == 2);
  assert(view.Page({{"state", "paused"}}).at("matches") == 1);
  assert(view.Page({{"q", "CHUNKSERVER"}, {"offset", "300"}}).at("catalog").at("targets").as_array().size() == 3);
  assert(view.Page({{"offset", "9999"}}).at("matches") == 303);
  auto targets = s->ScrapeTargets(now, 15s);
  assert(targets.size() == 302 && targets.at(1).at("labels").at("instance") == "127.0.0.2:4040");
  auto metrics = view.Metrics();
  assert(metrics.find("kytestore_admin_disk_lease_pending{") != metrics.npos);
  assert(metrics.find("kytestore_admin_disk_used_bytes{") != metrics.npos);
  assert(!view.Valid(s, now + 8s) && view.Valid(s, now + 7s));
  auto pending = Inventory(s, now + 8s, 15s).Page({{"state", "pending"}});
  assert(pending.at("matches") == 302 && pending.at("samples").as_object().empty());
  Inventory stale(s, now + 15s, 15s);
  assert(stale.Page({}).at("live") == false && stale.Metrics().find("disk_lease_live{") == metrics.npos);
  assert(s->ScrapeTargets(now + 15s, 15s).empty());
  for (auto f : {Query{{"offset", "-1"}}, Query{{"role", "rs"}}, Query{{"state", "bad"}}, Query{{"node", "unknown"}},
                 Query{{"q", std::string(129, 'x')}}, Query{{"view", "summary"}, {"offset", "1"}},
                 Query{{"view", "nodes"}, {"role", "ms"}}, Query{{"state", "offline"}, {"role", "coordinator"}}})
    Reject([&] { view.Page(f); });
}

static void Deadlines() {
  auto now = Clock::now();
  auto disk = Disk(now);
  auto cat = Directory(now, disk);
  assert(cat.Delay(now, 30s) == 4s && cat.Delay(now + 2s, 30s) == 3s && cat.Delay(now + 8s, 30s) == 250ms);
  Snapshot s;
  s.catalog = std::make_shared<Catalog>(cat);
  s.live = true;
  auto second = Directory(now + 8s, disk);
  auto h = s.NextHistory(second, 15s).at(disk.disk);
  assert(h.losses == 1 && h.seconds == 8);
  second.targets[0].policy = "offline";
  assert(s.NextHistory(second, 15s).at(disk.disk).seconds == 0);
  second.targets[0].policy = "active";
  assert(s.NextHistory(second, 5s).at(disk.disk).losses == 0);
  s.live = false;
  assert(s.NextHistory(second, 15s).at(disk.disk).losses == 0);
  second.cluster = "8";
  assert(s.NextHistory(second, 15s).empty());

  auto sample = Sample::Parse(disk, Body(disk), nullptr, now);
  assert(!sample.fields.contains("other"));
  auto repeat = Sample::Parse(disk, Body(disk), &sample, now + 10s);
  assert(repeat.received == now);
  for (auto key : {"node_id", "disk_id", "role", "sample_current", "sample_ms"}) {
    auto value = json::parse(Body(disk));
    value.as_object().erase(key);
    Reject([&] { Sample::Parse(disk, json::serialize(value), nullptr, now); });
  }
  auto pub = std::make_shared<Snapshot>();
  disk.expires = now + 60s;
  pub->catalog = std::make_shared<Catalog>(Directory(now + 10s, disk));
  pub->live = true;
  pub->samples[disk.Key()] = repeat;
  assert(Inventory(pub, now + 14s, 15s).Page({}).at("used_bytes") == 2);
  assert(Inventory(pub, now + 15s, 15s).Page({}).at("used_bytes") == 0);
  for (auto capacity : {std::optional<uint64_t>{}, std::optional<uint64_t>{0}, std::optional<uint64_t>{1}}) {
    pub->samples.at(disk.Key()).usable = capacity;
    assert(Inventory(pub, now + 14s, 15s).Metrics().find("disk_used_bytes{") == std::string::npos);
  }
}

static void PerformanceSamples() {
  auto now = Clock::now();
  auto query = Performance::QueryFor("7411");
  assert(query.find("kyte_cluster=\"7411\"") != query.npos && query.find("sum by(le,operation)") != query.npos);
  auto sample = Performance::Parse("7411", R"({"status":"success","data":{"resultType":"vector","result":[
    {"metric":{"stat":"up"},"value":[1,"2"]},
    {"metric":{"stat":"completed","operation":"read"},"value":[1,"0"]},
    {"metric":{"stat":"p99","operation":"read"},"value":[1,"NaN"]},
    {"metric":{"stat":"p99","operation":"append"},"value":[1,"0.003"]}
  ]}})",
                                   now);
  auto data = sample.Current("7411", now);
  assert(data.at("operations").at("read").as_object().size() == 1);
  assert(data.at("operations").at("append").at("p99") == 0.003);
  assert(data.at("scrapes").at("up") == 2.0);
  assert(sample.Current("7412", now).is_null() && sample.Current("7411", now + 45s).is_null());
  Reject([&] { Performance::Parse("7", R"({"status":"success","data":{"resultType":"matrix"}})", now); });
}
}  // namespace kyte::admin::tests
int main() {
  using namespace kyte::admin::tests;
  assert(curl_global_init(CURL_GLOBAL_DEFAULT) == CURLE_OK);
  SavedCatalog();
  DirectoryPages();
  SpaceSamples();
  Deadlines();
  PerformanceSamples();
  TestNetwork();
  TestDeployment();
  curl_global_cleanup();
}
