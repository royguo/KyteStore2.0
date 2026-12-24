#include "api.h"
#include "protocol/blob_inspection.h"

namespace kyte::admin {
using protocol::BlobInspection;

static BlobInspection Lookup(const Query& args, const std::string& cluster) {
  BlobInspection q;
  if (!BlobInspection::Number(cluster, q.cluster) || !q.cluster) throw HttpError(503, "Cluster not discovered");
  uint64_t ns = 0;
  for (const auto& [key, value] : args) {
    if (key == "id" || key == "name")
      q.key = value;
    else if (key == "stamp" && !value.empty())
      q.stamp = value;
    else if ((key == "work_from" && BlobInspection::Pair(value, q.work_group, q.work_task)) ||
             (key == "group" && BlobInspection::Number(value, q.group) && q.group) ||
             (key == "binding" && BlobInspection::Number(value, q.binding) && q.binding) ||
             (key == "slot" && BlobInspection::Number(value, q.slot.emplace())))
      continue;
    else if (key == "offset" && BlobInspection::Number(value, q.offset))
      continue;
    else if (key == "namespace_id" && BlobInspection::Number(value, ns) && ns && ns <= UINT16_MAX)
      q.namespace_id = static_cast<uint16_t>(ns);
    else
      throw HttpError(400, "Invalid Blob lookup parameter");
  }
  if (args.contains("id") == args.contains("name") || args.contains("name") != bool(ns) || !q.Valid())
    throw HttpError(400, "Use a Blob ID from this cluster or a namespace ID and exact name");
  return q;
}

// Join the bounded mapping page to the last confirmed directory in memory. Never poll
// one CS per unit. An absent record or a stale sample is not evidence of Chunk loss.
static json::object Bindings(const Snapshot& snapshot, const json::array& groups, Time now, Millis age) {
  json::object disks;
  for (const auto& g : groups) {
    for (const auto& unit : g.at("units").as_array()) {
      std::string disk(unit.at("disk").as_string());
      if (disks.contains(disk)) continue;
      auto key = "cs/" + disk;
      const auto* t = snapshot.catalog->Find(key);
      if (!t) continue;
      json::object row{
          {"node", t->node},          {"rpc", t->rpc},         {"rdma", t->rdma},           {"policy", t->policy},
          {"live", t->expires > now}, {"accepts", t->accepts}, {"seen", Timestamp(t->seen)}};
      auto* sample = snapshot.FindSample(key);
      if (t->expires > now && sample && sample->received + age > now) {
        row["sample"] = sample->fields;
        row["received"] = Timestamp(sample->received);
      }
      disks[disk] = std::move(row);
    }
  }
  return disks;
}

Response Api::Blob(const Query& args) {
  const auto now = Clock::now();
  const auto age = console_.Settings().Freshness();
  auto original = console_.Read();
  if (!original->Confirmed(now, age)) throw HttpError(503, "Coordinator directory unconfirmed");
  auto q = Lookup(args, original->catalog->cluster);
  unsigned attempts = 0;
  for (const auto& ms : original->catalog->targets) {
    if (ms.role != "ms" || ms.route.empty() || ms.expires <= Clock::now()) continue;
    // An explicit CS observation may issue only one metadata RPC. Do not replay an ambiguous timeout.
    if (++attempts > (q.slot ? 1U : 2U)) break;
    Response remote;
    try {
      remote = Remote(ms, q.Path(), 2 << 20, 1500ms);
    } catch (const HttpError&) {
      continue;
    }
    auto current = console_.Read();
    const auto received = Clock::now();
    if (!current->Confirmed(received, age) || current->interrupted != original->interrupted ||
        current->catalog->cluster != original->catalog->cluster ||
        !ms.SameOwner(current->catalog->Find(ms.Key()), received))
      throw HttpError(409, "MetaServer registration changed. Repeat the lookup.");
    // An older dashboard returns a generic 404 for every unknown path. Only the
    // inspector's explicit response can establish absence in this catalog.
    if (remote.status == 404 && remote.body == R"({"error":"not_found"})")
      throw HttpError(404, "Blob not found. Check the namespace, name or ID.");
    if (remote.status == 409) throw HttpError(409, "Blob map changed. Refresh from the first page.");
    if (remote.status == 429) throw HttpError(429, "MetaServer busy. Retry shortly.");
    if (remote.status == 503 && remote.body == R"({"error":"inconsistent_catalog"})")
      throw HttpError(502, "Inconsistent Blob catalog. Inspect the MetaServer log.");
    if (remote.status != 200) continue;
    try {
      auto doc = json::parse(remote.body);
      auto& obj = doc.as_object();
      const std::string id(obj.at("id").as_string());
      uint64_t high, low;
      if (!kytestore::SystemUtil::ParseStorageId(id, high, low) || high != q.cluster || !low ||
          obj.at("cluster").as_string() != current->catalog->cluster ||
          obj.at("namespace_id").to_number<uint16_t>() != kytestore_blob_namespace_id({high, low}) ||
          (q.namespace_id ? q.namespace_id != kytestore_blob_namespace_id({high, low}) : id != q.key) ||
          (!q.stamp.empty() && obj.at("stamp").as_string() != q.stamp))
        throw HttpError(502, "Blob identity changed during inspection");
      if (q.slot) {
        const auto& probe = obj.at("probe").as_object();
        if (probe.at("slot").to_number<uint64_t>() != *q.slot ||
            probe.at("group").as_string() != std::to_string(q.group) ||
            probe.at("binding").as_string() != std::to_string(q.binding))
          throw HttpError(502, "Unexpected CS observation");
      } else {
        obj["disks"] = Bindings(*current, obj.at("groups").as_array(), received, age);
      }
      obj["source"] = ms.rpc;
      obj["instance"] = ms.Instance();
      obj["received"] = Timestamp(received);
      return Response::Json(obj);
    } catch (const HttpError&) {
      throw;
    } catch (const std::exception&) {
      throw HttpError(502, "Invalid MetaServer inspection response");
    }
  }
  throw HttpError(503, "No live MetaServer with Blob inspection available");
}
}  // namespace kyte::admin
