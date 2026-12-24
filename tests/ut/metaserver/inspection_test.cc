#include <cassert>

#include "metaserver/metadata_gc.h"
#include "protocol/blob_inspection.h"
#include "ut/common/metaserver_fixture.h"

namespace kytestore::tests::metaserver_service {
using namespace meta_fixture;
using kyte::protocol::BlobInspection;

static BlobInspection ById(BlobId id) {
  BlobInspection q;
  q.cluster = id.high;
  q.key.resize(KYTESTORE_BLOB_ID_TEXT_SIZE);
  kytestore::SystemUtil::FormatStorageId(id.high, id.low, q.key.data());
  return q;
}

static void InspectionWireContract() {
  BlobInspection q{UINT64_MAX, UINT64_MAX, {}, UINT16_MAX, "/?&% \"\\\n"};
  q.key.push_back(char(255));
  q.key.resize(KYTESTORE_BLOB_NAME_MAX_BYTES, 'a');
  BlobInspection parsed;
  assert(q.Valid() && BlobInspection::Parse(q.Path(), parsed));
  assert(parsed.key == q.key && parsed.cluster == q.cluster && parsed.offset == q.offset &&
         parsed.namespace_id == q.namespace_id);
  q.key.push_back('x');
  assert(!q.Valid() && !BlobInspection::Parse(q.Path(), parsed));
  q.key = std::string("a\0b", 3);
  assert(!q.Valid() && !BlobInspection::Parse(q.Path(), parsed));
  q.key = "foo";
  q.stamp = "123.4";
  assert(!q.Valid());
  q = ById({7, UINT64_MAX});
  q.stamp = "123.18446744073709551615";
  assert(BlobInspection::Parse(q.Path(), parsed) && parsed.stamp == q.stamp);
  for (auto text :
       {"", "/api/blob/v1/", "/api/blob/v1/7/1//1/61", "/api/blob/v1/7/0/-/65536/61", "/api/blob/v1/7/0/-/0/61",
        "/api/blob/v1/0/0/-/1/61", "/api/blob/v1/7/0/-/1/ff0", "/api/blob/v1/7/0/-/1/ag", "/api/blob/v1/7/0/-/1/00",
        "/api/blob/v1/7/0/-/1/", "/api/blob/v1/7/18446744073709551616/-/1/ff", "/api/blob/v1/-1/0/-/1/41"})
    assert(!BlobInspection::Parse(text, parsed));
  for (auto stamp : {"1", "x.2", "1.", "2.4.7", "0.2", "3.-2"}) {
    q.stamp = stamp;
    assert(!q.Valid());
  }
}

static void InspectionPaging() {
  Fixture f;
  const auto id = f.SeedSealedGroup("a/?&# +");
  auto q = ById(id);
  std::string body;
  const auto inspect = [&](auto expected) {
    body = "discard";
    assert(f.a->InspectBlob(q, body).code == expected);
    assert(body.empty() == (expected != KYTESTORE_OK));
  };
  const auto has = [&](std::string_view field) { return body.find(field) != body.npos; };
  q.cluster++;
  inspect(KYTESTORE_INVALID_ARGUMENT);
  q = ById({id.high, id.low + 1});
  inspect(KYTESTORE_NOT_FOUND);
  q = {id.high, 0, {}, 2, "a/?&# +"};
  inspect(KYTESTORE_NOT_FOUND);
  q.namespace_id = 1;
  f.faults.Once("ms.store.gc_admission", KYTESTORE_BUSY);
  inspect(KYTESTORE_BUSY);
  inspect(KYTESTORE_OK);
  assert(has(R"("name":"a/?&# +")") && has(R"("writer":"closed")") && has(R"("logical":"4096")"));
  q = ById(id);
  RequireCatalogSuccess(f.store.Run(f.call, true, [&](Transaction& tx) -> Status {
    auto b = tx.Required<BlobRecord>({Table::Blob, id.low});
    b.state.sealed_prefix_end = b.state.published_end = 10 * 4096;
    b.state.map_version = 17;
    for (uint64_t i = 501; i <= 510; ++i) MetadataGc::Member(tx, id.low, i, 0);
    for (unsigned i = 0; i < 20; ++i) {
      const auto name = "alias-" + std::to_string(i);
      tx.Put({Table::Alias, id.low, 0, name}, uint64_t{0});
      tx.Put({Table::Name, 1, 0, name}, id.low);
      ++b.state.link_count;
    }
    tx.Put({Table::Blob, id.low}, b);
    auto first = tx.Required<uint64_t>({Table::Mapping, id.low, 0});
    auto g = tx.Required<GroupRecord>({Table::Group, first});
    g.isolated_slots = 1;
    SlotIncident incident;
    incident.slot = 0;
    incident.task_id = 20;
    incident.first_failed_us = 33;
    incident.spare = g.chunk.plan.replicas.back();
    g.incidents.push_back(incident);
    for (unsigned i = 1; i < 10; ++i) {
      g.chunk.plan.blob_start = 4096 * i;
      g.chunk.plan.key.chunk_id = 100 + i;
      g.chunk.plan.key.index = i;
      tx.Put({Table::Group, 100 + i}, g);
      tx.Put({Table::Mapping, id.low, 4096 * i}, uint64_t{100 + i});
    }
    return {};
  }));
  auto batches = f.store.group_read_batches.load();
  q.offset = 123;
  inspect(KYTESTORE_OK);
  assert(f.store.group_read_batches == batches + 1 && has(R"("next":"32768")") && !has(R"("index":"8")"));
  assert(has(R"("stamp":"17.40960")") && has(R"("isolated":true)") && has(R"("spare_disk":)") && has(R"("links":21)") &&
         !has(R"("name":"alias-9")"));
  q.work_group = 501;
  inspect(KYTESTORE_INVALID_ARGUMENT);
  q.stamp = "17.40960";
  BlobInspection parsed;
  assert(BlobInspection::Parse(q.Path(), parsed) && parsed.work_group == 501 && parsed.work_task == 0);
  assert(!BlobInspection::Parse(q.Path() + "/1", parsed));
  inspect(KYTESTORE_OK);
  assert(has(R"("next_work":"509.0")") && has(R"("retired":["501")") && !has(R"("509")"));
  // Collection between requests can remove the first unseen entry.
  RequireCatalogSuccess(f.store.Run(f.call, true, [&](Transaction& tx) -> Status {
    tx.Erase(MetadataGc::MemberKey(id.low, 509, 0));
    return {};
  }));
  q.work_group = 509;
  inspect(KYTESTORE_OK);
  assert(has(R"("next_work":"")") && has(R"("retired":["510"])"));
  q.work_group = 0;
  q.offset = 32768;
  inspect(KYTESTORE_OK);
  assert(has(R"("next":"0")") && has(R"("index":"8")") && !has(R"("index":"7")"));
  q.offset = UINT64_MAX;
  inspect(KYTESTORE_OK);
  assert(has(R"("groups":[])"));
  q.stamp = "17.40961";
  inspect(KYTESTORE_CONFLICT);
  q = ById(id);
  // A stable map_version alone cannot protect an active tail that has grown.
  RequireCatalogSuccess(f.store.Run(f.call, true, [&](Transaction& tx) -> Status {
    auto b = tx.Required<BlobRecord>({Table::Blob, id.low});
    auto g = tx.Required<GroupRecord>({Table::Group, 109});
    g.state = GroupState::Active;
    g.confirmed = 1024;
    b.active = 109;
    b.state.sealed_prefix_end = 9 * 4096;
    tx.Erase({Table::Mapping, id.low, 9 * 4096});
    tx.Put({Table::Group, 109}, g);
    tx.Put({Table::Blob, id.low}, b);
    return {};
  }));
  q.offset = 9 * 4096;
  q.stamp = "17.40960";
  inspect(KYTESTORE_CONFLICT);
  q.stamp.clear();
  inspect(KYTESTORE_OK);
  assert(has(R"("state":"active")") && has(R"("eof":"37888")") && !has(R"("storage_span":)"));
  q.stamp = "17.37888";
  q.group = 109;
  q.slot = 0;
  RequireCatalogSuccess(f.store.Run(f.call, false, [&](Transaction& tx) -> Status {
    q.binding = tx.Required<GroupRecord>({Table::Group, 109}).binding_revision;
    return {};
  }));
  inspect(KYTESTORE_OK);
  assert(has(R"("probe":)") && !has(R"("groups":)"));
  q.offset++;
  inspect(KYTESTORE_CONFLICT);
  q = ById(id);
  RequireCatalogSuccess(f.store.Run(f.call, true, [&](Transaction& tx) -> Status {
    auto g = tx.Required<GroupRecord>({Table::Group, 103});
    ++g.blob.low;
    tx.Put({Table::Group, 103}, g);
    return {};
  }));
  q.offset = 0;
  inspect(KYTESTORE_CORRUPTION);
}

static void SingleUnitObservation() {
  Fixture f;
  const auto id = f.SeedSealedGroup("unit-probe");
  auto q = ById(id);
  size_t tasks = 0;
  const auto count = [](Transaction& tx) { return tx.Keys({Table::Work}, {Table::Work, UINT64_MAX}, 100).size(); };
  RequireCatalogSuccess(f.store.Run(f.call, false, [&](Transaction& tx) -> Status {
    const auto& state = tx.Required<BlobRecord>({Table::Blob, id.low}).state;
    q.group = tx.Required<uint64_t>({Table::Mapping, id.low, 0});
    q.binding = tx.Required<GroupRecord>({Table::Group, q.group}).binding_revision;
    q.stamp = std::to_string(state.map_version) + ".4096";
    tasks = count(tx);
    return {};
  }));
  BlobInspection wire;
  assert(!q.Valid());
  q.slot = 0;
  assert(q.Valid() && BlobInspection::Parse(q.Path(), wire) && q.Path() == wire.Path());
  assert(!BlobInspection::Parse(q.Path() + "/1", wire));
  auto probe = [&](const char* result) {
    std::string body;
    RequireCatalogSuccess(f.a->InspectBlob(q, body));
    assert(body.find(result) != body.npos && body.find("\"groups\"") == body.npos);
    return body;
  };
  f.faults.Once("ms.cs.apply", KYTESTORE_IO_TIMEOUT);
  auto timeout = probe(R"("result":"unconfirmed")");
  assert(timeout.find("readable_end") == timeout.npos);
  auto reply = probe(R"("result":"matched")");
  assert(reply.find(R"("readable_end":"4096")") != reply.npos);
  std::string body;
  q.slot = 3;
  assert(f.a->InspectBlob(q, body).code == KYTESTORE_CONFLICT);
  q.slot = 0;
  ++q.binding;
  assert(f.a->InspectBlob(q, body).code == KYTESTORE_CONFLICT && body.empty());
  --q.binding;
  ++q.offset;
  assert(f.a->InspectBlob(q, body).code == KYTESTORE_CONFLICT);
  q.offset = 0;
  for (auto& [key, unit] : f.chunks.units) ++unit.slot.unique_id;
  probe(R"("result":"changed")");
  f.chunks.units.clear();
  probe(R"("result":"unconfirmed")");
  RequireCatalogSuccess(f.store.Run(f.call, false, [&](Transaction& tx) -> Status {
    assert(count(tx) == tasks);
    const auto& g = tx.Required<GroupRecord>({Table::Group, q.group});
    assert(g.incidents.empty() && !g.isolated_slots && g.binding_revision == q.binding);
    return {};
  }));
}

static void InspectionNamespaces() {
  Fixture f;
  RequireCatalogSuccess(f.a->CreateNamespace(f.Mut(), 42, "training", {}));
  BlobCreateOptions opts{4096, ReplicaType::Replica, "same/name", {}, 1};
  BlobId first{}, second{};
  RequireCatalogSuccess(f.a->CreateBlob(f.Mut(), opts, first));
  opts.namespace_id = 42;
  RequireCatalogSuccess(f.a->CreateBlob(f.Mut(), opts, second));
  RequireCatalogSuccess(f.a->SoftDeleteNamespace(f.Mut(), 42));
  BlobInspection q{first.high, 0, {}, 42, "same/name"};
  std::string body;
  RequireCatalogSuccess(f.b->InspectBlob(q, body));
  assert(body.find(ById(second).key) != body.npos && body.find(ById(first).key) == body.npos);
  assert(body.find(R"("namespace_deleted":true)") != body.npos && body.find(R"("namespace":"training")") != body.npos);
  q.namespace_id = 1;
  RequireCatalogSuccess(f.b->InspectBlob(q, body));
  assert(body.find(ById(first).key) != body.npos && body.find(ById(second).key) == body.npos);
}

static void SparseInspection() {
  Fixture f;
  f.options.unit_capacity = 8U << 20;
  f.Restart();
  constexpr uint64_t n = 256, page = 4082;
  const auto id = f.SeedSealedGroup("sparse-inspection", 4U << 20);
  auto discard = [&](BlobRange range) {
    Decision<AdoptedEnd> receipt;
    RequireCatalogSuccess(f.b->DiscardBlob(f.Mut(), id, f.Guard(id).map_version, {&range, 1}, receipt));
  };
  std::string body;
  discard({(n - 1) * page, n * page});
  RequireCatalogSuccess(f.a->InspectBlob(ById(id), body));
  assert(body.find(R"("discarded_bytes":"1044992")") != body.npos &&
         body.find(R"("eligible_clusters":"1")") != body.npos && body.find(R"("planned_clusters":"0")") != body.npos);
  RequireCatalogSuccess(f.a->Maintain(f.call, 16));
  RequireCatalogSuccess(f.a->InspectBlob(ById(id), body));
  assert(body.find(R"("planned_clusters":"1")") != body.npos);
  discard({0, 4U << 20});
  RequireCatalogSuccess(f.a->InspectBlob(ById(id), body));
  assert(body.find(R"("state":"hole")") != body.npos && body.find(R"("units":[])") != body.npos);
}

void BlobInspectionContract() {
  SparseInspection();
  InspectionNamespaces();
  SingleUnitObservation();
  InspectionWireContract();
  InspectionPaging();
  Fixture f;
  const auto id = f.SeedSealedGroup("same-name");
  auto q = ById(id);
  Decision<std::monostate> removed;
  RequireCatalogSuccess(f.a->DeleteBlob(f.Mut(), id, removed));
  auto replacement = f.SeedSealedGroup("same-name");
  std::string body;
  RequireCatalogSuccess(f.b->InspectBlob(q, body));
  assert(body.find(R"("deleted":true)") != body.npos && body.find(R"("groups":[])") != body.npos);
  RequireCatalogSuccess(f.Pump());
  RequireCatalogSuccess(f.b->InspectBlob(q, body));
  assert(body.find(R"("retired":[")") != body.npos);
  q = {id.high, 0, {}, 1, "same-name"};
  RequireCatalogSuccess(f.b->InspectBlob(q, body));
  assert(body.find(ById(replacement).key) != body.npos && body.find(ById(id).key) == body.npos);
}
}  // namespace kytestore::tests::metaserver_service
