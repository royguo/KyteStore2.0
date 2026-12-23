#include "resources.h"

#include <sched.h>
#include <sys/mman.h>
#include <sys/resource.h>

#include <future>
#include <thread>

#include "../check.h"
#include "protocol.h"
#include "sdk/io/batch.h"
#include "sdk/io/rename.h"
#include "server/sizing.h"

namespace neofs::test {
static void ExtentCacheBudget() {
  constexpr auto gib = 1024 * kMiB;
  Options o;
  Resources r;
  o.resources = {8, 16 * gib};
  ResourceLimits host{8, 8 * gib};
  OK(SizeResources(o, host, false, r));
  CHECK(r.client.extent_cache_capacity_bytes == gib && r.client.resources.memory_bytes == 8 * gib);
  CHECK(r.work_bytes == 4 * gib);
  CHECK(r.client.streams.read_budget_bytes == 64 * kMiB && r.client.streams.write_budget_bytes == 64 * kMiB);
  {
    auto custom = o;
    custom.resources.memory_bytes = 128 * kMiB;
    Resources stream;
    custom.streams.read_budget_bytes = 31 * kMiB;
    OK(SizeResources(custom, host, false, stream));
    CHECK(stream.client.streams.write_budget_bytes == kMiB);
    custom.streams.write_budget_bytes = kMiB + 1;
    CHECK(SizeResources(custom, host, false, stream).code == KYTESTORE_INVALID_ARGUMENT);
    custom.streams.write_budget_bytes = 0;
    custom.streams.read_ahead_bytes = 0;
    OK(SizeResources(custom, host, false, stream));
    CHECK(stream.client.streams.write_budget_bytes == 0);
    custom.streams.write_buffer_bytes = kMaxFileBytes + 1;
    CHECK(SizeResources(custom, host, false, stream).code == KYTESTORE_INVALID_ARGUMENT);
  }
  kytestore::SdkOptions blob;
  auto within_budget = [&] {
    r.ConfigureBlob(blob);
    CHECK(r.work_bytes + 2 * (r.work_bytes / 8) + blob.max_memory_bytes + r.client.extent_cache_capacity_bytes <=
          r.bytes);
    CHECK(blob.max_memory_bytes >= 16 * kMiB && r.work_bytes >= 32 * kMiB);
  };
  within_budget();
  o.extent_cache_capacity_bytes = 5 * gib;
  OK(SizeResources(o, host, false, r));
  CHECK(r.client.extent_cache_capacity_bytes == 5 * gib && r.work_bytes < 4 * gib);
  within_budget();
  o.extent_cache_capacity_bytes = 8 * gib - 56 * kMiB;
  OK(SizeResources(o, host, false, r));
  CHECK(r.work_bytes == 32 * kMiB && r.client.max_reads_per_rpc == 64 && r.parallelism == 4);
  within_budget();
  ++o.extent_cache_capacity_bytes;
  auto over = SizeResources(o, host, false, r);
  CHECK(over.code == KYTESTORE_INVALID_ARGUMENT &&
        over.message.find("extent_cache_capacity_bytes") != std::string::npos);
  o.extent_cache_capacity_bytes = UINT64_MAX;
  CHECK(SizeResources(o, host, false, r).code == KYTESTORE_INVALID_ARGUMENT);
  o.cache_extents = false;
  OK(SizeResources(o, host, false, r));
  CHECK(!r.client.extent_cache_capacity_bytes && r.work_bytes == 4 * gib);
  within_budget();
  o.cache_extents = true;
  OK(SizeResources(o, host, true, r));
  CHECK(!r.client.extent_cache_capacity_bytes && r.work_bytes == 4 * gib);

  // At the minimum SDK size the default still leaves all IO limits intact.
  o.resources = {1, 64 * kMiB};
  o.extent_cache_capacity_bytes = 0;
  OK(SizeResources(o, host, false, r));
  CHECK(r.client.extent_cache_capacity_bytes == 8 * kMiB);
  within_budget();
  o.extent_cache_capacity_bytes = 1;
  OK(SizeResources(o, host, false, r));
  CHECK(r.client.extent_cache_capacity_bytes == 1 && r.work_bytes == 32 * kMiB);
  o.extent_cache_capacity_bytes = 8 * kMiB + 1;
  o.coordinator_endpoints = "127.0.0.1:1";
  Client client;
  CHECK(client.Open(o).code == KYTESTORE_INVALID_ARGUMENT);
  CHECK(!client.GetClientStats().settings.extent_cache_capacity_bytes);
}

static void Plans() {
  Options o;
  for (auto count : {0u, kMaxLookupRpcItems + 1}) {
    Client sdk;
    Options bad;
    bad.resources = {2, 128 * kMiB};
    bad.coordinator_endpoints = "127.0.0.1:1";
    bad.max_lookups_per_rpc = count;
    CHECK(sdk.Open(bad).code == KYTESTORE_INVALID_ARGUMENT);
    CHECK(!sdk.GetClientStats().peer_rpcs);
  }
  for (auto count : {0u, kMaxReadRpcItems + 1}) {
    Client sdk;
    Options bad;
    bad.resources = {2, 128 * kMiB};
    bad.coordinator_endpoints = "127.0.0.1:1";
    bad.max_reads_per_rpc = count;
    CHECK(sdk.Open(bad).code == KYTESTORE_INVALID_ARGUMENT);
    CHECK(!sdk.GetClientStats().peer_rpcs);
  }
  Resources r;
  ResourceLimits host{8, 4ull << 30};
  o.coordinator_endpoints = "127.0.0.1:1";
  for (auto missing : {ResourceLimits{}, ResourceLimits{1, 0}, ResourceLimits{0, 256 * kMiB}}) {
    o.resources = missing;
    Client client;
    auto invalid = client.Open(o);
    CHECK(invalid.code == KYTESTORE_INVALID_ARGUMENT && invalid.message.find("resources") != std::string::npos);
    CHECK(client.GetClientStats().settings.resources.memory_bytes == 0);
    CHECK(SizeResources(o, host, true, r).code == KYTESTORE_INVALID_ARGUMENT);
  }
  o.resources = {8, 128 * kMiB};
  OK(SizeResources(o, host, false, r));
  CHECK(r.client.max_reads_per_rpc == 128 && r.client.max_lookups_per_rpc == 256);
  CHECK(r.client.async_read_depth == 512 && r.client.async_read_workers == 2 * r.connections.blob_io_threads);
  CHECK(r.client.ingest_rpc_bytes == kMaxIngestRpcBytes && r.client.ingest_rpc_files == kMaxIngestRpcFiles);
  auto manual = o;
  manual.resources = {24, 4096 * kMiB};
  Resources large;
  OK(SizeResources(manual, manual.resources, false, large));
  CHECK(large.client.async_read_workers == 16 && large.client.async_write_workers == 10);
  auto deep = manual;
  deep.async_read_depth = 2048;
  OK(SizeResources(deep, deep.resources, false, large));
  CHECK(large.client.async_read_workers == 20 && large.client.async_write_workers == 10);
  CHECK(large.client.async_read_workers + large.client.async_write_workers + 2 == large.max_calls);
  auto shallow = manual;
  shallow.async_read_depth = 128;
  OK(SizeResources(shallow, shallow.resources, false, large));
  CHECK(large.client.async_read_workers == 8);
  // Size the queue from the effective CPU budget, including a smaller host.
  const ResourceLimits small_host{4, 8ull << 30};
  OK(SizeResources(shallow, small_host, false, large));
  CHECK(large.client.resources.cpu_cores == 4 && large.client.async_read_workers == 2);
  auto small = shallow;
  small.resources = small_host;
  OK(SizeResources(small, host, false, large));
  CHECK(large.client.async_read_workers == 2);
  small.async_read_depth = 512;
  OK(SizeResources(small, host, false, large));
  CHECK(large.client.async_read_workers == 8);
  small.async_read_depth = 128;
  small.async_read_workers = 4;
  OK(SizeResources(small, host, false, large));
  CHECK(large.client.async_read_workers == 4);
  small.async_read_workers = 0;
  small.max_reads_per_rpc = 32;
  OK(SizeResources(small, host, false, large));
  CHECK(large.client.async_read_workers == 4);
  // A tighter IO or thread budget still wins over the target batch size.
  auto narrow = shallow;
  narrow.connections.blob_max_inflight_rpcs = 3;
  OK(SizeResources(narrow, manual.resources, false, large));
  CHECK(large.client.async_read_workers == 3);
  narrow.connections = {};
  narrow.connections.blob_io_threads = 4;
  OK(SizeResources(narrow, manual.resources, false, large));
  CHECK(large.client.async_read_workers == 4);
  auto middle = manual;
  middle.async_read_depth = 512;
  OK(SizeResources(middle, manual.resources, false, large));
  CHECK(large.client.async_read_workers == 16);
  shallow.max_reads_per_rpc = 8;
  OK(SizeResources(shallow, shallow.resources, false, large));
  CHECK(large.client.async_read_workers == 16);
  shallow.async_read_workers = 24;
  OK(SizeResources(shallow, shallow.resources, false, large));
  CHECK(large.client.async_read_workers == 24);
  auto constrained = manual;
  constrained.connections.blob_max_inflight_rpcs = 1;
  OK(SizeResources(constrained, manual.resources, false, large));
  CHECK(large.client.async_read_workers == 1 && large.client.async_write_workers == 1);
  constrained.connections.blob_max_inflight_rpcs = 8;
  constrained.async_read_workers = 24;
  constrained.async_write_workers = 16;
  OK(SizeResources(constrained, manual.resources, false, large));
  CHECK(large.client.async_read_workers == 8 && large.client.async_write_workers == 8);
  constrained.connections.blob_max_inflight_rpcs = 0;
  constrained.batch_parallelism = 1;
  OK(SizeResources(constrained, manual.resources, false, large));
  CHECK(large.client.async_read_workers == 24 && large.client.async_write_workers == 16);
  CHECK(large.parallelism == 1 && large.client.publication_workers >= 2);
  manual.async_read_depth = 3;
  OK(SizeResources(manual, manual.resources, false, large));
  CHECK(large.client.async_read_workers == 2);
  manual.async_read_depth = 37;
  manual.async_read_workers = 2;
  manual.max_reads_per_rpc = 3;
  manual.max_lookups_per_rpc = 77;
  manual.max_calls = 7;
  Resources overridden;
  OK(SizeResources(manual, host, false, overridden));
  CHECK(overridden.client.async_read_depth == 37 && overridden.client.async_read_workers == 2 &&
        overridden.client.max_reads_per_rpc == 3 && overridden.client.max_lookups_per_rpc == 77 &&
        overridden.max_calls == 7);
  manual.max_calls = 1;
  OK(SizeResources(manual, host, false, overridden));
  CHECK(overridden.client.async_read_workers == 1);
  manual.max_calls = 0;
  CHECK(SizeResources(manual, host, false, overridden).code == KYTESTORE_INVALID_ARGUMENT);
  manual.max_calls = 33;
  CHECK(SizeResources(manual, host, false, overridden).code == KYTESTORE_INVALID_ARGUMENT);
  CHECK(r.parallelism == 8 && r.work_bytes == 64 * kMiB && r.connections.peer_workers == 1);
  CHECK(16 * (kMiB + sdk::internal::kIngestItemBytes * kMaxIngestBatch) <= r.work_bytes);
  auto client = r.MakePeerOptions(o);
  CHECK(client.max_per_peer == r.max_calls + r.parallelism && client.max_outbound >= client.max_per_peer);
  CHECK(client.read_only && client.route_cache_ms == 0);
  o.resources = {1, 64 * kMiB};
  o.batch_parallelism = 16;
  OK(SizeResources(o, host, false, r));
  CHECK(r.client.max_reads_per_rpc == 64 && r.client.max_lookups_per_rpc == 128 && r.client.async_read_workers == 1 &&
        r.client.async_read_depth == 64);
  CHECK(r.client.ingest_rpc_bytes == 2 * kMiB && r.client.ingest_rpc_files == 128);
  CHECK(r.parallelism == 1 && r.max_calls == 16 && r.work_bytes == 32 * kMiB);
  CHECK(kMiB + sdk::internal::kRenameItemBytes * kMaxRenameBatch <= r.work_bytes);
  kytestore::SdkOptions b;
  r.ConfigureBlob(b);
  CHECK(b.read_timeout_ms == 1500 && 3 * b.read_timeout_ms < kTimeoutMs);
  CHECK(b.write_timeout_ms == 3000 && b.write_timeout_ms < kTimeoutMs);
  CHECK(b.max_memory_bytes == 16 * kMiB && b.io_threads == 1 && b.max_inflight_rpcs == 8);
  o.resources.cpu_cores = 4;
  OK(SizeResources(o, host, false, r));
  r.ConfigureBlob(b);
  CHECK(b.max_memory_bytes == 16 * kMiB && b.io_threads == 1);
  o.resources.memory_bytes = 128 * kMiB;
  OK(SizeResources(o, host, false, r));
  r.ConfigureBlob(b);
  kytestore::BlobSdkRuntime::Plan limits{};
  OK(kytestore::Sdk::PlanRuntime(b, limits));
  CHECK(b.max_memory_bytes == 32 * kMiB && b.io_threads == limits.io_threads);
  CHECK(b.io_threads + limits.control_threads <= r.cores && b.connections_per_disk == limits.connections_per_disk);
  CHECK(SizeResources(o, host, true, r).code == KYTESTORE_INVALID_ARGUMENT);
  o.resources = {6, 4ull << 30};
  OK(SizeResources(o, {2, 512 * kMiB}, true, r));
  CHECK(r.parallelism == 2 && r.connections.peer_workers == 8 && r.bytes == 512 * kMiB);
  auto peer = r.MakePeerOptions(o);
  CHECK(!peer.read_only);
  CHECK(peer.workers == 8 && peer.max_inbound >= peer.workers && peer.max_outbound >= peer.max_per_peer);
  r.ConfigureBlob(b);
  OK(kytestore::Sdk::PlanRuntime(b, limits));
  CHECK(limits.io_threads == 2 && limits.control_threads == 0);
  OK(SizeResources(o, {2, 1024 * kMiB}, true, r));
  CHECK(r.connections.peer_workers == 16);
  o.connections.peer_workers = 1;
  OK(SizeResources(o, {2, 1024 * kMiB}, true, r));
  CHECK(r.connections.peer_workers == 1);
  o.connections.peer_workers = 0;
  o.batch_parallelism = 17;
  CHECK(SizeResources(o, host, false, r).code == KYTESTORE_INVALID_ARGUMENT);
}

static void Connections() {
  constexpr ResourceLimits host{16, 8ull << 30};
  Options o;
  o.resources = {2, 1024 * kMiB};
  o.ipv4 = 0x7f000002;
  o.port = 2233;
  Resources r;
  // The pool must accommodate independent edits to the same participant and
  // recovery of an older decision. Shard discovery happens after this plan.
  OK(SizeResources(o, host, true, r));
  const auto owner = r.MakePeerOptions(o);
  CHECK(!owner.read_only && owner.workers == 16 && owner.max_per_peer == 17);
  CHECK(owner.max_outbound == 64 && owner.max_inbound == 256);
  CHECK(owner.port == o.port && owner.bind_ipv4 == o.ipv4 && owner.advertise_ipv4 == o.ipv4);
  CHECK(!owner.route_cache_ms && owner.timeout_ms == kTimeoutMs && owner.max_message_bytes == kMessageBytes);
  kytestore::SdkOptions blob;
  r.ConfigureBlob(blob);
  CHECK(blob.cpu_budget == 2 && blob.io_threads == 2 && blob.max_inflight_rpcs == 64 &&
        blob.connections_per_disk == 12);
  // Both client workers can run control and data operations.
  OK(SizeResources(o, host, false, r));
  r.ConfigureBlob(blob);
  CHECK(blob.cpu_budget == 2 && blob.io_threads == 2 && blob.connections_per_disk == 12);
  o.connections.blob_io_threads = 3;
  CHECK(SizeResources(o, host, false, r).code == KYTESTORE_INVALID_ARGUMENT);
  o.connections = {};
  o.resources = {48, 64ull << 30};
  OK(SizeResources(o, {24, 8ull << 30}, false, r));
  r.ConfigureBlob(blob);
  kytestore::BlobSdkRuntime::Plan runtime{};
  OK(kytestore::Sdk::PlanRuntime(blob, runtime));
  CHECK(blob.cpu_budget == 24 && blob.io_threads == 24 && blob.connections_per_disk == 24);
  CHECK(runtime.max_inflight_rpcs == 768 && blob.max_inflight_rpcs == 768);
  CHECK(runtime.workers_per_disk == 8 && runtime.control_threads == 0 && runtime.max_memory_bytes == 2ull << 30);

  o.shard_count = UINT16_MAX;
  o.resources = {32, 64ull << 30};
  OK(SizeResources(o, {1, 512 * kMiB}, true, r));
  CHECK(r.connections.peer_workers == 8 && r.connections.per_peer == 9 && r.connections.max_outbound == 32);
  OK(SizeResources(o, host, true, r));
  CHECK(r.connections.peer_workers == 32 && r.connections.per_peer == 33 && r.connections.max_outbound == 512);
  o.connections.peer_workers = 7;
  OK(SizeResources(o, host, true, r));
  CHECK(r.connections.per_peer == 8 && r.connections.max_inbound == 112);
  o.connections = {.max_outbound = 2, .max_inbound = 3, .blob_max_inflight_rpcs = 2};
  OK(SizeResources(o, host, true, r));
  CHECK(r.connections.peer_workers == 3 && r.connections.per_peer == 2 && r.connections.blob_connections_per_disk == 2);

  // Explicit per-target limits expand automatic totals. They must never
  // silently override a conflicting explicit total.
  o.connections = {.per_peer = 88, .blob_connections_per_disk = 90};
  OK(SizeResources(o, {1, 512 * kMiB}, true, r));
  CHECK(r.connections.max_outbound == 88 && r.connections.blob_max_inflight_rpcs == 90);
  o.connections = {3, 5, 21, 43, 3, 67, 17};
  for (bool server : {true, false}) {
    OK(SizeResources(o, host, server, r));
    const auto peer = r.MakePeerOptions(o);
    CHECK(peer.read_only == !server && peer.workers == 3 && peer.max_per_peer == 5);
    CHECK(peer.max_outbound == 21 && peer.max_inbound == 43);
    r.ConfigureBlob(blob);
    CHECK(blob.io_threads == 3 && blob.max_inflight_rpcs == 67 && blob.connections_per_disk == 17);
    if (!server) CHECK(r.client.connections.per_peer == 5 && r.client.connections.blob_io_threads == 3);
  }
  for (auto invalid :
       std::initializer_list<sdk::ConnectionSettings>{{.peer_workers = 33},
                                                      {.peer_workers = 4, .max_inbound = 3},
                                                      {.per_peer = 4097},
                                                      {.max_inbound = 4097},
                                                      {.max_outbound = UINT32_MAX},
                                                      {.per_peer = 6, .max_outbound = 5},
                                                      {.blob_io_threads = 65},
                                                      {.blob_max_inflight_rpcs = 65537},
                                                      {.blob_max_inflight_rpcs = 16, .blob_connections_per_disk = 17},
                                                      {.blob_connections_per_disk = UINT32_MAX}}) {
    o.connections = invalid;
    CHECK(SizeResources(o, host, true, r).code == KYTESTORE_INVALID_ARGUMENT);
    CHECK(SizeResources(o, host, false, r).code == KYTESTORE_INVALID_ARGUMENT);
    CHECK(r.connections.per_peer == 5);  // Failed plans never replace the last complete result.
  }
  o.connections = {};
  o.extent_cache_capacity_bytes = host.memory_bytes - 56 * kMiB;
  OK(SizeResources(o, host, false, r));
  CHECK(r.connections.blob_io_threads == 1 && r.connections.blob_connections_per_disk == 6);
  o.connections.blob_io_threads = 2;
  CHECK(SizeResources(o, host, false, r).code == KYTESTORE_INVALID_ARGUMENT);
}

static void ResidentTasks() {
  for (auto mib : {64, 72, 96, 128, 192, 256, 4096}) {
    Options o;
    o.resources = {16, mib * kMiB};
    o.batch_parallelism = o.async_read_workers = o.async_write_workers = 16;
    Resources plan;
    OK(SizeResources(o, o.resources, false, plan));
    kytestore::SdkOptions blob;
    plan.ConfigureBlob(blob);
    kytestore::BlobSdkRuntime::Plan runtime{};
    OK(kytestore::Sdk::PlanRuntime(blob, runtime));
    const auto& c = plan.client;
    CHECK(c.async_read_workers && c.async_write_workers && c.publication_workers >= 2);
    CHECK(3 + c.async_read_workers + c.async_write_workers + c.publication_workers <= runtime.plugin_task_limit);
    if (mib == 64) CHECK(c.async_read_workers == 1 && c.async_write_workers == 1 && c.publication_workers == 2);
    if (mib == 4096) CHECK(c.async_read_workers == 16 && c.async_write_workers == 16 && c.publication_workers == 8);
  }
}

static void TrialProfile() {
  // Production geometry exercised without opening a socket or reserving host memory.
  constexpr ResourceLimits host{64, 512ull << 30};
  Config server;
  server.options.shard_count = 12;
  server.options.resources = {48, 384ull << 30};
  server.options.connections = {.max_inbound = 4096, .blob_max_inflight_rpcs = 1024};
  Resources r;
  OK(SizeServer(server, {}, host, r));
  CHECK(r.connections.max_inbound == 4096 && r.connections.peer_workers == 32);
  CHECK(r.connections.blob_io_threads == 48 && r.connections.blob_max_inflight_rpcs == 1024);
  CHECK(r.connections.blob_connections_per_disk == 24);
  Options o;
  o.resources = {8, 32ull << 30};
  o.async_read_depth = 128;
  o.async_read_workers = 8;
  o.extent_cache_capacity_bytes = 4ull << 30;
  o.connections = {.blob_io_threads = 4, .blob_max_inflight_rpcs = 512, .blob_connections_per_disk = 16};
  OK(SizeResources(o, host, false, r));
  CHECK(r.max_calls == 32 && r.client.async_read_workers == 8 && r.client.async_read_depth == 128);
  CHECK(r.client.ingest_rpc_files == 256 && r.client.ingest_rpc_bytes == (4u << 20));
  CHECK(r.connections.per_peer * 32 <= server.options.connections.max_inbound);
}

static void Owner() {
  Config c;
  const ResourceLimits host{8, 4096 * kMiB};
  Resources r;
  CHECK(!SizeServer(c, {}, host, r).ok());
  for (auto mib : {256u, 511u}) {
    c.options.resources = {1, mib * kMiB};
    auto low = SizeServer(c, {}, host, r);
    CHECK(low.code == KYTESTORE_INVALID_ARGUMENT && low.message.find("512 MiB") != std::string::npos);
  }
  c.options.resources = {1, 512 * kMiB};
  OK(SizeServer(c, {}, host, r));
  CHECK(r.connections.peer_workers == 8 && c.cache_pages == 8192 && c.read_window == 32 && c.read_parallelism == 1);
  CHECK(c.read_group_items == 128 && c.commit_items == 256 && c.commit_bytes == 2 * kMiB);
  c.options.resources = {32, 8192 * kMiB};
  OK(SizeServer(c, {}, host, r));
  CHECK(r.cores == 8 && r.bytes == 4096 * kMiB && c.cache_pages == 65536 && c.read_parallelism == 8);
  CHECK(c.read_group_items == kMaxReadGroupItems && c.commit_bytes == kMaxIngestRpcBytes);
  ServerTuning t{0};
  for (auto cores : {1u, 3u, 4u, 6u, 8u, 24u}) {
    c.options.resources = {cores, 8192 * kMiB};
    OK(SizeServer(c, t, c.options.resources, r));
    CHECK(r.connections.blob_io_threads == cores && r.connections.blob_max_inflight_rpcs == cores * 32);
    CHECK(c.cache_pages == 0 && c.read_parallelism == std::min(cores, 16u));
    Resources client;
    OK(SizeResources(c.options, c.options.resources, false, client));
    CHECK(client.connections.blob_connections_per_disk == r.connections.blob_connections_per_disk);
  }
  c.options.connections.blob_max_inflight_rpcs = 1;
  OK(SizeServer(c, t, host, r));
  CHECK(c.read_parallelism == 1 && r.connections.blob_io_threads == 1 && r.connections.blob_connections_per_disk == 1);
  c.options.connections = {};
  t.cache_pages = 131073;
  CHECK(!SizeServer(c, t, host, r).ok());
  t.cache_pages = 131072;
  OK(SizeServer(c, t, host, r));
  c.options.connections.peer_workers = 33;
  CHECK(!SizeServer(c, t, host, r).ok());
  c.options.connections.peer_workers = 16;
  CHECK(!SizeServer(c, {}, {1, 511 * kMiB}, r).ok());
  c.options.resources = {UINT32_MAX, UINT64_MAX};
  OK(SizeServer(c, {}, {UINT32_MAX, UINT64_MAX}, r));
  CHECK(c.cache_pages == UINT32_MAX && r.connections.peer_workers == 16);
}

static void Process() {
  // This is a dedicated executable. Never change the invoking test runner's limits.
  CHECK(SetProcessLimits({0, 1}).code == KYTESTORE_INVALID_ARGUMENT);
  auto initial = AvailableResources();
  {
    std::promise<void> stop;
    std::thread t([&] { stop.get_future().wait(); });
    CHECK(SetProcessLimits({1, 0}).code == KYTESTORE_BUSY);
    stop.set_value();
    t.join();
  }
  CHECK(AvailableResources().cpu_cores == initial.cpu_cores);
  // A just-exited kernel task may still be visible in /proc.
  Status s;
  for (int i = 0; i < 100; ++i) {
    s = SetProcessLimits({1, 1024 * kMiB});
    if (s.code != KYTESTORE_BUSY) break;
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }
  OK(s);
  struct rlimit space {};
  CHECK(getrlimit(RLIMIT_AS, &space) == 0 && space.rlim_cur <= 1024 * kMiB && space.rlim_max == space.rlim_cur);
  CHECK(mmap(nullptr, 1025 * kMiB, PROT_NONE, MAP_ANONYMOUS | MAP_PRIVATE, -1, 0) == MAP_FAILED && errno == ENOMEM);
  OK(SetProcessLimits({2, 2048 * kMiB}));
  CHECK(AvailableResources().memory_bytes <= 1024 * kMiB);
  std::thread t([] {
    cpu_set_t cpus;
    CHECK(sched_getaffinity(0, sizeof(cpus), &cpus) == 0 && CPU_COUNT(&cpus) == 1);
  });
  t.join();
}
}  // namespace neofs::test

int main() {
  neofs::test::ExtentCacheBudget();
  neofs::test::Plans();
  neofs::test::Connections();
  neofs::test::TrialProfile();
  neofs::test::ResidentTasks();
  neofs::test::Owner();
  neofs::test::Process();
  std::puts("Resource sizing, process limits and thread inheritance passed");
}
