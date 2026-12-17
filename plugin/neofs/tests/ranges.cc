// Validate the client planner, wire limits, FIFO execution and reply scatter
// together with a durable in-process store. The cluster probe adds redirection.
#include "sdk/io/ranges.h"

#include "index/filesystem.h"
#include "memory.h"
#include "server/request_group.h"

namespace neofs::test {
namespace {
void WriteContract() {
  Request r{Op::PWrite, 65536, "_"};
  r.direct = true;
  r.token = 11;
  for (unsigned i = 0; i < kMaxBatch; ++i)
    r.batch.emplace_back(WriteOffset(i * kMaxFileBytes), std::string(kMaxFileBytes, static_cast<char>(i)));
  OK(Validate(r, 0, 2));
  Job first, second, partial, barrier;
  first.request = second.request = partial.request = r;
  second.request.parent += 65536;
  partial.request.batch.front().name = WriteOffset(1);
  barrier.request = {Op::PRead, kRoot, "barrier"};
  GroupPolicy policy(0, 2 * kMaxBatch);
  CHECK(policy.Count({&first, &second, &first}) == 2);
  CHECK(policy.Count({&first, &partial}) == 1);
  CHECK(policy.Count({&partial, &first}) == 1);
  CHECK(policy.Count({&first, &barrier, &second}) == 1);
  CHECK(GroupPolicy(0, 2 * kMaxBatch, kMaxRangeBytes).Count({&first, &second}) == 1);
  auto wire = EncodeRequest(r);
  Request decoded;
  CHECK(DecodePeerRequest(wire, decoded) && decoded.WriteBatch());
  OK(Validate(decoded, 0, 2));
  CHECK(decoded.batch.front().data.empty() && decoded.batch.back().Bytes() == r.batch.back().Bytes());
  CHECK(EncodeRequest(decoded) == wire);
  auto wrong_version = wire;
  wrong_version[3] = EncodeRequest({Op::PWrite})[3];
  CHECK(!DecodePeerRequest(wrong_version, decoded));
  CHECK(!DecodePeerRequest(std::string_view(wire).substr(0, wire.size() - 1), decoded));
  CHECK(Validate(r, 1, 2).code == KYTESTORE_INVALID_ARGUMENT);
  auto reject = [](const Request& bad) { CHECK(Validate(bad, 0, 2).code == KYTESTORE_INVALID_ARGUMENT); };
  auto bad = r;
  bad.token = 0;
  reject(bad);
  bad = r;
  bad.direct = false;
  reject(bad);
  bad = r;
  bad.batch.emplace_back(WriteOffset(0), "x");
  reject(bad);
  r.batch.back().data += "x";
  CHECK(Validate(r, 0, 2).code == KYTESTORE_REQUEST_TOO_LARGE);
  r.batch.back().data.clear();
  reject(r);
  r.batch.back() = {WriteOffset(INT64_MAX), "x"};
  reject(r);
  r.batch.back().name.pop_back();
  reject(r);
}

void RangeContract() {
  size_t bytes = 0;
  std::vector<RangeInput> input;
  auto budget = [&] { return sdk::internal::RangeBudget(kRoot, 1, input, bytes).code; };
  CHECK(budget() == KYTESTORE_INVALID_ARGUMENT);
  input.assign(kMaxBatch, {"a", 0, kMaxRangeBytes});
  CHECK(budget() == KYTESTORE_OK && bytes == (16u << 20));
  input.push_back({"b", 0, 1});
  CHECK(budget() == KYTESTORE_REQUEST_TOO_LARGE);
  input = {{"x", 0, kMaxRangeBytes + 1}};
  CHECK(budget() == KYTESTORE_REQUEST_TOO_LARGE);
  input = {{"x", UINT64_MAX, 0}};
  CHECK(budget() == KYTESTORE_INVALID_ARGUMENT);
  input = {{"a", 0, 1}, {"bad/name", 0, 1}};
  CHECK(budget() == KYTESTORE_INVALID_ARGUMENT);
  Request full{Op::ReadRanges};
  full.batch.assign(kMaxReadRpcItems, {"x", RangeSpec(0, kMaxFileBytes)});
  OK(Validate(full, 0, 1));
  Request decoded_request;
  CHECK(DecodeRequest(EncodeRequest(full), decoded_request));
  CHECK(decoded_request.batch.size() == kMaxReadRpcItems);
  full.batch.push_back({"x", RangeSpec(0, 0)});
  CHECK(!Validate(full, 0, 1).ok() && !DecodeRequest(EncodeRequest(full), decoded_request));
  Request r{Op::ReadRanges};
  CHECK(!Mutates(r.op));
  CHECK(!Validate(r, 0, 1).ok());
  r.batch.assign(4, {"x", RangeSpec(0, kMaxRangeBytes)});
  OK(Validate(r, 0, 1));
  r.batch.push_back({"b", RangeSpec(1, 1)});
  CHECK(Validate(r, 0, 1).code == KYTESTORE_REQUEST_TOO_LARGE);
  r.batch[0].data.pop_back();
  CHECK(Validate(r, 0, 1).code == KYTESTORE_INVALID_ARGUMENT);
  r.batch = {{"x", RangeSpec(0, 1)}};
  r.direct = true;
  CHECK(!Validate(r, 0, 1).ok());
  Encoder id;
  id.U64(65536);
  r.parent = 65536;
  r.batch[0].name = id.bytes;
  OK(Validate(r, 0, 1));
  r.token = 5;
  CHECK(!Validate(r, 0, 1).ok());
  Reply max;
  max.results.assign(4, {{}, {"", 65536, false, 1ull << 34}, std::string(kMaxRangeBytes, 'a')});
  auto wire = EncodeReply(max, KYTESTORE_OK);
  CHECK(wire.size() <= kMessageBytes);
  Reply decoded;
  OK(DecodeReply(wire, decoded, kMaxBatch, true));
  decoded = {};
  CHECK(!DecodeReply(wire, decoded, kMaxBatch).ok());
  max.results.push_back({{}, {"", 65536, false, 1}, "b"});
  decoded = {};
  CHECK(!DecodeReply(EncodeReply(max, KYTESTORE_OK), decoded, kMaxBatch, true).ok());
}
void SeekContract() {
  auto encode = [](uint64_t found, uint64_t end) {
    Encoder encoder;
    encoder.U64(found);
    encoder.U64(end);
    return encoder.bytes;
  };
  uint64_t pos = 11;
  for (const auto& invalid : {std::string{}, encode(5, 12).substr(1), encode(5, 12) + "x", encode(4, 12),
                              encode(12, 11), encode(5, 5), encode(6, UINT64_MAX)}) {
    CHECK(sdk::internal::DecodeSeekResult(invalid, 5, SeekWhence::kHole, pos).code == KYTESTORE_PROTOCOL_ERROR);
    CHECK(pos == 11);
  }
  CHECK(sdk::internal::DecodeSeekResult(encode(9, 9), 5, SeekWhence::kData, pos).code == KYTESTORE_PROTOCOL_ERROR);
  CHECK(pos == 11);
  OK(sdk::internal::DecodeSeekResult(encode(9, 9), 5, SeekWhence::kHole, pos));
  CHECK(pos == 9);
  OK(sdk::internal::DecodeSeekResult(encode(5, 9), 5, SeekWhence::kData, pos));
  CHECK(pos == 5);
}

void HandleContract() {
  constexpr OpenToken a{1ull << 16, 17}, b{2ull << 16, 27};
  Request r{Op::ReadRanges};
  r.handle_ranges = r.direct = true;
  r.batch = {{EncodeHandle(a), RangeSpec(3, 5)}, {EncodeHandle(b), RangeSpec(8, 1)}};
  auto wire = EncodeRequest(r);
  Request decoded;
  CHECK(DecodePeerRequest(wire, decoded) && decoded.handle_ranges && decoded.direct);
  OK(Validate(decoded, 0, 2));
  CHECK(Validate(decoded, 1, 2).code == KYTESTORE_INVALID_ARGUMENT);
  CHECK(!DecodeRequest(std::string_view(wire).substr(0, wire.size() - 1), decoded));
  auto legacy = r;
  legacy.handle_ranges = false;
  CHECK(DecodeRequest(EncodeRequest(legacy), decoded) && !decoded.handle_ranges);
  CHECK(!Validate(decoded, 0, 2).ok());  // Never reinterpret an open token as a redirect.
  for (auto invalid :
       {OpenToken{a.inode, 0}, OpenToken{kRoot, 5}, OpenToken{b.inode | kStriped, 3}, OpenToken{a.inode + 1, 3}}) {
    auto wrong = r;
    wrong.batch.back().name = EncodeHandle(invalid);
    CHECK(Validate(wrong, 0, 2).code == KYTESTORE_INVALID_ARGUMENT);
  }
  auto wrong = r;
  wrong.batch.front().name.resize(8);
  CHECK(!Validate(wrong, 0, 2).ok());
  wrong = r;
  wrong.direct = false;
  CHECK(!DecodeRequest(EncodeRequest(wrong), decoded));
  wrong = r;
  wrong.op = Op::Write;
  CHECK(!DecodeRequest(EncodeRequest(wrong), decoded));
  wrong = r;
  wrong.batch.assign(kMaxReadRpcItems, {EncodeHandle(a), RangeSpec(0, kMaxFileBytes)});
  OK(Validate(wrong, 0, 2));
  wrong.batch.back().data = RangeSpec(0, kMaxFileBytes + 1);
  CHECK(Validate(wrong, 0, 2).code == KYTESTORE_REQUEST_TOO_LARGE);

  Request point{Op::PRead, a.inode, "_", 1, "", 2};
  point.direct = true;
  point.token = a.token;
  Reply single;
  single.data = "x";
  CHECK(sdk::internal::ValidHandleRead(point, single));
  single.data = "xyz";
  CHECK(!sdk::internal::ValidHandleRead(point, single));
  single.data = "xy";
  point.destination = INT64_MAX - 1;
  CHECK(!sdk::internal::ValidHandleRead(point, single));
  single.data.clear();
  CHECK(sdk::internal::ValidHandleRead(point, single));
  single.entries.push_back({"_", b.inode, false, 0});
  CHECK(!sdk::internal::ValidHandleRead(point, single));

  Reply reply;
  reply.results = {{{}, {"", a.inode, false, 5}, "xy"}, {{}, {"", b.inode, false, 8}, ""}};
  OK(sdk::internal::CheckHandleRanges(r, reply));  // Short read and EOF.
  auto bad = [&](Reply& response) {
    CHECK(sdk::internal::CheckHandleRanges(r, response).code == KYTESTORE_PROTOCOL_ERROR);
    response = reply;
  };
  auto broken = reply;
  broken.results.pop_back();
  bad(broken);
  broken.results.front().entry.inode = b.inode;
  bad(broken);
  broken.results.back().data = "x";
  bad(broken);
  broken.results.front().data.pop_back();
  bad(broken);
  broken.results.front().entry.directory = true;
  bad(broken);
  broken.results.front() = {Error(KYTESTORE_CLOSED), {}, {}};
  OK(sdk::internal::CheckHandleRanges(r, broken));
  broken.results.front().data = "invalid";
  Reply invalid;
  CHECK(DecodeReply(EncodeReply(broken, KYTESTORE_OK), invalid, kMaxReadRpcItems, true).code ==
        KYTESTORE_PROTOCOL_ERROR);
}

void QueuedRanges() {
  Memory disk;
  Config config;
  config.cache_pages = 0;
  FileSystem fs(config, disk);
  OK(fs.Open());
  auto write = [&](Request r) {
    Reply reply;
    fs.Attach(r);
    OK(fs.Apply(r, reply));
    OK(fs.Commit(1));
    return reply;
  };
  auto id = write({Op::Create, kRoot, "sample"}).entries.front().inode;
  write({Op::PWrite, kRoot, "sample", 0, std::string(8192, 'x')});
  Job a, b, barrier;
  a.request = {Op::ReadRanges, kRoot};
  a.request.batch.assign(kMaxBatch, {"sample", RangeSpec(0, 4096)});
  b.request = a.request;
  b.request.batch[0] = {"absent", RangeSpec(0, 100)};
  b.request.batch[1] = {"sample", RangeSpec(8190, 4096)};
  b.request.batch[2] = {"sample", RangeSpec(8192, 4096)};
  barrier.request = {Op::PWrite, kRoot, "sample", 0, "new"};
  GroupPolicy policy(0);
  auto prefix = [&](std::array<Job*, 3> jobs, size_t expected) {
    CHECK(policy.Count({jobs.begin(), jobs.end()}) == expected);
    CHECK(CompatiblePrefix(jobs) == expected);
  };
  prefix({&a, &b, &a}, 3);
  std::array<Job*, 3> q{&a, &b, &barrier};
  uint32_t mutations = 0;
  auto before = fs.Counters();
  OK(ApplyGroup(fs, std::span(q).first(2), mutations));
  CHECK(fs.Counters().content_ranges - before.content_ranges == 1);
  CHECK(!mutations && a.reply.results.size() == kMaxBatch && b.reply.results.size() == kMaxBatch);
  for (const auto& entry : a.reply.results) CHECK(entry.status.ok() && entry.data == std::string(4096, 'x'));
  CHECK(b.reply.results[0].status.code == KYTESTORE_NOT_FOUND && !b.reply.results[0].entry.inode);
  CHECK(b.reply.results[1].status.ok() && b.reply.results[1].data == "xx");
  CHECK(b.reply.results[2].status.ok() && b.reply.results[2].data.empty());
  a.reply.results.back().data[0] = 'a';
  CHECK(b.reply.results.back().data[0] == 'x');
  a.reply = {};
  b.reply = {};
  a.request.batch.resize(1);
  b.request.batch.resize(1);
  prefix({&a, &barrier, &b}, 1);
  prefix({&a, &b, &barrier}, 2);
  b.request.parent = id;
  prefix({&a, &b, &barrier}, 1);
  b.request.parent = kRoot;
  Encoder key;
  key.U64(id);
  b.request.direct = true;
  b.request.batch[0] = {key.bytes, RangeSpec(3, 5)};
  prefix({&a, &b, &barrier}, 1);
  a.request = b.request;
  a.request.batch[0].data = RangeSpec(0, 8);
  prefix({&a, &b, &barrier}, 2);
  OK(ApplyGroup(fs, std::span(q).first(2), mutations));
  CHECK(a.reply.results[0].data == "xxxxxxxx" && b.reply.results[0].data == "xxxxx");
  b.request.batch[0].data.pop_back();
  prefix({&a, &b, &barrier}, 1);
  b.request = a.request;
  a.request.batch.assign(3, {key.bytes, RangeSpec(0, kMaxRangeBytes)});
  b.request.batch.assign(1, {key.bytes, RangeSpec(0, kMaxRangeBytes)});
  prefix({&a, &b, &b}, 2);
  b.request.batch.push_back({key.bytes, RangeSpec(0, 1)});
  prefix({&a, &b, &barrier}, 1);
  const Request* pair[]{&a.request, &b.request};
  Reply reply;
  CHECK(!fs.ReadGroup(pair, reply).ok() && reply.results.empty());
}
// The first token for an inode may be stale. A live token must never
// authorize a different open or a redirection after unlink.
void SharedImage() {
  Memory disk;
  FileSystem fs({}, disk);
  OK(fs.Open());
  auto run = [&](Request r) {
    Reply reply;
    fs.Attach(r);
    OK(fs.Apply(r, reply));
    if (Mutates(r.op)) OK(fs.Commit(1));
    return reply;
  };
  run({Op::Create, kRoot, "f", 0, "shared"});
  OpenToken a, b;
  CHECK(DecodeHandle(run({Op::OpenFile, kRoot, "f"}).data, a));
  CHECK(DecodeHandle(run({Op::OpenFile, kRoot, "f"}).data, b));
  CHECK(a.inode == b.inode && a.token != b.token);
  Request close{Op::CloseFile, a.inode, "_"};
  close.direct = true;
  close.token = a.token;
  run(close);
  run({Op::Unlink, kRoot, "f"});
  Request group{Op::ReadRanges, kRoot};
  group.direct = group.handle_ranges = true;
  for (auto handle : {a, b, a, b}) group.batch.emplace_back(EncodeHandle(handle), RangeSpec(1, 3));
  auto reply = run(group);
  CHECK(reply.results.size() == 4);
  for (auto i : {0, 2}) {
    CHECK(reply.results[i].status.code == KYTESTORE_CLOSED && reply.results[i].data.empty());
    OK(reply.results[i + 1].status);
    CHECK(reply.results[i + 1].data == "har");
  }
  Request valid{Op::PRead, b.inode, "_", 1, "", 3};
  valid.direct = true;
  valid.token = b.token;
  auto redirect = valid;
  redirect.token = 0;
  const Request* pair[]{&valid, &redirect};
  Reply out;
  OK(fs.ReadGroup(pair, out));
  CHECK(out.results[0].data == "har" && out.results[1].status.code == KYTESTORE_NOT_FOUND);
}

void GatherRanges(bool cold) {
  Memory disk;
  Config config;
  config.cache_pages = cold ? 0 : 128;
  FileSystem fs(config, disk);
  OK(fs.Open());
  auto run = [&](Request r) {
    Reply reply;
    fs.Attach(r);
    OK(fs.Apply(r, reply));
    if (Mutates(r.op)) OK(fs.Commit(1));
    return reply;
  };
  auto id = run({Op::Create, kRoot, "x", 0, "hello"}).entries.at(0).inode;
  run({Op::PWrite, kRoot, "x", 8192, "abc"});
  run({Op::Mkdir, kRoot, "dir"});
  std::vector<RangeInput> items = {{"x", 0, 5},       {"x", 4, 8191}, {"no", 0, 1},  {"x", 8190, 13}, {"x", 0, 5},
                                   {"x", 8195, 4096}, {"x", 8, 0},    {"dir", 0, 1}, {"x", 4094, 8}};
  std::vector<BatchResult> out;
  std::atomic<uint64_t> duplicates = 0;
  sdk::internal::Dispatcher dispatcher(1);
  size_t calls = 0;
  auto call = [&](uint16_t shard, const Request& req, Reply& reply) {
    CHECK(shard == 0);
    ++calls;
    Request wire{};
    CHECK(DecodeRequest(EncodeRequest(req), wire));
    return DecodeReply(EncodeReply(run(wire), KYTESTORE_OK), reply, kMaxReadRpcItems, true);
  };
  const auto before = fs.Counters();
  OK(sdk::internal::ReadRanges(dispatcher, kRoot, 1, items, out, duplicates, kMaxReadRpcItems, call));
  CHECK(calls == 1 && duplicates == 1 && out.size() == items.size());
  CHECK(out[0].data == "hello" && out[4].data == "hello");
  CHECK(out[1].data == "o" + std::string(8187, 0) + "abc");
  CHECK(out[2].status.code == KYTESTORE_NOT_FOUND);
  CHECK(out[3].data == std::string(2, 0) + "abc");
  CHECK(out[5].data.empty() && out[6].data.empty());
  CHECK(out[7].status.code == KYTESTORE_INVALID_ARGUMENT);
  CHECK(out[8].data == std::string(8, 0));
  for (unsigned i : {0u, 1u, 3u, 4u, 5u, 6u, 8u}) {
    OK(out[i].status);
    CHECK(out[i].entry.name == "x" && out[i].entry.inode == id && out[i].entry.size == 8195);
  }
  CHECK(fs.Counters().syncs == before.syncs);
  items.clear();
  for (unsigned i = 0; i < 9; ++i) items.push_back({"x", i, kMaxRangeBytes});
  calls = 0;
  OK(sdk::internal::ReadRanges(dispatcher, kRoot, 1, items, out, duplicates, kMaxReadRpcItems, call));
  CHECK(calls == 3 && out.size() == 9);
  for (unsigned i = 0; i < 9; ++i) CHECK(out[i].data.size() == 8195 - i);
  items.clear();
  for (unsigned i = 0; i < 257; ++i) items.push_back({"x", i, 4096});
  for (const auto limit : {63u, 128u, 256u}) {
    calls = 0;
    OK(sdk::internal::ReadRanges(dispatcher, kRoot, 1, items, out, duplicates, limit, call));
    CHECK(calls == (items.size() + limit - 1) / limit);
    for (auto& item : out) CHECK(item.status.ok() && item.data.size() == 4096);
  }
  items.resize(4);
  auto truncated = [&](uint16_t shard, const Request& r, Reply& reply) {
    auto s = call(shard, r, reply);
    if (!r.batch.empty()) reply.results.front().data.pop_back();
    return s;
  };
  CHECK(sdk::internal::ReadRanges(dispatcher, kRoot, 1, items, out, duplicates, kMaxReadRpcItems, truncated).code ==
        KYTESTORE_PROTOCOL_ERROR);
  for (auto& item : out) CHECK(item.status.code == KYTESTORE_PROTOCOL_ERROR && item.data.empty());
}
}  // namespace
}  // namespace neofs::test
int main() {
  neofs::test::WriteContract();
  neofs::test::RangeContract();
  neofs::test::SeekContract();
  neofs::test::HandleContract();
  neofs::test::QueuedRanges();
  neofs::test::SharedImage();
  neofs::test::GatherRanges(false);
  neofs::test::GatherRanges(true);
}
