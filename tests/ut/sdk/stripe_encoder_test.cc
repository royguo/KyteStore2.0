#include "sdk/core/stripe_encoder.h"

#include <cassert>

#include "kytestore/c/blob.h"
#include "protocol/rs_codec.h"
#include "protocol/uaw_tail.h"
#include "sdk/core/blob_write_planner.h"

namespace kytestore::tests::stripe_encoder {
using kyte::meta::Digest;
using kyte::protocol::UawRedo;

// Scalar wire oracle: any unwritten byte after EOF contributes zero to the old Cauchy equation.
static std::vector<std::string> Parity(EcLayout ec, std::string_view logical) {
  const size_t packet = ec.stripe_size_bytes / ec.data_units;
  std::vector<std::string> result(ec.parity_units, std::string(std::min(packet, logical.size()), 0));
  for (size_t row = 0; row < result.size(); ++row)
    for (size_t start = 0; start < logical.size(); start += packet) {
      const auto& table = kyte::protocol::RsField::Products(
          kyte::protocol::RsField::Coefficient(ec.data_units, ec.data_units + row, start / packet));
      const auto fragment = logical.substr(start, packet);
      for (size_t i = 0; i < fragment.size(); ++i) result[row][i] ^= table[uint8_t(fragment[i])];
    }
  return result;
}

// A multi-stripe send retains several steps. Reusing the encoder and moving a step must preserve each RPC's views.
static void CheckOutstandingStripes() {
  kyte::meta::ChunkPlan plan;
  plan.ec = {4, 2, 512U << 10};
  plan.packet_bytes = plan.ec.stripe_size_bytes / plan.ec.data_units;
  plan.replicas.resize(8);
  std::string a(plan.ec.stripe_size_bytes, 'a'), b(a.size(), 'b');
  blob::StripeEncoder encoder;
  auto first = encoder.Encode(plan, nullptr, {}, a, 0);
  auto second = encoder.Encode(plan, nullptr, {}, b, 0);
  blob::StripeStep retained(std::move(first));
  first = std::move(second);
  for (const auto* step : {&retained, &first}) {
    const auto& input = step == &retained ? a : b;
    const auto expected = Parity(plan.ec, input);
    assert(step->full && step->payloads[0].data() == input.data());
    for (size_t row = 0; row < expected.size(); ++row) assert(step->payloads[4 + row] == expected[row]);
    assert(step->payloads[6].empty() && step->payloads[7].empty());
  }
}

static void CheckGeometry(blob::StripeEncoder& encoder, EcLayout ec) {
  kyte::meta::ChunkPlan plan;
  plan.ec = ec;
  plan.packet_bytes = ec.stripe_size_bytes / ec.data_units;
  plan.key = {.chunk_id = 1234, .placement_revision = 2};
  plan.writer_epoch = 7;
  const size_t k = ec.data_units, m = ec.parity_units, packet = plan.packet_bytes;
  plan.replicas.resize(k + m);
  std::string data(ec.stripe_size_bytes, 0);
  uint32_t random = 123;
  for (char& c : data) {
    random = random * 1664525 + 1013904223;
    c = char(random >> 24);
  }
  const auto expected = Parity(ec, data);
  for (const size_t split : {size_t{0}, packet, packet - 1, data.size() - 1}) {
    const auto tail = data.substr(0, split);
    const auto input = data.substr(split);
    auto step = encoder.Encode(plan, nullptr, tail, input, 0);
    assert(step.full);
    for (size_t i = 0; i < m; ++i) assert(step.payloads[k + i] == expected[i]);
  }
  if (k == 8 && m == 3 && packet == 65536) {
    // Use the production decoder to read a stripe with three missing data disks.
    const auto full = encoder.Encode(plan, nullptr, {}, data, 0);
    constexpr std::array<uint16_t, 8> sources{8, 9, 10, 3, 4, 5, 6, 7};
    for (uint16_t missing = 0; missing < m; ++missing) {
      kyte::protocol::RsDecoder decoder;
      assert(decoder.Prepare(k, m, sources, missing));
      std::string recovered(packet, 0);
      for (size_t i = 0; i < sources.size(); ++i)
        decoder.Accumulate(i, reinterpret_cast<const uint8_t*>(full.payloads[sources[i]].data()),
                           reinterpret_cast<uint8_t*>(recovered.data()), packet);
      assert(recovered == std::string_view(data).substr(missing * packet, packet));
    }
  }
  if (k + 2 * m > kyte::meta::ReadMapInfo::kMaxSlots || packet == 1) return;
  plan.replicas.resize(k + 2 * m);
  kyte::meta::UawProgress proof;
  proof.units.resize(plan.replicas.size());
  const std::string tail = data.substr(0, packet - 1);
  auto first = encoder.Encode(plan, &proof, {}, tail, 0);
  encoder.Acknowledge(first);
  ++proof.version;
  for (size_t i = 0; i < m; ++i) proof.units[k + m + i].valid_end = first.payloads[k + m + i].size();
  // Cross a packet boundary with distinct input storage. A snapshot carries the same padded parity as recovery.
  const size_t end = data.size() - 1;
  const auto input = data.substr(tail.size(), end - tail.size());
  const auto visible = std::string_view(data).substr(0, end);
  const auto snapshot = encoder.Encode(plan, &proof, tail, input, 0);
  auto records = Parity(ec, visible);
  Digest digest{};
  assert(EVP_Digest(visible.data(), visible.size(), digest.data(), nullptr, EVP_sha256(), nullptr));
  for (size_t row = 0; row < m; ++row) {
    const auto previous = proof.units[k + m + row].valid_end;
    UawRedo{UawRedo::Kind::Snapshot,
            ec,
            uint16_t(row),
            plan.key.chunk_id,
            plan.key.placement_revision,
            plan.writer_epoch,
            proof.version + 1,
            0,
            0,
            uint32_t(end),
            uint32_t(records[row].size()),
            previous,
            previous,
            digest}
        .AppendTo(records[row]);
    assert(snapshot.payloads[k + m + row] == records[row]);
  }
}

static void CheckSerialWindow(EcLayout ec, size_t expected_snapshots) {
  constexpr size_t append = 4096;
  kyte::meta::ChunkPlan plan;
  plan.ec = ec;
  plan.packet_bytes = ec.stripe_size_bytes / ec.data_units;
  plan.key = {.chunk_id = 17, .placement_revision = 4};
  plan.writer_epoch = 3;
  const size_t formal = ec.data_units + ec.parity_units;
  plan.replicas.resize(formal + ec.parity_units);
  kyte::meta::UawProgress proof;
  proof.units.resize(plan.replicas.size());
  blob::StripeEncoder encoder;
  std::string content(ec.stripe_size_bytes, 0);
  for (size_t i = 0; i < content.size(); ++i) content[i] = char((i * 73 + (i >> 11)) & 255);
  std::string stream;
  size_t snapshots = 0, sent = 0;
  for (size_t at = 0; at < content.size(); at += append) {
    const auto data = std::string_view(content);
    auto step = encoder.Encode(plan, &proof, data.substr(0, at), data.substr(at, append), proof.redo_window_start);
    for (const auto unit : step.payloads) sent += unit.size();
    encoder.Acknowledge(step);
    ++proof.version;
    if (step.full) {
      assert(step.window_start == stream.size() && at + append == data.size());
      continue;
    }
    UawRedo record;
    assert(UawRedo::Decode(step.payloads[formal], record));
    snapshots += record.kind == UawRedo::Kind::Snapshot;
    stream += step.payloads[formal];
    proof.redo_window_start = step.window_start;
    for (size_t i = formal; i < proof.units.size(); ++i) proof.units[i].valid_end = stream.size();
    assert(UawRedo::ValidWindow(ec, step.window_start, stream.size()));
    if (at + 2 * append == data.size()) {
      // Recover the last partial version including its oldest delta. An altered oldest byte invalidates the chain.
      proof.tail_digest = step.digest;
      proof.protected_length = at + append;
      const auto cut = kyte::meta::ReadTail::From(0, plan, proof);
      auto window = stream.substr(step.window_start);
      std::string equation;
      assert(kyte::protocol::UawTail::Parity(window, cut, plan.key.chunk_id, ec, 0, equation));
      assert(equation == Parity(ec, data.substr(0, at + append))[0]);
      window.front() ^= 1;
      assert(!kyte::protocol::UawTail::Parity(window, cut, plan.key.chunk_id, ec, 0, equation));
    }
  }
  assert(snapshots == expected_snapshots);
  if (ec.data_units == 8) assert(sent == 2326811);
}

static void AppendAdmission() {
  using Planner = blob::BlobWritePlanner;
  kytestore_append_info_t info{};
  info.observed_eof = info.assigned_offset = UINT64_MAX;
  assert(!Planner::AdmissionBackoffUs(KYTESTORE_BUSY, info, 0));  // Local overload, no verified receipt.
  info.server_replied = 1;
  assert(Planner::AdmissionBackoffUs(KYTESTORE_BUSY, info, 0) == 1000);
  assert(Planner::AdmissionBackoffUs(KYTESTORE_BUSY, info, 4) == 16000);
  assert(!Planner::AdmissionBackoffUs(KYTESTORE_BUSY, info, 5));
  assert(!Planner::AdmissionBackoffUs(KYTESTORE_BUSY, info, UINT32_MAX));
  for (auto code : {KYTESTORE_OK, KYTESTORE_OUTCOME_UNKNOWN, KYTESTORE_IO_TIMEOUT, KYTESTORE_NO_SPACE})
    assert(!Planner::AdmissionBackoffUs(code, info, 0));
  info.cause_code = KYTESTORE_BUSY;
  assert(!Planner::AdmissionBackoffUs(KYTESTORE_OUTCOME_UNKNOWN, info, 0));
  assert(!Planner::AdmissionBackoffUs(KYTESTORE_BUSY, info, 0));
  info.cause_code = 0;
  info.unique_id = 42;
  assert(!Planner::AdmissionBackoffUs(KYTESTORE_BUSY, info, 0));
  info.unique_id = 0;
  info.observed_eof = 0;
  assert(!Planner::AdmissionBackoffUs(KYTESTORE_BUSY, info, 0));
  info.observed_eof = UINT64_MAX;
  info.assigned_offset = 0;
  assert(!Planner::AdmissionBackoffUs(KYTESTORE_BUSY, info, 0));
}

int Entry(int, char**) {
  AppendAdmission();
  CheckOutstandingStripes();
  // Inputs are bytes ready inside the current group, including any final partial stripe.
  using Planner = blob::BlobWritePlanner;
  constexpr uint32_t kib = 1024;
  constexpr uint32_t mib = KYTESTORE_BLOB_DEFAULT_EC_APPEND_BATCH_BYTES;
  static_assert(mib == 1024 * kib);
  static_assert(Planner::Stripes(4 * mib, 512 * kib, 64 * kib, mib, 0, 0) == 2);
  static_assert(Planner::Stripes(4 * mib, 256 * kib, 64 * kib, mib, 0, 256 * kib) == 4);
  static_assert(Planner::Stripes(4 * mib, 64 * kib, 32 * kib, mib, 0, 0) == 16);
  static_assert(Planner::Stripes(4 * mib, 384 * kib, 64 * kib, mib, 0, 0) == 2);
  static_assert(Planner::Stripes(4 * mib, 512 * kib, 64 * kib, 3 * mib / 2, 0, 0) == 3);
  static_assert(Planner::Stripes(4 * mib, 512 * kib, 64 * kib, mib - 1, 0, 0) == 1);
  static_assert(Planner::Stripes(4 * mib, 2 * mib, mib, mib, 0, 0) == 1);
  static_assert(Planner::Stripes(mib - 1, 512 * kib, 64 * kib, 4 * mib, 0, 0) == 1);
  static_assert(Planner::Stripes(3 * mib / 2 + 1, 512 * kib, 64 * kib, 4 * mib, 0, 0) == 3);
  static_assert(Planner::Stripes(4 * mib, 512 * kib, 64 * kib, mib, 1, 1) == 1);
  static_assert(Planner::Stripes(4 * mib, 512 * kib, 64 * kib, mib, 0, 1) == 1);
  static_assert(Planner::Stripes(UINT64_MAX, 64 * kib, 32 * kib, UINT32_MAX, 0, 0) == ChunkSdkOptions::kMaxAppendBatch);
  static_assert(Planner::Stripes(UINT64_MAX, 16 * mib, 8 * mib, UINT32_MAX, 0, 0) == 1);
  constexpr EcLayout standard{8, 3, 512U << 10};
  constexpr auto limit = UawRedo::WindowLimit(standard);
  static_assert(limit == 539520 && UawRedo::WindowLimit({4, 2, 256U << 10}) == 269760);
  static_assert(UawRedo::WindowLimit({16, 4, 1U << 20}) == 655479 && UawRedo::WindowLimit({}) == 0);
  static_assert(UawRedo::WindowLimit({4, 2, 8U << 20}) >= (4U << 20) + UawRedo::kBytes);
  static_assert(UawRedo::ValidWindow(standard, UINT64_MAX - limit, UINT64_MAX));
  static_assert(!UawRedo::ValidWindow(standard, UINT64_MAX - limit - 1, UINT64_MAX));
  static_assert(!UawRedo::ValidWindow(standard, limit, limit) && !UawRedo::ValidWindow(standard, limit, 0));
  CheckSerialWindow(standard, 0);
  CheckSerialWindow({16, 4, 1U << 20}, 1);
  blob::StripeEncoder geometry_encoder;
  constexpr uint16_t slots = kyte::meta::ReadMapInfo::kMaxSlots;
  for (uint16_t k = 2; k < slots; ++k)
    for (uint16_t m = 1; m <= k && k + m <= slots; ++m) CheckGeometry(geometry_encoder, {k, m, uint32_t(k) * 67});
  for (uint32_t packet : {1U, 2U, 15U, 16U, 31U, 32U, 64U, 65536U}) CheckGeometry(geometry_encoder, {8, 3, 8 * packet});
  kyte::meta::ChunkPlan plan;
  plan.ec = {2, 1, 8192};
  plan.packet_bytes = 4096;
  plan.key = {.chunk_id = 1234, .placement_revision = 2};
  plan.writer_epoch = 7;
  plan.replicas.resize(4);
  kyte::meta::UawProgress proof;
  proof.units.resize(4);
  blob::StripeEncoder encoder;
  std::string tail;
  uint64_t window = 0;
  auto partial = [&](std::string_view input, bool acknowledge, UawRedo::Kind kind) {
    auto step = encoder.Encode(plan, &proof, tail, input, window);
    const auto content = tail + std::string(input);
    Digest expected{};
    assert(EVP_Digest(content.data(), content.size(), expected.data(), nullptr, EVP_sha256(), nullptr));
    assert(!step.full && step.digest == expected);
    UawRedo record;
    assert(step.payloads[2].empty() && !step.payloads[3].empty());
    assert(UawRedo::Decode(step.payloads[3], record) && record.digest == expected && record.kind == kind);
    assert(record.version == proof.version + 1 && record.previous_end == proof.units[3].valid_end);
    if (acknowledge) {
      encoder.Acknowledge(step);
      ++proof.version;
      proof.units[3].valid_end += step.payloads[3].size();
      window = step.window_start;
      tail.append(input);
    }
  };
  partial("discarded first attempt", false, UawRedo::Kind::Delta);
  partial("accepted prefix", true, UawRedo::Kind::Delta);
  partial("rejected suffix", false, UawRedo::Kind::Delta);
  partial("different retry", true, UawRedo::Kind::Delta);
  const std::string crossing(4096, 'x');
  partial(crossing, false, UawRedo::Kind::Snapshot);
  partial(crossing, true, UawRedo::Kind::Snapshot);
  const std::string last(8192 - tail.size(), 'z');
  auto full = encoder.Encode(plan, &proof, tail, last, window);
  assert(full.full && full.digest == Digest{} && full.payloads[0].empty() && full.payloads[1] == last);
  assert(full.payloads[2] == Parity(plan.ec, tail + last)[0] && full.payloads[3].empty());
  encoder.Acknowledge(full);
  tail.clear();
  partial("next stripe", true, UawRedo::Kind::Delta);
  // Rotating a group with an unfinished stripe also replaces its acknowledged prefix.
  ++plan.key.chunk_id;
  tail.clear();
  proof = {};
  proof.units.resize(4);
  window = 0;
  partial("new group", true, UawRedo::Kind::Delta);
  return 0;
}
}  // namespace kytestore::tests::stripe_encoder
