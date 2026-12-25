#include "check.h"
#include "monitoring/openmetrics.h"
#include "server/receive.h"

namespace neofs::test {
static void Admission() {
  Telemetry t;
  CHECK(!t.TopologyCurrent(1, 5000));
  t.topology_ms = 20;
  CHECK(t.TopologyCurrent(5019, 5000) && !t.TopologyCurrent(5020, 5000));
  t.topology_ms = -1;
  CHECK(!t.TopologyCurrent(200, 5000));
  struct Local {
    int service;
  };
  auto receive = [&](std::string_view frame) {
    return ReceiveShard(
        3, frame, 3, t, [](uint16_t) -> Local* { return nullptr; },
        [](uint64_t) { return Error(KYTESTORE_INVALID_ARGUMENT); }, [](uint16_t, int, bool) { return Status{}; });
  };
  CHECK(receive("").code == KYTESTORE_PROTOCOL_ERROR);
  CHECK(receive(EncodeForShard(3, {Op::Lookup})).code == KYTESTORE_PROTOCOL_ERROR);
  CHECK(receive(EncodeForShard(2, {Op::Lookup})).code == KYTESTORE_UNAVAILABLE);
  CHECK(t.unmounted == 1 && t.malformed == 2);
}

static std::string Counters() {
  Telemetry t;
  auto& c = t.rpc[static_cast<size_t>(Op::Lookup)];
  auto request = EncodeForShard(2, {Op::Lookup, kRoot, "never-print-this-name"});
  const auto ok = EncodeReply({}, KYTESTORE_OK);
  t.Observe(1, 7, 10, request, ok, {}, 100, 0);
  t.Observe(1, 7, 10, request, EncodeReply({}, KYTESTORE_NOT_FOUND), {}, 101, 0);
  CHECK(c.errors == 1 && !c.faults && !c.slow && !c.fault_log.next);
  t.Observe(1, 7, 10, request, ok, {}, 100000, 0);
  CHECK(c.slow == 1 && c.slow_log.next > 0 && !c.fault_log.next);
  t.Observe(1, 7, 10, request, ok, Error(KYTESTORE_UNAVAILABLE), 5000001, 0);
  CHECK(c.slow == 2 && c.faults == 1 && c.fault_log.next > 0);
  t.Observe(1, 7, 10, request, "short", {}, 250, 0);
  t.Observe(1, 7, 10, "", "", Error(KYTESTORE_PROTOCOL_ERROR), 0, 0);
  CHECK(c.faults == 2 && c.errors == 3 && c.calls == 5 && c.micros == 5100452);
  CHECK(t.rpc[0].calls == 1 && t.rpc[0].faults == 1);
  auto close = EncodeForShard(2, {Op::CloseFile});
  Reply batch;
  batch.results.resize(3);
  batch.results[1].status = Error(KYTESTORE_CLOSED);
  auto receipt = EncodeReply(batch, KYTESTORE_OK);
  t.Observe(1, 7, 10, close, receipt, {}, 50, 0);
  CHECK(t.closed_tokens == 2 && !ClosedTokens(receipt.substr(1)) && !ClosedTokens(receipt + "x"));
  t.Observe(1, 7, 10, close, ok, {}, 50, 0);
  t.Observe(1, 7, 10, close, receipt, Error(KYTESTORE_UNAVAILABLE), 50, 0);
  t.Observe(1, 7, 10, close, EncodeReply({}, KYTESTORE_CLOSED), {}, 50, 0);
  CHECK(t.closed_tokens == 3);
  auto stat = EncodeForShard(2, {Op::StatNode, kRoot, "node"});
  Reply node;
  node.entries.push_back({"node", 65538, false, 0});
  t.Observe(1, 7, 10, stat, EncodeReply(node, KYTESTORE_OK), {}, 50, 0);
  CHECK(t.stat_nodes == 1);
  batch.results[0].entry = batch.results[2].entry = node.entries.front();
  batch.results[1].status = Error(KYTESTORE_NOT_FOUND);
  auto rows = EncodeReply(batch, KYTESTORE_OK);
  t.Observe(1, 7, 10, stat, rows, {}, 50, 0);
  t.Observe(1, 7, 10, stat, rows, Error(KYTESTORE_UNAVAILABLE), 50, 0);
  t.Observe(1, 7, 10, stat, EncodeReply({}, KYTESTORE_NOT_FOUND), {}, 50, 0);
  CHECK(t.stat_nodes == 4 && !StatNodes(rows.substr(0, 19)));
  Telemetry::LogGate gate;
  CHECK(gate.Admit(3) && !gate.Admit(10002) && gate.Admit(10003));

  monitoring::OpenMetrics out({}, true, 7);
  t.ExportRpc(out);
  std::string text;
  out.Finish(text);
  CHECK(text.find("never-print") == std::string::npos);
  CHECK(text.find("op=\"lookup\",le=\"0.0001\"} 1\n") != std::string::npos);
  CHECK(text.find("op=\"lookup\",le=\"0.00025\"} 3\n") != std::string::npos);
  CHECK(text.find("op=\"lookup\",le=\"5.0\"} 4\n") != std::string::npos);
  CHECK(text.find("op=\"lookup\",le=\"+Inf\"} 5\n") != std::string::npos);
  CHECK(text.find("op=\"lookup\"} 5.100452\n") != std::string::npos);
  CHECK(text.ends_with("# EOF\n"));
  return text;
}
}  // namespace neofs::test

int main(int argc, char** argv) {
  neofs::test::Admission();
  const auto text = neofs::test::Counters();
  if (argc == 2 && std::string_view(argv[1]) == "--metrics") std::fputs(text.c_str(), stdout);
}
