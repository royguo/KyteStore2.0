// Exercise the public SDK against one NM with four colocated shards.
#include <chrono>
#include <filesystem>
#include <fstream>
#include <thread>

#include "../check.h"

namespace neofs::test {
static std::string Path(Client& client, uint16_t shard, std::string label) {
  label += "-" + std::to_string(shard) + "-";
  for (unsigned i = 0;; ++i) {
    auto key = label + std::to_string(i);
    uint16_t owner;
    OK(client.ShardFor("/", key, owner));
    if (owner == shard) return "/" + key;
  }
}

static void CreateAndRead(Client& client, uint16_t shard, const std::string& label, bool create) {
  auto path = Path(client, shard, label);
  Entry entry;
  std::string value, expected = path;
  // Exercise a Data Blob and an inline record in every traffic round.
  // A distinct prefix on every file detects a wrong mapping after recovery.
  if (shard == 2 || label == "seed") expected.resize(kMaxFileBytes, static_cast<char>(shard));
  if (create) OK(client.CreateFile(path, entry, expected));
  OK(client.ReadFile(path, value));
  CHECK(value == expected);
}

static void Probe(Client& client, unsigned mask, bool cold) {
  for (uint16_t shard = 0; shard < 4; ++shard) {
    Stats stats;
    auto status = client.GetStats(shard, stats);
    auto blocked = Path(client, shard, "rejected");
    if (mask & (1u << shard)) {
      CHECK(status.code == KYTESTORE_UNAVAILABLE);
      Entry entry;
      auto s = client.CreateFile(blocked, entry, "never");
      CHECK(s.code == KYTESTORE_UNAVAILABLE);
    } else {
      OK(status);
      CreateAndRead(client, shard, "seed", !mask && !cold);
      if (cold) {
        std::string value;
        CHECK(client.ReadFile(blocked, value).code == KYTESTORE_NOT_FOUND);
      }
    }
  }
}

static void Traffic(Client& client) {
  using namespace std::chrono_literals;
  unsigned round = 0;
  auto end = std::chrono::steady_clock::now() + 90s;
  while (!std::filesystem::exists("stop")) {
    CHECK(std::chrono::steady_clock::now() < end);
    for (uint16_t id : {2, 3}) CreateAndRead(client, id, "live-" + std::to_string(round), true);
    ++round;
    std::ofstream("progress.tmp") << round;
    std::filesystem::rename("progress.tmp", "progress");
    std::this_thread::sleep_for(15ms);
  }
}
}  // namespace neofs::test

int main(int argc, char** argv) {
  using namespace neofs::test;
  CHECK(argc == 3);
  Options options;
  options.resources = {2, 256ull << 20};
  options.coordinator_endpoints = argv[1];
  Client client;
  OK(client.Open(options));
  std::string mode = argv[2];
  if (mode == "traffic") {
    Traffic(client);
  } else if (mode == "wal") {
    auto path = Path(client, 1, "ambiguous");
    Entry entry;
    CHECK(client.CreateFile(path, entry, path).code == KYTESTORE_OUTCOME_UNKNOWN);
  } else if (mode == "cold") {
    CreateAndRead(client, 1, "ambiguous", false);
    Probe(client, 0, true);
    unsigned count = 0;
    CHECK(std::ifstream("progress") >> count && count > 0);
    for (unsigned i = 0; i < count; ++i)
      for (uint16_t id : {2, 3}) CreateAndRead(client, id, "live-" + std::to_string(i), false);
  } else {
    Probe(client, std::stoul(mode), false);
  }
}
