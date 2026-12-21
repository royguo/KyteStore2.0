#pragma once
#include <chrono>
#include <cstdio>
#include <memory>
#include <thread>

#include "components/runtime_call.h"
#include "format/superblock.h"
#include "kytestore/cpp/sdk.h"

namespace neofs::format {
// A restored MS may accept a health probe before the SDK's cached routes
// become usable. This budget only covers bootstrap before registration,
// lease acquisition, mkfs or any user mutation. Never replay those steps.
inline Status Discover(uint16_t ns, const char* const& stage, auto attempt, auto wait) {
  for (unsigned i = 0;; i++) {
    auto s = attempt();
    if (s.ok()) return s;
    bool transient = s.code == KYTESTORE_UNAVAILABLE || s.code == KYTESTORE_IO_TIMEOUT || s.code == KYTESTORE_BUSY;
    unsigned delay = transient && i < 12 ? (i < 6 ? 50u << i : 2000u) : 0;
    std::fprintf(stderr, "NeoFS startup namespace=%u stage=%s attempt=%u status=%d cause=%d retry_ms=%u\n", ns, stage,
                 i + 1, s.code, s.cause_code, delay);
    if (!delay) return s;
    wait(std::chrono::milliseconds(delay));
  }
}
inline Status Connect(const kytestore::SdkOptions& options, uint16_t ns, std::unique_ptr<kytestore::Sdk>& client,
                      FilesystemInfo* existing) {
  const char* stage = "initialize";
  unsigned failures = 0;
  client.reset();
  return Discover(
      ns, stage,
      [&] {
        // A new SDK re-discovers endpoints after a prolonged gap. No open
        // handles or acquired leases exist during this phase.
        if (!client || failures == 6 || failures == 9) {
          client.reset();
          stage = "initialize";
          auto candidate = std::make_unique<kytestore::Sdk>();
          auto status = candidate->Initialize(options);
          if (!status.ok()) return status;
          client = std::move(candidate);
        }
        if (!existing) return Status{};
        stage = "read_superblock";
        kytestore::BlobSdkRuntime runtime;
        if (auto s = client->GetRuntime(runtime); !s.ok()) return s;
        return components::RuntimeCall(runtime, [&] { return Read(*client, ns, *existing); });
      },
      [&](auto delay) {
        ++failures;
        std::this_thread::sleep_for(delay);
      });
}
}  // namespace neofs::format
