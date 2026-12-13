#pragma once
#include <cstdint>
#include <string_view>

// Per-caller API counts exclude renewal and publication on other threads.
struct ForegroundIo {
  uint64_t inspections = 0;  // InspectLease calls made by the current thread.
  uint64_t reads = 0;        // Blob PRead calls, before any internal splitting.
  uint64_t appends = 0;      // Blob Append calls, before replica fan-out.
  uint64_t syncs = 0;        // Explicit Blob Sync calls.
  uint64_t mutations = 0;    // MS lease grant, renewal, release or publication.
  uint64_t lists = 0;        // Coordinator membership and assignment queries from this thread.
};
ForegroundIo TakeForegroundIo();
struct ReaderIo {
  uint64_t lookups;  // Name resolutions across all threads since process start.
  uint64_t stats;    // Blob length requests, including directory metadata.
  uint64_t opens;    // Read-only Blob opens, including each fetched directory.
};
ReaderIo ReaderCounters();
struct Transfers {
  uint64_t read_bytes;  // PRead request bytes across all threads, including recovery and engine jobs.
  uint64_t appends;     // Append calls across all threads.
  uint64_t syncs;       // Sync calls across all threads.
};
Transfers TransferCounters();
struct ShardIo {
  uint64_t grants;    // Named shard acquisitions since process start.
  uint64_t renewals;  // Background renewals, independent of the number of local buckets.
  uint64_t bindings;  // Calls to bind a batch of persistent slots.
  uint64_t releases;  // Shard releases, including failed opens.
};
ShardIo ShardCounters();
struct HeadIo {
  uint64_t batches;  // Batch inspection calls from any thread.
  uint64_t slots;    // Total requested heads, including unchanged ones.
};
HeadIo HeadCounters();

// Count outbound attempts, including failed calls, independently of TCP connection reuse.
uint64_t PeerCalls();
// Last destination selected by this test thread. A local operation leaves it unchanged.
uint64_t LastPeer();
// Target one immutable Blob across fresh read handles in this single-writer test process.
enum class BlobReadFault { kOutputCrc, kOutputBytes, kInputCrc, kMixedDirectory };
void FailBlobReads(uint64_t blob_low, BlobReadFault mode);
uint64_t BlobReadErrors();
// Arms one fault in a file transfer, publication or forwarded call from this test process.
bool ArmFileFault(std::string_view name);
bool WaitForBlockedSync();
void ResumeSync();
