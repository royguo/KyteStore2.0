#include <algorithm>
#include <array>
#include <iostream>
#include <thread>

#include "../ut/common/blob_test_client.h"
#include "blob_chaos.h"
#include "client/chunk_profile.h"

namespace kytestore::chaos {
class ClusterClient {
 public:
  ClusterClient(std::string_view address, std::string_view layout, std::string_view name, uint64_t seed)
      : address_(address), name_(name), seed_(seed) {
    constexpr size_t stripe = 8192;
    options_ = {2U << 20, ReplicaType::Replica, name_, {}, 4};
    if (layout == "aw")
      options_ = {2U << 20, ReplicaType::EcAw, name_, {2, 2, stripe}};
    else if (layout == "uaw")
      options_ = {2U << 20, ReplicaType::EcUaw, name_, {2, 2, stripe}};
    else
      Require(layout == "replica", "unknown Blob layout");
    const bool aligned = options_.replica_type == ReplicaType::EcAw;
    base_ = Payload(seed, 2 * stripe + (aligned ? 0 : 1 + seed % 3000));
    step_ = Payload(seed ^ 0xc513e7, aligned ? stripe : 37 + seed % 1543);
    marker_ = Payload(seed ^ 0x7aa1, aligned ? stripe : 201);
  }

  void Run(std::string_view action, std::string_view identity, size_t adopted, unsigned retry_seconds) {
    // The application retains the original three stripes until it can reconcile an uncertain Append.
    const bool retry_trial = action == "retrying-writer" || action == "reconcile-retry" || action == "verify-retry";
    if (retry_trial) {
      const size_t bytes = 3 * 8192 + (options_.replica_type == ReplicaType::EcAw ? 0 : step_.size());
      step_ = Payload(seed_ ^ 0xc513e7, bytes);
    }
    // Cold allocation at the 64 MiB boundary exercises normal SDK semantics. Outage trials use shorter deadlines.
    auto settings = (action == "capacity-boundary" || action.starts_with("discard-"))
                        ? SdkOptions{address_}
                        : SdkOptions{address_, 2200, 180, 250};
    settings.read_timeout_ms = settings.write_timeout_ms = settings.request_timeout_ms;
    if (retry_trial && options_.replica_type != ReplicaType::Replica)
      settings.max_ec_append_batch_bytes = (seed_ % 2 ? 3 : 1) * options_.ec.stripe_size_bytes;
    // Publishing a fence or seal receipt can lose a SERIALIZABLE conflict. Allow the 5 s MS work lease to
    // be reclaimed before checking the final decision. Physical source and data I/O keep their short deadlines.
    if (action == "namespace-reuse" || action == "namespace-replace" || action == "resize" || action == "sync-outage")
      settings.request_timeout_ms = 12000;
    // Build the multi-Group fixture on repeatedly reopened disks before arming the short control-path oracle.
    if (action == "range-outage") settings.write_timeout_ms = 8000;
    if (action == "shared-disk-outage") {
      settings.write_timeout_ms = 450;
      settings.read_source_cooldown_ms = 1500;
    }
    Check(sdk_.Initialize(settings), "initialize");
    if (action.starts_with("discard-")) return DiscardRestart(action, identity);
    if (action == "shared-disk-outage") return SharedDiskOutage();
    if (action == "business-namespace" || action == "verify-business-namespace")
      return BusinessNamespace(action == "business-namespace", identity);
    if (action == "resize" || action == "verify-resize") {
      Resize(action == "resize", identity);
      return;
    }
    if (action == "capacity-boundary") {
      DefaultCapacityBoundary();
      return;
    }
    if (action == "control-outage") {
      auto s = sdk_.LookupBlobId(name_, id_);
      Require((s.code == KYTESTORE_UNAVAILABLE || s.code == KYTESTORE_DEADLINE_EXCEEDED ||
               s.code == KYTESTORE_IO_TIMEOUT) &&
                  !id_.high && !id_.low,
              "fresh lookup during control outage");
      return;
    }
    if (action == "create") {
      Check(sdk_.CreateBlob(options_, id_), "create");
      BlobId duplicate{}, resolved{};
      Require(sdk_.CreateBlob(options_, duplicate).code == KYTESTORE_ALREADY_EXISTS, "duplicate live Blob name");
      Check(sdk_.LookupBlobId(name_, resolved), "resolve original name after conflict");
      Require(resolved.high == id_.high && resolved.low == id_.low, "conflict changed the name binding");
      auto writer = Writer();
      BlobAppendResult rejected{};
      Require(writer.Append(std::string(options_.capacity_bytes + 1, 'x'), rejected).code == KYTESTORE_OUT_OF_RANGE &&
                  !rejected.length,
              "Append crossing capacity");
      if (options_.replica_type == ReplicaType::EcAw)
        Require(writer.Append("x", rejected).code == KYTESTORE_INVALID_ARGUMENT && !rejected.length,
                "unaligned AW Append");
      const size_t split = options_.replica_type == ReplicaType::EcAw ? 8192 : 1 + seed_ % 4095;
      auto bytes = std::string_view(base_);
      Require(Write(writer, bytes.substr(0, split), false) == 0, "initial offset");
      Require(Write(writer, bytes.substr(split), true) == split, "second offset");
      Check(writer.Close(), "close confirmed prefix");
      Verify(base_);
      std::string formatted;
      Check(FormatBlobId(id_, formatted), "format ID");
      std::cout << "ID " << formatted << ' ' << base_.size() << std::endl;
      return;
    }

    AwaitReady("lookup", std::chrono::seconds(8), [&] { return sdk_.LookupBlobId(name_, id_); });
    std::string formatted;
    Check(FormatBlobId(id_, formatted), "format ID");
    Require(formatted == identity, "name resolved to a different Blob");
    if (action == "range-outage" || action == "finish-range" || action == "verify-range") return RangeRelease(action);
    if (action == "namespace-reuse" || action == "namespace-replace")
      return NamespaceReuse(action == "namespace-replace");
    if (action == "close-outage") {
      auto writer = Writer();
      Require(Write(writer, step_, false) == base_.size(), "write before losing the Seal target");
      Signal("READY");
      Completion close;
      Check(writer.CloseAsync(close), "queue Close with an offline disk");
      Check(close.Wait(), "publish the acknowledged EOF with an offline disk");
      Signal("PUBLISHED");
      return;
    }
    if (action == "sync-outage") {
      auto writer = Writer();
      BlobHandle reader;
      Check(sdk_.OpenBlob(id_, BlobOpenMode::ReadOnly, reader), "cache previously published EOF");
      Require(Write(writer, step_, false) == base_.size(), "append before taking every disk offline");
      Signal("READY");
      uint64_t end = 0;
      Completion published;
      Check(writer.SyncBlobMetaAsync(end, published), "queue publication while every CS is stopped");
      Check(published.Wait(), "publish while every CS is stopped");
      Require(end == base_.size() + step_.size(), "wrong published EOF");
      BlobStat state{};
      Check(sdk_.StatBlob(id_, state), "read catalog while the data plane is stopped");
      Require(state.used_size_bytes == end, "published EOF is missing from MS");
      Signal("PUBLISHED");
      ReadExactly(reader, base_.size(), step_, true);
      Check(reader.Close(), "close refreshed reader");
      Require(Write(writer, marker_, false) == end, "append after visibility publication");
      Check(writer.Close(), "publish continued writer");
      std::cout << "ADOPTED " << step_.size() << std::endl;
      return;
    }
    if (action == "verify-replacement") return Verify(marker_);
    if (action == "control-alive") return;
    if (action == "readable" || action == "unreadable" || action == "routed-read") {
      BlobHandle h;
      Check(sdk_.OpenBlob(id_, BlobOpenMode::ReadOnly, h), "open cached reader");
      const auto warm_at = seed_ % 8192;
      if (action == "routed-read") ReadExactly(h, warm_at, std::string_view(base_).substr(warm_at, 1), false);
      Signal("READY");
      if (action == "routed-read") {
        ReadExactly(h, warm_at, std::string_view(base_).substr(warm_at, 1), true);
        const std::string route = options_.replica_type == ReplicaType::Replica ? "alternate" : "ec_full";
        std::string metrics;
        Check(sdk_.GetMetricsText(metrics), "read route metrics");
        const auto key = "kytestore_sdk_blob_read_extents_total{route=\"" + route + "\"} ";
        const auto pos = metrics.find(key);
        Require(pos != metrics.npos && std::stoull(metrics.substr(pos + key.size())) > 0,
                "expected a degraded read on the selected disk");
        ReadExactly(h, 0, base_, true);
        Check(VerifySparse(h, base_), "sparse read during outage");
        std::cout << "ROUTE " << route << std::endl;
      } else if (action == "readable")
        ReadExactly(h, 0, base_, true);
      else {
        Completion done;
        std::string bytes(base_.size(), '?');
        size_t got = 123;
        Check(h.PReadAsync(0, bytes.data(), bytes.size(), got, done), "queue read with no online disks");
        const auto s = done.Wait();
        Require((s.code == KYTESTORE_UNAVAILABLE || s.code == KYTESTORE_IO_TIMEOUT ||
                 s.code == KYTESTORE_DEADLINE_EXCEEDED) &&
                    got == 0,
                "read across unavailable disks did not fail cleanly");
        std::cout << "READ_ERROR " << kytestore_status_label(s.code) << std::endl;
      }
      Check(h.Close(), "close cached reader");
    } else if (action == "crash-writer" || action == "racing-writer" || action == "stalled-writer" ||
               action == "retrying-writer" || action == "returning-writer") {
      auto writer = Writer();
      BlobAppendResult out{};
      Completion done;
      Signal("READY");
      Check(writer.AppendAsync(step_, out, done), "submit suffix");
      std::cout << "SUBMITTED" << std::endl;
      auto final = done.Wait();
      if (action == "stalled-writer" || action == "retrying-writer") {
        Require(final.code == KYTESTORE_OUTCOME_UNKNOWN && final.cause_code != KYTESTORE_OK && out.length == 0,
                "missing disk receipts failed to report an uncertain Append");
        Require(writer.Append(step_, out).code == KYTESTORE_OUTCOME_UNKNOWN && out.length == 0,
                "uncertain writer accepted a second Append");
        std::cerr << "unconfirmed Append cause=" << kytestore_status_label(final.cause_code) << std::endl;
        Signal("UNKNOWN");
        if (action == "retrying-writer") {
          const auto until = std::chrono::steady_clock::now() + std::chrono::seconds(retry_seconds);
          size_t retries = 0;
          do {
            Status status;
            if (retries % 2) {
              Completion retry;
              Check(writer.AppendAsync(step_, out, retry), "submit application retry");
              status = retry.Wait();
            } else
              status = writer.Append(step_, out);
            Require(status.code == KYTESTORE_OUTCOME_UNKNOWN && out.offset == UINT64_MAX && !out.length,
                    "unresolved application retry returned a usable range");
            ++retries;
          } while (retries < 256 || std::chrono::steady_clock::now() < until);
          uint64_t end = 0;
          Require(writer.SyncBlobMeta(end).code == KYTESTORE_OUTCOME_UNKNOWN && !end,
                  "Sync certified an unresolved range");
          std::string metrics;
          Check(sdk_.GetMetricsText(metrics), "collect application retry metrics");
          Require(metrics.find("kytestore_sdk_blob_append_failure_map_refreshes_total 1\n") != std::string::npos,
                  "repeated writer retries refreshed MS more than once");
          Signal("RETRIED " + std::to_string(retries));
        }
        throw std::runtime_error("uncertain writer was expected to be stopped");
      }
      Check(final, "complete suffix");
      Require(out.offset == base_.size() && out.length == step_.size(), "acknowledged wrong range");
      if (action == "returning-writer") {
        // A separate reader can only inspect bytes published by the writer's periodic Checkin.
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
        for (;;) {
          BlobStat stat;
          Check(sdk_.StatBlob(id_, stat), "observe active Checkin");
          if (stat.used_size_bytes == out.offset + out.length) break;
          Require(stat.used_size_bytes == base_.size() && std::chrono::steady_clock::now() < deadline,
                  "unexpected or missing published active EOF");
          std::this_thread::sleep_for(std::chrono::milliseconds(50));
        }
      }
      Signal("ACK");
      if (action == "returning-writer") {
        Require(Write(writer, marker_, false) == base_.size() + step_.size(), "old writer lost its append position");
        Check(writer.Close(), "close original writer after disk return");
        Verify(base_ + step_ + marker_);
        std::cout << "ADOPTED " << step_.size() << std::endl;
        return;
      }
      throw std::runtime_error("writer was expected to be stopped by the harness");
    } else if (action == "verify-active") {
      Verify(base_ + step_);
    } else if (action == "reconcile-retry") {
      auto writer = Writer();
      BlobStat stat;
      Check(sdk_.StatBlob(id_, stat), "read EOF adopted by MS");
      Require(stat.used_size_bytes >= base_.size() && stat.used_size_bytes <= base_.size() + step_.size(),
              "adopted EOF outside the submitted range");
      const size_t prefix = stat.used_size_bytes - base_.size();
      // The failed dispatch may already have stored multiple stripes on the surviving disks. A later
      // dispatch was never issued. The byte oracle below verifies every adopted byte before retrying.
      if (options_.replica_type != ReplicaType::Replica)
        Require(prefix <= settings.max_ec_append_batch_bytes && prefix % options_.ec.stripe_size_bytes == 0,
                "adopted EC suffix exceeded the dispatched complete stripes");
      // This test application knows the original bytes. Only the verified missing suffix may be reissued.
      Verify(base_ + step_.substr(0, prefix));
      if (prefix < step_.size())
        Require(Write(writer, std::string_view(step_).substr(prefix), false) == stat.used_size_bytes,
                "explicit retry did not start at the verified boundary");
      Require(Write(writer, marker_, true) == base_.size() + step_.size(), "duplicate or missing retry bytes");
      Check(writer.Close(), "publish reconciled retry");
      Verify(base_ + step_ + marker_);
      std::cout << "RECONCILED " << prefix << ' ' << step_.size() - prefix << std::endl;
    } else if (action == "takeover" || action == "uncertain-takeover" || action == "extend") {
      auto writer = Writer();
      if (action == "extend") Require(Write(writer, step_, true) == base_.size(), "resumed append offset");
      const size_t at = Write(writer, marker_, false);
      Require(at >= base_.size() && at <= base_.size() + step_.size(), "recovered EOF outside the offered range");
      if (action != "uncertain-takeover") Require(at == base_.size() + step_.size(), "acknowledged suffix was lost");
      Check(writer.Close(), "close successor");
      Verify(base_ + step_.substr(0, at - base_.size()) + marker_);
      std::cout << "ADOPTED " << at - base_.size() << std::endl;
    } else if (action == "verify" || action == "verify-retry") {
      Require(adopted <= step_.size(), "invalid recorded suffix");
      Verify(base_ + step_.substr(0, adopted) + marker_);
    } else
      throw std::runtime_error("unknown workload operation");
  }

 private:
  void SharedDiskOutage() {
    // Every placement includes the same seven real CS processes, regardless of their MS-selected slot order.
    std::array<BlobHandle, 4> writers;
    std::array<BlobId, 4> ids;
    for (size_t i = 0; i < writers.size(); ++i) {
      const auto name = name_ + "/outage-" + std::to_string(i);
      Check(sdk_.CreateBlob({65536, ReplicaType::Replica, name, {}, 7}, ids[i]), "create shared-disk Blob");
      Check(sdk_.OpenBlob(ids[i], BlobOpenMode::Append, writers[i]), "bind all seven disks");
    }
    const auto bytes = std::string_view(base_).substr(0, 4096);
    Signal("READY");
    BlobAppendResult result{};
    for (size_t i = 0; i < writers.size() - 1; ++i) {
      const auto s = writers[i].Append(bytes, result);
      Require(s.code == KYTESTORE_OUTCOME_UNKNOWN && !result.length, "failed disk certified a partial seven-way write");
    }
    for (unsigned i = 0; i < 256; ++i) {
      const auto s = writers.back().Append(bytes, result);
      Require(s.code == KYTESTORE_UNAVAILABLE && result.offset == UINT64_MAX,
              std::string("expected a local disk rejection, got ") + kytestore_status_label(s.code));
    }
    Signal("COOLED");
    const auto until = std::chrono::steady_clock::now() + std::chrono::seconds(8);
    for (;;) {
      const auto s = writers.back().Append(bytes, result);
      if (s.ok()) break;
      if (s.code != KYTESTORE_UNAVAILABLE || std::chrono::steady_clock::now() >= until)
        Check(s, "retry returning disk");
      std::this_thread::sleep_for(std::chrono::milliseconds(40));
    }
    Require(result.offset == 0 && result.length == bytes.size(), "recovered disk duplicated the application retry");
    Check(writers.back().Close(), "close retried writer");
    BlobHandle reader;
    Check(sdk_.OpenBlob(ids.back(), BlobOpenMode::ReadOnly, reader), "open retried Blob");
    ReadExactly(reader, 0, bytes, true);
    BlobStat stat;
    Check(sdk_.StatBlob(ids.back(), stat), "stat retried Blob");
    Require(stat.used_size_bytes == bytes.size(), "retry published more than the submitted bytes");
    std::string metrics;
    Check(sdk_.GetMetricsText(metrics), "inspect shared disk circuit");
    for (const char* event : {"cooldown_open", "probe", "recovered", "check_sent"}) {
      const auto sample = std::string("kytestore_sdk_blob_disk_events_total{event=\"") + event + "\"} 1\n";
      Require(metrics.find(sample) != metrics.npos, std::string("wrong disk event count: ") + event);
    }
    std::cout << "READMITTED " << stat.used_size_bytes << std::endl;
  }

  void NamespaceReuse(bool replace) {
    auto writer = Writer();
    BlobHandle reader;
    Check(sdk_.OpenBlob(id_, BlobOpenMode::ReadOnly, reader), "open original reader");
    const auto alias = name_ + "/alias", moved = name_ + "/renamed";
    Check(sdk_.HardLinkBlob(id_, alias), "link while open");
    Check(sdk_.RenameBlob(id_, alias, moved), "rename while open");
    BlobNamePage page;
    Check(sdk_.ListBlobNames(id_, {}, 1, page), "first name page");
    Require(page.names == std::vector<std::string>{name_} && page.has_more, "wrong first binding");
    Check(sdk_.ListBlobNames(id_, page.names.back(), 1, page), "last name page");
    Require(page.names == std::vector<std::string>{moved} && !page.has_more, "wrong last binding");
    Require(sdk_.DeleteBlob(id_).code == KYTESTORE_CONFLICT, "Delete retired a multiply linked Blob");
    Check(sdk_.UnlinkBlob(id_, moved), "remove extra binding");
    Require(Write(writer, step_, true) == base_.size(), "namespace mutation changed writer offset");
    ReadExactly(reader, 0, base_, false);
    const auto retired = id_;
    BlobId incoming{};
    const auto temporary = name_ + "/manifest.tmp";
    if (replace) {
      auto staged = options_;
      staged.blob_name = temporary;
      Check(sdk_.CreateBlob(staged, incoming), "create temporary manifest");
      id_ = incoming;
      auto next = Writer();
      Require(Write(next, marker_, false) == 0, "write temporary manifest");
      Check(next.Close(), "publish temporary data before replacing the name");
      id_ = retired;
    }
    Signal("READY");
    if (replace)
      Check(sdk_.RenameBlob(incoming, temporary, name_, RenameMode::ReplaceExisting),
            "replace while a disk is offline");
    else
      Check(sdk_.UnlinkBlob(retired, name_), "confirm final unlink while one disk stays offline");
    BlobAppendResult stale_append{};
    Require(!writer.Append(step_, stale_append).ok() && !stale_append.length, "retired writer acknowledged data");
    BlobId found{};
    BlobStat stat;
    Require(sdk_.StatBlob(retired, stat).code == KYTESTORE_NOT_FOUND, "retired ID visible in new metadata reads");
    if (replace) {
      Check(sdk_.LookupBlobId(name_, id_), "look up installed manifest");
      Require(id_.low == incoming.low && sdk_.LookupBlobId(temporary, found).code == KYTESTORE_NOT_FOUND,
              "incorrect replacement bindings");
    } else {
      Require(sdk_.LookupBlobId(name_, found).code == KYTESTORE_NOT_FOUND, "unlinked name still visible");
      Check(sdk_.CreateBlob(options_, id_), "reuse name during physical cleanup");
    }
    Require(id_.high == retired.high && id_.low != retired.low, "recycled Blob ID");
    Require(sdk_.UnlinkBlob(retired, name_).code == KYTESTORE_NOT_FOUND &&
                sdk_.DeleteBlob(retired).code == KYTESTORE_NOT_FOUND,
            "stale removal reached replacement");
    Signal("REBOUND");
    if (!replace) {
      auto replacement = Writer();
      Require(Write(replacement, marker_, false) == 0, "replacement inherited old data");
      Check(replacement.Close(), "close replacement");
    }
    Verify(marker_);
    char prefix[16]{};
    size_t got = 0;
    const auto stale = reader.PRead(0, prefix, sizeof(prefix), got);
    Require(stale.ok()
                ? got <= sizeof(prefix) && std::string_view(prefix, got) == std::string_view(base_).substr(0, got)
                : got == 0,
            "old read handle returned bytes from the replacement");

    // A confirmed delete must have fenced even a still-open writer on another SDK.
    Sdk remover;
    Check(remover.Initialize({address_, 12000}), "initialize deleting SDK");
    const auto surviving = id_;
    auto separate = options_;
    separate.blob_name = moved;
    Check(sdk_.CreateBlob(separate, id_), "create independent deletion target");
    auto active = Writer();
    Require(Write(active, marker_, true) == 0, "independent append");
    Check(remover.DeleteBlob(id_), "delete with active writer");
    BlobAppendResult rejected{};
    Require(!active.Append(marker_, rejected).ok() && !rejected.length, "stale writer appended after confirmed delete");
    Require(sdk_.LookupBlobId(moved, found).code == KYTESTORE_NOT_FOUND, "deleted name still visible");
    id_ = surviving;
    std::string formatted;
    Check(FormatBlobId(id_, formatted), "format replacement ID");
    std::cout << "REPLACEMENT " << formatted << std::endl;
  }

  void RangeRelease(std::string_view action) {
    constexpr size_t part = 8192;
    const auto payload = Payload(seed_ ^ 0xdac7, 4 * part);
    const auto data = std::string_view(payload);
    const size_t first = base_.size() + part;
    const size_t cut = first + part + (options_.replica_type == ReplicaType::EcAw ? 0 : 113);
    if (action == "range-outage") {
      for (size_t i = 0; i < 4; ++i) {
        auto writer = Writer();
        Require(Write(writer, data.substr(i * part, part), i % 2) == base_.size() + i * part, "prepare resize group");
        if (i != 3) {
          if (i == 0) {
            uint64_t actual = UINT64_MAX;
            Check(sdk_.FTruncateBlob(id_, base_.size() + part, actual), "resolve front cut on locally confirmed bytes");
            Require(actual == 0, "front cut failed to preserve the only predecessor");
          }
          Check(writer.Close(), "publish full group");
          continue;
        }
        uint64_t published = 0;
        Check(writer.SyncBlobMeta(published), "publish live tail before cutting");
        Require(published == base_.size() + 4 * part, "unpublished chaos tail");
        Signal("READY");
        uint64_t actual = UINT64_MAX;
        Check(sdk_.FTruncateBlob(id_, base_.size() + 2 * part, actual), "release prefix during a disk interruption");
        Require(actual == first, "front release discarded the wrong predecessor");
        Check(sdk_.TruncateBlob(id_, cut), "surrender the active writer during a disk interruption");
        BlobAppendResult stale{};
        Require(!writer.Append(marker_, stale).ok() && !stale.length, "surrendered writer accepted a late append");
        BlobStat stat{};
        Check(sdk_.StatBlob(id_, stat), "read the committed range while disks are interrupted");
        Require(stat.first_valid_offset == first && stat.used_size_bytes == cut, "incomplete resize publication");
        Signal("CUT");
      }
      return;
    }
    if (action == "finish-range") {
      for (unsigned attempt = 0;; ++attempt) {
        auto writer = Writer();
        BlobStat adopted{};
        Check(sdk_.StatBlob(id_, adopted), "obtain successor's adopted range");
        Require(adopted.first_valid_offset == first && adopted.used_size_bytes >= cut &&
                    adopted.used_size_bytes <= cut + marker_.size(),
                "successor recovered bytes outside the proposed suffix");
        const auto prefix = adopted.used_size_bytes - cut;
        if (prefix) {
          BlobHandle reader;
          Check(sdk_.OpenBlob(id_, BlobOpenMode::ReadOnly, reader), "verify an uncertain Append after disk return");
          ReadExactly(reader, cut, std::string_view(marker_).substr(0, prefix), false);
          Check(reader.Close(), "close verification reader");
        }
        if (prefix < marker_.size()) {
          BlobAppendResult out{};
          Completion done;
          Check(writer.AppendAsync(std::string_view(marker_).substr(prefix), out, done), "queue successor Append");
          const auto s = done.Wait();
          if (!s.ok() && attempt < 2 &&
              (s.code == KYTESTORE_OUTCOME_UNKNOWN || s.code == KYTESTORE_IO_TIMEOUT ||
               s.code == KYTESTORE_UNAVAILABLE || s.code == KYTESTORE_DEADLINE_EXCEEDED)) {
            Require(!out.length, "failed Append returned an acknowledged range");
            // The test application releases this handle and reacquires the lease. Only verified missing bytes
            // may be reissued, including after cold physical creation times out on the returning disk.
            std::cerr << "reconcile successor after " << kytestore_status_label(s.code) << '\n';
            continue;
          }
          Check(s, "append verified missing suffix");
          Require(out.offset == adopted.used_size_bytes && out.length == marker_.size() - prefix,
                  "successor reused the wrong offset");
        }
        Check(writer.Close(), "publish successor at retired offset");
        break;
      }
    }
    BlobStat stat{};
    Check(sdk_.StatBlob(id_, stat), "stat released range");
    Require(stat.first_valid_offset == first && stat.used_size_bytes == cut + marker_.size(), "resize did not persist");
    BlobHandle reader;
    Check(sdk_.OpenBlob(id_, BlobOpenMode::ReadOnly, reader), "open resized blob independently");
    size_t got = 1;
    char byte{};
    Require(reader.PRead(first - 1, &byte, 1, got).code == KYTESTORE_OUT_OF_RANGE && !got, "discarded prefix visible");
    ReadExactly(reader, first, data.substr(part, cut - first), true);
    ReadExactly(reader, cut, marker_, false);
    Check(reader.Close(), "close resized blob");
  }

  // Each command executes in a fresh SDK process. The oracle uses original bytes
  // and physical geometry only. Never ask MS which ranges should still be readable.
  void DiscardRestart(std::string_view action, std::string_view identity) {
    constexpr size_t page = 4082, cluster = 256 * page, start = cluster - page, end = 6U << 20;
    constexpr size_t other = start + 2 * cluster, cut = other + cluster + 131;
    auto payload = Payload(seed_, end);
    const std::string_view bytes(payload);
    if (action == "discard-create") {
      options_ = {8U << 20, ReplicaType::Replica, name_, {}, 3};
      Check(sdk_.CreateBlob(options_, id_), "create sparse Blob");
      auto writer = Writer();
      Require(Write(writer, bytes, false) == 0, "initial sparse offset");
      Check(writer.Close(), "seal sparse Blob");
      Check(sdk_.DiscardBlob(id_, start + 1, cluster - 1), "leave one byte live");
      std::string formatted;
      Check(FormatBlobId(id_, formatted), "format sparse ID");
      std::cout << "ID " << formatted << std::endl;
      return;
    }
    Check(ParseBlobId(identity, id_), "parse sparse ID");
    if (action == "discard-complete") {
      Check(sdk_.DiscardBlob(id_, {{other, cluster}, {start, 1}, {other + 2, cluster - 2}}),
            "complete nonadjacent clusters");
      Check(sdk_.DiscardBlob(id_, start, cluster), "replay first cluster");
      return;
    }
    if (action == "discard-reuse") {
      Check(sdk_.TruncateBlob(id_, cut), "cut sparse tail");
      auto writer = Writer();
      Require(Write(writer, marker_, false) == cut, "reuse discarded suffix offsets");
      Check(writer.Close(), "seal replacement suffix");
      return;
    }
    if (action == "discard-hole") {
      Check(sdk_.DiscardBlob(id_, 0, cut), "convert first group to hole");
      return;
    }
    BlobHandle h;
    Check(sdk_.OpenBlob(id_, BlobOpenMode::ReadOnly, h), "open sparse reader");
    auto rejected = [&](size_t offset) {
      char buf[2]{};
      size_t n = 17;
      Require(h.PRead(offset, buf, 2, n).code == KYTESTORE_RANGE_DISCARDED && !n, "discard returned data");
    };
    if (action == "discard-verify-hole") {
      rejected(0);
      rejected(cut - 1);
      ReadExactly(h, cut, marker_, true);
    } else if (action == "discard-verify-partial") {
      ReadExactly(h, 0, bytes.substr(0, start + 1), true);
      rejected(start);
      ReadExactly(h, start + cluster, bytes.substr(start + cluster), false);
    } else {
      const bool replaced = action == "discard-verify-reused";
      Require(replaced || action == "discard-verify", "unknown discard command");
      ReadExactly(h, 0, bytes.substr(0, start), false);
      rejected(start - 1);
      rejected(start + cluster - 1);
      ReadExactly(h, start + cluster, bytes.substr(start + cluster, cluster), true);
      rejected(other);
      ReadExactly(h, other + cluster, bytes.substr(other + cluster, (replaced ? cut : end) - other - cluster), false);
      if (replaced) ReadExactly(h, cut, marker_, true);
      char out[4]{};
      BlobReadRange r[] = {
          {start - 1, out, 1}, {start, out + 1, 1}, {other - 1, out + 2, 1}, {other + cluster, out + 3, 1}};
      Require(h.MultiPRead(r, 4).code == KYTESTORE_RANGE_DISCARDED && !r[1].bytes_read &&
                  r[1].status.code == KYTESTORE_RANGE_DISCARDED && r[0].bytes_read && r[2].bytes_read &&
                  r[3].bytes_read && out[0] == bytes[start - 1] && out[2] == bytes[other - 1] &&
                  out[3] == bytes[other + cluster],
              "mixed sparse read");
    }
    Check(h.Close(), "close sparse reader");
  }

  void Resize(bool create, std::string_view identity) {
    const bool aw = options_.replica_type == ReplicaType::EcAw;
    const size_t part = aw ? 8192 : 8223, cut = 5 * part - (aw ? 0 : 13);
    options_.capacity_bytes = 4 * part;
    const auto payload = Payload(seed_, 6 * part);
    const auto bytes = std::string_view(payload);
    if (create) {
      Check(sdk_.CreateBlob(options_, id_), "create resize Blob");
      uint64_t synced = UINT64_MAX, first = UINT64_MAX;
      auto writer = Writer();
      Check(writer.SyncBlobMeta(synced), "sync empty writer");
      Require(!synced, "empty barrier returned data");
      for (size_t i = 0; i != 4; ++i) {
        // Queue a write then immediately enqueue the barrier on the same handle.
        BlobAppendResult appended{};
        Completion done;
        Check(writer.AppendAsync(bytes.substr(i * part, part), appended, done), "queue before Sync");
        Completion publish;
        Check(writer.SyncBlobMetaAsync(synced, publish), "queue behind admitted Append");
        Check(publish.Wait(), "publish admitted Append");
        Check(done.Wait(), "complete ordered Append");
        Require(appended.offset == i * part && synced == (i + 1) * part, "Sync passed an admitted Append");
        if (i != 3) {
          Check(writer.Close(), "close extent");
          writer = Writer();
        }
      }
      Check(writer.SyncBlobMeta(synced), "repeat unchanged barrier");
      Check(sdk_.TruncateBlob(id_, synced), "truncate to the live EOF");
      Require(sdk_.FTruncateBlob(id_, synced + 1, first).code == KYTESTORE_OUT_OF_RANGE && !first, "invalid front cut");
      // A full writer reopened before the head release starts without a prepared group.
      if (aw) {
        Check(writer.Close(), "close at capacity");
        writer = Writer();
      }
      Check(sdk_.FTruncateBlob(id_, 2 * part, first), "release at a group boundary");
      Require(first == part, "front cut failed to retain the predecessor");
      Check(sdk_.FTruncateBlob(id_, synced, first), "release completed groups up to EOF");
      Require(first == 2 * part, "front cut moved the wrong number of groups");
      Check(sdk_.FTruncateBlob(id_, 0, first), "repeat an older front cut");
      Require(first == 2 * part, "front cut regressed");
      Require(Write(writer, bytes.substr(synced), false) == 4 * part, "released bytes did not replenish capacity");
      Check(writer.SyncBlobMeta(synced), "sync above original absolute capacity");
      Require(synced == 6 * part, "barrier after front cut lost the absolute position");
      if (aw) Require(sdk_.TruncateBlob(id_, cut + 1).code == KYTESTORE_INVALID_ARGUMENT, "unaligned EC_AW tail cut");
      Check(sdk_.TruncateBlob(id_, cut), "fence the live writer and cut a retained group");
      BlobAppendResult late{};
      Require(!writer.Append(marker_, late).ok() && !late.length, "stale writer appended after truncation");
      auto successor = Writer();
      Require(Write(successor, marker_, false) == cut, "replacement writer did not resume at cut");
      Check(successor.SyncBlobMeta(synced), "sync replacement suffix");
      Require(synced == cut + marker_.size(), "wrong replacement durable end");
      Completion closed;
      Check(successor.CloseAsync(closed), "submit successor close");
      Check(closed.Wait(), "close successor");
    } else
      Check(sdk_.LookupBlobId(name_, id_), "resolve resized Blob after restart");

    BlobStat stat{};
    Check(sdk_.StatBlob(id_, stat), "stat resized Blob");
    Require(stat.first_valid_offset == 2 * part && stat.used_size_bytes == cut + marker_.size(),
            "resized bounds changed");
    BlobHandle reader;
    Check(sdk_.OpenBlob(id_, BlobOpenMode::ReadOnly, reader), "open retained interval");
    uint64_t rejected = 7;
    Require(reader.SyncBlobMeta(rejected).code == KYTESTORE_INVALID_ARGUMENT && !rejected,
            "reader accepted a durability barrier");
    char byte = 0;
    size_t got = 1;
    Require(reader.PRead(stat.first_valid_offset - 1, &byte, 1, got).code == KYTESTORE_OUT_OF_RANGE && !got,
            "fresh reader exposed discarded prefix");
    BlobReadRange mixed[] = {{stat.first_valid_offset - 1, nullptr, 0}, {stat.first_valid_offset, &byte, 1}};
    const auto sparse = reader.MultiPRead(mixed, std::size(mixed));
    Require(sparse.code == KYTESTORE_OUT_OF_RANGE && mixed[0].status.code == sparse.code && !mixed[0].bytes_read &&
                !mixed[1].status.code && mixed[1].bytes_read == 1 && byte == bytes[stat.first_valid_offset],
            "sparse reader lost the retained neighbor of a discarded range");
    ReadExactly(reader, stat.first_valid_offset, bytes.substr(stat.first_valid_offset, cut - stat.first_valid_offset),
                true);
    ReadExactly(reader, cut, marker_, false);
    Check(reader.Close(), "close retained reader");
    std::string formatted;
    Check(FormatBlobId(id_, formatted), "format resized ID");
    if (create)
      std::cout << "ID " << formatted << ' ' << stat.used_size_bytes << std::endl;
    else
      Require(formatted == identity, "resized Blob changed identity");
  }

  void BusinessNamespace(bool inject, std::string_view identity) {
    constexpr uint16_t ns = 42;
    BlobId original{};
    Check(ParseBlobId(identity, original), "parse default Blob ID");
    options_.namespace_id = ns;
    const auto late_name = name_ + "-late";
    auto late = options_;
    late.blob_name = late_name;
    if (inject) {
      BlobId missing{};
      Require(sdk_.LookupBlobId(name_, missing, UINT16_MAX).code == KYTESTORE_NAMESPACE_NOT_FOUND && !missing.low,
              "unregistered catalog admitted a lookup");
      const auto registration = sdk_.CreateNamespace(ns, "chaos-orders", "order events");
      if (registration.ok()) {
        Check(sdk_.RenameNamespace(ns, "chaos-archive"), "rename active namespace");
      } else {
        // Repeated trials in this private database also exercise creation in an existing tombstone.
        Require(registration.code == KYTESTORE_ALREADY_EXISTS, "register business namespace");
      }
      NamespaceUsage before, after;
      Check(sdk_.GetNamespaceUsage(ns, before), "read business usage before creating blobs");
      Check(sdk_.CreateBlob(options_, id_), "create same name in business namespace");
      const auto scoped = id_;
      auto writer = Writer();
      Require(Write(writer, step_, false) == 0, "seed business Blob");
      Check(writer.Close(), "publish business Blob");
      BlobHandle reader;
      Check(sdk_.OpenBlob(scoped, BlobOpenMode::ReadOnly, reader), "open business reader");
      ReadExactly(reader, 0, step_, false);
      Check(sdk_.SoftDeleteNamespace(ns), "soft-delete business namespace");
      Check(sdk_.CreateBlob(late, id_), "admit late writer");
      auto active = Writer();
      Require(Write(active, base_, false) == 0, "warm late writer group");
      Signal("READY");
      // Both MS processes are down. These requests must use the established CS routes.
      ReadExactly(reader, 0, step_, true);
      Require(Write(active, step_, true) == base_.size(), "append to active group during MS outage");
      Signal("DATA_OK");
      Check(active.Close(), "publish late writer after both MS restart");
      Check(sdk_.GetNamespaceUsage(ns, after), "measure both published blobs after MS restart");
      Require(after.logical_bytes == before.logical_bytes + base_.size() + 2 * step_.size() &&
                  after.physical_bytes >= after.logical_bytes,
              "business namespace usage changed across MS takeover");
      Check(reader.Close(), "close business reader");
      const auto after_name = name_ + "-after-restart";
      late.blob_name = after_name;
      Check(sdk_.CreateBlob(late, id_), "create in soft-deleted namespace on recovered MS");
    }
    NamespacePage page;
    Check(sdk_.ListNamespaces(ns - 1, 1, page), "list recovered namespace");
    Require(page.entries.size() == 1 && page.entries.front().id == ns && page.entries.front().soft_deleted &&
                page.entries.front().name == "chaos-archive" && page.entries.front().description == "order events",
            "namespace tombstone changed during recovery");
    Check(sdk_.LookupBlobId(name_, id_), "lookup default sibling");
    Require(id_.high == original.high && id_.low == original.low, "default name rebound across namespaces");
    Verify(base_);
    Check(sdk_.LookupBlobId(name_, id_, ns), "lookup same name in recovered namespace");
    Require(id_.high == original.high && id_.low != original.low && kytestore_blob_namespace_id(id_) == ns,
            "wrong business Blob after MS restart");
    Verify(step_);
    Check(sdk_.LookupBlobId(late_name, id_, ns), "lookup late writer");
    BlobListPage bindings;
    Check(sdk_.ListBlobs(late_name, {}, 1, bindings), "list late name in default after MS restart");
    Require(bindings.entries.empty() && !bindings.has_more, "default listing exposed the late business Blob");
    Check(sdk_.ListBlobs(late_name, {}, 1, bindings, ns), "list late name in soft-deleted namespace after MS restart");
    Require(bindings.entries.size() == 1 && !bindings.has_more && bindings.entries[0].name == late_name &&
                bindings.entries[0].id.high == id_.high && bindings.entries[0].id.low == id_.low,
            "recovered namespace listing lost the late business Blob");
    Verify(base_ + step_);
    Check(sdk_.LookupBlobId(name_ + "-after-restart", id_, ns), "lookup post-restart create");
    Require(kytestore_blob_namespace_id(id_) == ns, "post-restart create lost its namespace");
    Require(sdk_.LookupBlobId(late_name, id_).code == KYTESTORE_NOT_FOUND && !id_.low, "late name leaked into default");
  }

  void DefaultCapacityBoundary() {
    const size_t capacity = client::ChunkCreateProfile::kDefaultCapacityBytes;
    constexpr size_t overlap = 13, suffix = 8192, batch = 1U << 20;
    options_.capacity_bytes = capacity - overlap + suffix;
    Check(sdk_.CreateBlob(options_, id_), "create default-capacity test Blob");
    auto writer = Writer();
    auto blocks = [&](auto consume) {
      for (size_t at = 0; at < capacity - overlap; at += batch)
        consume(at, Payload(seed_ ^ at, std::min(batch, capacity - overlap - at)));
      consume(capacity - overlap, Payload(seed_ ^ capacity, suffix));
    };
    blocks([&](size_t at, const auto& bytes) {
      Require(Write(writer, bytes, false) == at, "wrong offset across default group rotation");
    });
    Check(writer.Close(), "close full default group and successor");
    BlobHandle reader;
    Check(sdk_.OpenBlob(id_, BlobOpenMode::ReadOnly, reader), "open full-size Blob");
    blocks([&](size_t at, const auto& bytes) { ReadExactly(reader, at, bytes, true); });
    Check(reader.Close(), "close verified full-size Blob");
    std::string formatted;
    Check(FormatBlobId(id_, formatted), "format ID");
    std::cout << "BOUNDARY " << formatted << ' ' << capacity << std::endl;
  }

  static void Signal(std::string_view message) {
    std::cout << message << std::endl;
    std::string reply;
    Require(std::getline(std::cin, reply) && reply == "continue", "lost chaos controller");
  }
  template <class Operation>
  void AwaitReady(const char* operation, std::chrono::seconds budget, Operation request) {
    AwaitReadyUntil(operation, std::chrono::steady_clock::now() + budget, request);
  }
  template <class Operation>
  void AwaitReadyUntil(const char* operation, std::chrono::steady_clock::time_point until, Operation request) {
    auto status = tests::AwaitControlReady(request, [&](const Status& s) {
      const auto now = std::chrono::steady_clock::now();
      std::cerr << operation << "_retry status=" << kytestore_status_label(s.code)
                << " cause=" << kytestore_status_label(s.cause_code)
                << " remaining_ms=" << std::chrono::duration_cast<std::chrono::milliseconds>(until - now).count()
                << " detail=" << s.message << '\n';
      if (now >= until) return false;
      std::this_thread::sleep_until(std::min(until, now + std::chrono::milliseconds(120)));
      return std::chrono::steady_clock::now() < until;
    });
    Check(status, operation);
  }
  BlobHandle Writer() {
    BlobHandle h;
    AwaitReady("writer_open", std::chrono::seconds(35), [&] { return sdk_.OpenBlob(id_, BlobOpenMode::Append, h); });
    return h;
  }
  static size_t Write(BlobHandle& h, std::string_view data, bool async) {
    BlobAppendResult out{};
    if (async) {
      Completion done;
      Check(h.AppendAsync(data, out, done), "queue Append");
      Check(done.Wait(), "complete Append");
    } else
      Check(h.Append(data, out), "Append");
    Require(out.length == data.size(), "incomplete Append reported success");
    return out.offset;
  }
  static Status VerifySparse(BlobHandle& handle, std::string_view expected) {
    std::array<std::array<char, 31>, 3> outputs{};
    const auto width = std::min(expected.size(), outputs.front().size());
    const auto last = expected.size() - width;
    BlobReadRange ranges[] = {
        {last, outputs[0].data(), width}, {0, outputs[1].data(), width}, {last / 2, outputs[2].data(), width}};
    Completion done;
    auto s = handle.MultiPReadAsync(ranges, std::size(ranges), done);
    if (!s.ok()) return s;
    s = done.Wait();
    for (const auto& r : ranges)
      if (s.ok() || r.bytes_read)
        Require(!r.status.code && r.bytes_read == width &&
                    std::string_view(static_cast<char*>(r.buffer), width) == expected.substr(r.offset, width),
                "sparse read returned different bytes or length");
    return s;
  }

  void Verify(std::string_view expected) {
    // Verification follows recovery or fixture creation. Retry transient observations within one shared budget.
    // A successful read is checked byte-for-byte on its first return. Explicit fault probes use a single attempt.
    const auto until = std::chrono::steady_clock::now() + std::chrono::seconds(8);
    const auto verify = [&](const char* operation, auto request) { AwaitReadyUntil(operation, until, request); };
    BlobStat stat;
    verify("stat", [&] { return sdk_.StatBlob(id_, stat); });
    Require(stat.used_size_bytes == expected.size() && stat.capacity_bytes == options_.capacity_bytes &&
                stat.replica_type == options_.replica_type,
            "persisted Blob size or layout differs");
    BlobHandle reader;
    verify("open reader", [&] { return sdk_.OpenBlob(id_, BlobOpenMode::ReadOnly, reader); });
    verify("PRead", [&] { return ReadExactlyOnce(reader, 0, expected, false); });
    verify("sparse PRead", [&] { return VerifySparse(reader, expected); });
    const auto at = seed_ % expected.size();
    verify("async PRead", [&] { return ReadExactlyOnce(reader, at, expected.substr(at), true); });
    char suffix[2]{};
    size_t got = 0;
    verify("read across EOF", [&] { return reader.PRead(expected.size() - 1, suffix, sizeof(suffix), got); });
    Require(got == 1 && suffix[0] == expected.back(), "short read did not stop at published EOF");
    char byte{};
    got = 1;
    verify("read at EOF", [&] { return reader.PRead(expected.size(), &byte, 1, got); });
    Require(got == 0, "exact EOF produced data");
    auto s = reader.PRead(expected.size() + 1, &byte, 1, got);
    Require(s.code == KYTESTORE_OUT_OF_RANGE && !got, "new handle exposed bytes beyond acknowledged EOF");
    Check(reader.Close(), "close verified reader");
  }

  Sdk sdk_;
  std::string address_, name_;
  uint64_t seed_;
  BlobCreateOptions options_;
  BlobId id_{};
  std::string base_, step_, marker_;
};
}  // namespace kytestore::chaos

int main(int argc, char** argv) {
  if (argc != 8 && argc != 9) return 2;
  try {
    kytestore::chaos::ClusterClient client(argv[1], argv[3], argv[4], std::stoull(argv[5]));
    client.Run(argv[2], argv[6], std::stoull(argv[7]), argc == 9 ? std::stoul(argv[8]) : 0);
    return 0;
  } catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
  }
}
