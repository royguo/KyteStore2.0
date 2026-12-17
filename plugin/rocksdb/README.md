# RocksDB on KyteStore

This project ships upstream RocksDB with a client-side FileSystem for one fixed Primary and multiple read-only Secondary processes. They open the same logical database directory on the same KyteStore cluster. Each process writes its diagnostic log to a private local directory. Applications use the upstream RocksDB C++ API through the database returned by the adapter.

## Build and package

Use Linux, Git, CMake 3.20+, Ninja, a C++20 compiler and a released KyteStore SDK 2.1 or later in the 2.x series. Packaging and live tests use Python 3.9+. For the libc++ distribution, install Clang and the libc++ development headers. After building KyteStore with `./build.sh`, run the following command from the repository root.

```sh
./build_plugins.sh --plugin rocksdb
```

The root command uses the prebuilt SDK and publishes the archive and SHA-256 file in `output/rocksdb/`. The plugin initializes the pinned RocksDB and gflags submodules on first use. It builds the adapter and operator tools, runs the contract tests, and exercises the tools and an external CMake consumer from the extracted archive. [Run the Primary and Secondary example](examples/README.md)

For a standalone plugin build, run the following command from `plugin/rocksdb/` with an SDK distribution containing its headers, libraries, CMake package, manifest and licenses. The standalone default output is `plugin/rocksdb/output/`.

```sh
./build.sh --sdk "$SDK_PREFIX"
```

Both entry points accept `--build-dir`, `--output` and `--jobs`. For a host-linked development SDK use `--build-only` with the matching compiler and standard library.

## Archive layout

The archive name contains the plugin version, target architecture and C++ runtime. For example, `kytestore-rocksdb-plugin-0.2.0-x86_64-libcxx.tar.gz` extracts to `kytestore-rocksdb-plugin-0.2.0-x86_64-libcxx/`. Build this adapter against a KyteStore SDK with business namespace support. Recompile C++ consumers against the 0.2 headers and library because the public connection layout changed. The operating commands below use `$prefix` for the extracted directory.

| Path under the extracted directory | Contents |
| --- | --- |
| `bin/` | `db_bench`, `ldb`, `sst_dump`, `kyte-rocksdb-admin` and `kyte-rocksdb-example` |
| `include/` | Upstream headers in `rocksdb/` and the adapter API in `kytestore_rocksdb/database.h` |
| `lib/x86_64-linux-gnu/` | RocksDB, the adapter and the KyteStore client runtime in this build. CMake consumers use `cmake/KyteStoreRocksDB/` under the library directory. |
| `share/kytestore-rocksdb/` | This guide, the version manifests and the runnable C++ example in `examples/` |
| `share/licenses/` | Licenses for the plugin, RocksDB, gflags and the bundled SDK dependencies |

From the extracted directory, run `cat share/kytestore-rocksdb/manifest.json` to read the plugin, RocksDB and KyteStore SDK versions and the adapter and RocksDB Git revisions. The adjacent `sdk-manifest.json` records the SDK build revision and C++ runtime.

## Operator tools

For an online KyteStore database, run `bin/kyte-rocksdb-admin` from the extracted package. Supply the Coordinator seeds and logical directory used by the application. Each inspection opens a read-only Secondary registration for the command's lifetime. The Primary can keep writing. The command returns the tool's exit status and releases the registration after the tool exits.

| Command from the extracted directory | Result |
| --- | --- |
| `bin/kyte-rocksdb-admin "$COORDINATOR_SEEDS" "$DB_DIRECTORY" inspect ldb get order-42` | Print the value visible at open, including published WAL writes |
| `bin/kyte-rocksdb-admin "$COORDINATOR_SEEDS" "$DB_DIRECTORY" inspect ldb scan 20` | Print up to 20 key/value pairs in key order. The default limit is 100. |
| `bin/kyte-rocksdb-admin "$COORDINATOR_SEEDS" "$DB_DIRECTORY" inspect sst_dump` | Check the SSTs published in the Secondary's MANIFEST view. Each verified file prints its name and `OK`. An empty set, unreadable file or checksum error returns a failure. Append a basename such as `000009.sst` to check one file. |
| `bin/kyte-rocksdb-admin "$COORDINATOR_SEEDS" "$DB_DIRECTORY" inspect db_bench readseq 1000` | Measure up to 1,000 sequential reads. Also accepts `readreverse` and `readrandom`. Random reads use upstream db_bench's generated key format and may miss application keys. |

For binary keys or values, use `inspect ldb --hex get 0x6F726465722D3432` or `inspect ldb --hex scan 20`. The hexadecimal forms preserve embedded zero bytes.

For a local RocksDB directory, invoke `bin/ldb`, `bin/sst_dump` and `bin/db_bench` directly with upstream options. For example, `bin/ldb --db="$LOCAL_DB" get order-42` reads a local key. Use a dedicated scratch directory for write benchmarks such as `fillseq`, which can recreate the selected local database. The benchmark executable includes its gflags runtime. Regular KyteStore Blob performance tests use the repository's `tools/bench_tool/`.

## Open a database

The physical cluster, business namespace ID and normalized directory identify a database. The Primary and all its Secondaries use the same ID and directory. Omitted namespace options use the permanent `default` (ID 1). Set the two connection fields to select or register a business namespace when opening the database.

```cpp
kytestore_rocksdb::OpenOptions options;
options.connection.namespace_id = 42;
options.connection.namespace_name = "orders";
```

DB open checks the ID before acquiring a database registration. A missing ID and supplied name create the namespace. Supplying only an ID opens an existing namespace, including a soft-deleted one. An explicit name must match the registered ID. Concurrent opens of the same pair can proceed together. A conflicting pair fails before touching any database files. The namespace can be created even when the subsequent DB open fails. Only a Primary with `create_if_missing` can initialize a missing database.

Pass `--namespace-id 42` before the seeds in `kyte-rocksdb-admin` to select the same database for owners, collection, fenced release and online inspection. Administrative commands require an existing namespace. The optional `--namespace-name orders` checks the current display name.

Link `KyteStoreRocksDB::kytestore_rocksdb` and include `<kytestore_rocksdb/database.h>`. `Database::Open` accepts the Coordinator seeds, logical database directory, mode and local log directory. The normalized directory accepts 1–192 bytes. Leading and trailing slashes refer to the same logical database. Three data replicas are the default. Choose the replica count in `Connection` when deploying to a smaller test cluster. Destroy iterators and other DB-owned resources before calling `Database::Close` and check its status.

The stable-storage prerequisite for a Primary applies to WAL, MANIFEST and SST files. KyteStore confirms direct I/O on the required replicas and publishes EOF at MetaServer. Blob `SyncBlobMeta` issues no extra device flush. Set `OpenOptions::stable_writes` only on a deployment where acknowledged writes throughout the backing storage path survive power loss and catalog commits are durable. Write-through storage or verified power-loss protection can satisfy this condition. Opening a Primary without this acknowledgement returns `NotSupported`. The process-crash tests below exercise recovery of acknowledged writes on a running storage cluster. [Blob publication and durability](https://github.com/royguo/KyteStore2.0/blob/main/docs/design/sdk.md#blob-interface)

```sh
"$prefix/share/kytestore-rocksdb/examples/run.sh" --stable-writes "$COORDINATOR_SEEDS" examples/orders
```

A long-lived Primary calls `db().Put`, `Write`, `Flush` and `CompactRange` normally. A Secondary calls `db().TryCatchUpWithPrimary()` before reading a newer published view. Catch-up replays the MANIFEST and WAL independently on each Secondary. For read-after-write across clients, put a commit marker in the same WriteBatch as the data and wait for that marker on the reader. Manual WAL buffering delays visibility until the writer flushes the WAL. Writes with WAL disabled become visible after memtable flush and MANIFEST publication. [Upstream Secondary semantics](https://github.com/meta/rocksdb/blob/v11.14.0/include/rocksdb/db.h#L319-L364)

During catch-up the plugin retries a zero-byte WAL timeout once at the same offset if the read deadline allows. If the read still fails, `db().TryCatchUpWithPrimary()` reports the error. Later calls still process the MANIFEST and can recover after a Primary flush retires the affected WAL reader. Keep checking the return status. The plugin leaves the DB open so existing iterators retain their view. If the application deadline expires, read from the Primary or release iterators and reopen the Secondary.

## File lifetime and recovery

Each database has its own encoded Blob prefix. Files use byte-granular replicated Append, with a 128 GiB limit per file. WAL Flush publishes the contiguous acknowledged tail while the writer stays open. A lost append receipt latches the file error, including for later Sync and Close. Reopen and let RocksDB recover its valid log prefix. Atomic replacement publishes CURRENT only after its temporary file is ready.

Before removing a live name the Primary adds a protective hard link. Obsolete numbered SST, blob, WAL and MANIFEST generations remain discoverable by their old file numbers so a Secondary that has seen a MANIFEST can still open its files. Replacement of mutable names retains the old ID for readers that already opened it. Retained generations consume space until offline collection. The base profile uses buffered I/O, the default column family and uncompressed tables. It supports sequential file writes and batch reads. WAL recycling, mmap, positioned overwrite, timestamp-based WAL retention and shared-file truncation by an SST deletion scheduler are outside this profile.

The Primary acquires a single exclusive registration before opening RocksDB. Clean close releases that exact registration after all upstream file handles close. A crash leaves a registration for inspection. Fence the original process or host externally before releasing its registration. Supplying an old registration ID cannot release a new owner. This release uses explicit failover.

```sh
"$prefix/bin/kyte-rocksdb-admin" "$COORDINATOR_SEEDS" tenant/orders owners
# After fencing the original owner, use the exact name and ID printed above.
"$prefix/bin/kyte-rocksdb-admin" "$COORDINATOR_SEEDS" tenant/orders release-fenced members/primary "$OLD_BLOB_ID"
```

Schedule an offline window to reclaim retired generations. Close the Primary and every Secondary, then run the command below. A maintenance registration excludes new opens during collection. Any existing member makes it return Busy. A crashed reader or collector can be recovered with the same inspect, fence and conditional release procedure. Collection is safe to repeat after interruption.

```sh
"$prefix/bin/kyte-rocksdb-admin" "$COORDINATOR_SEEDS" tenant/orders collect
```

## Tests and upstream upgrades

To run the multi-process suite from the repository root, supply the seeds of a writable test cluster with three independent ChunkServer nodes. The suite uses the default namespace and test namespace 65495 (`kytestore-rocksdb-integration`). Each run creates unique database directories. It verifies namespace isolation, active WAL catch-up, transient and repeated WAL timeouts, recovery after a flush, a lagging iterator after compaction, competing Primary opens, Primary and Secondary process crashes, restart and offline collection.

```sh
./build_plugins.sh --plugin rocksdb --coordinator "$TEST_COORDINATOR_SEEDS"
```

| Directory | Purpose |
| --- | --- |
| `third_party/rocksdb/` | Upstream Git submodule pinned to stable v11.14.0 |
| `third_party/gflags/` | Git submodule pinned to v2.3.0 for the statically linked db_bench flag parser |
| `include/kytestore_rocksdb/`, `src/` | Public open and maintenance API, Blob FileSystem and registration implementation |
| `tools/`, `examples/` | Operator commands, read-only tool FileSystem and external CMake consumer |
| `tests/` | Failure-contract tests and live multi-process acceptance |
| `cmake/` | Distribution metadata templates |

To upgrade, fetch the selected stable tag inside the submodule, check out its commit and record the updated gitlink in the parent project. Keep filesystem changes in `src/`. Build in a fresh directory, run both test suites, verify a packaged consumer, and test opening a database created with the previous distribution before publishing the upgrade. RocksDB's source and the core KyteStore build are independent of the adapter.
