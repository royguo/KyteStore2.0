# Use the RocksDB plugin

Use one RocksDB Primary to write a database and one or more read-only Secondaries to query it from other processes or hosts. Every client opens the same logical directory on the same KyteStore cluster. This walkthrough writes `order-42=paid`, reads it from a Secondary and checks it with the packaged operator tools.

## Build and unpack the plugin

From the Linux source checkout, build the KyteStore SDK once with `./build.sh`. The root plugin script uses that SDK to compile, test and package RocksDB.

```sh
./build_plugins.sh --plugin rocksdb
```

The script writes the archive and its SHA-256 file to `output/rocksdb/`. For the x86-64 libc++ build of plugin 0.2.0, run the following commands from the repository root. Use the name printed by the build on other platforms.

```sh
tar -xf output/rocksdb/kytestore-rocksdb-plugin-0.2.0-x86_64-libcxx.tar.gz -C output/rocksdb
cd output/rocksdb/kytestore-rocksdb-plugin-0.2.0-x86_64-libcxx
```

The remaining commands run from the extracted directory. Its `share/kytestore-rocksdb/manifest.json` records the plugin, upstream RocksDB and KyteStore SDK versions. [Build requirements and archive layout](../../plugin/rocksdb/README.md#build-and-package)

## Write a key and read it from a Secondary

Use a dedicated demo directory on a cluster with at least three distinct ChunkServer nodes for the default three data replicas. Set `COORDINATOR_SEEDS` to your cluster's comma-separated Coordinator **RPC** endpoints. The loopback address below is an example for a client running on the Coordinator host.

`--stable-writes` confirms that acknowledged writes survive power loss on the backing storage and that catalog commits are durable. Check that prerequisite before opening a Primary. Blob `SyncBlobMeta` publishes the acknowledged file length. Power-loss protection depends on the storage stack. [Primary storage requirements](../../plugin/rocksdb/README.md#open-a-database)

```sh
export COORDINATOR_SEEDS=127.0.0.1:9700
export DB_DIRECTORY=examples/orders
./share/kytestore-rocksdb/examples/run.sh --stable-writes "$COORDINATOR_SEEDS" "$DB_DIRECTORY"
```

The script creates the database if needed, writes the key with a synchronous `Put` and closes the Primary. A separate Secondary process then catches up and reads the value. The last line confirms the read.

```text
Secondary read order-42 = paid
```

The database stays in KyteStore. Each run replaces the same example key. From a source checkout with a default plugin build, `./plugin/rocksdb/examples/run.sh` accepts the same arguments. [Packaged C++ example](../../plugin/rocksdb/examples/README.md)

## Choose a business namespace

The preceding example uses `default` (ID 1). The following commands open the same logical directory in namespace 42 and inspect that database.

```sh
./share/kytestore-rocksdb/examples/run.sh --stable-writes --namespace-id 42 --namespace-name orders "$COORDINATOR_SEEDS" "$DB_DIRECTORY"
bin/kyte-rocksdb-admin --namespace-id 42 "$COORDINATOR_SEEDS" "$DB_DIRECTORY" inspect ldb get order-42
```

A DB open checks the numeric ID and creates the namespace with the supplied name when missing. Existing IDs can be opened by ID alone. An explicitly supplied name must match the registry. Renaming a namespace preserves its ID and all database contents. Soft-deleted IDs remain addressable. The Primary and every Secondary share the same namespace and directory and have separate local logs. In the 2,048-shard example, all shard directories can share the orders namespace. [Blob namespaces](blob-namespaces.md)

## How a Secondary sees a write

The plugin runs inside each client. A RocksDB FileSystem adapter maps files under the engine's virtual `/db` to named KyteStore Blobs. Coordinator supplies service discovery, MetaServer resolves names and Chunk Group routes, and the SDK reads and writes file bytes directly on ChunkServers. Each application keeps its diagnostic `LOG` in its own local directory. The database's write-ahead log (WAL) is shared through KyteStore.

![The Primary, Secondary and inspection tools share a RocksDB FileSystem adapter. Blue arrows show discovery and metadata lookups. Green arrows connect the Blob SDK directly to the storage replicas.](images/rocksdb-plugin-architecture.png)

The diagram shows the default three replicas on distinct storage nodes. A healthy read uses one replica for each extent. Each ChunkServer process serves one disk.

| Event | What a reader can observe |
| --- | --- |
| The Primary appends to the WAL and publishes its acknowledged tail. | A Secondary that opens or catches up can replay the published WAL, even before the data reaches a sorted table (SST). A manually buffered WAL must first be flushed. |
| A long-lived Secondary calls `TryCatchUpWithPrimary()`. | RocksDB advances that process's view using the MANIFEST and WAL. After a successful catch-up, `Get` reads the refreshed view. Each Secondary advances independently. |
| RocksDB flushes a memtable or compacts tables. | It writes SSTs and publishes the live file set in the MANIFEST. Writes made with the WAL disabled become visible after a memtable flush and MANIFEST publication. The adapter retains old file generations so a lagging reader can finish reading them. |

Check the status of `db().TryCatchUpWithPrimary()` before relying on a refreshed view. During catch-up a zero-byte WAL timeout gets one retry at the original offset if time remains. An unresolved error stays visible while RocksDB retains the failed WAL reader. You can retry catch-up with backoff. A later MANIFEST update can retire that reader after a Primary flush. Existing iterators keep their original view.

For read-after-write across clients, put a commit marker and the associated changes in one `WriteBatch`. Have the reader catch up and check for the marker before consuming the changes. A successful catch-up alone does not prove that a particular write is visible. If the marker is still missing at the application deadline, reopen the Secondary or read from the Primary.

In a C++ application, link the CMake target `KyteStoreRocksDB::kytestore_rocksdb` and include `<kytestore_rocksdb/database.h>`. Set `OpenOptions::connection`, `mode` and a private `log_directory`, then call `Database::Open`. A Primary sets `stable_writes` and can set `create_if_missing` for a new directory. Use the returned `db()` for ordinary RocksDB operations. Destroy iterators before calling `Close()` and check its status. [Application example](../../plugin/rocksdb/examples/README.md#use-the-adapter-in-an-application)

## Example deployment with 2,048 shards

An order storage service partitions its keys across 2,048 logical RocksDB databases, numbered `0000` through `2047`. Every shard has one writable Primary, a pool of read-only Secondaries and its own directory in the same KyteStore cluster. With two Secondaries per shard as illustrated, the service has 2,048 Primary and 4,096 Secondary database instances.

![The router selects shard 1758 for order-42. Writes go to its sole Primary and each read goes to one Secondary. The Primary publishes files to orders/shard-1758 in KyteStore and both Secondaries read from that directory.](images/rocksdb-sharded-service.png)

The application maintains each shard's endpoints. Its router uses `CRC32(UTF-8(key)) % 2048` for both reads and writes, using the unsigned IEEE CRC-32. For `order-42`, the checksum is `0x57f706de`, so the router selects shard `1758`.

- **Write.** The router sends `Put("order-42", "paid")` to the Primary for shard `1758`. All keys in a RocksDB `WriteBatch` must belong to that shard for the service to commit the batch atomically.
- **Read.** The router sends `Get("order-42")` to one Secondary for shard `1758`. Each Secondary calls `TryCatchUpWithPrimary()` independently against the shared files in `orders/shard-1758`. One reader can see `paid` while another still sees its previous view. For immediate read-after-write, the service can route that read to the same shard's Primary.

To exercise this shard on a test cluster, run the packaged example from the extracted plugin directory with the Coordinator seeds and stable-storage prerequisite described above. It writes the key, then opens one Secondary and prints `Secondary read order-42 = paid`.

```sh
./share/kytestore-rocksdb/examples/run.sh --stable-writes "$COORDINATOR_SEEDS" orders/shard-1758
```

## Inspect a running database

Run this command against the demo database to print `paid`. It also works while the Primary is serving writes. The admin command holds a read-only Secondary registration until the tool exits.

```sh
bin/kyte-rocksdb-admin "$COORDINATOR_SEEDS" "$DB_DIRECTORY" inspect ldb get order-42
```

| Arguments after `inspect` | What to expect |
| --- | --- |
| `ldb scan 20` | Up to 20 key/value pairs in key order. The demo row is `order-42 ==> paid`. |
| `ldb --hex get 0x6F726465722D3432` | The value of `order-42` as hex bytes, `0x70616964`. Use hex for binary keys or values. |
| `sst_dump` | One `/db/<file>.sst OK` line for each verified SST in the Secondary's MANIFEST view. A WAL-only database can serve the key and still report `no SST files`. A checksum failure names the affected file and returns a failure status. |
| `db_bench readseq 1000` | Read up to 1,000 keys and print the RocksDB benchmark summary. `readreverse` scans in reverse order. `readrandom` probes keys in db_bench's generated format and can miss application keys. |

For a local RocksDB directory, the standalone `bin/ldb`, `bin/sst_dump` and `bin/db_bench` accept their upstream options. Use a dedicated scratch directory for local write benchmarks such as `fillseq`, which can recreate the selected database. [Operator commands](../../plugin/rocksdb/README.md#operator-tools)

## Check recovery after a storage error

The Primary uses RocksDB's default point-in-time WAL recovery. A checksum error during recovery can stop replay at an earlier sequence even when open succeeds. If storage reports WAL corruption, fence writers, preserve the original files and investigate before reopening the Primary. Do not run the offline collector while diagnosing a suspected rollback. Compare the recovered data with a commit marker kept outside this database before resuming writes.

## Handle a busy directory and reclaim retired files

Run `bin/kyte-rocksdb-admin "$COORDINATOR_SEEDS" "$DB_DIRECTORY" owners` to list registration names and their exact Blob IDs. After the example and all inspections close, an empty listing is expected. If a new Primary receives `Busy`, check for an existing Primary or an offline collector. A crashed process can leave its registration behind. Stop or fence the original process before using `release-fenced` with the recorded name and ID. [Fenced recovery procedure](../../plugin/rocksdb/README.md#file-lifetime-and-recovery)

To reclaim retired files, schedule an offline window, close the Primary and every Secondary, and let inspections finish. The collector takes a maintenance registration and returns `Busy` if a database instance is still registered.

```sh
bin/kyte-rocksdb-admin "$COORDINATOR_SEEDS" "$DB_DIRECTORY" collect
```
