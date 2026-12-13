# RocksDB Primary and Secondary example

The example writes `order-42=paid` with a Primary, closes it, then opens a read-only Secondary in a new process. The Secondary catches up and checks the value. Use a dedicated logical database on a running test cluster with at least three ChunkServer nodes. The example creates the database if necessary and replaces this key on each run.

## Run from the source checkout

After building the plugin with `./build_plugins.sh --plugin rocksdb`, run the example from the repository root. Replace `$COORDINATOR_SEEDS` with the Coordinator RPC endpoints. Use `--stable-writes` on storage where acknowledged writes and metadata commits survive power loss. [Primary storage requirements](../README.md#open-a-database)

```sh
./plugin/rocksdb/examples/run.sh --stable-writes --namespace-id 42 --namespace-name orders "$COORDINATOR_SEEDS" examples/orders
```

A successful run prints `Secondary read order-42 = paid`. The Primary registers namespace 42 if needed, and both processes open the same directory there. Omit both namespace flags to select `default`. The script creates private local log directories for the two processes. The logical database remains in KyteStore.

## Run from an extracted distribution

From the installed prefix, the same script runs the bundled example binary.

```sh
./share/kytestore-rocksdb/examples/run.sh --stable-writes --namespace-id 42 --namespace-name orders "$COORDINATOR_SEEDS" examples/orders
```

To try individual operations, use `bin/kyte-rocksdb-example` from the distribution or `kyte-rocksdb-example` in a custom plugin build directory. It accepts Coordinator endpoints, database name and a private log directory, followed by `get KEY` or `put-stable KEY VALUE`.

## Use the adapter in an application

The accompanying `read_write.cc` and `CMakeLists.txt` form a standalone CMake project. It finds `KyteStoreRocksDB`, links `KyteStoreRocksDB::kytestore_rocksdb` and includes `<kytestore_rocksdb/database.h>`. The Primary calls `Put` with synchronous writes. The Secondary calls `TryCatchUpWithPrimary()` before `Get`. [Build and operating guide](../README.md)
