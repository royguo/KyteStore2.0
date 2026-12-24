# Deploy a single-node cluster

Use the shell from the [Quick Start](../../README.md#quick-start) with the server binaries and tools on `PATH` and `KYTESTORE_PREFIX` set to the SDK directory. For a combined [host installation](build.md), set `KYTESTORE_PREFIX` to the installation directory instead. The commands start one Coordinator, one MetaServer and one ChunkServer.

Provide the same readable FoundationDB cluster connection file to Coordinator and MS. For PostgreSQL, select `KYTE_METASTORE_BACKEND=postgres` and supply the database credentials described in the metastore settings. The commands below share one shell and use loopback addresses. [Metastore settings](metastore.md)

```sh
export PATH="$KYTESTORE_PREFIX/bin:$PATH"
export KYTE_FDB_CLUSTER_FILE=/etc/foundationdb/fdb.cluster
export KYTE_COORDINATOR_CLUSTER_ID=7401 KYTE_COORDINATOR_ENDPOINTS=127.0.0.1:9700
kytestore_coordinator schema apply
kytestore_coordinator serve --listen=127.0.0.1 --port=9700 &
```

Once Coordinator logs `Coordinator membership ready`, apply the MS schema and start MS. MS learns the physical cluster ID from Coordinator.

```sh
kytestore_metaserver schema apply --coordinator-endpoints="$KYTE_COORDINATOR_ENDPOINTS"
kytestore_metaserver serve --coordinator-endpoints="$KYTE_COORDINATOR_ENDPOINTS" --port=9800 &
```

Initialize one **new** disk image on a persistent filesystem that supports direct I/O. Set `KYTE_DISK_PARENT` to choose its parent directory. Keep the printed path for restarts.

```sh
disk=$(mktemp -d "${KYTE_DISK_PARENT:-$HOME}/kytestore-demo.XXXXXX")
echo "$disk"
export KYTE_DISK_DATA_DIR="$disk/data" KYTE_DISK_META_DIR="$disk/meta" KYTE_NODE_CONFIG_DIR="$disk/node"
mkdir -p "$KYTE_DISK_DATA_DIR" "$KYTE_DISK_META_DIR" "$KYTE_NODE_CONFIG_DIR"
fallocate -l 256M "$KYTE_DISK_DATA_DIR/device.img"
kytestore_chunkserver 19000 --coordinator-endpoints="$KYTE_COORDINATOR_ENDPOINTS" --admin-port=19001 --format-spdk &
```

When CS logs `registered node=` and MS logs `MetaServer bound cluster_id=`, check the disk with `chunk_tools status --admin 127.0.0.1:19001`. Use the exported `KYTESTORE_PREFIX` and `KYTE_COORDINATOR_ENDPOINTS` to build the SDK examples, create a single-replica Blob and read it back. [Build and run the examples](sdk-examples.md#build-and-run)

On subsequent starts, use the same three disk and node paths and run `kytestore_chunkserver 19000 --coordinator-endpoints="$KYTE_COORDINATOR_ENDPOINTS" --admin-port=19001`. Reserve `--format-spdk` for first initialization. On multiple hosts, use reachable service addresses, one CS per disk and one shared node configuration directory per host. [Coordinator deployment](coordinator.md) · [MetaServer deployment](metaserver.md) · [ChunkServer disk settings](build.md#chunkserver-storage-target)
