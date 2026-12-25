# User guides

| Guide | What you can do |
| --- | --- |
| [Benchmark a multi-disk cluster](aliyun-cluster-lab.md) | Size a three-replica or EC_UAW cluster with FoundationDB, preview cost and compare TCP or RDMA throughput. |
| [Run a private Alibaba Cloud experiment](aliyun-dev-lab.md) | Quote a custom topology, run a paired fio transport comparison and collect the results before releasing the nodes. |
| [Cache Blob reads on a local SSD](sdk-chunk-cache.md) | Configure a per-SDK SSD budget and eviction granularity, and verify read hits and cache health. |
| [Manage Blob namespaces](blob-namespaces.md) | Register and rename a namespace, inspect soft-deleted entries and trace the namespace and physical cluster IDs through the storage topology. |
| [Inspect effective configuration](configuration.md) | Validate startup settings, understand automatic defaults and find per-instance overrides. |
| [Run the cluster console](cluster-admin.md) | [Inspect a Blob](cluster-admin.md#inspect-a-blob), trace it to a disk, compare disk usage and failures in embedded Grafana, and inspect a process log, KiteCache SDK or [NeoFS filesystem](cluster-admin.md#monitor-neofs). |
| [Open a server dashboard](process-dashboard.md) | Connect to one ChunkServer, MetaServer or Coordinator and inspect its queues, capacity, settings, metrics and recent logs. |
| [Use the Java Blob SDK](java-sdk.md) | Build the Java 17 binding and use Blob I/O, cache settings, leases, topology and Peer connections. |
| [NeoFS white paper](plugin-neofs.md) · [中文版](plugin-neofs_CN.md) | Review [limits](plugin-neofs.md#ch03) and [compatibility](plugin-neofs.md#ch02). Format a namespace, set a soft capacity, start shard owners, [mount with FUSE](plugin-neofs.md#mount-neofs-on-linux), [inspect space reports](plugin-neofs.md#check-filesystem-space), [check application compatibility](plugin-neofs.md#application-compatibility), [compare SDK and FUSE IO](plugin-neofs.md#compare-native-and-mounted-io), recover a writer and [check KyteTree commits](plugin-neofs.md#check-metadata-commits-with-nm_bench). |
| [Use the KiteCache Plugin](plugin-kitecache.md) | Choose writer and follower shards, trace a forwarded key, configure TTL and LRU, recover a damaged bucket and [restart a stopped writer](plugin-kitecache.md#restart-a-stopped-writer). |
| [Use the RocksDB plugin](plugin-rocksdb.md) | Write a key with a Primary, read it from a Secondary and inspect a live database with the packaged RocksDB tools. [Explore a 2,048-shard service](plugin-rocksdb.md#example-deployment-with-2048-shards) |
