# Cache Blob reads on a local SSD

Enable the Chunk cache for a Linux SDK that repeatedly reads the same published Blob ranges. The cache belongs to one SDK instance and is shared by its handles. It starts empty and is off by default.

## Enable the cache

Choose a writable directory on a local SSD filesystem with direct I/O support, such as ext4 or XFS. Add the following to the same SDK YAML file that contains your Coordinator seeds. This example gives one SDK a 10 GiB disk budget.

```yaml
coordinator-endpoints:
  - "127.0.0.1:9700"
chunk-cache-dir: /mnt/local-ssd/kytestore
chunk-cache-capacity-bytes: 10737418240
chunk-cache-block-bytes: 8388608
chunk-cache-policy: lru
```

Java applications can use `BlobClient.fromFile(Path)` or [configure the cache in code](java-sdk.md#estimate-storage-and-enable-the-local-chunk-cache). Load the file with C++ `sdk.InitializeFromFile("sdk.yml")` or C `kytestore_blob_client_init_from_file`. Open the Blob read-only and use the usual synchronous or asynchronous `PRead` and `MultiPRead` calls. C++ applications using code-based configuration can set the same fields on `kytestore::SdkOptions`. C applications pass a `kytestore_blob_cache_options_t` to `kytestore_blob_client_init_with_cache_options`. [C++ API](../../include/kytestore/cpp/sdk.h) · [C API](../../include/kytestore/c/blob.h)

| Setting | Meaning |
| --- | --- |
| `chunk-cache-dir` | Parent directory on the local SSD. Set it together with the capacity. Multiple SDKs can share the parent and have independent budgets. |
| `chunk-cache-capacity-bytes` | Maximum bytes reserved by one SDK for data and checksum pages. Minimum 8 KiB when enabled. Allow extra disk space for filesystem metadata. |
| `chunk-cache-block-bytes` | Logical Chunk bytes per eviction file. Defaults to 8 MiB. Accepts positive multiples of 4 KiB. |
| `chunk-cache-policy` | `lru` evicts the least recently used eligible file. This is the default policy. |

## What gets cached

The SDK first resolves the published Blob view and its eligible physical Chunk. A verified local hit can satisfy a read while that remote Chunk is unavailable. A newly adopted map revision or a different Chunk incarnation requires a fresh remote read. A cache hit follows the visibility rules of the reader's existing view. Writer-private data, mutable UAW tails and EC reconstruction inputs follow the regular remote path.

One SDK session stores its files under this layout. The namespace is the business namespace encoded in the Blob ID. The block number uses the offset in the physical Chunk's logical address space.

```text
<chunk-cache-dir>/kytestore-chunk-cache-v1/run-XXXXXX/
  11/                         namespace_id
    42/                       chunk_id
      0.cache                 Chunk offsets [0, 8 MiB)
      1.cache                 Chunk offsets [8 MiB, 16 MiB)
```

Files are sparse. With default sizing, reading 4 MiB aligned at the beginning or halfway through a cold block fills 4 MiB of data and two 4 KiB checksum pages. Each checksum stores the valid interval for its 4 KiB data page. Adjacent or overlapping fills retain a single verified interval. Separate partial fills can replace an earlier interval in the same page. Reading part of a page leaves the remaining bytes unverified. A later request for those bytes goes back to the ChunkServer.

For a read spanning hot and cold pages, the SDK verifies the local pages in bounded batches and asks the ChunkServer for consecutive missing bytes. The local I/O allowance covers SSD checks. The request deadline covers the entire read.

A successful local read or completed fill moves the whole file to the front of the SDK's LRU list. To make room for a fill, the SDK unlinks eligible files from the back and skips files with active I/O. Busy or resource-constrained windows may be left uncached. Cache I/O runs with bounded concurrency on the first Photon worker of the SDK pool. A full queue or local I/O/checksum failure falls back to the remote route. A checksum failure discards the affected file.

A reader can close its handle while local cache I/O finishes. Releasing the last SDK owner waits for that I/O before removing the session. After a crash, the next SDK starting in the same parent claims abandoned sessions and clears their files before its initialization returns. Other SDKs can start while that cleanup runs. Live siblings retain their files, and each restarted SDK starts cold.

## Verify a hit

Read a published range, then read it again after the background fill completes. Use C++ `Sdk::GetMetricsText` or C `kytestore_blob_metrics_text`. When caching is enabled, these OpenMetrics samples identify what happened.

| Metric | Interpretation |
| --- | --- |
| `kytestore_sdk_chunk_cache_hit_bytes_total` | Bytes supplied to the read planner by a completely verified local range. A partially verified range fetched again from CS contributes zero. |
| `kytestore_sdk_chunk_cache_used_bytes` | SSD bytes reserved for cached data and checksums, including active fills. |
| `kytestore_sdk_chunk_cache_files` | Currently indexed block files. |
| `kytestore_sdk_chunk_cache_inflight` | Local SSD read and fill windows currently admitted, including queued work. At depth 16 the SDK serves additional requests from the ChunkServer. |
| `kytestore_sdk_chunk_cache_evictions_total` | Whole files evicted under SSD or SDK memory pressure. |
| `kytestore_sdk_chunk_cache_errors_total` | Local cache I/O or checksum failures. Check filesystem support, space and device health if it keeps increasing. |
