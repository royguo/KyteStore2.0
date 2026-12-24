# SDK interfaces

The [C entry points](../../src/sdk/c_api/) delegate to the [native Blob implementation](../../src/sdk/core/).
The optional Java 17 binding uses JNI to call that ABI. It exposes Blob metadata, names, synchronous and asynchronous I/O, Chunk cache configuration, usage estimates, leases, resource assignments, SDK membership and opt-in TCP Peer connections. [Java SDK guide](../guides/java-sdk.md)

## Blob interface

Initialize the SDK with the Coordinator seed addresses in code or call `Sdk::InitializeFromFile("sdk.yml")`. C applications can call `kytestore_blob_client_init_from_file`. [Startup options and service discovery](service-discovery.md)

The SDK archive includes the public headers, shared runtime libraries, CMake targets and examples. From the extracted directory, run `./install.sh --prefix "$HOME/opt/kytestore-sdk"` and use that path as `CMAKE_PREFIX_PATH`. The installer works offline with the host's Linux loader and glibc. For the development toolchain on Debian or Ubuntu, run `./install.sh --print-deps development`. [Compilable examples](sdk-examples.md)

For a deployed application the loader must find `libkytestore_sdk.so.19`. Set the application's install RUNPATH to the SDK's `libs/` directory, or add that directory to the application's `LD_LIBRARY_PATH`. The bundled libraries resolve their own dependencies relative to that directory.

The public ABI is C. Include `<kytestore/c/blob.h>` and link `KyteStore::sdk` (`-lkytestore_sdk`). C++17 applications can use the header-only wrapper in `<kytestore/cpp/sdk.h>` against the same library. A C application can build with only a C compiler. The CMake package version and the macros in `<kytestore/version.h>` follow the server product version. The C ABI passes Create options, including the optional size estimate, by value. Rebuild C and C++ applications with the matching headers and library. Deploy the matching MS catalog protocol for Create and Lookup. The SDK initializes Photon internally. [C ABI](../../include/kytestore/c/blob.h) · [C++ interface](../../include/kytestore/cpp/sdk.h)

```cmake
cmake_minimum_required(VERSION 3.20)
project(blob_app LANGUAGES C)
find_package(KyteStoreClient 2 CONFIG REQUIRED)
add_executable(blob_app main.c)
target_link_libraries(blob_app PRIVATE KyteStore::sdk)
```

The public SDK implements Blob creation, lookup, stat, name management, deletion and truncation through MS. Photon-enabled builds also implement Open, Append, SyncBlobMeta, direct and degraded PRead, and Close.

| C++ call | Inputs, outputs and completion |
|---|---|
| `sdk.Initialize(options)` | Copies 1–32 comma-separated Coordinator `host:port` endpoints locally. Control calls default to 30 seconds. Data reads and appends each default to 300 ms. Invalid endpoints or a second initialization return `InvalidArgument`. |
| `sdk.GetMetricsText(text)` | Returns an OpenMetrics snapshot for this SDK instance. Counters cover successful read extents by route, map refresh attempts by reason, failed public reads, cooldown skips and recovery probes. |
| `sdk.ProbeAndSetParams(&qp)` | With `kRDMA`, preopens one verified disk connection and returns its effective RDMA READ and WRITE widths and depths. Ordinary Blob I/O negotiates these automatically. |
| `sdk.CreateBlob(options, id)` | Exclusively creates an empty named Blob with capacity from 1 byte through 128 GiB inclusive. The optional `expected_blob_size_bytes` sizes writer placement batches. Zero selects 4 GiB. A larger capacity returns `OutOfRange`. The default policy is `Replica` with three copies. A name collision returns `AlreadyExists`. Failure clears the output ID. |
| `sdk.CreateNamespace(id, name, description)` | Registers a unique ID and name. Description defaults to empty. |
| `sdk.RenameNamespace(id, name)`, `sdk.SoftDeleteNamespace(id)` | Rename an active namespace or mark it deleted. ID 1 is permanent. |
| `sdk.ListNamespaces(after_id, limit, page)` | Returns every state in ascending ID order, including soft-deleted records and descriptions. Use 1–64 slots. |
| `sdk.GetNamespaceUsage(id, usage)` | MS counts retained data through the later of the sealed prefix and published EOF, once per live Blob regardless of hard links. ID 0 selects the default namespace. Changes between pages may affect the estimate. A failed page leaves the caller's result unchanged. |
| `Sdk::EstimateBlobUsage(stat, usage)` | Uses the resolved layout and retained range from `StatBlob` locally. Both usage APIs report `logical_bytes` before redundancy and `physical_bytes` estimated from page allocation and replica or EC geometry. Estimates exclude temporary repair copies and pending reclamation. |
| `sdk.LookupBlobId(name, id, namespace_id = 1)` | Resolves the current byte-exact name. Subsequent operations use the ID. Failure clears it. |
| `sdk.OpenBlob(id, mode, handle)` | Opens into an empty output handle. `ReadOnly` acquires all published group routes in one MS request. `Append` also acquires exclusive write ownership. |
| `sdk.StatBlob(id, stat)` | Returns capacity, absolute EOF in `used_size_bytes`, `first_valid_offset`, redundancy type, resolved `replica_count` (zero for EC), EC geometry and `link_count`. The readable range is `[first_valid_offset, used_size_bytes)`. Failure clears the result. |
| `sdk.HardLinkBlob(id, new_name)` | Adds a name to the same contents and writer. An occupied destination returns `AlreadyExists`, including a name already bound to this ID. |
| `sdk.RenameBlob(id, old_name, new_name, mode)` | Defaults to `RenameMode::NoReplace`, which returns `AlreadyExists` for an occupied, distinct destination. `ReplaceExisting` atomically publishes the source ID under a new or occupied name. A stale source binding for a live ID returns `Conflict`. Renaming a name to itself succeeds. |
| `sdk.UnlinkBlob(id, name)` | Removes the named binding if it still belongs to the ID. Other bindings keep the Blob live. Removing its final name retires the ID. |
| `sdk.UnlinkBlobsByPrefix(namespace_id, prefix, options, result)` | [Unlinks matching name bindings](../guides/blob-namespaces.md#unlink-names-by-prefix) in a nonzero namespace. Requires a nonempty prefix. Checks each observed ID and name, with bounded concurrency and one control deadline. Returns counts and a resume cursor. The scan is non-atomic. |
| `sdk.ListBlobs(prefix, after_name, limit, page, namespace_id = 1)` | Lists up to `limit` live name/ID bindings in one namespace in byte order (1–256 slots). Omitting the ID selects only `default`. An empty prefix matches every name in that namespace, including hard links. When `has_more` is set, keep the namespace and prefix and pass the last name as the next exclusive cursor. Each call reads its own snapshot. On failure the page is empty. |
| `sdk.ListBlobNames(id, after_name, limit, page)` | Takes an exclusive cursor (empty for the first page) and 1–256 slots. The page owns its names and `has_more`. Each page reads the current bindings in byte order. On failure the page is empty. |
| `sdk.TruncateBlob(id, new_length)` | Sets the absolute EOF within the current readable range, including both endpoints. A shortening cut retires the active writer. An SDK that owns a healthy writer serializes the cut behind its accepted Appends and surrenders its epoch to MS. A detached cut binds to the observed map revision, published EOF and writer epoch before transmission. MS returns Conflict if any changes before the cut executes. A replay of a committed cut returns its original decision. A foreign writer or unresolved write requires a fence decision. A new writer appends from the adopted EOF. Replica and EC_UAW accept byte offsets. EC_AW requires a full logical stripe boundary. |
| `sdk.DiscardBlob(id, offset, length)` or `sdk.DiscardBlob(id, ranges)` | Discard exact byte ranges of sealed replicated data while retaining absolute offsets, EOF and capacity. New reads intersecting discarded bytes fail with `RANGE_DISCARDED`. |
| `sdk.FTruncateBlob(id, before_offset, first_valid_offset)` | Keeps the Chunk at the absolute offset and its immediate predecessor. Earlier whole Chunks can be released. At a group boundary the target is the group beginning there. At EOF the target is the last nonempty group. Returns the actual start, including on a successful no-op. The bound must be within the extent confirmed to MS. The owning SDK can publish its acknowledged tail if MS has yet to see the requested boundary. The writer can use released capacity at the original absolute EOF. Failure clears the output. |
| `sdk.DeleteBlob(id)` | Deletes an object with one remaining name. Multiple names return `Conflict`. Physical reclamation proceeds in the background. |
| `handle.Append(data, result)`, `AppendAsync(data, result, done)` | Final success identifies the complete call's absolute Blob offset and length. Failure sets `{UINT64_MAX, 0}`. |
| `handle.PRead(offset, buffer, length, bytes_read)`, `PReadAsync(offset, buffer, length, bytes_read, done)` | A read handle refreshes its map once when the requested range extends past cached EOF. A start below the retained start or beyond the refreshed EOF returns `OutOfRange`. A read spanning the published EOF returns the available prefix. A start exactly at that EOF succeeds with zero bytes. A failed read delivers zero valid bytes. |
| `handle.MultiPRead(ranges, count)`, `MultiPReadAsync(ranges, count, done)` | Read independent absolute offsets on one handle. Each range receives the same EOF semantics as PRead. A batch can contain both successes and errors. The single final status is the first failed range in input order, including its cause. |
| `handle.SyncBlobMeta(published_end)`, `SyncBlobMetaAsync(published_end, done)` | Runs after previously admitted operations on this append handle. Publishes the acknowledged prefix to MS and returns its absolute EOF on success, or zero on failure. The writer keeps its lease and active Group. A previous ambiguous Append yields `OutcomeUnknown`. A read-only handle yields `InvalidArgument`. |
| `handle.Close()`, `CloseAsync(done)` | Drains accepted I/O and earlier callbacks. A successful writer Close publishes its final map and EOF and releases the writer lease. New and existing readers can fetch that EOF immediately. The SDK queues one-way Seal notifications after the MS reply. MS confirms physical completion from durable tickets. An empty or closed handle may be closed repeatedly. |

For EC_AW and EC_UAW, the writer can send consecutive full stripes from the current Append and group together.
Each data or parity Chunk receives one vectored Append for its contiguous byte range. The SDK advances the
confirmed EOF after every participating Chunk acknowledges that range. If some units may have written and
another receipt is lost, the caller gets `OutcomeUnknown`.

The SDK option `max_ec_append_batch_bytes` counts logical Blob bytes, excluding parity. Its 1 MiB default
fits two 512 KiB stripes or four 256 KiB stripes. The planner rounds down to complete stripes and dispatches
available data immediately. It finishes an existing UAW tail first and uses redo for a trailing partial stripe.
A large application Append spans as many batches as needed. Available SDK workspace, the group's remaining
capacity and the Chunk Client's 64-segment and 8 MiB per-RPC limits can reduce a batch. [Write planner](../../src/sdk/core/blob_write_planner.h)

A successful Append carries the write acknowledgements required by the Blob's layout. SyncBlobMeta submits those receipts to MS, which commits a readable map and EOF together. An independent reader can fetch the new map as soon as SyncBlobMeta succeeds, including the redo window of a partial EC_UAW stripe. The writer can continue in its current Group. An unchanged SyncBlobMeta revalidates the writer and EOF in one read-only MS transaction. The persistence guarantee comes from the preceding Appends. SyncBlobMeta issues no device flush.

Writer Close also releases the lease. After the catalog commit, the SDK sends best-effort Seal notifications in parallel by disk, using the decision revision, time, physical EOF and local UID. Close completion depends on the MS decision. A stopped SDK or a lost notification leaves the MS worker responsible for completing and verifying each slot. Physical Seal evidence determines eligibility as a repair source. [SDK publication](../../src/sdk/core/blob_io.cc) · [Seal notifications](../../src/sdk/core/blob_close.cc) · [MS physical work](metaserver.md#physical-seal-and-freeze-execution)

Both cuts return after MS commits the new range. Only MS schedules physical deletion and cluster release. Reclamation survives SDK exit. A writer that loses the result of a shortening cut stops accepting Appends. Retrying the same cut on that handle or closing it replays the original operation ID to confirm the decision. A tail cut inside a Group clips its visible mapping. For a replicated Group, MS can later reclaim complete physical Clusters inside the clipped suffix. EC retains its protected data and redo information. Truncation changes the view for newly opened readers. An older reader may still see data from its cached view. `used_size_bytes` is the absolute EOF. The retained byte count is `used_size_bytes - first_valid_offset`. The unused logical capacity is `capacity_bytes - (used_size_bytes - first_valid_offset)`. Physical reclamation runs asynchronously and an exhausted disk can still return `NoSpace`.

Use `kytestore_blob_discard` in C or `BlobClient.discard` in Java. A single request takes 1 to 256 nonempty absolute byte intervals, touches at most 16 Groups and can leave at most 1,024 disjoint intervals in a Group. MS merges overlapping ranges atomically. The SDK pins the mapping version internally for retries. A conflict requires the caller to revalidate its live references before a new request. A request crossing an active tail can return `BUSY`. EC returns `UNSUPPORTED`.

Stop using old read handles and release shared references before discarding data. All hard links share the same Blob. Reopen for the new mapping. A range submitted after offsets have already been reused targets the then-current data. Never replay an old cleanup list after truncation and reappend. A successful call changes visibility immediately. Physical reclamation is asynchronous and requires complete Clusters or a retired Group. See [MS reclamation](metaserver.md#range-publication-and-physical-reclamation).

Configure only Coordinator seed addresses. At initialization the SDK discovers the physical cluster ID and live MS addresses, then requests a cluster-unique operation issuer. A bounded startup attempt permits offline initialization. The next metadata mutation retries issuance under its own deadline. The SDK caches the directory for up to 60 seconds, calls MS directly on a cache hit and refreshes after route failure. An empty directory returns `Unavailable`. An SDK bound to one physical cluster rejects a replacement address serving a different cluster. The caller selects a business namespace for each named Blob. Concurrent callers share a directory refresh. An exhausted MS list can trigger one discovery under the original deadline and retry budget. Unchanged addresses retain their cooldown. Every SDK metadata mutation pairs its issuer with an increasing local 64-bit sequence. Threads and handles share that sequence. A restarted SDK acquires a fresh issuer. An ordinary Create sends one catalog RPC. After an ambiguous attempt or an occupied name, the SDK queries the original ID and arguments. A committed receipt returns the original decision, including a rejected name claim. A missing receipt after an ambiguous attempt allows a guarded replay with the same ID within the remaining deadline. PostgreSQL, MySQL and FoundationDB use this same SDK and MS wire contract. An unconfirmed mutation returns `OutcomeUnknown` with its cause. [Directory Client](../../src/sdk/core/blob_directory.cc)

To publish a manifest, call `Close` or `SyncBlobMeta` on the temporary Blob, then call
`sdk.RenameBlob(tmp_id, "MANIFEST_TMP", "MANIFEST", RenameMode::ReplaceExisting)`.
The C equivalent is `kytestore_blob_rename_with_mode(..., KYTESTORE_BLOB_RENAME_REPLACE_EXISTING)`.
A lookup of an existing destination sees the old or the new ID across the commit. Other hard links survive.
If both names already identify the source, both bindings survive. Displacing the last link retires the old ID.
The binding is visible while the SDK waits for any displaced writer to be fenced. Physical cleanup runs in the
background. A lost decision can return `OutcomeUnknown`; look up the destination ID to check the current publication.
Transport retries within one call reuse its operation ID. A fresh SDK call validates the current source binding.
Concurrent publishers can supersede a committed publication. An open reader stays bound to its original ID under the existing removal rules.

Set `BlobCreateOptions::namespace_id` to the registered ID. Every alias belongs to the same namespace as its Blob. [Namespace usage and topology](../guides/blob-namespaces.md)

The full Blob name is 1–1024 non-NUL bytes, including slashes and trailing spaces. Each byte of a multibyte character counts toward the limit. The C terminator is excluded. Create, lookup, link, rename, unlink and nonempty list cursors reject longer names with `InvalidArgument`. A live object has at least one name. Blob IDs have two nonzero 64-bit fields. `FormatBlobId(id, text)` and `ParseBlobId(text, id)` work offline and use exactly 32 lowercase hexadecimal digits, cluster ID first. A Blob with cluster ID 1, namespace ID 1 and sequence 42 formats as `0000000000000001000100000000002a`. [Installed C and C++ examples](../../tests/ut/sdk/installed_consumer)

The SDK keeps one operation ID across retries of a name mutation. Removing the final name hides the old BlobId and permits immediate name reuse. A fresh open of the old ID returns `NotFound`. A previously opened reader has best-effort access to its cached view. With an active writer, `OK` also guarantees that a subsequent nonempty Append on its old handle cannot succeed. MS can confirm this while a disk is offline. It uses durable Freeze receipts that cover every write path or waits for the writer's last authorized lease to expire. A caller whose deadline expires before confirmation can receive `OutcomeUnknown`. Reconcile against the original BlobId. Space is reclaimed independently on each disk. [SDK removal](../../src/sdk/core/blob_names.cc) · [MS writer fence](../../src/metaserver/lifecycle.cc)

```mermaid
sequenceDiagram
    participant SDK
    participant MS
    participant DB as MySQL
    participant CS as ChunkServers
    SDK->>MS: Remove final name
    MS->>DB: Commit retirement, pending decision and reclaim work
    alt Active writer
        MS-->>SDK: Pending
        MS->>CS: Freeze old bindings
        CS-->>MS: Available durable receipts
        MS->>DB: Complete when receipts block Appends or the last writer grant expires
        SDK->>MS: Query original operation
    end
    MS-->>SDK: Confirm logical deletion
    MS->>CS: Reclaim each old UID as its disk becomes available
```

Every call returns a primary status and an underlying cause code. An asynchronous submission returning `OK` delivers exactly one final callback, possibly inline. A rejection returns its error immediately and produces zero callbacks. Keep the SDK, handle, buffers, outputs and completion alive through completion. Each concurrent request needs its own outputs. Append and PRead accept up to 64 MiB per call. Requests over 8 MiB may span multiple physical RPCs and have no whole-call atomicity guarantee. A failed Append with `OutcomeUnknown` may have written data. Reissuing it can duplicate those bytes. [Status codes](../../include/kytestore/c/status.h)

### Calling from a native thread

C and C++ applications can call the SDK directly from ordinary threads. The SDK owns its Photon workers. For a synchronous `PRead` or `Append`, the handle can start work on the caller when its queue is idle. [CompletionWait](../../src/sdk/core/blob_completion.h) installs an internal callback and waits for the final result. If the result is pending, an ordinary thread sleeps on a condition variable. A managed SDK coroutine suspends and leaves its worker free to run other tasks. Some synchronous control operations such as a catalog lookup can run on the calling thread.

An accepted asynchronous request delivers exactly one completion, possibly before submission returns. A rejected request delivers none. Keep all borrowed buffers, outputs and callback state alive through completion. Avoid blocking a worker inside a callback. Applications do not need to start an event loop or poll for completions.

### Read completion order

A read-only handle executes independent batches concurrently. Choose the completion policy at open.

| C++ `BlobOpenMode` | C mode | Java `BlobClient.Mode` | Delivery |
|---|---|---|---|
| `ReadOnly` | `KYTESTORE_BLOB_READ_ONLY` | `READ_ONLY` | Return each ready batch, even while an earlier read is waiting for a disk. |
| `ReadOnlyOrdered` | `KYTESTORE_BLOB_READ_ONLY_ORDERED` | `READ_ONLY_ORDERED` | Execute reads concurrently and deliver callbacks in submission order. |
| `Append` | `KYTESTORE_BLOB_APPEND` | `APPEND` | Serialize reads, appends, metadata publication and close. |

**Upgrade note.** Applications that relied on FIFO delivery from `ReadOnly` should select `ReadOnlyOrdered` when rebuilding. Match each result to its request in the default mode. The input order of a single `MultiPRead` result remains stable in both modes.

```cpp
kytestore::BlobHandle reader;
auto status = sdk.OpenBlob(id, kytestore::BlobOpenMode::ReadOnlyOrdered, reader);
```

Each read pins its routing snapshot through the final physical operation. A concurrent map refresh can replace the handle's snapshot for later requests. The SDK keeps the previous map alive for its existing borrowers and charges both snapshots to the memory budget. A hit in a valid map requires no MS lookup. Crossing the cached EOF retains the usual refresh and visibility checks.

Provide separate output buffers, byte counts and descriptors for concurrent requests. Reads that share output storage wait for earlier users of that storage, including their callbacks. Zero-length reads act as barriers. Only one native callback runs at a time on a handle. Return promptly from callbacks and keep borrowed memory alive until completion. Close stops admission and drains all accepted callbacks, including when the last submitted read finishes first.

The SDK exposes `kytestore_sdk_blob_read_scheduler_events_total` through its existing metrics endpoint. The `parallel_batch` event counts batches admitted while another batch holds a slot on the same handle. The `callback_wait` event counts batches that finished I/O and had to wait for delivery. The latter can increase with FIFO delivery or a slow application callback. Both counters aggregate across handles.

### Asynchronous publication and close

SDK ABI 19 exports `kytestore_blob_sync_meta`, `kytestore_blob_sync_meta_async`, `kytestore_blob_close` and `kytestore_blob_close_async`. Rebuild applications, JNI and plugins with matching headers and libraries. The server protocol is unchanged. The explicit C `_async` functions require a non-null callback. C++ uses the same `BlobCompletion` as `AppendAsync`. [Runnable C and C++ examples](sdk-examples.md) · [Java futures](../guides/java-sdk.md#api-and-ownership)

On an append handle the SDK executes requests and their callbacks in admission order. For example, submit an Append, a publication, another Append and a close. A successful publication covers the first acknowledged range. A successful close also publishes the second acknowledged range and releases the writer. Each request has its own result. Check each Append and verify the returned EOF before advertising a batch to readers. A failed Append can leave a shorter confirmed prefix. No periodic timer publishes the default private Group window.

`SyncBlobMetaAsync` and `CloseAsync` use the SDK request workers and the control timeout, including queue time. Async submission lets the application prepare other work and overlap independent handles. Each publication still needs an MS acknowledgement. A writer finishing a Blob can close it directly when no intermediate EOF is needed.

An accepted close reserves a terminal operation even when the data queue is full. Subsequent I/O returns `Closed`. A second native asynchronous close in progress returns `Busy` with no callback. An empty or already closed handle completes successfully inline. A failed dispatch leaves an open handle usable. A failed completion permits only another close. Keep the handle to retry an unconfirmed decision with the original request identity. Releasing the C wrapper or destroying the C++ handle after admission gives up that retry. The SDK still delivers the completion, so keep its context and all borrowed outputs alive.

### Redundancy at Blob creation

The replication factor is fixed for the lifetime of each Blob. In C++ set `BlobCreateOptions::replica_count`. In C use `KYTESTORE_REPLICA` and the same field on `kytestore_blob_create_options_t`. Values from 1 through 64 select that many independent copies. An omitted or zero count selects three. The upper bound is the width of the group’s readable-slot bitmap. Larger counts, EC fields on a replicated Blob, and nonzero replica counts on an EC Blob return `InvalidArgument`.

```cpp
kytestore::BlobCreateOptions copies;
copies.capacity_bytes = 1ULL << 30;
copies.blob_name = "logs/five-copies";
copies.replica_count = 5;
auto status = sdk.CreateBlob(copies, id);
```

For EC, pass the mode and optional `EcLayout{data_units, parity_units, stripe_size_bytes}` to `Sdk::CreateBlob`. The logical stripe contains one packet per data unit. Both EC modes accept any geometry with at least two data units, between one and `data_units` parity units, and at most 64 physical targets per group. The configured stripe must be positive, divide evenly by the data count and fit within 16 MiB. When both counts are omitted they default to 8+3. Omitting the stripe size selects a 64 KiB packet per data unit. For example, `{5, 2, 5 * 32768}` uses five data disks, two parity disks and 32 KiB packets. MS also checks that a packet and the required UAW redo record fit its unit capacities. Each target needs an independently placed live node when the writer obtains a group. [Creation contract](../../src/metaserver/blob_validation.h)

| Policy | Physical streams per group | Nonempty Append | PRead when the addressed unit fails |
|---|---|---|---|
| Replica | N complete copies on N nodes | Any byte length. All N disks must acknowledge. A lost or failed receipt after submission returns `OutcomeUnknown`. | Try other eligible copies within the call deadline. A single-copy Blob has no alternate read source. |
| EC AW | D data + P parity | Start and length must be whole logical stripes. Misalignment returns `InvalidArgument` before data submission. | Use D independent data or parity units to reconstruct the requested columns. |
| EC UAW | D data + P parity + P redo | Any byte length. A partial stripe requires acknowledgements from its affected data units and all P redo units. Finishing a stripe requires its remaining data and all P formal parity units. | Full stripes use the AW decoder. For a partial stripe the SDK validates the selected redo chain and verifies the reconstructed tail against its SHA-256 digest. |

Each required CS acknowledges direct I/O completion. Ordinary Append lets devices cache writes, so a shared power failure can lose an acknowledged tail on devices with volatile write caches. CS issues a device flush when sealing a Chunk. [SDK receipt checks](../../src/sdk/core/blob_io.cc) · [CS device flush](../../src/chunkserver/spdk_chunk.cc)

Create commits the empty Blob name, ID and policy in the configured metastore. When MS sets `--writer-group-window=0`, MS prepares a private placement at write Open or rotation. If fewer than the requested number of independent nodes are available, placement returns `Unavailable` and leaves the group unpublished. The SDK creates the units in parallel, binds the UID returned by each disk, and commits the entire group to MS. Only an activated group can receive application writes. MS records an opaque creation tag with the candidate. After retirement, it can use that tag to discover the local UID even when the SDK lost the Create reply. Nonempty Append runs directly against the selected ChunkServers and returns its actual Blob offset. The UAW writer retains up to one partial stripe for the next append. Group rotation retains any adopted tail and redo with its sealed predecessor. [Placement and activation](../../src/metaserver/groups.cc) · [Writer](../../src/sdk/core/blob_io.cc)

With per-Group publication, a write Open with capacity available prepares the first group, creates its physical units and activates it before returning the handle. Later groups are allocated on demand. For a capacity-driven switch, an Append uses the remaining space in the active group first. Before sending the remaining bytes, the SDK waits for MS `PrepareChunkGroup`, parallel CS unit creation and MS `CommitChunkGroup`. Reaching that capacity exactly completes the current write on the active group. An admitted `AppendAsync` returns control to the caller, and its completion and subsequent writes on the same handle wait for the switch. A rotation also occurs when a UAW redo unit runs out of space. The request's write deadline covers the rotation. [Append and rotation](../../src/sdk/core/blob_io.cc) · [Handle FIFO](../../src/sdk/core/blob_handle.h)

By default, MS grants a batch of ordered placements to the exclusive writer at Open. Set `expected_blob_size_bytes` in the C or C++ Create options to estimate the retained payload. Zero selects a 4 GiB horizon. Blob capacity continues to bound Append. The SDK creates each Group on first use and writes directly to its ChunkServers. It contacts MS to replenish exhausted grants. Independent readers see the new Groups at successful SyncBlobMeta or Close, or after MS recovers a lost writer. A data-bearing SyncBlobMeta preserves the current Group for subsequent Appends. [Private Group contract](metaserver.md#experimental-private-group-window)

```mermaid
sequenceDiagram
    participant App as Application
    participant W as Writer SDK
    participant D as Affected data units
    participant P as Parity units
    participant R as Redo units
    App->>W: Append user bytes
    loop Each portion up to a stripe or group boundary
        W->>D: Append newly supplied bytes at each unit's EOF
        alt This portion completes the stripe
            W->>P: Append parity computed from cached and new bytes
        else The stripe is still partial
            W->>R: Append redo protecting the partial stripe
        end
        Note over W,R: Unit writes can run in parallel. The writer verifies every required receipt.
    end
    alt All portions confirmed
        W-->>App: OK, absolute start and length
    else A distributed write has an uncertain outcome
        W-->>App: OutcomeUnknown and the underlying cause
    end
```

The writer can read its acknowledged range immediately. An independent reader opens one committed snapshot from the retained start through the published EOF, including the checked-in part of the active group. The handle binary-searches compact routing blocks locally. All blocks arrive on the same MS connection. An EOF refresh atomically replaces the snapshot and uses no writer lease. A failed refresh returns its underlying error and preserves the previous snapshot for in-range reads. A background worker renews active writer leases. With per-Group publication it also checks in confirmed progress between requests. With a private Group window, the SDK publishes progress at SyncBlobMeta or Close. Close adopts the final end. PRead reads the data units for the requested range. A source that reports `ReadPastEnd` inside a published extent triggers a bounded inspection hint to MS, even if a sibling supplies the bytes. The hint names the Group, slot, physical Chunk, UID, disk and exclusive physical read end. MS verifies the binding and probes the CS before changing routing. If the available sources cannot supply or reconstruct the range, PRead returns an error and zero valid bytes. An exhausted read map can return `Unavailable` with `ReadPastEnd` as its cause. If rotation fails before this public Append submits payload, it returns the control error. The same live writer can retry after the dependency recovers. It replays an ambiguous activation with the original operation ID and arguments. A partial distributed Append stops further writes on that handle and reports `OutcomeUnknown` with its cause. After a writer disappears, MS automatically freezes the committed tail and publishes the EOF it can verify. A new writer may see Busy while MS gathers a layout quorum or verifies a partial EC tail. Its first group can use alternate disks even while an old disk is offline. If a private Create fails before activation, the SDK can ask MS for one fresh placement under the same lease before returning the error. An ordinary Append acknowledges direct I/O completion. A failed degraded read returns an error and zero valid bytes. Device power-loss barriers for ordinary Append remain outside this acknowledgement contract. [Append](../../src/sdk/core/blob_io.cc) · [PRead](../../src/sdk/core/blob_pread.cc) · [Writer sessions](../../src/sdk/core/blob_sessions.cc)

### Read routing

A read-only handle uses one CS RPC per healthy replicated extent of up to 8 MiB. For a read-only replicated slice of at least 256 KiB, the SDK spreads first attempts across eligible copies using the SDK seed, group ID and byte offset. This keeps concurrent scans from selecting one warm disk for the entire SDK. The choice is stable for a given range and eligible set. No extra map lookup or parallel replica request is needed. If any disk is cooling down, or for smaller reads and writer handles, the SDK prefers eligible disks with a cached or in-progress connection. A stable per-SDK ranking breaks ties, including on the first cold read. Concurrent callers opening the same disk share one dial. Independent SDK instances disperse hot reads across the eligible copies. Every physical Blob read supplies the UID published by MS, including the first replica or data column. An independently recreated Chunk with the same logical ID cannot satisfy an old Blob map. The single-node Chunk API still permits reads by Chunk ID. Direct EC reads go to the addressed data column. A failed source can trigger parallel reads of independent rows. A full EC stripe needs D independent equations. For a partial UAW stripe, the SDK verifies the reconstructed bytes against the MS digest. Each additional eligible equation unlocks new combinations. Verification stops on a match, exhaustion of the eligible combinations, or the request deadline. Attributing the mismatch to a particular disk requires separate evidence. Outstanding donors retain private buffers through completion. [Direct reads](../../src/sdk/core/blob_reader.cc) · [Recovery read planner](../../src/sdk/core/blob_recovery_read_planner.h)

PRead and MultiPRead share the same recovery read planner. It derives eligible Chunk ranges from the adopted map,
including the physical redo ranges of an unfinished stripe. Given verified rows, available RPC slots and the spare
timer, it decides when to read another source or try decoding. The SDK executor applies those decisions and owns
the buffers until the outstanding reads finish. Reconstructed bytes serve the current caller. Persistent Chunk
repair is a background operation. [Planner](../../src/sdk/core/blob_recovery_read_planner.cc) · [Read batch](../../src/sdk/core/blob_read_batch.cc)

Configure these limits in C++ `SdkOptions`. In C, pass `kytestore_blob_sdk_options_t` and `kytestore_blob_io_options_t` to `kytestore_blob_client_init_with_io_options`. The original C initializer uses the data-path defaults. Zero selects the default for each field.

| Setting | Default | Scope |
|---|---:|---|
| `cpu_budget` | 0 | CPU budget for the shared Photon pool. Zero defaults to two IO workers and one dispatcher per disk. |
| `io_threads` | 0 (automatic) | Override the shared Photon worker count within the budget, from 1 to 64. |
| `max_inflight_rpcs` | 0 (automatic) | Concurrent physical CS operations across all disks and handles in this SDK. An explicit limit of 1–65,536 takes precedence. With a CPU budget, zero selects 32 per IO worker, capped at 4,096 and one per 2 MiB of managed memory. Without a CPU budget it selects 128. A cold connection bind consumes a slot until completion. Idle connections consume no slots. |
| `max_memory_bytes` | 512 MiB | Shared managed-memory budget for one SDK and all its handles. A failed required reservation returns `OutOfMemory`. |
| `request_timeout_ms` | 30,000 ms | Deadline for control-plane operations such as Open, SyncBlobMeta and Close. |
| `read_timeout_ms` | 300 ms | Absolute budget for an admitted PRead or MultiPRead, including queuing, fallback, and verification. |
| `write_timeout_ms` | 300 ms | Budget for queuing, encoding, group rotation, and sending the complete Append. |
| `max_ec_append_batch_bytes` | 1 MiB | Maximum logical Blob bytes to combine across complete EC stripes in the current Append and Chunk group. Use 1 to send each stripe separately. |
| `connections_per_disk` | 0 (auto) | Maximum concurrent data RPC lanes to one disk, shared across all handles and network workers of the SDK. With a CPU budget, auto selects six lanes per resolved `io_threads` worker up to 24. Without a CPU budget it selects eight. A positive value overrides auto. Every choice is capped by `max_inflight_rpcs`. |
| `connection_idle_timeout_ms` | 1,000 ms | Reuse window for idle data lanes and extra TCP sockets to individual RTCs. Zero selects 1,000 ms. The window starts when the RPC completes. |
| `read_source_timeout_ms` | 500 ms | Maximum time for one physical source attempt, including connection setup and the Read RPC. The remaining call budget can shorten an attempt to leave time for alternatives. |
| `read_source_cooldown_ms` | 5,000 ms | Avoid a recently failed source across all handles belonging to this SDK instance. |

With a positive `cpu_budget`, [BlobIoPlan](../../src/sdk/runtime/blob_io_plan.h) bounds the shared workers by the CPU count, the RPC limit, 64 and the number that fit in half of `max_memory_bytes`. A minimum single-worker configuration can use up to two thirds of this memory. Each estimate includes a native stack plus 4 KiB, a 512 KiB dispatcher allowance, one 1 MiB stream stack and a 64 KiB socket allowance. Startup rejects an infeasible budget or an explicit count above the limit. With 24 CPUs, enough memory and the default RPC limit, one SDK runs up to 24 Photon workers. Applications enforce total CPU consumption with affinity or a cgroup quota.

Each disk shares its existing stream limit across at most `io-workers-per-disk` Photon workers. For a disk with L lanes, the SDK caps dispatchers at `max(3, ceil(L / 3))` to keep reads for a common RTC in the same queue. A 24-lane disk uses up to eight dispatchers. The pool size, L and `max(1, max_inflight_rpcs - 1)` also cap this number. This leaves room to yield one permit to another warm disk. Stream counts differ by at most one across workers. Concurrent reads fill active workers before binding another worker. During a slow first bind the SDK accounts for callers waiting on that dispatcher and can open another budgeted worker before the first queue overflows. A Blob's mutations stay on one queue. Each dispatcher owns its sockets and verifies its disk target. Health and cooldown remain common to the disk. The SDK reports cumulative binds in `kytestore_sdk_blob_disk_dispatchers_total` and the highest bound worker count for a disk in `kytestore_sdk_blob_dispatchers_per_disk_peak` when a CPU budget is set.

A lane runs one physical RPC at a time and can reuse several TCP connections. The primary connection binds the disk and negotiates the RTC layout. Each additional RTC gets a socket on first use. With four CPUs and a depth of 128, the four Photon workers allow up to 24 lanes per disk across the SDK. This limit counts lanes, so total TCP socket usage can exceed 24. The SDK opens lanes on demand and can shrink to zero.

The owning Photon dispatcher reclaims an idle secondary socket even when another RTC on the same lane is busy. It keeps the primary binding until the lane itself goes idle, then releases all its sockets and its coroutine stack. An in-flight RPC remains protected for its entire duration. The next use rebinds and validates the disk identity and RTC layout. The routing entry and dispatcher can remain cached. `kytestore_sdk_blob_disk_rtc_extra_sockets` counts secondary TCP sockets, while `kytestore_sdk_blob_disk_stream_idle_closes_total` counts whole lanes retired due to inactivity.

Each live handler reserves 1 MiB of virtual stack, backed by Linux as pages are touched. These stacks are outside `max_memory_bytes`. SDK metrics expose their reserved bytes, a 64 KiB per-stream socket estimate, the effective per-disk ceiling, live handlers and idle closes. With at least two active disks and two RPC permits, one disk leaves the last permit available to the other. Each issued RPC keeps its permit through completion.

Photon workers [reuse idle coroutines](../../src/client/sdk_job_cache.h) during bursts. Each loop retains up to 32 idle 256 KiB stack mappings for 10 ms. Active jobs charge their stack to the SDK. Idle stacks release their request references and admission credits. Allow up to 8 MiB of additional virtual mappings per loop, with resident memory depending on the pages touched. Each job starts with fresh deadlines, callback state and coroutine-local storage.

When sizing the client's file descriptor limit, allow for the number of disks in use multiplied by the streams per disk and the RTCs contacted per stream. Leave headroom for control connections, event loops and application files. Verify the result with the live stream and extra socket metrics under representative load.

A transport timeout or disconnect cools the disk. A page integrity error, redo verification failure or explicit range I/O error cools the matching physical instance and byte range. A UID conflict affects only that instance. A busy server or a local queue deadline leaves shared disk health intact. After cooldown one caller probes the source. When healthy alternatives cannot supply the data, the SDK can probe early within the original deadline. The cache holds up to 256 hints and never changes persistent Chunk health. [Read health](../../src/sdk/core/blob_read_health.h)

A single-replica batch uses the same source timeout policy as an individual read. When a map refresh is still possible, the planner reserves a quarter of the remaining time for that refresh. A batch using a fixed map can spend the remaining time on its only source, subject to `read_source_timeout_ms`. The initial attempt on a replicated group with alternatives or an EC group keeps half the time for recovery. Queue time and all attempts share the original `read_timeout_ms` deadline. For sustained traffic close to a link's capacity, check timer expirations and TCP retransmissions alongside throughput before choosing the deadline.

A read uses the group boundaries, eligible slots, data-column count and stripe size in the handle's adopted map. In one group a healthy replicated extent or a read within one EC packet uses one direct RPC. The packet size is the logical stripe size divided by the number of data columns. Across stripes the SDK combines consecutive bytes of one physical Chunk into one UID-bound RPC. Its response scatters directly into the requested buffer positions. Healthy reads transfer exactly the requested bytes. The planner ends a window at a group or UAW protection boundary. [Read planner](../../src/sdk/core/blob_read_planner.h)

For a single scan the default policy targets 256 KiB per data-column RPC and at most 64 destination segments. It preserves a natural packet larger than the target and reads only the requested overlap of a partial packet. For concurrent direct EC reads the SDK targets 512 KiB of payload and at most four physical requests per PRead, within the SDK-wide RPC limit. A single packet can exceed the byte target. For example, an aligned 1 MiB read with eight data columns and a 512 KiB stripe issues eight 128 KiB RPCs with up to four in flight. An aligned 2 MiB read on the same group issues eight 256 KiB RPCs with up to two in flight.

When multiple handles in one SDK scan the same group, each scan reads one natural packet at a time. This lets the handles overlap their own requests and gives small reads opportunities to use the same CS connections. The SDK rechecks contention at each window or packet boundary, so the remaining scan can resume coalescing once its peers finish. Single-packet reads bypass the activity counter. A fixed-size table indexes activity by group hash. Two groups sharing a bucket can conservatively take the same scheduling path. These are internal scheduling defaults. [Read activity](../../src/sdk/core/blob_read_activity.h)

Different data columns and groups share a rolling limit on physical RPCs per PRead, also subject to the SDK-wide limit. A writer joins readers of its current view before fetching another historical mapping. If a column read fails, the SDK discards every byte from that RPC and retries or reconstructs only the missing ranges. Formal EC recovery can reuse verified byte ranges already in the output buffer. UAW tail reconstruction verifies the published tail proof. A completion is delivered after all workers borrowing the caller's output have joined. [Column reads](../../src/sdk/core/blob_read_columns.cc) · [Recovery read execution](../../src/sdk/core/blob_recovery_read.cc)

Each PRead can refresh its map once, within the deadline set at admission. The same allowance covers EOF discovery, stale physical identities and exhaustion of the cached replicas or EC combinations for an extent. A successful alternate read completes directly. A source failure can trigger a lookup after fallback and any last-resort cooldown probe have failed. Admission errors such as `Busy` and `OutOfMemory` take their usual error path. If MS returns the same map version and EOF for exhausted sources, the SDK returns the original data error. If the lookup itself fails after a data error, its status is normally recorded as the cause. An inconclusive replica read retains its temporary cause across a failed lookup. A failed PRead reports zero valid bytes. [PRead and multi-group dispatch](../../src/sdk/core/blob_pread.cc) · [Recovery read execution](../../src/sdk/core/blob_recovery_read.cc)

For replicated reads, the SDK combines failures for each requested extent. Any verified copy satisfies the read. If one copy fails its checksum and another times out, the caller receives `KYTESTORE_UNAVAILABLE` with `KYTESTORE_IO_TIMEOUT` as the cause. A busy or untried copy also leaves the result inconclusive. If every eligible copy fails its checksum, the SDK returns `KYTESTORE_CRC_FAILED`. A refreshed binding with a new Chunk UID is evaluated independently. MultiPRead reports the result per range and leaves successful ranges usable. These rules apply to both synchronous calls and asynchronous completions. [Replica failure handling](../../src/sdk/core/blob_replica_read.h)

Concurrent fault-driven refreshes for the same Blob, map version and published EOF share one in-flight lookup per SDK instance. Each waiter keeps its own deadline. The validated snapshot is immutable and charged once to the SDK's memory budget. Handles continue using their own views until they refresh. Cold opens and EOF discovery fetch a fresh snapshot. The OpenMetrics refresh reasons are `eof`, `stale_source` and `sources_exhausted`. The separate refresh-join counter counts waiting callers. [Refresh coordination](../../src/sdk/core/blob_read_maps.cc)

### Local SSD read cache

A read-only handle can serve published physical extents from its SDK's optional SSD cache after the planner validates the adopted view. The cache key includes the business namespace, Chunk ID and configurable block index. Its in-memory entry also checks the cluster, Blob, map revision, target node and disk, and the Chunk's local unique ID. An unverified miss uses the original remote route and its deadline. Cold contiguous extents stay coalesced for RPC.

The cache keeps one presence bit per 4 KiB page in an indexed file. Checksums and valid intervals live on SSD. At the default block size, 131,072 populated block files span 1 TiB of logical data and require 32 MiB of presence bitmaps. Entries, paths, worker and transfer buffers are additional charges against the SDK memory budget. The SDK uses an average-constant-time hash lookup and list promotion. The eviction loop skips pinned files and bounds its work per admission. [Configuration, file layout and metrics](../guides/sdk-chunk-cache.md)

### Reading multiple ranges

C and C++ share the descriptor layout. Each destination and the descriptor array must remain writable and alive until
completion. Source intervals may repeat or overlap. Destination intervals must be disjoint from each other and from the
descriptor array. A zero-length range accepts a null buffer and still checks its absolute offset. An empty batch succeeds
on an open handle and observes FIFO completion order.

```cpp
char header[32], trailer[16];
kytestore::BlobReadRange ranges[] = {{0, header, sizeof(header), 0, {}}, {4096, trailer, sizeof(trailer), 0, {}}};
auto status = handle.MultiPRead(ranges, 2);
// Inspect both entries even when the batch fails. Only bytes_read bytes of a successful range are valid.
if (ranges[0].status.code == KYTESTORE_OK && ranges[0].bytes_read) consume(header, ranges[0].bytes_read);
```

In C, pass an array of `kytestore_blob_read_range_t` to `kytestore_blob_multipread(handle, ranges, count, completion)`.

```c
char header[32], trailer[16];
kytestore_blob_read_range_t ranges[] = {
    {.offset = 0, .buffer = header, .length = sizeof(header)},
    {.offset = 4096, .buffer = trailer, .length = sizeof(trailer)}};
kytestore_blob_status_t status = kytestore_blob_multipread(handle, ranges, 2, (kytestore_blob_completion_t){0});
```

A null callback waits for completion. A batch accepts at most 128 ranges and 64 MiB summed across the requested
lengths, including duplicates. Excess returns `RequestTooLarge`, an overflowing Blob end returns `OffsetOverflow`,
and invalid destinations return `InvalidArgument`. Rejection leaves the descriptors untouched. An admitted
asynchronous call receives one callback after all work borrowing the caller's buffers has joined.

The planner binds all ranges to one handle view. It first merges adjacent or overlapping source bytes. Separate
runs on the same Chunk incarnation, replica slot and side of a UAW proof boundary can share one internal
`MultiReadChunk` RPC. With eight 64 KiB data packets per stripe, two 64 KiB ranges at offsets 0 and 512 KiB can
use one contiguous 128 KiB read. Two 4 KiB reads at those offsets can share one sparse request and return only
8 KiB of file data. Cached reads and source health probes retain their individual checks.

On a read-only replicated handle, the SDK can plan up to 32 Groups together. A worker takes the next available
Group as soon as its previous read finishes. A window spanning multiple Groups with more than four fragments
of at most 32 KiB each can use up to 16 concurrent physical reads. Each Group chooses an eligible replica by
its position in the window. Keeping the same replica for all fragments of a Group preserves batching on that
Chunk. The 512 KiB concurrency target, SDK-wide RPC limit and per-disk connection limits still apply.
Local SSD caching and disk cooldown disable this distribution. Writers and EC reads retain the four-Group
window. [Window planning and replica selection](../../src/sdk/core/blob_multipread.cc)

Each sparse frame carries at most 64 runs and 1 MiB of payload. The SDK also limits the destination vectors to
64 and applies its smaller read unit budget. The CS checks every descriptor before issuing IO and plans physical
reads within this frame only. The owner runs up to four jobs concurrently and pins their DMA buffers through
transmission. The frame CRC covers the per-run status table and all successful payloads.

For replicated Blobs, the SDK can skip a cooling disk before sending the frame. If an issued read times out
or its disk becomes unavailable, the SDK waits for the current workers to release their buffers. It groups
only the affected runs that share an eligible replica and sends them together. A 64-run request needs two
RPCs when the first disk times out and the second serves all 64 runs. Each failed disk is excluded before
the next attempt. A valid partial reply preserves the successful runs. Single remaining runs and range-specific
errors use individual recovery. A damaged frame requires individual verification of its runs.
EC columns keep their original placement. Replica fallback, EC decoding and UAW tail verification share
the original deadline and physical RPC budget.

For complete historical pages, the [planner](../../src/chunkserver/io/read_merge_planner.cc) converts 4,082-byte
payload offsets into 4 KiB pages and deduplicates shared boundaries. It minimizes physical pages plus a fixed
cost per command. Equal costs favor fewer extra pages. A read of pages 0, 1, 3 and 4 can use one command spanning
five pages under the defaults. Only the four requested pages enter checksum verification or the reply.

| ChunkServer startup option | Default | Effect |
| `---` | `---` | `---` |
| `--read-merge-max-bytes` | 262144 | Per-command byte limit in 4 KiB multiples up to 1 MiB. Zero disables merging. |
| `--read-merge-max-hole-percent` | 20 | Maximum unrequested share of each physical span, from 0 to 50 percent. |
| `--read-merge-io-cost-pages` | 2 | Fixed cost per submission in pages, from 0 to 256. Zero admits only gapless merges. |

The backend batch and allocation block also cap the span. A 512 KiB span needs both `--read-merge-max-bytes=524288`
and `--batch-pages=128` or larger on SPDK. The [batch reader](../../src/chunkserver/io/batch_reader.cc) pins the
physical generation and validates write sequence order separately for each original range. Reads touching the
mutable tail use the ordinary snapshot path. A merged IO error can trigger one narrower retry per requested
part under the original deadline. No retry includes the holes. DMA pool pressure can restore the independent plan.

The CS counts a batch as one `read` and reports `kytestore_chunkserver_multi_read_requests_total`,
`kytestore_chunkserver_multi_read_ranges_total` and `kytestore_chunkserver_multi_read_failed_ranges_total`
for batches with per-run results. The same metric prefix includes `saved_ios_total` for planned savings before
retries, `shared_pages_total` for duplicate pages avoided, `hole_pages_total` for planned extra pages and
`split_retries_total` for failed merged commands retried in parts. Upgrade ChunkServers before enabling the new
SDK on a cluster.
[Frame format](../../src/protocol/multi_read_chunk.h) · [ChunkServer execution](../../src/transport/photon_multi_read.h)

Each batch can refresh its read map once. If a source change leads the reader to adopt a replacement view, it
reevaluates all ranges on that view before completing. If EOF discovery fails, ranges already covered by the cached
map can still complete within the deadline. [Range planner](../../src/sdk/core/blob_read_planner.h) · [MultiPRead](../../src/sdk/core/blob_multipread.cc)

### Dispatching queued TCP requests

The [dispatch policy](../../src/client/rpc/dispatch.h) takes a resource identity, available RPC slots and
bounds on requests, bytes and scatter/gather entries. The pool supplies its own identity and ordering rules.
A free connection sends the first ready request immediately. There is no collection timer.

| Mode | Resource within the pool | What shares a send | Completion |
| --- | --- | --- | --- |
| Batch | Disk binding and negotiated CS RTC | Small reads of different Chunks on one RTC | One CRC-protected reply with a separate status per item |
| Pipeline | Peer SDK ID and endpoint | Independent frames on one Peer connection | One response per request ID |

For a Chunk read, the client first tries the existing same-Chunk merge. After taking a lane it can inspect up to
16 ready Chunk heads and send up to eight UID-bound reads of at most 16 KiB each. A queued writer keeps its
turn. Incompatible traces, expired requests, other RTCs and existing sparse frames stay separate. TCP binding
advertises support for `BatchRead`. Older servers and RDMA continue to use the original operations.

The CS checks every descriptor against the connection's RTC before issuing IO. Each read checks its own Chunk
incarnation on its local partition. The owner can borrow its own idle Photon coroutines and retains successful
page buffers through the final send. There is no inter-RTC handoff. A missing or invalid reply cannot publish
success for an individual item. A valid reply can contain both successful data and independent errors.
[Client selection](../../src/client/client_core.cc) · [Frame format](../../src/protocol/batch_read.h) ·
[CS execution](../../src/transport/photon_batch_read.h)

Peer calls keep their existing protocol. The [pipeline writer](../../src/client/rpc/pipeline.h) gathers
unsent parts of already admitted frames into a scatter/gather send. A short write advances each frame by
exactly the bytes sent. The Peer reactor retains ownership and validates response IDs.
[Peer reactor](../../src/sdk/peer/async.cc)

### Data deadlines and write receipts

C++ Append, PRead and MultiPRead accept an optional final timeout in milliseconds, including their asynchronous variants.
C callers can use the corresponding `_with_timeout` entry points. Zero inherits the configured default. Each admitted
operation keeps one monotonic deadline through both queues, physical fan-out and source selection.

| Observation | Public result | Next action |
|---|---|---|
| Append expires before any payload is sent, or every unit explicitly rejects it | `DeadlineExceeded` or the definite rejection, with an invalid output range | The SDK refreshes the active group. The application can submit a new Append after addressing the cause. |
| A disk required for this step is already cooling and this Append has sent no earlier step | `Unavailable`, with an invalid output range | Back off before an explicit retry. Other writers whose steps use healthy disks can continue. |
| All required units acknowledge the exact disk, incarnation, offset and length | `OK` and the actual Blob range | Continue from the returned end. |
| A unit may have written, a receipt is missing, or an earlier part of this Append already advanced | `OutcomeUnknown` and its underlying cause, with an invalid range | The writer stops accepting payload. Reconcile against the MS-adopted prefix after fencing. |
| A predecessor failed before this queued write was dispatched | `Cancelled`, with the predecessor's status in `cause_code` | This request sent zero bytes. Its caller decides what to submit once the predecessor is resolved. |

After transmission, every unit in the Append shares the same receipt deadline, the original deadline plus the smaller of
the original budget and 500 ms. For a 300 ms write this permits up to 600 ms from admission for receipts. A new stripe
or group cannot start in that extra window. The parent joins its physical borrowers before releasing buffers.
A synchronous failure starts a bounded, read-only MS Stat before returning. For an asynchronous failure, the SDK
marks queued dependent writes immediately and delivers their completions in FIFO order. The handle refreshes before
fresh work resumes. Stat retrieves the active placement even for an empty tail. A new route or excluded unit requires
the application to reopen the writer. A failed refresh preserves the original write result. Callback scheduling and
this separate refresh can add time beyond the data deadline. During repeated failures each writer refreshes at most
once per second. Entering an unresolved state gets its own refresh. Once that refresh succeeds, further calls on the
same terminal writer return the original outcome locally.

All handles in one SDK share a disk cooldown keyed by stable node and disk IDs. Three qualifying transport failures
within 30 seconds open it. The interval is `read_source_cooldown_ms` (5 seconds by default). A local queue expiry,
a CRC error or a confirmed `Busy` reply does not count toward this threshold. On opening, a bound unit supplies one
best-effort inspection hint to MS with its Blob, group, slot, Chunk and incarnation. MS checks that binding before
changing placement. The SDK retains at most 256 disk histories within its memory budget.

PRead first selects other eligible sources. If it exhausts its readable quorum, one reader can probe a cooling disk
early once per outage. A failed probe makes subsequent callers wait for expiry. Append checks every required unit before sending the step.
MS can replace an empty private candidate once during allocation or rotation. For an active group, all required
write receipts still apply. At expiry, one caller probes the bound disk with GetChunkInfo. A failed probe renews the
cooldown. A successful probe allows a fresh request and leaves any earlier unresolved writer fenced locally.
The SDK exposes cooldown, skip, probe, recovery and inspection counters in `kytestore_sdk_blob_disk_events_total`.

The planner chooses units and splits ranges. Enqueuing a request immediately signals the selected dispatcher for that disk.
With an idle lane and an SDK-wide RPC permit, the dispatcher sends even a single request. While either resource is
busy, later arrivals remain eligible to join the next batch. The dispatcher selects compatible requests already in
the queue when the permit becomes available. Each pending request keeps its own deadline and admission charge.
The physical Client's queue depth and sampled queue wait include requests waiting for a permit. A request that
expires there returns `DeadlineExceeded` and sends zero bytes.
After one bounded dispatch, the Chunk goes behind its ready peers. Reads and mutations alternate when both are
eligible. Each Chunk has one mutation in flight.
Adjacent UID-bound reads scatter into caller buffers, with up to 16 nearby requests considered per turn. Overlap and
holes use independent transfers. Logical proof verification and partial-range status stay with each caller.
[Scheduler](../../src/client/chunk_rpc_queue.h) · [Handle admission](../../src/sdk/core/blob_handle.h)

### SDK admission and asynchronous I/O

[BlobScheduler](../../src/sdk/runtime/blob_scheduler.h) starts one Photon pool per SDK on first use. Enabling the SSD cache starts it during initialization. Synchronous catalog-only use can leave it stopped. Handles and accepted jobs retain their runtime through completion. Shutdown stops the writer timer, drains outstanding cache work and disk dispatchers, then releases the pool. Separate SDKs have independent budgets. Explicit Peer endpoints and application threads have their own resources.

| Execution context | Work performed |
|---|---|
| Application thread | Create, Lookup and Stat call the control plane synchronously. A synchronous operation can start on the caller. |
| Request coroutine | Services queued reads and serializes append operations per handle. A blocking callback occupies its Photon worker until it returns. |
| Unit coroutine | Executes replica fan-out, EC columns and multi-group reads. Child jobs can use the submitting loop. The fan-out limit controls concurrency within a plan. |
| Disk dispatcher and lanes | Each dispatcher owns its sockets on a fixed Photon worker in the same pool. A lane takes a physical RPC slot when ready for the wire. |
| Writer timer and SSD cache | One coroutine renews writer sessions and publishes progress. Worker zero owns optional local cache I/O. Both share the pool. |
| [Plugin coroutine](plugin-runtime.md#sharing-a-blob-sdk-runtime) | Shares the SDK pool, stack budget and disk limits. An explicit worker at ingress selects a loop. Nested plugin tasks stay on that loop. |
| [Shared Peer](plugin-runtime.md#blob-sdk-peer-connections) | `OpenOnRuntime` starts the TCP listener, async reactor and membership renewal as coroutines on this SDK. Peer stacks count toward the SDK memory limit. |
| Control RPC | [BlobControl](../../src/sdk/core/blob_control.cc) uses a deadline-bound Photon stream when a task contacts MS or CO. The worker can run other tasks while waiting for a reply. Ordinary caller threads retain the synchronous transport. |

For C Append, PRead and MultiPRead, pass a zero-initialized `kytestore_blob_completion_t` to wait, or set its `done` and `context` fields for asynchronous completion. Callbacks have no thread affinity. Keep them short and hand off expensive work to the application's executor. Waiting synchronously on the same active handle, including `Close()`, returns `Busy` from its callback. A callback may submit `CloseAsync` and return without waiting. [Handle dispatch](../../src/sdk/core/blob_handle.h) · [Worker pools](../../src/sdk/core/blob_executor.h) · [Writer sessions](../../src/sdk/core/blob_sessions.cc)

The SDK reserves memory for handles, metadata responses and retained maps, queued request records, disk routing and dispatch, writer state, batch staging and EC workspaces. A map refresh holds its previous and replacement reservations until the new snapshot validates. A rejected Open leaves its output empty. If an MS mutation may already have accepted the writer when the local reply runs out of memory, Open returns `OutOfMemory` with an `OutcomeUnknown` cause. Close releases the handle's state as soon as its admitted work and callbacks drain. Cached connections can outlive the last handle. When a different disk needs that budget, its dial can reclaim idle connections. Each SDK reserves the native Photon and control stacks once when its pool starts. It charges each cached disk for dispatch and routing state. Physical stream stacks and kernel sockets are accounted separately. Outstanding coordinator and shard tasks reserve their coroutine stacks. A late donor retains its own workspace through completion. Idle coroutine mappings, application buffers, allocator overhead outside these reservations and kernel socket memory have separate ownership. The limit measures admission credits in bytes. Process RSS also includes memory owned by the application, runtime and operating system.

Compare `kytestore_sdk_blob_worker_threads` with `kytestore_sdk_blob_worker_limit`. The former adds `kytestore_sdk_blob_io_threads` and `kytestore_sdk_blob_control_threads`. The counters `kytestore_sdk_blob_request_jobs_total`, `kytestore_sdk_blob_unit_jobs_total` and `kytestore_sdk_blob_local_unit_jobs_total` count scheduled work. Local units are included in the unit total.

The live Photon thread count, current and peak active CS operations and configured limit appear in `kytestore_sdk_blob_io_threads`, `kytestore_sdk_blob_inflight_rpcs`, `kytestore_sdk_blob_inflight_rpcs_peak` and `kytestore_sdk_blob_inflight_rpcs_limit`. Use them to distinguish a saturated SDK from work queued on one disk. [Network pool](../../src/client/sdk_runtime.cc) · [RPC admission](../../src/client/sdk_io_slots.cc)

Each handle admits up to 256 pending operations and 128 MiB of borrowed payload. Exceeding either limit returns `Busy`. A lone request starts immediately. The SDK can group up to 16 ready asynchronous requests with a total of 4 MiB and the same timeout budget. The [read completion policy](#read-completion-order) governs callback delivery.

A read-only handle admits up to `min(16, 2 × io_threads, connections_per_disk, max_inflight_rpcs)` concurrent batches using the resolved settings. This gives four batches with the defaults. The SDK shares its existing workers and connections. It reserves a worker stack against the memory budget only when dispatching additional work. An existing worker can service queued requests if an extra dispatch fails. All physical reads, including requests within a batch, still share the global RPC limit. See the [read queue](../../src/sdk/core/blob_read_queue.cc) and [completion window](../../src/sdk/core/scheduling/completion_window.h).

For PRead, all bytes in the batch must fall within the current view. The read planner scatters adjacent or sparse ranges into distinct caller buffers. It can share verified bytes for overlapping source ranges. Requests with overlapping destination buffers execute individually so each callback sees its own data. A failed speculative batch leaves individual reads their original deadlines and map-refresh allowance.

Appends must individually satisfy the Blob policy and fit the active group and write step. A bounded buffer gathers their input. Under memory pressure the FIFO can execute each Append separately. Success returns each caller's absolute offset and length. An ambiguous batch write reports `OutcomeUnknown` to its participants.

`GetMetricsText` exports current reserved bytes, the configured limit, failed reservation attempts, successful disk connections, rejected UAW source sets, requests executed in batches by operation, and the number of group ranges submitted in multi-group windows. Optional work can fall back after a failed reservation. [Handle queue](../../src/sdk/core/blob_handle.h) · [Disk connections](../../src/sdk/core/blob_connections.cc) · [Group reads](../../src/sdk/core/blob_pread.cc) · [EC reads](../../src/sdk/core/blob_reader.cc)


### Opening and refreshing a read handle

```mermaid
sequenceDiagram
    participant App as Application
    participant SDK as Blob SDK
    participant MS as MetaServer
    participant DB as MySQL
    participant CS as ChunkServer
    App->>SDK: OpenBlob(id, ReadOnly)
    SDK->>MS: OpenRead(id)
    MS->>DB: Read Blob, mappings and groups in one transaction
    DB-->>MS: Commit the consistent read
    MS-->>SDK: Complete routing snapshot, in one or more frames
    SDK-->>App: Ready with the published EOF
    App->>SDK: PRead(offset, length)
    opt Start at or above retained start and request end exceeds cached EOF
        alt Request starts at or past EOF and the cached map has Groups
            SDK->>MS: RefreshReadMap(id, first, EOF, map_version)
            MS->>DB: Check Blob and any active tail in one snapshot
        else Request overlaps cached bytes or the map is empty
            SDK->>MS: OpenRead(id)
        end
        alt MS confirms the cached stamp
            MS-->>SDK: Unchanged with matching stamp
        else MS returns a snapshot
            MS-->>SDK: Complete mapping and published EOF
            SDK->>SDK: Install the validated snapshot
        else Refresh fails
            break Current PRead ends
                SDK-->>App: Refresh error, zero valid bytes
            end
        end
    end
    alt Offset inside the published range
        opt Nonempty read
            SDK->>CS: Read the primary, then use cached alternatives on failure
            CS-->>SDK: Verified bytes or an error
            opt Eligible sources exhausted and refresh allowance available
                SDK->>MS: OpenRead with cache bypass, shared by matching fault-driven refreshes
                MS-->>SDK: Updated map or lookup error
                opt Replacement available within caller deadline
                    SDK->>CS: Read using the updated binding
                    CS-->>SDK: Verified bytes or an error
                end
            end
        end
        SDK-->>App: Final status and valid byte count
    else Start at EOF
        SDK-->>App: OK, zero bytes
    else Start outside the retained range
        SDK-->>App: OutOfRange
    end
```

A successful writer `SyncBlobMeta` publishes bytes through `published_end`. A successful writer `Close` publishes the final EOF. A subsequent `PRead` on an existing read handle can read across its old EOF in the same call. Reads fully covered by the cached map go directly to CS. The SDK installs a refreshed snapshot after validating the last frame. A failed EOF lookup returns its error and zero valid bytes. The previous map can still serve later in-range reads.

Even a single mapped Group qualifies for a conditional EOF check. For `MultiPRead`, every range must start at or beyond the cached EOF. MS checks the active tail because its confirmed length can grow at the same map revision. If the stamp has changed, MS returns the replacement map in the same RPC. A refresh after a source failure adds a trailing true byte to the internal `OpenRead` request. MS then rebuilds the full map from the catalog even if it holds a matching sealed map. Ordinary opens still send just the Blob ID. Deploy an MS that understands this extension before upgrading SDKs that send it. [SDK refresh](../../src/sdk/core/blob_read_maps.cc) · [MS validation](../../src/metaserver/read_map.cc)

Cache size follows the number of readable groups and their shard counts. A group stores its 64-bit start and group ID. Each slot stores a 64-bit physical Chunk ID and a 16-bit index into a per-block target dictionary. Slots are ordered by role, and up to 128 groups share disk identities and addresses in one block. At the same Blob size, many short sealed groups take more space than a few full groups. During refresh, the old and incoming snapshots coexist until the swap. [Read map structures](../../src/metaserver/types.h) · 128 GiB measurement (historical, `v2.0.2:docs/benchmarks/metaserver.md#blob-read-map`)

## SDK plugins

SDK plugins use the public Blob C ABI directly or through its C++ wrapper. The RocksDB distribution builds independently against the installed SDK and shares a database across a fixed Primary and read-only Secondary instances. The source tree reserves `plugin/object/` for an in-process object SDK. [RocksDB build and operating guide](../../plugin/rocksdb/README.md)

## Single-node Chunk SDK

Internal tools that access one ChunkServer can explicitly link `KyteStore::client`, include `<kytestore/chunk_sdk.h>` and construct `kytestore::ChunkSdk`. Open a session with a direct endpoint or a logical target and an address resolver. Calls can originate on ordinary application threads. Quiesce callers before closing, moving or destroying the handle. [Buildable example](#build-a-single-node-chunk-sdk-example) · [Chunk Client header](../../src/client/include/kytestore/chunk_sdk.h)

## Chunk operations

| Call | Contract |
|---|---|
| `CreateChunk(id)` or `CreateChunk(id, options)` | The caller selects the logical ID. The first form uses the disk defaults. Explicit options supply a positive capacity in user bytes and a preallocation policy. A live Chunk with this ID returns `AlreadyExists` and retains its UID and data. The caller can use `GetChunkInfo` to decide whether to use that replica. Pending reclamation can return `Busy`. |
| `AppendChunk(id, unique_id, expect_offset, data)` | Cache the nonzero local instance UID with the logical ID. The CS checks both that UID and the required EOF in user bytes before writing. An old UID returns `Conflict` even if the two EOFs match. On success `info.assigned_offset` is the start of this call, including when the Client grouped it with other calls. |
| `ReadChunk(id, offset, length, output)` | Delivers the exact requested range or clears the output string on failure. `ReadChunkInto` accepts caller-owned storage. On failure it sets the returned byte count to zero and the caller must discard any partial contents. |
| `GetChunkInfo(id, info)` | Returns local observations including size, readable end, phase, health, damage information and this physical instance's `unique_id`. |
| `FreezeChunk(id, unique_id, token, info)` | On an explicitly bound node/disk, stops writes and returns the journaled local EOF, readable extent, health and freeze identity. Both `token.writer_epoch` and `token.freeze_operation_id` must be positive. Reuse the pair after a lost reply. A retry after finalization returns `ChunkSealed`. |
| `SealChunk(id, options)` | The caller supplies `final_size`, a positive `revision`, `seal_time` and the target replica's local `unique_id`. Keep the decision stable across retries. A long replica can seal the chosen prefix. A short one records the required suffix and returns `SealNeedsRepair`. |
| `TrimChunk(id, unique_id, offset, length)` and `DeleteChunk(id, unique_id)` | Trim discards complete interior data pages of a sealed Chunk. Delete retires the local instance. Both operations require its nonzero UID. A healthy replacement with the same logical ID returns `Conflict` when addressed with the old UID. |

Public reads resolve a logical Chunk ID on the bound disk. After physical replacement or deletion and recreation, a subsequent read can return the new instance's verified bytes. A preceding GetChunkInfo does not pin an instance. Internal repair clients can pin a healthy Sealed revision for multiple range reads. [Public read API](../../src/client/include/kytestore/c/client.h) · [Replica read views](replica-repair.md)

For a Frozen instance, pass the original token in `ChunkSealOptions::freeze`. A stale ordinary Seal or a different token returns `Conflict`. An authoritative size above the available local tail records the missing suffix for repair. Collected redo bytes can be bound to a freeze by reading a bounded range and repeating FreezeChunk on the same UID and token. Accept the bytes only when both observations agree on the healthy instance, journal sequence and readable extent. A missing instance returns `NotFound`; that response alone supplies no fence against a future Create. [Physical freeze and finalization](chunk-layout.md#freezing-a-physical-chunk)

The C++ create options expose capacity and preallocation. The C function `kytestore_chunk_create_with_profile` also accepts the replica type and EC shard index. These fields are diagnostic hints. The authoritative unit assignment and geometry come from the sealed MS placement. [Create options](../../src/client/include/kytestore/chunk_options.h) · [Replica descriptor API](../../src/client/chunkserver_client.h)

SDK and internal clients send the same Seal decision. A verified reply sets `info.server_replied` even for Busy, NotFound or an instance conflict. `info.observed_eof` is `UINT64_MAX` until the server identifies the intended instance and observes its length. A lost reply leaves the flag clear. A retry sends the original decision including its UID. [Seal receipt and C interface](../../src/client/include/kytestore/c/client.h)

The single-node C and C++ SDKs accept Trim offsets and lengths in user bytes. They read the instance UID, state and sealed EOF with GetInfo, then round inward to complete 4,082-byte payload pages and exclude the last data page even when full. For a sufficiently long Chunk, `offset=1, length=8164` discards exactly `[4082, 8164)`. An in-bounds request covering no eligible page succeeds after validation. An original range past EOF returns `OutOfRange`, and unrepresentable offsets or lengths return their overflow codes. The raw ChunkServer RPC accepts only nonempty aligned interior ranges. [Range calculation](../../src/protocol/chunk_pages.h) · [Client](../../src/client/client_core.cc)

A successful physical Trim applies to the selected local replica. The mutation checks the UID again on the server. An unconfirmed discard or durability barrier returns `OutcomeUnknown` with the underlying cause. A replica that missed Trim can still serve its original CRC-valid bytes. On a replica that completed Trim, a read touching a discarded page returns `CrcFailed`. The Chunk SDK calls the selected server directly. [SPDK discard](../../src/chunkserver/spdk_chunk.cc) · [Status definitions](../../include/kytestore/c/status.h)

Append and Read accept up to 64 MiB. The SDK splits larger-than-8-MiB transfers into bounded requests and logs a rate-limited warning. There is no whole-request atomicity across frames. A failed append can leave an acknowledged prefix. Reconcile the observed offset and instance UID before retrying. Configured queue and byte budgets can reject smaller requests. Ordinary Append acknowledges local direct I/O completion. Seal flushes data and footer before publishing the sealed state. [I/O limits](../../src/client/include/kytestore/c/io_limits.h) · [Operations and receipts](../../src/client/include/kytestore/c/client.h)

Get the UID once with `GetChunkInfo` when opening a local replica. Cache it with the target disk and logical ID for Append, Seal, Trim and Delete. Whole-replica replacement and explicit recreation generate fresh UIDs.

When Read returns `CrcFailed` on an Unsealed replica, GetChunkInfo reports BrokenReadOnly and the affected page range. Other verified pages remain readable. The caller chooses the final length across replicas and sends the UID-bound Seal decision. A confirmed `SealNeedsRepair` means the ChunkServer retained that decision for repair. [Sealing after a failed read](replica-repair.md#from-a-failed-read-to-a-sealed-repair)

Delete succeeds once `logical_deleted` is durable and visible. While physical cleanup is pending, GetChunkInfo reports LogicalDeleted, reads return ChunkDeleted, and another Delete with the same UID succeeds. After the maintainer frees the storage and commits `physical_deleted`, GetChunkInfo, Read and a fresh Delete return NotFound. The same logical ID can then be created again. [Local deletion and reclamation](../../src/chunkserver/local_chunk.cc)

For Create and logical Delete, a failure before the journal write returns the local error. If the record could have reached storage and its flush is unconfirmed, the CS returns OutcomeUnknown with the underlying cause. If the log is durable but the CS cannot publish Create or logical deletion in memory, it returns JournalUnavailable with the committed operation identified in the message and fences the directory until replay. [Journal writes](../../src/chunkserver/chunk_journal.cc) · [Directory publication](../../src/chunkserver/local_chunk.cc)

## Append results

- A server reply of `NoSpace` reporting the disk write watermark means the Append was rejected before writing. Its local UID and EOF remain available in the receipt. Retry at the same confirmed offset after space is reclaimed or the operator raises the watermark. [Disk write admission](chunk-layout.md#deletion-and-disk-space)
- A `Conflict` with `info.server_replied` set and a nonzero `info.unique_id` different from the UID sent means the server rejected a stale instance before writing. The receipt identifies the responding node, disk, current UID and observed EOF. The caller refreshes its cached replica mapping, using GetChunkInfo for a directly selected disk. If the refreshed placement and confirmed offset still authorize these bytes, the caller can issue a new Append with that UID and offset. ChunkSdk returns the conflict to the caller.
- A verified `OffsetMismatch` means this call did not write. If `info.server_replied` is set, inspect `observed_eof`, `node_id`, `disk_id` and `unique_id`. The caller can request read-only status with `MarkChunkReadOnly(receipt)`. The CS checks that the instance and observed EOF still match.
- An `OutcomeUnknown` can include a device submission or a lost reply. Retain the attempted offset and bytes while reconciling the result. A matching EOF alone cannot establish which bytes were written.
- `ChunkAppendTask(id, unique_id, starting_offset)` holds an immutable instance UID and an in-process cursor for one writer. `Write()` advances on success. An offset mismatch, conflict or unknown outcome sets `NeedsDecision()`. Use `ResumeAt(confirmed_offset)` to resume on the same instance. Create a new task when the caller selects a replacement UID. [SDK implementation](../../src/client/include/kytestore/chunk_sdk.h)

The `node_id` and `disk_id` in an Append receipt identify the disk that answered. Each physical Chunk instance has its own `unique_id`. The server checks the disk at connection setup and the Chunk's local UID and expected EOF on each Append. [Wire fields](../../src/protocol/chunk_rpc.h)

## Target binding and reconnection

| Open options | Connection behavior |
|---|---|
| `target = {node_id, disk_id}`, `resolve_target` and optional `resolve_context` | The owner of the placement decision supplies the identity and the lookup callback. Set `port = 0` to look up the endpoint before the first dial, or supply a cached host and port. Every new TCP connection sends the expected pair in its first RPC. A different disk returns `Conflict` before processing any Chunk operation. The Client immediately looks up the intended pair again. |
| `target` and a fixed host and port | Connections verify the configured pair each time. Finding a new address requires a resolver. |
| Host and port only | The first connection discovers the receiver's identity and confirms it. All further connections on that handle verify the same pair. Use an explicit target when the caller already knows which disk should receive the operation. |

`target_refresh_failures` defaults to 3. Set it to 1–16 to tune the consecutive-failure threshold shared by all connections on the handle. Transport failures, `Unavailable`, `IoTimeout` and `IoError` count, including an IO error or timeout reported as the cause of an uncertain Append. An ordinary server reply, including `OffsetMismatch`, `NotFound` or `Busy`, resets the streak. A local deadline leaves the counter unchanged. At the threshold the Client invalidates the cached address, coalesces concurrent lookups, and binds a fresh connection. A dial to a cached address reserves part of the deadline for a lookup and another dial. Each lookup receives the remaining time and must yield the Client IO owner while waiting. The application must keep the resolver context alive through close. C callers can use `kytestore_client_open_target`. [C interface](../../src/client/include/kytestore/c/client.h) · [Client options](../../src/client/include/kytestore/chunk_options.h)

Reconnection restores service for later calls. The standalone Chunk Client can retry once after a proven zero-byte send. Blob Append leaves every data retry to its caller. A reused idle stream can be rebound before its first send. After a Delete returns OutcomeUnknown, the Client can make up to two further attempts within the original deadline, on the same logical node, disk and UID. An acknowledged Delete or confirmed absence completes that pending deletion. A confirmed UID conflict is returned to the caller. If the attempts still cannot establish the outcome, the Client returns the original OutcomeUnknown. A fresh Delete that finds no replica returns NotFound. Create leaves AlreadyExists and unknown outcomes to the caller. If the connection fails after an Append could have reached the peer, the caller receives `OutcomeUnknown` and reconciles the attempted range before issuing another Append. [Client dispatch](../../src/client/client_core.cc)

## Slow RPC traces

The Chunk RPC wire version is 24 (magic suffix `0x18`). Its header is 80 bytes. The internal disk inventory request carries a directory cursor in the Chunk ID, offset and UID slots and a slot limit in the length field. Create and conditional Info use word 7 for the optional opaque creation tag. Ordinary Info sends zero. On successful Create the CRC-protected response carries the newly published local UID in header word 3. The last two big-endian words carry the trace ID and trace policy. The policy uses bit 63 for `force_log` and bits 0–62 for `max_timeout_ms`, saturating larger thresholds. The request and response CRCs cover both words. A zero ID disables tracing. With a positive ID, a zero threshold correlates ordinary logs and a positive threshold emits one `rpc_slow` warning if server time exceeds it. Setting `force_log=1` emits one `rpc_trace` stage summary for the chosen RPC even when it finishes within the threshold. The request deadline controls cancellation.

In C++, create a `kytestore::RpcTraceScope` around synchronous calls on the same application thread.

```cpp
std::string data;
{
  kytestore_trace_options_t options{};
  options.trace_id = 78142;
  options.force_log = 1;
  kytestore::RpcTraceScope trace(options);
  auto status = chunks.ReadChunk(id, 0, 4096, data);
  if (!status.ok()) return report(status);
}
```

In C, save and restore the previous settings, including on error paths.

```c
kytestore_trace_options_t previous =
    kytestore_client_exchange_trace((kytestore_trace_options_t){.trace_id=78142, .force_log=1});
kytestore_status_t status =
    kytestore_chunk_read_into(client, chunk_id, offset, buffer, length, &bytes_read, &error);
kytestore_client_exchange_trace(previous);
```

The Client copies the settings into each queued request. Adjacent Appends can share a wire RPC when they address contiguous offsets on the same Chunk instance and have identical trace settings, including `force_log`. Retries and internal donor reads propagate the same settings. A trace ID can therefore identify several log lines across disks. Use the disk, operation, Chunk and connection-local request tag to distinguish individual RPCs.

| Log fields | Meaning |
|---|---|
| `node_id`, `disk_id`, `unique_id` | The logging component's known identities. Startup uses `-` until it loads the node and disk. A disk-wide event or an unresolved Chunk uses UID `0`. |
| `trace_id`, `source`, `operation`, `chunk`, `tag`, `offset`, `length`, `code` | Caller correlation, SDK or internal origin, and request and outcome fields. Offset and length are the operation's wire arguments. |
| `total_us`, `max_timeout_ms`, `phase` | Wall time on the server's monotonic clock beginning with the first header bytes. The server checks before sending a reply and after a TCP writable wait. If the final send crosses the threshold it reports `after_send`. A broken connection can report `aborted` or `send_failed`. |
| Per-stage `*_us` fields | Time in header receipt, validation, admission, body receipt and CRC, writer wait, dispatch, page and tail work, DMA acquisition, IO queue, backend submission through callback, coroutine resumption, response CRC and send. Lifecycle and repair RPCs also report the stages they visit, including storage metadata, journal wait and IO, donor access and repair bandwidth. |
| `page_copy_bytes`, `staging_copy_bytes` | Bytes copied by instrumented Chunk page-layout and storage staging operations, respectively. |
| `backend_submissions`, `backend_first_submit_mono_ns`, `backend_last_callback_mono_ns`, `backend_callback_tid` | For traced SPDK data IO, the number of blob submissions, the earliest submit and latest callback on the local monotonic clock, and the Linux TID of the last callback. The interval covers wall time across submissions. `backend_io_us` sums their individual durations, which can overlap. |

Stage times include nested work. For example, a body receive can also compute a CRC, and repair dispatch includes donor access. `start_mono_us` is the server's monotonic timestamp upon receiving the first request-header bytes. `total_us` measures elapsed time from that point through the instant the server prepares the trace line. Timestamps from processes on the same host and monotonic clock can be correlated. For other hosts compare durations. The server can still have response bytes left to send. Socket idle time before the first header byte, the SDK caller queue and network delivery after the final kernel send are outside this server measurement. Both forced and threshold-based tracing work with `metrics-sample-every=0`. [Wire layout](../../src/protocol/chunk_rpc.h) · [Trace implementation](../../src/transport/photon_chunk_server.cc)

### Trace the complete data transfer

Each traced physical Append or Read also produces an `rpc_wire` line when that endpoint leaves the RPC. A forced sample produces one line per endpoint. A slow trace uses the threshold independently on each endpoint. Join the client and CS lines by `wire_id`, disk, Chunk and `tag`. The CS stage summary carries the same ID in `trace_id`. Each endpoint uses its own monotonic clock.

| Wire field | Interpretation |
|---|---|
| `side`, `transport`, `sndbuf_bytes`, `rcvbuf_bytes` | Endpoint and actual connected protocol. TCP reports kernel socket buffer sizes. Native RDMA reports the total registered bytes in its send and receive slots, including transport headers. A value of `-1` means the option was unavailable. |
| `tx_calls`, `rx_calls`, `*_bytes`, `*_short`, `*_max_iov`, `*_max_offer_bytes`, `*_max_done_bytes` | Calls at the KyteStore stream boundary, transferred bytes, positive results shorter than the offered window, and maximum descriptor count, offered bytes and returned bytes per call. Scalar reads contribute one descriptor. The CS starts after decoding the request header. The client includes both headers, and the CS includes its response header. |
| `tx_us`, `rx_us`, `rx_header_us`, `elapsed_us` | Wall time in send or receive calls, including cooperative waits, and elapsed time through local RPC exit. The client records the response-header portion of receive time in `rx_header_us`. Subtract this from `rx_us` to isolate socket time spent receiving the body. Header wait can include server execution. The server measures through handing the entire reply to its local transport. Peer delivery is observed at the client. |
| `frame_complete`, `io_errno` | The server handed the entire reply to its stream, or the client received and CRC-verified that reply. A complete frame can carry a business error. A failed socket call records its errno and EOF records `ECONNRESET`. Failures before a socket call can leave errno zero. |
| `verbs_data_tx/rx`, `verbs_credit_tx/rx`, `verbs_send_cqe`, `verbs_credit_wait`, `verbs_sleeps` | RC data and standalone credit messages posted or received, completed sends, data sends waiting for receive credits and worker sleeps on CQ/CM readiness during the sampled stream calls. The CS takes its first snapshot after receiving the request header. |
| `verbs_staged_tx_bytes`, `verbs_staged_rx_bytes` | Bytes copied into or out of registered stream slots, including headers, descriptors and receipts. A successful direct transfer stages only control bytes. |
| `verbs_direct_bytes`, `verbs_read_wr`, `verbs_write_wr` | Logical bytes with completed one-sided work on the CS and posted READ/WRITE work requests. READ pulls an Append from the SDK. WRITE delivers a Blob read to the SDK. |
| `verbs_mr_reg`, `verbs_mr_hit`, `verbs_inline_fallback`, `verbs_direct_us` | Successful payload registrations, reused CS pool mappings attempts declined because registration or read resources were unavailable, and CS time spent mapping pages, posting WRs and waiting for their completions. |
| `qp_read_sge`, `qp_write_sge`, `qp_read_depth`, `qp_write_depth`, `verbs_direct_waits` | CS limits on local scatter/gather entries per WR and outstanding WRs, and progress calls made when the direct window filled. |

For the asynchronous Blob SDK, set `KYTE_CHUNK_WIRE_TRACE_EVERY=N` in the client process before opening it. A positive integer selects the first eligible physical data RPC and then one in every N on each lane. Explicit caller trace options take precedence. Zero or an unset variable disables automatic sampling. The client forwards the selected trace ID to the CS using the regular RPC header.

### RDMA payload placement

Build both endpoints with `./build.sh --rdma` and select `RDMA` in the SDK. When connecting, RC peers negotiate each one-sided direction. The SDK offers direct placement for physical SDK reads and appends of at least 65,536 bytes with up to 64 registered ranges. Small requests, internal repair traffic, overlapping read destinations and peers without the relevant capability use the registered SEND/RECV stream. Set `KYTE_RDMA_DIRECT_MIN_BYTES` in the SDK process before connecting to select a different crossover in bytes. Set it to `0` for a staged RDMA baseline on the same hosts.

```mermaid
sequenceDiagram
    participant SDK as SDK business buffer
    participant CS as CS storage pages
    participant Disk as SPDK Blobstore
    SDK->>CS: Append header and read-only source descriptors
    CS->>SDK: RDMA READ into private page payloads
    CS->>CS: Check request CRC and build page headers
    CS->>Disk: Submit pages
    Disk-->>CS: Storage completion
    CS-->>SDK: Append receipt
    SDK->>CS: Read header and writable destination descriptors
    CS->>Disk: Read pages
    Disk-->>CS: Storage completion
    CS->>CS: Verify stored pages
    CS->>SDK: RDMA WRITE logical page payloads
    CS-->>SDK: Read completion and CRC
    SDK->>SDK: Verify CRC before returning data
```

The SDK registers only the ranges borrowed for the current RPC and releases their keys after the verified reply. The CS supplies a local scatter list that skips the 14-byte header of every 4,096-byte physical page. The RNIC maps those payloads into consecutive offsets within each SDK range. A page loan lasts through all of its DMA completions. On timeout or disconnect the transport destroys the QP before returning buffers still exposed to DMA. RDMA preserves the same Append acknowledgement and SyncBlobMeta publication semantics as TCP.

A disk worker caches up to eight NIC registrations per QP for stable SPDK request blocks of up to 256 KiB each. An active registration is pinned. The listener can reclaim idle mappings for another connection. A cached read tail or an uncached allocation receives a scoped registration. Actual SDK registration failure selects the stream before the request is sent. If the CS runs out of registration budget, it can ask for the original Append body on the same RPC before storage dispatch, or return a full inline read after quiescing any placed prefix. Failed one-sided work closes the QP. An incomplete Append receipt retains the normal uncertain-outcome semantics.

The CS sizes each queue pair when RDMA CM selects the device. The placement batch is the smaller of 64 pages and the backend's request block. Each direction uses the largest supported scatter width useful for that batch. Its automatic outstanding depth is the number of WRs needed for one batch against a contiguous SDK range, rounded up. A 64-page batch therefore uses one WR at width 64, four at width 16 or 64 at width 1. Each direction is clamped independently. RDMA READ also obeys the device's read scatter and initiator limits, the SDK's responder resources and the depth of the established QP. Multiple SDK ranges can require additional WRs. The RTC reclaims a slot before exceeding its window. Each WR is signaled.

One-sided operations share SQ capacity because a lane transfers one RPC at a time. The CS reserves the larger of the two directional windows in addition to its stream SENDs and sizes the CQ to cover posted work. A provider that rejects the requested resources is retried at smaller sizes before falling back to the stream. Each CS connection logs the SDK request, CS policy, device and effective limits in `rdma_qp_config`. The SDK advertises its READ response capacity automatically. [Configuration and limits](service-discovery.md#chunkserver-data-transports)

An application can enable RDMA and leave both numbers at zero. To change them, set either field when opening the SDK. The CS applies any operator ceilings, then reports the established QP's effective values in the existing disk identity reply.

```cpp
kytestore::SdkOptions options;
options.coordinator_endpoints = "127.0.0.1:9700";
options.transport_protocol = kytestore::TransportProtocol::kRDMA;
// Optional. Limit scatter width to 8; let the connection choose its depth.
options.rdma_params.max_sge = 8;
kytestore::Sdk sdk;
auto status = sdk.Initialize(options);
if (!status.ok()) return status;
kytestore::RdmaQpInfo qp{};
return sdk.ProbeAndSetParams(&qp);
```

`ProbeAndSetParams()` is optional. It enumerates live disks from Coordinator under the SDK request deadline and opens a normal data lane to an eligible CS. A successful call retains the verified connection for Blob I/O under the usual idle and cache eviction rules. The four returned fields describe CS-initiated RDMA READ for Blob Append and RDMA WRITE for Blob Read. Each new connection negotiates against its own peer. Ordinary Blob I/O also negotiates on its first connection and needs no disk listing or separate probe.

An SDK built without RDMA support returns `Unsupported` for the probe. In an RDMA-enabled build, the probe requires `kRDMA` and returns `InvalidArgument` for `kTCP`. An empty live RDMA directory returns `Unavailable`. If the last disk binds over TCP, offers only streaming RDMA, or lacks QP reporting, the probe returns `Unsupported`. On failure the output is cleared and existing connections remain usable. A successful re-probe replaces the cached connection for that disk while current requests finish on the old one. [Public C interface](../../include/kytestore/c/blob.h) · [SDK transport experiment](../guides/aliyun-dev-lab.md)


## Build a single-node Chunk SDK example

From the repository root, install the Client package from a Photon-enabled build. The internal Chunk Client exposes C and C++20 headers and a shared library. [Build and installation](build.md)

```sh
export KYTESTORE_PREFIX="$PWD/sdk-install"
cmake --build build-client --target kytestore_client kytestore_sdk
cmake --install build-client --prefix "$KYTESTORE_PREFIX"
```

The host-linked development installation includes the internal target and its headers. C applications using that installation can link `KyteStore::client` and include `<kytestore/c/client.h>`.

```cmake
cmake_minimum_required(VERSION 3.20)
project(chunk_example LANGUAGES CXX)
find_package(KyteStoreClient 2 CONFIG REQUIRED)
add_executable(chunk_example example.cc)
target_link_libraries(chunk_example PRIVATE KyteStore::client)
```

Save the following as `example.cc`. It creates Chunk 42 on one disk, appends five bytes at offset zero, seals the confirmed prefix and reads it back.

```cpp
#include <kytestore/chunk_sdk.h>
#include <cstdint>
#include <iostream>
#include <string>
#include <string_view>

int report(const kytestore::Status& status) {
  std::cerr << "SDK error " << status.code << ": " << status.message << '\n';
  return 1;
}

int main() {
  kytestore::ChunkSdk chunks;
  kytestore::ChunkSdkOptions connection;
  connection.host = "127.0.0.1";
  connection.port = 19000;
  if (auto status = chunks.Open(connection); !status.ok()) return report(status);

  constexpr std::uint64_t id = 42;
  constexpr std::string_view payload = "hello";
  kytestore::ChunkCreateOptions create;
  create.capacity = 64ULL << 20;
  create.preallocate = false;
  if (auto status = chunks.CreateChunk(id, create); !status.ok()) return report(status);

  kytestore::ChunkInfo replica;
  if (auto status = chunks.GetChunkInfo(id, replica); !status.ok()) return report(status);
  auto append = chunks.AppendChunk(id, replica.unique_id, 0, payload);
  if (!append.ok()) return report(append);

  kytestore::ChunkSealOptions seal;
  seal.final_size = append.info.assigned_offset + payload.size();
  seal.revision = 1;
  seal.seal_time = 1;  // Example timestamp chosen once for this seal decision.
  seal.unique_id = append.info.unique_id;
  if (auto status = chunks.SealChunk(id, seal); !status.ok()) return report(status);

  std::string data;
  if (auto status = chunks.ReadChunk(id, 0, payload.size(), data); !status.ok()) return report(status);
  std::cout << data << '\n';
  return data == payload ? 0 : 1;
}
```

In a second terminal, start the SPDK-enabled server with a fresh AIO image. Set `TMPDIR` to a writable directory on a filesystem that supports direct I/O. The example initializes the image on its first start. Omit `--format-spdk` on subsequent starts.

```sh
demo=$(mktemp -d "${TMPDIR:-/tmp}/kyte-demo.XXXXXX")
mkdir "$demo/data"
fallocate -l 256M "$demo/data/device.img"
./build-spdk/kytestore_chunkserver 19000 --disk-data-dir="$demo/data" --disk-meta-dir="$demo/meta" \
  --node-config-dir="$demo/node" --format-spdk --admin-port=0
```

In the terminal where you exported `KYTESTORE_PREFIX`, change to the application directory and run the example. It prints `hello`. Running it again against the same disk returns `KYTESTORE_ALREADY_EXISTS` at Create.

```sh
cmake -S . -B build -DCMAKE_PREFIX_PATH="$KYTESTORE_PREFIX"
cmake --build build
./build/chunk_example
```
