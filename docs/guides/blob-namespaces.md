# Manage Blob namespaces

Use one physical KyteStore cluster for several business catalogs. Each catalog has a permanent numeric namespace ID, a unique display name, an optional description and a soft-deletion flag. Applications pass the numeric ID when creating or finding a Blob. A new cluster includes `default`, ID `1`, with an empty description.

## How requests reach the cluster

```mermaid
flowchart LR
  A["Orders application · namespace 42"] --> SDK["Blob SDK"]
  B["Analytics application · namespace 73"] --> SDK
  subgraph cluster["Physical KyteStore cluster · one cluster_id"]
    Coordinator["Coordinator · cluster ID and service discovery"]
    MS1["MetaServer A · registered IDs in memory"]
    MS2["MetaServer B · registered IDs in memory"]
    M["Shared MetaStore · namespace registry and per-namespace names"]
    CS["ChunkServers · shared storage disks"]
    MS1 --> M
    MS2 --> M
    MS1 -->|Placement| CS
    MS2 -->|Placement| CS
  end
  SDK -->|Discover cluster and MS endpoints| Coordinator
  SDK -->|Create or look up by name and namespace ID| MS1
  SDK -->|Failover| MS2
  SDK -->|Read and append Blob data| CS
```

Operators configure `cluster-id` on Coordinator. SDKs discover that physical ID from the Coordinator seeds. MetaServer and ChunkServer use the discovered ID for cluster membership. Business namespaces share these services and disks. They isolate Blob names and catalog listings. Callers that know a registered ID can use it. [Service discovery and configuration](../design/service-discovery.md)

| Field | Scope | Example |
| --- | --- | --- |
| `cluster_id` | Physical deployment, 64 bits | Cluster 7 |
| `namespace_id` | Business catalog within that cluster, 16 bits | 1 for `default`, 42 for `orders` |
| Blob allocation sequence | Nonzero 48-bit number reserved by MS in that cluster | 9 |
| Blob ID | 32 lowercase hex digits, ordered as cluster, namespace, sequence | `0000000000000007002a000000000009` |

## Create and use a namespace

Use the packaged `blob_tool` from `output/release/server/tools/`. Set `KYTE_COORDINATOR_ENDPOINTS` to the Coordinator RPC seeds for the target cluster, or pass `--coordinator HOST:PORT` to each command. These examples assume namespace 42 and the sample names are free. [Build and run the tools](../../tools/README.md)

```sh
blob_tool namespace-create --namespace-id 42 --name orders --description "Order events"
blob_tool create --namespace-id 42 --name events/today --capacity 1048576
blob_tool create --name events/today --capacity 1048576
blob_tool lookup --namespace-id 42 --name events/today
blob_tool lookup --name events/today
blob_tool list --namespace-id 42 --prefix events/
blob_tool list --prefix events/
```

Each list returns the `events/today` ID from the corresponding lookup. Omitting `--namespace-id` selects only `default` (ID 1), including when the prefix is empty. If `has_more=1`, keep the namespace and prefix and pass the last returned name as `--after` for the next page. The tool reports `status=namespace_not_found` for an unregistered ID.

A Blob's aliases, renames and replacement destinations belong to its namespace. Commands such as `stat`, `link` and `delete` take the full Blob ID. The caller can read the namespace ID through `kytestore_blob_namespace_id(id)` in C or C++, or `id.namespaceId()` in Java.

IDs 1–65535 are valid. Creation requires a unique ID and name. Names occupy 1–255 bytes and descriptions 0–1024 bytes. Both support text without embedded NUL bytes. The SDK sends the selected ID to MS. A known ID costs an in-memory check. On a miss, MS reads the committed registry and retries membership. An ID still missing returns `NAMESPACE_NOT_FOUND`. An unavailable MetaStore returns its storage error so the caller can retry. Each restarted MS can rebuild its own cache this way. The built-in default requires no registry read, including after restart. A non-default ID miss scans the committed registry in pages of 256 IDs. Concurrent callers on the same MS share a successful refresh for registered IDs. Repeated requests for an unregistered ID each refresh the registry so that new registrations on another MS are visible. Operations by full Blob ID, including opening a reader or writer, skip this membership check. A cached read or an append within an established writable group can continue directly against CS during an MS outage. Opening handles, allocating a new group and publishing a new EOF still require MS.

## Unlink names by prefix

Use this operation to remove a retired set of names. Pause writers, renames and link creation for that prefix first. Pass the namespace ID explicitly, including ID 1 for the default namespace. The SDK rejects ID 0 and an empty prefix. Matching is byte by byte. Include the trailing slash in `jobs/1/` to keep `jobs/10/` outside the scan.

With an initialized C++ `sdk`, this call processes up to 64 names. Inspect both the status and the progress before continuing.

```cpp
kytestore::UnlinkOptions options;
options.page_size = 64;
options.max_pages = 1;
kytestore::UnlinkResult progress;
auto status = sdk.UnlinkBlobsByPrefix(42, "jobs/1/", options, progress);
```

Each page is a separate listing. The SDK unlinks each exact pair of Blob ID and name. A different Blob that took over a listed name survives the stale request and causes a conflict. Other aliases remain valid. Removing the last name retires the Blob through the usual deletion path. Physical space is reclaimed separately.

- `unlinked`, `missing` and `failed` count successful removals, confirmed absences and unresolved bindings in this call. A listing or admission error can return a failure status with `failed == 0`.
- On error, later pages stop. Other removals on the current page can finish. The exclusive cursor `next_after` advances only through the contiguous confirmed names. If `has_more` is true, recheck ownership and the reason for any failure before setting `options.after_name = progress.next_after` and calling again. A new listing can see replacements. Restart from the beginning after a change of owner.
- One call shares the SDK control request timeout across pages. Defaults are 256 names per page, eight concurrent unlinks and no page limit. A C or C++ `check_page` callback can reject a nonempty page after listing and before any removals on it. The callback runs synchronously and must return promptly. The check and the removals are separate operations. Keep exclusive access until a final listing confirms the prefix is empty.

C applications use `kytestore_blob_unlink_by_prefix` with an optional options pointer and a required result pointer. See also the [Java binding](java-sdk.md#unlink-names-by-prefix).

## Rename, soft delete and enumerate

```sh
blob_tool namespace-rename --namespace-id 42 --name billing
blob_tool namespace-delete --namespace-id 42
blob_tool namespace-list --after-id 1 --limit 1
blob_tool create --namespace-id 42 --name events/late --capacity 1048576
```

On a cluster containing only the example namespaces, the list prints the following tab-separated data. The tool percent-escapes spaces and control bytes for display.

```text
id  name     soft_deleted  description
42  billing  true          Order%20events
has_more=0
```

Renaming preserves the ID, description, Blobs and aliases. The former display name becomes available. Soft deletion retains the current name and ID permanently. All Blob operations, including late creates, remain available by ID. The built-in default always keeps its ID and name.

`ListNamespaces` returns every namespace, including tombstones, in ascending ID order. Start with cursor 0. If `has_more` is set, use the last returned ID as the exclusive cursor for the next page. Each page observes a committed snapshot. A restart or failover preserves the registry. [C and C++ interfaces](../design/sdk.md#blob-interface) · [Java usage](java-sdk.md#select-a-business-namespace)
