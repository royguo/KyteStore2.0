# Inspect effective configuration

Each process and SDK instance resolves its own settings. Use the same binary and environment as the deployment. The examples below assume a build with FoundationDB support, the server executables on `PATH`, and a checkout at the current directory.

## Check before starting a service

```sh
kytestore_coordinator --config config/coordinator.yml --check-config
kytestore_metaserver --config config/metaserver.yml --physical-claim-workers=8 --physical-max-inflight=4 --dump-config=json
```

The second command reports `physical-claim-workers` with a requested value of `8`, an effective value of `4`, a default of `1` and a limiting reason of `physical-max-inflight`. Raising the worker setting alone would leave the same cap in place.

| Switch | Result |
| --- | --- |
| `--help` | Show the role's registered keys, descriptions, units, defaults and constraints. |
| `--generate-config` | Print a template without loading the current credentials. For CS, MS and Coordinator, fill in the required YAML fields and provider-specific values. Leave unused optional fields commented. |
| `--check-config` | Resolve and validate the local candidate. Exit with a nonzero status on error. |
| `--dump-config` | Print the validated configuration in the same line format as startup logs. |
| `--dump-config=json` | Print a versioned JSON object with one row per setting in `settings`. |

Use one diagnostic switch per invocation. Checks do not start listeners, register membership, apply schema or format storage. A CS preflight inspects existing directories and the AIO image. It can fail on CPU affinity, file descriptor limits or memory budget. A successful local check does not establish database connectivity, cluster health or the availability of the requested port.

For MS and Coordinator, select one MetaStore provider. Supply a cluster file for FoundationDB or the database and account for a SQL deployment. Only the selected provider's options apply. Use the service account's protected environment for credentials. Keep the generated template free of secrets.

AdminServer uses JSON and keeps the existing `configure` workflow. Inspect it with `kytestore-admin serve --config admin.json --dump-config=json`. Generate the empty JSON template with `kytestore-admin serve --generate-config`. The saved private configuration contains the database URI. Restrict access to its owner.

For NeoFS, use the flags accepted by the installed `neofs_metaserver`. Its generated template is a reference for CLI options. Choose `mkfs --help` for format-only parameters. For example, inspect the plan for one member of a two-NM deployment with eight logical shards.

```sh
neofs_metaserver --coordinator=127.0.0.1:9700 --cpus=2 --memory-mib=1024 --shards=8 --nm-id=1 --nm-count=2 --dump-config=json
```

The preferred shard IDs are `1,3,5,7`. The planner applies host limits, sizes caches and connections, and validates overrides. Inherited superblock values are marked `at mount`. The successful startup log records the resolved geometry. Per-connection RDMA negotiation and ephemeral port assignment also require a running instance.

## Read a snapshot

For registered inputs, explicit arguments win over supported environment variables, which win over configuration files. A declared automatic setting uses its resolved dependencies. If the calculation reports no result, the static default applies. An invalid explicit value fails validation. Duplicate keys and a key plus its alias in the same input layer are errors.

| Field | How to interpret it |
| --- | --- |
| `name`, `group`, `description` | Canonical option, owning group and operational purpose. |
| `type`, `unit`, `range` | External representation and declared limits. Related constraints are checked together by the owning module. |
| `default`, `requested`, `value` | Declared default, winning input when supplied, and effective value in display units. Values are strings. Unspecified requests are JSON null. |
| `source`, `reason`, `dependencies` | Origin, any sizing or limiting rule, and the inputs to that rule. |
| `dynamic` | The component has a live update handler. Only supported CS settings can be changed through the existing CS admin interface. |
| `sensitive` | Values and requested inputs are reduced to presence markers. Treat even redacted diagnostics as private management data. |

Open **Configuration** on the [process dashboard](process-dashboard.md) or select the process in [AdminServer](cluster-admin.md). Search by name, group, description or source. **Overrides only** narrows the list to supplied values and runtime changes. Refresh after an online change. Expired or replaced process registrations invalidate the displayed snapshot. Expand **AdminServer configuration** on **Cluster** to inspect the console itself.

The process dashboard serves `GET /api/config/details`. The compact `GET /api/config` array remains available. AdminServer uses its existing per-process management route with the `config-details` suffix. The console's own snapshot is at `GET /api/v1/config`. These interfaces are read-only. Expose them only on a trusted management network.

## Inspect an embedded client

Call the accessor after initialization and before closing the instance. It reads local state without contacting a server or starting a management listener. In typed APIs, an explicit value equal to the initialized default can be indistinguishable from omission.

| Instance | C++ | C | Java |
| --- | --- | --- | --- |
| Blob SDK | `Sdk::GetConfigJson(text)` | `kytestore_blob_config_json` | `BlobClient.configJson()` |
| NeoFS SDK | `Client::GetConfigJson(text)` | `neofs_get_config_json` | `NeoFileSystem.getConfigJson()` |
| KiteCache | `KiteCache::GetConfigJson(text)` | — | — |
| RocksDB plugin | `Database::GetConfigJson()` | — | — |

For the C accessors, first query with a null buffer and zero capacity. The required byte count includes the trailing NUL. Blob returns `KYTESTORE_OK` on the size query and NeoFS returns `KYTESTORE_OUT_OF_RANGE` in keeping with its text API. Allocate that size and repeat the call. The RocksDB plugin reports its own open options and the resolved MANIFEST limit. The application controls access to embedded client diagnostics. The metrics endpoints continue to serve counters only.
