# Repository conventions

Follow the [contribution guide](CONTRIBUTING.md) when changing code, comments, documentation or commit messages. The [documentation rules](docs/AGENTS.md) cover public design guides, benchmark reports and local development notes.

In user and operator guides, prefer a maintained script for a repeatable workflow. Show the shortest working command, its prerequisites and the expected result.

Add an item to the root [work checklist](TODO.md) only when the repository owner explicitly requests that item.

Use PostgreSQL for local development and routine CI. Add compatibility with earlier data formats or schemas only when explicitly requested.

Start each commit subject and pull/merge request title with a bracketed change type and an English imperative summary, such as `[perf] Batch Chunk Group catalog writes`. See the contribution guide for common types.

Develop changes on a separate branch and report the results for the maintainer's approval before rebasing or merging them into `main`. After an approved merge, push the resulting local `main` to `origin/main` by default and verify that the remote points to the same commit. The maintainer can request a local-only merge.

Create a dedicated merge commit (`git merge --no-ff`) for each branch merged into `main`. Write the merge message in English. Explain how the change differs from the previous mainline behavior and how it was verified. For performance changes, include the baseline, the measured result and the test conditions.

Cover every reproduced development defect with a regression that runs in the standard unit suite. Place module cases in `tests/ut/` and operator-tool cases in `tests/tools/`. Assert the observable failure and recovery. Prefer deterministic inputs, a controlled clock or fault injection for timing and I/O failures.

During large local builds and after test runs, check available disk space and periodically remove obsolete build directories and temporary test data. Before retiring a local experiment worktree or branch, check for uncommitted files and commits unique to the experiment. Keep the small reports needed for review.

## NeoFS guides and illustrations

Maintain the [English guide](docs/guides/plugin-neofs.md) and [Simplified Chinese white paper](docs/guides/plugin-neofs_CN.md) in the same change. Use the original basename followed by `_CN.md` for Chinese companions. Both editions must stand on their own. Translate explanations, table headers, caveats, captions and alternative text. Keep public identifiers, literal UI controls, commands, code comments, units, status codes and example values aligned. Link the editions in both directions, including the corresponding chapter. List both in the [guide index](docs/guides/README.md). The repository README and source comments remain in English.

Keep these 18 chapter numbers and stable links (`#ch01` through `#ch18`) in both editions. Update all applicable chapters with the implementation.

| Chapter | Maintain when changing |
| --- | --- |
| 01 Introduction | Target workloads, readiness, access paths or the first successful IO |
| 02 Features and Compatibility | A public operation, supported binding or tested application |
| 03 Limitations | Any limit, missing capability, failure mode, workaround or resolved restriction |
| 04 Architecture | Ownership, routing, data layout, runtime, WAL or transaction paths |
| 05 Installation and Deployment | Dependencies, packages, topology, ports, startup or shutdown |
| 06 Configuration and Tuning | Registered options, automatic calculations, override precedence or resource budgets |
| 07 Filesystem Management | Formatting, fixed geometry, placement, namespace and directory operations |
| 08 Native SDK | C++ or C APIs, async completion, batching or lifetime |
| 09 HDFS API and Java SDK | Adapters, stream semantics, JNI or Hadoop integration |
| 10 Linux FUSE | Mount flags, Linux semantics, locks, mappings or cache validity |
| 11 Application Integration | Application examples, verified versions, commit and recovery tests |
| 12 Consistency and Reliability | Visibility, durability, retry, leases, transactions or failover |
| 13 Storage Management and Garbage Collection | Capacity definitions, accounting, discard or reclamation |
| 14 Monitoring and Observability | Metrics, traces, logs, dashboards or alerts |
| 15 Administration and Troubleshooting | Operator tools, diagnostics, errors and recovery procedures |
| 16 Performance Benchmarks | Benchmark methodology, workloads or measurements approved for the guide |
| 17 Upgrade and Compatibility | Persistent formats, feature bits, wire, ABI, mixed versions or rollback |
| 18 Technical Reference | Definitions, flags, CLI, errors, metric and API references |

- Cross-check contracts against the public header or binding, implementation and tests for each entry point. For a new or fixed limitation, update chapter 03, the affected chapters and their examples together. Revise compatibility and recovery guidance when behavior changes. Distinguish format maxima, per-call bounds, tunable defaults, measured scale and unverified workloads. State the failure and safe next action. Keep proposed behavior out of the contract.
- Keep chapters 06 and 18 aligned with the configuration registry. Link to the canonical flags, public APIs, error codes and metrics. For operational changes include the symptom, checks, recovery and verification. Retain useful inbound anchors when reorganizing sections.
- For benchmark claims record revision, date, hardware and network, software, resource and cache settings, data protection, dataset, operation, block size, concurrency, repetitions, aggregation, timing boundaries, errors, exclusions and correctness checks. Include IOPS, throughput and latency percentiles when measured. Identify missing fields. Compare equivalent cases and keep historical setups distinct. Do not publish raw experiment files with the guide.
- Use the [five-node README figure](assets/blob-sdk-benchmark.svg) as the visual reference for new architecture, sequence, topology and performance graphics. Use a dark navy background, fine dividers, light regular-weight labels and blue and mint accents. Use a compact header, clear grouping, labeled directions and units. Avoid oversized headings. Show the actual replica policy and separate control and data paths. Use consistent scales within each series and label any scale changes.
- Prefer editable, self-contained SVGs next to the guide. Pair localized diagrams as `name.svg` and `name_CN.svg`. Keep identifiers intact and values, arrows and topology identical. UI screenshots may be shared where the controls are identical. Preserve the actual interface and use safe sample data. Supply local relative links and meaningful alt text in each language. Check each rendered diagram at reading width for clipping, contrast and legibility.
- Before handoff, verify both tables of contents and chapter links, inbound anchors, examples and image references. Compare every limit, command, table, figure and measurement across languages. Exercise offline configuration and relevant tests where available. Distinguish previously measured results from tests run for the current change.

## Server benchmark budgets

- Use 2 GiB of memory per budgeted CPU core as the baseline for server performance tests. Record the effective CPU, memory and cache budgets for each process. Account for shared host limits when colocating services.
- When the test requires an index larger than available memory, deliberately reduce the memory budget to match the target working set. If the index still fits, reduce the index cache allowance or enlarge the working set. Verify sustained page reads or evictions after warmup. Keep CPU, workload, seed and concurrency fixed for paired comparisons, and report the constrained run separately.

## Configuration registration

- Register every operator or application configuration parameter in its owning module with [`kytestore::config::Registry`](include/kytestore/config/registry.h). This applies to services, storage providers, the console, SDKs and plugins. Installed plugins link `KyteStore::config`. Keep command verbs and per-request data separate from instance configuration.
- Declare one canonical key, group, type, plain-English description, unit, default or required status, constraints, accepted environment name and any alias. Keep the static default in the owning options type. Bind it with `Bind`, use `Custom` for domain codecs, and register typed API inputs with `Observe` or `MarkApiInputs`. Never maintain parallel lists of defaults, flags, help text, log fields or dashboard rows.
- Bind a fresh candidate per instance. Resolve file, environment and explicit arguments in increasing precedence. Reject unknown keys, duplicates within a source, invalid overrides, missing dependencies and cycles. Use `Automatic` for computed defaults, name the dependencies and explicit sentinel, and use the static fallback only when the computation has no result. For an existing resource planner, use `DependsOn` and `Effective` to report its decision and limiting reason. Keep the planner as the sole owner of the calculation.
- Validate cross-field invariants before publishing a candidate. Readers use the resulting typed options directly. Keep parsing, dependency traversal, formatting and logging off the request path. Mark a field `Dynamic` only when the module implements safe runtime changes. Publish refreshed settings only after applying the change successfully.
- Mark credentials, secret-bearing locations and credential file paths `Sensitive`. Export only redacted snapshots, including defaults, requested values and error paths. Keep secrets out of reasons, logs, templates, dashboards, traces and metric labels. SDKs expose diagnostics per instance without opening a listener.
- Generate startup reports, help, templates, dry-run output and read-only diagnostics from the registration. Offline checks must never initialize persistent state, bind listeners or start workers. Add tests for precedence, computed and explicit defaults, range failures, redaction, runtime updates and agreement between reported and applied settings as applicable. Update the [configuration guide](docs/guides/configuration.md) for user-facing changes.

For a minimal working example of a computed default and an explicit override, see the [registry tests](tests/ut/common/config/registry_test.cc). The [MetaServer declarations](src/metaserver/registration.h) show how to report a limit applied by an existing planner.

## C and C++ code

- Use Google C++ style and the repository's `.clang-format` with clang-format 16. The line limit is 120 columns. Keep long protocol strings and other indivisible literals byte-exact. Build and test with Clang and libc++. Keep implementation code compatible with libstdc++.
- Give each operation one owning module. Put implementation helpers on the class that owns the invariant. Share reusable helpers in a named module or namespace. Avoid anonymous namespaces. Give translation-unit-only helpers internal linkage.
- Use the shared logging, text and clock utilities in `src/common/` across modules. Keep protocol padding, field validation and scheduler-specific waits in their owning modules.
- Send operational audit events to the standard MetaServer log after the metadata commit is confirmed. Persist the facts that drive replay, recovery and work scheduling in their owning catalog records.
- Prefer stateless policies with explicit inputs and results for placement, quorum decisions, validation and range arithmetic. Keep I/O, time, scheduling and persistence at their boundaries so policies can be tested independently.
- Define shared structures, protocol encodings and configuration defaults once in their owning headers. Use a versioned envelope or an explicit version for durable and wire formats. Keep in-memory implementation details out of those formats. An incompatible change must update the owning version, validation, encoders, decoders and their tests together.
- Document every struct field in English where it is declared. Explain its meaning to the consumer. Include units, coordinate space, identity scope, ownership, lifetime, default or sentinel when relevant. For collections and bitmasks, identify the element or bit index. Shared option and protocol fields need enough information to interpret them without inspecting a producer.
- At multi-step entry points, explain the ordering that makes the operation correct, including admission, ownership, when results become visible or durable, and how failure or retry is handled. Put a comment at the decision it explains. Keep comments current when changing behavior.
- Preserve resource ownership across async callbacks and documented ABI and wire layouts during readability changes. Verify formatting, the complete unit suite and the cases that exercise the edited paths before publishing.
