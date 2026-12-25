# Documentation rules

These rules apply throughout `docs/`.

- Keep development discussions, alternatives and investigations in the local-only `discussion/` directory. Exclude these notes from Git and release packages.
- Put current system design and interface contracts in `design/`. Check the implementation and its tests when revising a page.
- Put user and operator instructions in `guides/` and link them from `guides/README.md`. Explain how to reach the feature, what a user should see and how to interpret the result. Keep screenshots beside the guide using relative image links. Update the instructions and examples when behavior changes.
- Organize design pages by module or feature. Use descriptive filenames such as `sdk.md` and `replica-repair.md`. No sequence number is required. Link a new page from the appropriate index.
- Use 64 MiB of logical capacity per physical Chunk in new sizing analyses. State the replication or EC geometry, allocation overhead and occupancy separately. The reference topology has 16 disks of 8 TiB per node.
- Add a document to `benchmarks/` only when the repository owner explicitly requests that specific report. Identify the tested revision, date, environment, workload and verification. Keep routine measurements, samples and raw output in the build directory or CI artifacts.
- Keep explicitly requested future work in the root [work checklist](../TODO.md). Keep exploratory ideas in their design discussions.
- Keep one English release note per tag at `releases/vX.Y.Z.md` in the repository root. Lead with the significant changes from the previous release and their effect on users or operators. Link the note from the [release index](../releases/README.md).
- Write documentation, headings, tables, diagram labels and code or command comments in English, including historical reports and design discussions. For paired guides, follow the [bilingual documentation rules](../CODING_RULES.md#neofs-guides-and-illustrations) for Simplified Chinese `_CN.md` editions and their localized figures. Keep the repository README in English and align its SDK examples with the installed public headers.
- Use small, regular-weight titles in diagrams. Use regular-weight text for all labels and legends in generated architecture diagrams. Use size, spacing and color for hierarchy.
- Use the [README benchmark style](../CODING_RULES.md#neofs-guides-and-illustrations) for architecture, topology and measurement figures. Use sequence diagrams for interactions between components. Identify the participants, request order and acknowledgement boundary. Show failure or retry branches when they affect the caller. Explain the outcome in text so the contract is also usable in a terminal. Tables remain appropriate for measurements and field definitions.
- Write for readers with a fresh checkout. State design assumptions in the document and link to repository files or public upstream sources. Use configurable paths for examples and identify historical measurements by revision and device class. Follow the [contribution guide](../CONTRIBUTING.md) for publication of logs, archives and Git history.
