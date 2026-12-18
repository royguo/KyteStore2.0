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
