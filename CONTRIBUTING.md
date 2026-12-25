# Contributing to KyteStore

Start with the [build guide](docs/design/build.md) and the [test guide](tests/README.md). Run the cases that exercise your change. For a storage or protocol change, describe the caller-visible behavior and how you verified it. A small reproduction, the backend and build options help reviewers distinguish a software regression from a device-specific result.

Use Clang with libc++ for routine builds and tests. Each distribution builds all services, SDK libraries, tools, benchmarks and C++ dependencies with one standard library. Select libstdc++ with `--stdlib libstdcxx` and a matching dependency prefix. Exercise the SDK against services from the same build.

Include a regression in the unified suite for each defect found during development, including ones first seen in CI, chaos or a benchmark. Keep module cases in `tests/ut/` and operator-tool cases in `tests/tools/`. Reproduce the original condition and check the caller-visible outcome through the normal entry point. Confirm the case fails with the defect present and passes with the fix. Use bounded, deterministic fault or time controls where needed. Keep throughput measurements in the benchmark suite and test the underlying correctness or operation-count invariant in UT.

Format changed C and C++ files with `clang-format-16 -i path/to/file`. Run `python3 scripts/ci/check-format.py` from the repository root to run the same check as CI, including the 120-column limit. Field documentation and entry-point conventions are in the [repository rules](CODING_RULES.md).

GitHub Actions runs basic unit tests and mock module tests on branches and pull requests. The coverage check requires those tests to cover at least 90% of changed executable core C/C++ lines in `src/` and `include/`. It reports overall coverage for the same files. Keep tool, deployment and end-to-end checks in the acceptance suite. Daily local builds run both suites with PostgreSQL, Photon and SPDK. [Unit workflow](.github/workflows/ci.yml) · [Coverage workflow](.github/workflows/coverage.yml) · [Test guide](tests/README.md)

## Policy code

Keep decisions that can be verified from inputs and outputs independent of the service that applies them. Pass an immutable view of the relevant state and any seed or time the rule needs. Keep discovery, I/O, retries and persistence in the caller. Test invariants, boundary conditions and reproducibility directly. Use integration tests for how the service obtains inputs and commits the decision. The [MS placement policy](src/metaserver/placement.h) is one example.

## Documentation and comments

Write the repository README, documentation and source comments in English. Maintain the paired Chinese guides and figures described in the [bilingual guide rules](CODING_RULES.md#neofs-guides-and-illustrations) alongside their English editions. Explain the constraint a maintainer needs to preserve, such as which thread owns a DMA buffer, when a journal entry is durable, or which errors allow a retry. Document public API units, limits and failure semantics alongside the interface. Use sequence diagrams for interactions that depend on ordering or acknowledgements. Give readers enough context to follow a decision using material available in the repository or at a public upstream source. [Documentation layout](docs/AGENTS.md)

Use repository-relative links, loopback addresses for local examples, and a caller-selected directory for disk images. A performance report should identify the revision, workload, backend, device class, toolchain and measurement method. Use stable labels for machines and paths when publishing logs, manifests or profiles. Preserve measured values and state any redactions in the published copy.

Review the repository README when a public Blob API, service dependency or supported data path changes, and as part of release preparation.

## Commits and pull requests

`main` is the development branch. Use local CI checks for routine changes. Run the workflow's formatting check, complete unit suite and five chaos suites, then build and install the production targets and run the public C and C++ Blob examples against the installed services. Use the seeds and flags in the test guide. Wait for the hosted GitHub Actions result when a maintainer explicitly requests it. [CI workflow](.github/workflows/ci.yml) · [Test guide](tests/README.md)

Write each commit subject and pull/merge request title as `[type] Imperative summary`. Common types include `feat` (feature), `fix` (bug fix), `docs` (documentation), `refact` (refactoring), `perf` (performance) and `misc` (maintenance). Use a short English summary, for example `[fix] Reject stale replica IDs before appending`. Use the same format for the subject of a squash or merge commit. For changes to persistence, public interfaces or performance, use the body to explain the previous behavior, the reason for the change and the relevant test results. A public issue or discussion link can supply additional context.

Keep each commit focused enough to review and revert independently. Preserve contributor attribution, upstream notices and patch provenance. Choose a Git author address you intend to publish. Review the staged diff, commit message and trailers before sharing them.

## Preparing a public release

Keep `tools/aiops/skills.md` in step with changes to operator commands, output fields, pagination, repair preconditions and package paths. At release time, review the installed guide against the tools' help and operator tests. The Server manifest points agents to the matching guide and documentation index.

Set the product version in the top-level `project()` declaration. Write the release notes in `releases/vX.Y.Z.md` and add the version to the [release index](releases/README.md). Lead with significant changes since the previous version, their impact on users and any required upgrade action. Once CI passes on that commit on `main`, push an annotated `vX.Y.Z` tag pointing to it. Tag CI verifies the CMake version, installed executable, release notes and ancestry on `main` before publishing the notes. GitHub supplies the tagged source as ZIP and tar.gz archives. Users build the SDK, tools and servers from that source. SDK ABI and wire protocol versions have their own compatibility rules. [Build and deployment](README.md#quick-start)

Check the branches and tags intended for release, including earlier versions of tracked files. Review commit authors and committers, messages, and the contents and member metadata of compressed test evidence. Identify published benchmark bundles by their digest. If a public copy requires redaction, give it its own digest and keep its relationship to the original clear.

The project uses [AGPL-3.0-only](LICENSE). Include the applicable license texts and notices for dependencies distributed with a release. The [third-party inventory](THIRD_PARTY.md) identifies the upstream projects and patches used by the build.
