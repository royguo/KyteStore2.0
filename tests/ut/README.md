# Unit tests

Find a test by the production module that owns the behavior. Use `kytestore_ut --list` to see the case names in the current build and `kytestore_ut --filter NAME` to run a case through the normal harness.

| Directory | What belongs here |
| --- | --- |
| `chunkserver/storage`, `chunkserver/journal`, `chunkserver/spdk` | Chunk data and repair, durable metadata and replay, and the SPDK backend. |
| `client`, `sdk` | Internal Chunk transport clients and the public Blob interface. Standalone C, C++ and Java consumers live under `sdk`. |
| `coordinator`, `metaserver`, `metastore` | Membership and discovery, Blob metadata decisions, and transactional database adapters. |
| `protocol`, `transport` | Wire formats and coding rules, and the listeners and I/O paths that carry them. |
| `runtime`, `service` | Shared production utilities, and service configuration, admission, scheduling and metrics. |
| `common` | Reusable test components such as scripted Blob and PostgreSQL peers, the in-memory ChunkFS and metadata fixtures, repair donors, an independent EC parity encoder, deterministic test data and loopback sockets. |
| `integration` | Drivers that start processes, manage disposable disks and databases, or exercise multiple modules and installed packages together. |
| `runner` | Unified executable, case registry and process dispatch. |

Run `kytestore_ut --basic --filter NAME` to reproduce a hosted case. In this profile, `FileIo` cases read and write private scratch files through a Photon I/O mock. SPDK tests use its malloc block device or a mock of the Linux AIO queue backed by a private disk image. The restart case reopens that image in fresh processes and verifies the data and journal after each restart. The full profile exercises the same cases with native libaio and includes the I/O ownership audit and database integration tests.

Register a deterministic module case that works with in-process or scripted dependencies using `UT_BASIC_CASE` in [the registry](runner/cases.inc). Use `UT_CASE` for module cases requiring native storage or a database and `UT_ACCEPTANCE_CASE` for process and package scenarios. Register the source under the matching dependency flags in [CMakeLists.txt](CMakeLists.txt). A test that injects a failure should check the caller-visible result, the state left behind and the result of retry or recovery.

The PostgreSQL launcher and full coverage command remain at the root of this directory. See the [test guide](../README.md) for both CI profiles and the full native suite.
