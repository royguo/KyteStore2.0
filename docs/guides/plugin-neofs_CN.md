# NeoFS 架构与运维白皮书

<a id="contents"></a>

[English](plugin-neofs.md) · [使用指南目录](README.md) · [插件源码](../../plugin/neofs)

**选择接口**可先看[功能矩阵](#ch02)与[产品限制](#ch03)。**首次部署**请从[安装与部署](#ch05)读到[首次挂载](#ch10)。**处理故障**请先做[在线诊断](#ch15)，再决定是否停服。

| 规划与部署 | 接入与一致性 | 运维与验证 |
| --- | --- | --- |
| [01. 产品介绍](#ch01) | [07. 文件系统管理](#ch07) | [13. 空间管理与垃圾回收](#ch13) |
| [02. 功能与兼容性](#ch02) | [08. 原生 SDK](#ch08) | [14. 监控与可观测性](#ch14) |
| [03. 产品限制](#ch03) | [09. HDFS API 和 Java SDK](#ch09) | [15. 运维与故障排查](#ch15) |
| [04. 系统架构](#ch04) | [10. Linux FUSE](#ch10) | [16. 性能基准测试](#ch16) |
| [05. 安装与部署](#ch05) | [11. 应用集成](#ch11) | [17. 升级与兼容性](#ch17) |
| [06. 配置与调优](#ch06) | [12. 一致性与可靠性](#ch12) | [18. 技术参考](#ch18) |

<a id="ch01"></a>

## 01. 产品介绍

NeoFS 是构建在 KyteStore 上的分布式文件系统。文件可以追加、随机覆盖写，也可以跨目录移动。客户端直连 ChunkServer 读取和追加外部数据。NeoFS MetaServer（NM）管理文件索引，发布变更后其他客户端才能按新映射访问数据。

> NeoFS 仍在开发中。请先用专用 Namespace 验证工作负载，并保留数据集的独立副本。部署前请阅读[产品限制](#ch03)、[故障处理](#ch12)和[升级要求](#ch17)。

![原生应用、Linux 挂载和 HDFS 客户端通过 NeoFS SDK 访问不同 NM 管理的分片。SDK 直连 Data Blob，NM 将元数据日志写入 Meta Blob。](images/neofs/architecture_CN.svg)

### 选择接入方式

| 工作负载 | 接入入口 | 首先要决定的事项 |
| --- | --- | --- |
| 并行导入、随机读取 | [原生 C++ 与 C](#ch08) | 控制并发数量。需要更完整的异步接口时优先使用 C++。 |
| 数据湖作业 | [HDFS 适配层与 Java](#ch09) | 在应用中适配流的创建与作业提交。 |
| 训练、模型权重与检查点 | [Linux FUSE](#ch10) 和[应用示例](#ch11) | 对外发布写完的版本。尽量让每个并行写入者使用独立文件。 |

在[五节点 NVMe 测试](#ch16)中，8 个线程通过挂载点分别写 8 个文件，4 KiB 随机覆盖写达到 19,956 IOPS，计入最后的同步。8 个线程共写一个文件时为 5,227 IOPS。选取基准测试时，先确认应用能同时独立写入多少个文件。

### 首次完成读写

1. [构建并启动 KyteStore](#ch05)，或检查已有集群。确认能放置三个副本，并注册专用 [Blob Namespace](blob-namespaces.md)。
2. 仅在**全新且为空**的 Namespace 上执行一次[格式化](#ch07)。对现有文件系统，使用匹配的 NM 版本和原有分配启动服务。等待所有分片就绪。
3. [挂载](#ch10)或[打开原生客户端](#ch08)。写入测试文件，检查关闭结果，重新打开后比对内容。最后在 [AdminServer](#ch14) 核对文件系统 ID 和分片覆盖情况。

[返回目录](#contents) · [English](plugin-neofs.md#ch01)

<a id="ch02"></a>

## 02. 功能与兼容性

需要控制数据布局、批量操作和异步写入时，选用[原生 SDK](#ch08)。需要流和目录接口时，选用 [HDFS 适配器](#ch09)。应用依赖文件描述符、建议锁或内存映射时，使用 [Linux 挂载](#ch10)。所有访问方式共享同一组文件和写租约。

### 功能矩阵

**支持（Supported）**表示该接口实现了所列操作。**部分支持（Partial）**表示操作有下文所述的限制。**不支持（Unsupported）**表示接口未提供或会拒绝该操作。**未验证（Unverified）**表示现有测试不足以确认该行为。**—** 表示该项不适用于此接口。各列均以新格式化卷上的公开接口为准。

| 功能 | 原生 C++ | 原生 C | HDFS C++ | HDFS C | Java | FUSE |
| --- | --- | --- | --- | --- | --- | --- |
| 创建、打开、读取、追加和同步 | 支持 | 支持 | 支持 | 支持 | 支持 | 支持 |
| 只读打开时一并返回文件属性（`OpenRead`） | 支持 | 不支持 | 不支持 | 不支持 | 不支持 | 不支持 |
| 移动文件位置和定位读取 | 支持 | 支持 | 支持 | 支持 | 支持 | 支持 |
| 定位写入 | 支持 | 支持 | 不支持 | 不支持 | 不支持 | 支持 |
| 通过截断操作缩短或扩展文件 | 支持 | 支持 | 部分支持 | 部分支持 | 部分支持 | 支持 |
| 列目录和跨分片重命名 | 支持 | 支持 | 支持 | 支持 | 支持 | 支持 |
| 创建硬链接 | 支持 | 支持 | 不支持 | 不支持 | 不支持 | 支持 |
| 创建、读取和跟随符号链接 | 部分支持 | 不支持 | 不支持 | 不支持 | 不支持 | 支持 |
| 设置权限位、属主和 `user.*` 属性 | 支持 | 不支持 | 不支持 | 不支持 | 不支持 | 支持 |
| BSD 和 POSIX 建议锁 | 支持 | 不支持 | 不支持 | 不支持 | 不支持 | 支持 |
| 打洞和区间清零 | 支持 | 不支持 | 不支持 | 不支持 | 不支持 | 支持 |
| 批量导入和异步定位写入 | 支持 | 支持 | 不支持 | 不支持 | 不支持 | — |
| 恢复独占写租约 | 支持 | 支持 | 支持 | 支持 | 支持 | — |
| 块位置与副本主机 | 部分支持 | 部分支持 | 部分支持 | 部分支持 | 部分支持 | — |
| Linux `mmap` 和 `msync` | — | — | — | — | — | 支持 |
| 通过挂载点进行端到端多机 GPU 训练 | — | — | — | — | — | 未验证 |

原生 C++ 可存取符号链接的目标，Linux 通过 FUSE 访问时负责解析目标。HDFS 的截断操作只能缩短文件或保持原长度。原生和 HDFS 接口报告的逻辑输入分片都不含副本主机信息。两套 C 接口共享同一客户端，C 应用关闭 HDFS 写入流后即可通过原生接口进行定位写入。

### 兼容性检查

请分别核对[原生 C++](../../plugin/neofs/include/neofs/sdk/client.h)、[原生 C](../../plugin/neofs/include/neofs/c/sdk.h)、[HDFS C++](../../plugin/neofs/include/neofs/hdfs/filesystem.h) 和 [HDFS C](../../plugin/neofs/include/neofs/c/hdfs.h) 接口。[Java 绑定](../../plugin/neofs/bindings/java/README.md) 通过 JNI 实现 Hadoop 的 `FileSystem` 和 `LeaseRecoverable`。部署时请搭配使用同一次构建生成的 JAR 和原生库。

[Java 生态测试](../../plugin/neofs/tests/ecosystem/README.md#coverage) 在本地运行的引擎上覆盖特定版本的 Parquet、ORC、Spark、Flink、Iceberg 和 Paimon。[挂载测试](../../plugin/neofs/tests/fuse/training.py) 覆盖数据集和检查点访问。上线前请使用实际客户端版本，在目标主机上复测应用的发布、重新打开和恢复流程。

[返回目录](#contents) · [English](plugin-neofs.md#ch02)

<a id="ch03"></a>

## 03. 产品限制

### 规模与容量

**硬性上限。** [SDK 常量](../../plugin/neofs/include/neofs/sdk/types.h)、[客户端接口约定](../../plugin/neofs/include/neofs/sdk/client.h)和[请求校验](../../plugin/neofs/src/sdk/rpc/inode_client.cc)分别限定文件大小、单次调用和单次 RPC 的规模。名称和路径按 URI 解码后的字节数计算。

| 范围 | 上限 | 对应用的影响 |
| --- | --- | --- |
| [路径](../../plugin/neofs/src/sdk/path/paths.h)和[名称](../../plugin/neofs/src/protocol.cc) | 原生路径最长 4,096 字节，含斜杠，不含终止符。单个名称为 1–255 字节。符号链接目标为 1–4,095 字节。 | 单个名称不能包含斜杠和 NUL，也不能是 `.` 或 `..`。相对路径按工作目录展开后仍须符合限制。Linux 的限制可能更严格。 |
| [文件长度](../../plugin/neofs/src/index/files.cc) | 含空洞在内最多 `INT64_MAX` 字节（8 EiB 减 1 字节） | [写入超过此长度](../../plugin/neofs/tests/filesystem.cc)会返回 `INVALID_ARGUMENT`。稀疏扩展不预留物理空间。 |
| 整文件操作 | `CreateFile`、`ReadFile` 和 `WriteFile` 每个文件最多 4 KiB | 输入或待读文件超限时返回 `REQUEST_TOO_LARGE`。更大的文件请使用流、区间读写或批量导入。 |
| 单次原生区间读写 | `PRead`、`PWrite` 或 `Append` 每次最多 256 KiB。针对连续文件区间的向量读写每次最多使用 1,024 个[缓冲区片段](../../plugin/neofs/src/sdk/io/vectored.cc)，合计最多 256 KiB。 | 更大的请求需要拆分。流可通过多次请求传输更多数据。 |
| 多区间读取 | `ReadRanges` 接受 1–4,096 个非空且不重叠的区间，合计最多 16 MiB。`MultiPRead` 接受最多 4,096 个带文件名的区间，每个最多 256 KiB，合计最多 16 MiB。 | [定长读取](../../plugin/neofs/src/sdk/io/exact_ranges.h)可跨多个请求。读不满时返回 `READ_PAST_END`。按名称读取遇到文件末尾时可以成功返回较少字节。 |
| 目录分页和批量读取 | 每页 1–512 项。每次 `StatMany` 或每个整文件读取窗口最多 4,096 个名称。单次查询或读取 RPC 最多 256 项，读取载荷最多 1 MiB。 | 使用返回的游标继续读取。分页大小不限制目录项总数。 |
| POSIX 元数据 | 每次 `StatNode` RPC 最多查询 64 个名称，每次后台关闭 RPC 最多释放 64 个读令牌。 | 批内各项分别返回结果。参见 [SDK 聚合](#ch08)和[挂载行为](#ch10)。 |
| 批量修改 | `CreateFiles`、`WriteFiles` 或 `UnlinkMany` 每次最多 64 项。`RenameMany` 每次最多 65,536 对名称。 | 逐项检查结果。每一对源名称和目标名称单独原子提交。 |
| [批量导入](../../plugin/neofs/src/sdk/io/batch.h) | 每次调用可在同一父目录下导入 1–4,096 个名称各异的文件。每次合并 RPC 最多 256 个文件，数据载荷最多 4 MiB。 | 更大的文件分段上传。即使调用成功，也要逐个检查文件状态。 |
| [inode 分配](../../plugin/neofs/src/index/placement.h)和[链接](../../plugin/neofs/src/index/link.cc) | 每个分片使用 47 位序列号。每个文件最多有 `UINT32_MAX` 个名称。 | [只读句柄](../../plugin/neofs/src/index/handles.cc)每批预留最多 65,536 个序列号，恢复时跳过本批未用的号码。写者也使用同一序列号空间。创建条带化目录可能跳过部分序列号。序列号耗尽返回 `NO_SPACE`。链接数超限返回 `METADATA_LIMIT_EXCEEDED`。 |
| [Data Blob 写入授权](../../plugin/neofs/src/storage/data_blob_manager.h) | 每个分片同时处于写入状态的 Data Blob 最多 4,096 个 | 达到上限时，[分配请求](../../plugin/neofs/src/storage/data_blob_manager.cc)返回 `BUSY`。一个 Blob 可以承载多个文件。 |
| [拓扑](../../src/protocol/topology/types.h) | 每个 [Coordinator 成员组](../../src/coordinator/topology/directory.cc)最多有 65,535 个活跃成员，包括 SDK 对等节点和 NM | 为客户端预留成员名额。[首选 NM 数量](../../plugin/neofs/src/server/node_options.h)不能超过格式化时指定的分片数。 |

**可配置参数和默认值。** 每个业务命名空间最多承载一个 NeoFS 文件系统。导入数据前先选定格式化参数。启动时指定的布局参数与卷上记录冲突会返回 `CONFLICT`。请核对部署版本的[卷格式](../../plugin/neofs/src/format/superblock.cc)、[服务端参数](../../plugin/neofs/src/server/registration.h)、[默认值](../../plugin/neofs/src/storage/segment.h)和[资源规划逻辑](../../plugin/neofs/src/resources.cc)。

| 参数 | 设置时机 | 取值范围 | 默认值 |
| --- | --- | --- | --- |
| `--shards` | 格式化时 | 1–65,535 个逻辑元数据分片 | 1。SDK 设为 0 时自动发现卷上记录的分片数。 |
| 目录宽度 | 创建时 | 1 到格式化时指定的分片数 | 客户端拓扑快照中的不同 NM 数量。根目录覆盖全部分片。 |
| `--segment-bytes` | 格式化时 | 单个 Blob 为 32 KiB 至 [128 GiB](../../include/kytestore/c/blob.h)，包含记录封装开销 | 4 GiB |
| `--segments` | 格式化时 | 累积 1–64 代检查点后重新打包，实际阈值至少为 2。该参数还限制空闲 Data Blob 读取器数量。 | 8 |
| `--rpc-merge-filesize-upper-limit` | 格式化时 | 可合并导入的单文件大小阈值为 4 KiB 至 1 MiB | 256 KiB |
| `--capacity-bytes` | 格式化时 | 用户逻辑字节数的软上限 | 0 表示不限。超出软上限仍可写入。 |
| `--inlined-filesize-upper-limit` | NM 启动时 | 0–1,024 字节 | 1,024 字节 |
| 有效 CPU 和内存预算 | 每个 NM 或 SDK | 至少一个逻辑 CPU。每个 NM 至少 512 MiB，每个原生 SDK 至少 64 MiB。 | 两项均须指定 |
| [异步读写队列深度](../../plugin/neofs/include/neofs/sdk/options.h) | SDK 打开时 | 读写各为 1–4,096，包含执行中和排队中的任务 | 根据资源预算自动确定 |

**已验证范围。** [稀疏文件测试](../../plugin/neofs/tests/sdk/filesystem_contract.cc)将文件扩展至 1 TiB，打洞并重启后检查长度，验证读取结果为零。[五台主机上的写入测试](#ch16)使用一个 NM、四个分片和三副本。这些结果无法确定生产环境的存储容量、文件总数、单目录项数或并发客户端数上限。请结合实际文件大小、目录布局、增删频率和恢复时间要求验证这些规模指标。一代[检查点](../../plugin/neofs/src/storage/tree/store.cc)可跨多个 Blob。请分别为副本、元数据、分配粒度取整和延迟回收预留空间，并查看[空间报告](#ch13)。逻辑用量包含空洞，每个存在链接的文件只计一次。子树汇总会逐个计算硬链接。

Data Blob 写入授权的上限按分片计算，不能据此推算客户端能同时打开多少个文件。请单独测试大量文件同时打开的场景。使用 FUSE 时，检查应用的文件描述符上限、有效租约数量以及续租所需的资源。

### 文件系统语义

- NM 数量改变后，已有目录的宽度保持不变。目录项按条带和哈希顺序返回。需要字典序的应用应自行排序。
- 同一文件系统内的一次[重命名](../../plugin/neofs/tests/directory_transaction.cc)可原子提交一对源名称和目标名称，跨分片时也成立。原生 `Rename` 默认不替换已有目标。替换目录时，目标目录必须为空。名称被替换后，已打开的读取句柄和其他硬链接仍指向原 inode。
- 递归删除会先冻结当前目录，再处理其子项。操作中断后，部分目录树可能持续冻结，不会自动解冻。恢复删除前，请确认根项仍指向原 inode。文件系统根目录不能删除。对冻结目录的并发操作可能返回 `BUSY`。
- 读取空洞返回零。一次成功的 [`MultiPWrite`](../../plugin/neofs/tests/integration/sdk_cluster.cc) 在同一打开文件内原子写入 1–64 个非空区间，合计最多 256 KiB。重叠部分以后面的区间为准。该保证不跨文件。

当前[卷格式](../../plugin/neofs/src/format/superblock.h)使用第 9 版超级块和第 22 版段格式。版本不匹配或出现未知特性位时返回 `UNSUPPORTED`。已有卷保留原特性位。使用符号链接、属性、特殊节点或锁之前，请通过 `GetFilesystemInfo` 检查 `symbolic_links` 和 `inode_attributes`。

### 一致性与发布

有效句柄固定指向一个 inode。`OpenRead` 返回打开时的属性，后续读取仍可能看到变更。读取与写入或截断并发时，可能读取失败、读到旧数据或混合版本。路径遍历、分页列目录和跨元数据属主的批量操作不共享快照。

[SDK 缓存](../../plugin/neofs/src/sdk/io/extent_cache.h)通常每秒轮询一次活跃分片。缓存的内联数据和映射在三秒内未得到确认就会失效。刷新前，已打开的读句柄仍可能读到旧版本。关闭 `cache_extents` 后，SDK 每次定位读取都要查询分片属主。内核缓存和流缓冲区仍可能保留数据。

通过自动续租的独占句柄执行对齐写入时，调用可能在元数据发布前返回。请逐个检查异步结果，再检查 `FSync` 和 `CloseFile` 的结果。临时文件关闭后通过重命名发布。对于多文件版本，最后发布清单，读取方只读一次清单来确定版本。同步目录不会刷新仍在打开的子文件。

### POSIX 与 FUSE

重新打开时，挂载端会按名称校验缓存的普通文件。远端替换还可能改变**文件类型**。例如，普通文件被替换成目录后，Linux 可能在向挂载进程发送 `OPEN` 前就返回 `ENOTDIR`。可以等元数据 TTL 到期后重试。如果目录树中的文件类型经常变化，使用 `--metadata-ttl-ms=0`。截断前会先核对文件身份。若原来的名字变成符号链接，Linux 需要重新解析目标。要拒绝最后一段路径为符号链接的情况，使用 `O_NOFOLLOW`。

另一挂载点替换或删除最后一个名称后，已打开描述符上的 `fstat` 可能暂时返回缓存的**链接数**。租约有效期间，描述符和映射仍指向原 inode。链接数为 1 不能证明原名称仍指向该 inode。需要立即查看链接数变化时，使用 `--metadata-ttl-ms=0`。[检查点测试](../../plugin/neofs/tests/fuse/checkpoint.py)立即核对描述符身份、长度和数据，并验证链接数会在缓存到期后归零。

| 范围 | 限制与处理方法 |
| --- | --- |
| [路径属性](#ch10) | 私有可写挂载点的 `stat` 最多可能比远端变更落后 `--metadata-ttl-ms` 指定的时长，默认 10,000 ms。依赖轮询时设为 `--metadata-ttl-ms=0`。重命名导致缓存绑定不明确时，`OPEN` 可能返回 `ESTALE`，此时应重新解析路径。若要检查实际将读取的文件，请先打开再调用 `fstat`。 |
| [写入方](../../plugin/neofs/src/adapters/posix/writers.h) | 两个挂载点都可能成功以写模式打开同一文件。定位写入或截断争用数据租约时可能返回 `EBUSY`。通过可写描述符追加或成功获取建议锁后，该挂载点采用共享写入模式，直至最后一个相关引用释放。 |
| [内存映射](../../plugin/neofs/tests/fuse/mapped_write.py) | 共享映射写入后检查 `msync(MS_SYNC)`、`fsync` 和关闭结果。发布后，其他挂载点应重新打开并映射文件。并发截断可能引发 `SIGBUS`。仅在发布方保证数据不变时使用 `--immutable-dataset=true`。 |
| [属性](../../plugin/neofs/src/format/attributes.h) | 扩展属性仅支持 `user.*`，名称最长 255 字节。单个 inode 的全部属性编码后合计不能超过 4 KiB。时间戳精确到毫秒。读取不更新 atime。 |
| [锁](../../plugin/neofs/bindings/fuse/locks.cc) | BSD 整文件锁与 POSIX 进程锁相互独立。每个 inode 最多有 [128 条锁记录](../../plugin/neofs/src/format/advisory_lock.h)，每个挂载点最多有 1,024 个等待请求。超限返回 `ENOLCK`。应用应按固定顺序获取锁以避免死锁。 |
| [Linux 操作](../../plugin/neofs/bindings/fuse/directory.cc) | 重命名时请求交换名称或创建白化项（whiteout）会返回 `EOPNOTSUPP`。打洞和清零作用于逻辑区间。不支持预留物理空间、折叠区间或插入区间。FIFO 和 Unix 套接字只在本地通信。 |

[五节点测试](#ch16)在挂载点上执行了 238 个 Linux `pjdfstest` 脚本。8,770 项检查通过，28 项失败均由测试套件标记为 `TODO`，其中 `chown/00.t` 有 27 项，`unlink/08.t` 有 1 项。其余检查没有失败。结果仅覆盖受测的 Linux 配置，不能据此宣称完全符合 POSIX 标准。

### HDFS API

NeoFS 通过 `neofs://` 提供 Hadoop 风格的 API。依赖 HDFS 网络协议、`DistributedFileSystem` 或 `HdfsDataInputStream` 的应用需要适配。块位置描述 128 MiB 的逻辑分片，不含主机或机架信息。[Java 客户端](../../plugin/neofs/bindings/java/src/main/java/io/kytestore/neofs/NeoFileSystem.java)接受正数块大小提示，不支持自定义副本数、权限、属主、校验和或设置 atime。

[`Create`](../../plugin/neofs/tests/hdfs/filesystem.cc) 默认创建新 inode 覆盖已有名称。传入 `false` 可拒绝覆盖。创建和追加持有独占写租约。通过截断扩展文件会返回 `INVALID_ARGUMENT`。使用缓冲输出时，检查 [`HFlush` 或 `HSync`](../../plugin/neofs/src/adapters/hdfs/output_stream.cc) 及关闭结果。Java [向量读取](../../plugin/neofs/bindings/java/src/main/java/io/kytestore/neofs/VectorReads.java)每个 JNI 批次最多合并 256 个区间和 4 MiB 数据。关闭输入流前，等待所有异步结果返回。

### 可用性与故障

[分片接管](../../plugin/neofs/src/server/shard_manager.cc)需要有资格接管的 NM、有效的新所有权租约以及成功的数据恢复。NM 的分片所有权租约默认为 15 秒。[文件租约](../../plugin/neofs/include/neofs/sdk/file.h)为 60 秒，默认自动续租。两者均不能作为服务中断时间的上限。分片 0 不可用还可能影响跨分片事务和全局空间报告。其他健康分片仍可处理[独立操作](../../plugin/neofs/tests/chaos/isolation_client.cc)。

普通[只读句柄](../../plugin/neofs/src/lease/readers.h)保存在 inode 所属分片的内存中。同一 NM 原地恢复、进程重启、分片接管或回切到首选属主，都可能使句柄在租约到期前失效。写租约和 FUSE 可写描述符的保留记录会持久化。属主为读者[授予建议锁](../../plugin/neofs/src/index/advisory_locks.cc)时，会把读句柄的保留记录与锁一起持久化。仅查询锁或加锁失败时，记录仍只保存在内存中。同时打开的文件越多，读句柄占用的内存越大。使用后应及时关闭句柄。客户端崩溃后，分片属主会分批清理过期记录。

- 收到 `UNAVAILABLE` 时，可在限定时间内退避并从原偏移重试无副作用的读取。收到 `BUSY` 时，降低并发度或解决写入方之间的冲突。读取失败不能视为文件结束。
- 收到 `CLOSED` 或 FUSE `ESTALE` 时，停止使用旧句柄。[重新打开并核对身份](#ch12)后再继续读取。已缓存的数据和 `mmap` 页面仍可能可见。
- 收到 `OUTCOME_UNKNOWN` 时，暂停依赖前一步结果的写入。重试前核对 inode、长度和预期内容。[FUSE](../../plugin/neofs/src/adapters/posix/file.cc) 可能将这类故障报告为 `EIO`。Java 可通过 `NeoIOException.isOutcomeUnknown()` 判断。
- 恢复独占租约可能使仍在工作的写入方失去写入资格。保存观测到的租约 ID 以便执行条件恢复。丢失租约后，应重新打开文件并重新获取所需的锁。

### 安全与隔离

仅在可信客户端网络使用 NeoFS。[挂载点](../../plugin/neofs/bindings/fuse/mount.cc)默认只允许挂载用户访问，启用 `default_permissions`、`nosuid` 和 `nodev`。通过 `--allow-other=true` 共享挂载点时，卷必须支持 inode 属性，各主机的用户和组数字 ID 需保持一致。原生客户端可绕过 Linux 权限位检查。NeoFS 不提供分布式 POSIX ACL 强制访问控制。绝对路径符号链接可能指向挂载点之外。指标端点和[无需身份认证的元数据检查接口](../../plugin/neofs/README.md#filesystem-initialization)仅向私有管理网络开放。

### 性能限制与缓解措施

| 现象 | 可能原因 | 建议优先验证的措施 |
| --- | --- | --- |
| 同一挂载点增加写入方后延迟上升 | 同一 inode 上的写入串行执行，通过硬链接写入也一样 | 每个工作进程写入独立文件，最后发布清单。 |
| 小块随机写入缓慢 | 部分块写入可能要读取原数据并等待发布 | 尽量将相邻修改合并为对齐的 4 KiB 块。保留必要的同步操作。 |
| 单个目录的请求集中在一个 NM | 创建目录时的宽度仍限制其分布 | 新建更宽的目录并向其中导入新文件。复用列目录返回的属性以减少查询。 |
| 每个样本都要查属性再只读打开 | 分开调用会增加一次往返，遇到重命名时还可能解析到不同的 inode | 用 C++ [`OpenRead`](#ch08) 合并操作，并确认[属主支持](#ch17)。用相同的文件大小和缓存配置比较[训练 IO](#ch16)。 |
| 突发请求返回 `BUSY` | [准入限制](../../plugin/neofs/src/resources.cc)分别约束任务数和字节数 | 同时限制未完成任务数和数据量。增大深度前先检查队列拒绝计数。 |
| 删除后空间占用仍然很高 | 打开的句柄、废弃记录和待处理的 GC 延迟了空间回收 | 关闭闲置句柄，连续观察多次最新的[空间与 GC 报告](#ch13)。 |

[返回目录](#contents) · [English](plugin-neofs.md#ch03)

<a id="ch04"></a>

## 04. 系统架构

### 服务与所有权

[总览图](#ch01)以两个客户端和两个 NM 为例。任一客户端都可以访问任一就绪分片。每个进程使用自己的 Blob SDK。所有入口最终调用原生 NeoFS 客户端。Linux 挂载进程内嵌该客户端，应用需要经过本机内核。HDFS 适配层无需经过 FUSE。

| 组件 | 持久化职责 | 请求路径 |
| --- | --- | --- |
| Coordinator（CO） | 通过共享 MetaStore 管理集群目录与插件成员 | SDK 与 NM 根据拓扑快照寻找分片所有者。 |
| KyteStore MetaServer（MS） | Blob 目录、位置和授权 | 保护分片所有权并确认已发布长度等 Blob 元数据。 |
| NeoFS MetaServer（NM） | 在 Meta Blob 中保存目录项、Inode、Extent 映射、租约和事务决议 | 每个分片只有一个活跃所有者，一个 NM 可以负责多个分片。 |
| ChunkServer（CS） | 将 Blob 副本存入磁盘 | RTC 工作线程处理盘内分区。客户端与 NM 都直接访问 CS。 |

[NeoFS 的存放策略](../../plugin/neofs/src/storage/blob.cc)对 Meta Blob 和 Data Blob 都使用**三副本**。底层 Blob 服务支持[纠删码](../design/sdk.md#redundancy-at-blob-creation)，当前 NeoFS 格式化时不能选择 EC。

### 从路径到 Extent

Cluster ID 标识物理集群。Namespace ID 选择该集群中的命名空间。一个 NeoFS [超级块](../../plugin/neofs/src/format/superblock.cc)在其中记录文件系统身份和固定布局。Inode 编号只在该文件系统内有意义。采集故障记录时请同时保留集群、Namespace 和文件系统 ID。

![分属两个分片的目录项指向同一 Inode，多个 Extent 指向两个 Data Blob。](images/neofs/placement_CN.svg)

1. 逐级用父目录的[固定分片布局](../../plugin/neofs/src/index/placement.h)和当前名称的哈希排序值定位目录项。根目录覆盖全部逻辑分片。目录项可指向其他分片的 Inode。
2. 通过稳定的 Inode 找到归属分片。硬链接增加一个名字。移动目录改变父子关系，后代的身份不变。文件跨分片移动只修改元数据，无需复制外部文件内容。
3. 小文件内容可以内联到 Inode，默认上限为 1 KiB。其他情况下，[Extent 索引](../../plugin/neofs/src/index/extent_index.cc)把文件区间映射到 Data Blob ID 和偏移。满足连续条件的映射可以合并。一个文件可以横跨多个 Blob，一个 Blob 也能容纳不同文件的记录。读取稀疏空洞会返回零。

### 分片如何保存元数据

每个活跃分片维护一棵 [KyteTree](../../src/core/kytetree/README.md)。[存储适配层](../../plugin/neofs/src/storage/tree/index.cc)定位 Meta Blob 中的基础页和增量。查询时合并相关变更，常用的解码页保留在内存中。NM 的页缓存和各客户端的 Extent 缓存分别使用独立预算。

![分片 FIFO 准备新根，WAL 写入确认后根才可见。检查点保留后续提交。](images/neofs/kytetree_CN.svg)

#### 提交与重启

[分片队列](../../plugin/neofs/src/server/group.h)从已排队的请求中选取相容的连续前缀。不同流的延迟发布可以共用一个提交组，同一流每组最多发布一次，以便用最后一次回执处理重试。成功的变更按序生效，拒绝的变更不写入。

[WAL 写入协程](../../plugin/neofs/src/server/wal.cc)运行在共享的 Blob SDK 协程运行时上。WAL 写入期间，所有者可以基于待提交的根预处理下一组变更。读取、租约变更、维护或事务会结束这种重叠执行。普通读取只能看到已提交的根。写入失败会丢弃依赖它的预处理结果。存储结果未知时，必须先核实已发布的头记录。

所有分片共享的 [WAL 准入预算](../../plugin/neofs/src/server/wal_budget.h)上限为 NM 有效内存的 1/64，按预估工作量计费。例如 4 GiB 对应 64 MiB。调用方可能在进入分片队列前挂起。观察 `wal-queue-bytes`、`wal-group-blocks`、`nm_wal_queue_peak_bytes` 和 `nm_wal_queue_waits`。此预算不代表整个进程的内存上限。

出现压力时，检查点流程先写页段并同步替代头记录，再[凭分片租约发布](../../plugin/neofs/src/storage/tree/store.cc)。恢复时加载检查点并重放其后已提交的 WAL。旧页可能跨多个检查点仍被引用。切勿按创建时间手工删除数据段。

打开已有文件时，[inode 属主](../../plugin/neofs/src/index/handles.cc)在内存中管理普通只读句柄的打开、续租和关闭。属主每批最多预留 65,536 个读句柄序列号，在确认本批首次授权前将序列号上界写入 WAL，防止恢复后重复发放令牌。创建文件、授予锁或删除最后一个链接仍可能需要提交日志。

对于同时返回属性的只读打开，[分片队列](../../plugin/neofs/src/server/group.h)把连续的这类请求单独成组，与修改操作隔开。属主从同一 inode 取得属性和可选的[起始数据布局](../../plugin/neofs/src/format/open_layout.h)，提交后返回文件版本。独立的分片短期授权决定 SDK 能否复用数据布局，文件版本决定 Linux 能否复用缓存页。

SDK 可以在发往名称分片前合并[待发的属性查询](../../plugin/neofs/src/sdk/rpc/stat_window.h)。在可变数据挂载点，命中名称缓存可以省去查询，但每次只读 `OPEN` 仍要向 NM 申请新的读令牌并获取文件版本。本地最后一次读取完成后，挂载程序可以在后台[释放令牌](../../plugin/neofs/src/sdk/lease/reader_releases.h)。

### 从系统调用到存储

![冷查找返回映射和读 Token。SDK 直接向 CS 读取外部数据。](images/neofs/read_CN.svg)

* **读取。** Linux 可从页缓存直接满足挂载读取或映射访问。未命中时，挂载进程调用 SDK。若 [SDK 缓存](../../plugin/neofs/src/sdk/io/extent_cache.cc)命中且有效，可直接返回内联数据，或提供地址供 SDK 读取 Data Blob。否则 SDK 会查询 NM。首次缺页和预读可能取回超出请求范围的数据。
* **写入。** 覆盖写会追加新数据并修改映射。[SDK](../../plugin/neofs/src/sdk/io/data_writer.cc)可对符合条件的独占写延迟发布元数据。Data Blob 的追加回执与文件发布屏障含义不同，具体交接步骤见[一致性](#ch12)。
* **事务。** 需要跨分片协调的操作通过[事务管理器](../../plugin/neofs/src/transaction/manager.cc)和各分片已有的 WAL 完成。移动操作修改名字与父子关系，数据内容留在原处。

[返回目录](#contents) · [English](plugin-neofs.md#ch04)

<a id="ch05"></a>

## 05. 安装与部署

### 配置集群

如果已有健康的 KyteStore 集群，核对版本和副本放置条件后直接注册命名空间。新建集群时，在独立的 Bash 终端或服务单元中分别运行前台命令。示例使用 TCP、集群 `7401` 和命名空间 `10`。请将地址换成实际内网 IPv4 地址。

### 规划部署规模

![五节点测试拓扑。客户端与 NM 交换元数据，与三台 CS 直传数据。元数据主机是单点。](images/neofs/topology_CN.svg)

图中是[第 16 章](#ch16)实测环境。下文演示命令使用更小的磁盘镜像和资源预算。

| 部署方式 | 进程分布 | 故障影响 |
| --- | --- | --- |
| 最小功能测试 | PostgreSQL、Coordinator（CO）、MetaServer（MS）、NeoFS MetaServer（NM）和客户端可共用一台主机。准备三个满足放置条件的 ChunkServer（CS）节点，每盘一个 CS。 | 一个 NM 服务分片 0。单盘无法满足三副本要求。 |
| 五台主机 | `10.0.0.10` 运行 PostgreSQL、CO、MS 和 NM。`.21`、`.22`、`.23` 各运行一个 CS。`.14` 运行业务程序。 | 将客户端与存储节点分开。元数据主机仍是单点。不同资源预算与磁盘的实测配置见[性能测试](#ch16)。 |
| 高可用 | 部署高可用 [MetaStore](../design/metastore.md)。多台 CO 和 MS 共用目录数据库和集群 ID。在 `.11` 至 `.13` 上用[三个 NM](#ch07) 服务六个分片。为各服务和客户端配置多个 CO 种子地址。 | 分散到不同主机和供电域。预留满足副本放置条件的备用存储节点，为 NM 接管预留 CPU、内存和带宽。上线前验证[故障切换](#ch12)。 |

每个逻辑容量为 64 MiB 的 Chunk 按三副本计算，另计分配开销、存储元数据、未发布版本、副本修复和延迟回收。单独检查磁盘实际占用。例如每节点 16 块 8 TiB 磁盘，原始容量为每节点 128 TiB。三个这样的节点在扣除上述开销前的逻辑容量上限为 128 TiB。

| 本指南使用的 TCP 端口 | 访问方 |
| --- | --- |
| PostgreSQL `5432`、CO `9000`、MS `9800` | CO 和 MS 访问 PostgreSQL。存储进程、NM 和客户端需能访问 CO 及服务发现返回的地址。 |
| CS `19000`、本机管理端口 `19001` | MS、其他 CS、NM 和 SDK 需要访问数据端口。在本机通过回环地址运行 `chunk_tools`。 |
| NM Peer `19100`、SDK Peer 动态端口 | 仅在可信网络内允许 Peer 双向通信。默认 `--ip=127.0.0.1 --port=0` 仅限本机，端口由系统选择。配置网络访问规则时可指定对等端地址和端口。 |
| 可选 NM HTTP `9109`、AdminServer `9900` | 限制在[管理网络](#ch14)内。NM 监听端口不提供身份验证。 |

### 编译与安装

在 Ubuntu 24.04 x86-64 上，从新检出的仓库根目录安装 Git、Ninja、CMake 3.20 以上版本、C11/C++20 工具链、Boost 头文件、Python 和[固定版本的依赖](../design/build.md#prepare-a-linux-build)。依赖目录应为空。用普通用户编译。测试会启动独立的 PostgreSQL 实例。

```sh
sudo bash scripts/ci/install-ubuntu-deps.sh --with-tests
sudo apt-get install -y fuse3 libfuse3-dev
deps="$HOME/.local/kytestore-deps"
CMAKE_BUILD_PARALLEL_LEVEL=8 bash scripts/ci/build-ut-deps.sh "$deps"
export PHOTON_ROOT="$deps/photon" SPDK_ROOT="$deps/spdk" KYTE_FDB_ROOT="$deps/fdb/usr"
export LIBAIO_LIBRARY="/usr/lib/$(gcc -print-multiarch)/libaio.so"
export PKG_CONFIG_PATH="$SPDK_ROOT/dpdk/build/lib/pkgconfig:$PKG_CONFIG_PATH"
export KYTE_LICENSE_DIR="$deps/licenses" KYTE_BUILD_DIR="$PWD/build-release"
export CMAKE_GENERATOR=Ninja CMAKE_PREFIX_PATH="$deps/prefix:$CMAKE_PREFIX_PATH"
./build.sh --release
./build_plugins.sh --plugin neofs --release --with-fuse
export PATH="$PWD/output/release/server/bin:$PWD/output/release/server/tools:$PWD/output/neofs/bin:$PATH"
kytestore_coordinator --version
kytestore_metaserver --version
kytestore_chunkserver --version
grep KYTESTORE_VERSION_STRING output/release/sdk/include/kytestore/version.h
neofs_metaserver --help
```

[插件构建脚本](../../plugin/neofs/build.sh)会初始化指定版本的 Folly，测试通过后才安装。仅使用原生接口时可省去 FUSE 软件包和 `--with-fuse`。只有 `neofs_mount` 需要 libfuse3 ≥ 3.10。使用 JDK 17 以上版本并添加 `--with-java` 可构建 [Hadoop 接口](../../plugin/neofs/bindings/java/README.md)。`--with-sdsl-test` 仅增加实验性索引测试。

```text
output/
├── release/
│   ├── server/       bin/, libs/, tools/, manifest.json
│   └── sdk/          include/, libs/, share/, manifest.json
└── neofs/
    ├── bin/          neofs_metaserver, neofs_fsck, neofs_doctor, neofs_fio, neofs_training
    │                 neofs_mount when built with --with-fuse
    ├── include/      public SDK headers
    └── lib/          NeoFS libraries and CMake package
```

各主机部署同一提交构建的产物。将解压后的服务包复制到存储主机，NeoFS 和 SDK 目录复制到 NM 和应用主机。保留相对目录结构，复制打包生成的符号链接时取其实际内容。在各服务终端设置 `PATH`。核对服务端和 SDK 清单、C++ 运行库及服务版本。当前 CMake 分别声明 KyteStore 2.2.0 和 NeoFS 0.1.0。另行记录提交号。[存储格式版本](../../plugin/neofs/src/format/superblock.h)为超级块 9、段 22。混用版本前先查阅[升级说明](#ch17)。

### 启动存储服务

五台主机示例在 `.10` 的 PostgreSQL 中新建数据库和角色。初始化账号需有创建表的权限。通过服务的密钥管理系统提供 `KYTE_PG_PASSWORD`。远端 CO 或 MS 应将回环地址换成同一可达的数据库主库地址，确保只有一个主库可写。参见[数据库配置](../design/metastore.md)。

```sh
sudo apt-get install -y postgresql postgresql-client
sudo systemctl start postgresql
sudo -u postgres createuser --pwprompt kytestore
sudo -u postgres createdb --owner=kytestore kytestore
```

在 **CO 和 MS** 上都设置以下变量。若服务环境尚未提供密码，终端会提示输入。保持物理集群 ID 不变。首次部署时分别初始化一次数据库表结构。

```sh
export KYTE_METASTORE_BACKEND=postgres KYTE_PG_HOST=127.0.0.1
export KYTE_PG_DATABASE=kytestore KYTE_PG_USER=kytestore
if [ -z "${KYTE_PG_PASSWORD:-}" ]; then
  read -rs -p "PostgreSQL password for kytestore " KYTE_PG_PASSWORD
  printf '\n'
  export KYTE_PG_PASSWORD
fi
export KYTE_COORDINATOR_CLUSTER_ID=7401 KYTE_COORDINATOR_ENDPOINTS=10.0.0.10:9000
```

启动 CO，等待日志出现 `Coordinator membership ready`。

```sh
kytestore_coordinator schema apply
kytestore_coordinator serve --listen=10.0.0.10 --port=9000
```

启动 MS，确认日志中出现 `MetaServer bound cluster_id=7401`。

```sh
kytestore_metaserver schema apply --coordinator-endpoints="$KYTE_COORDINATOR_ENDPOINTS"
kytestore_metaserver serve --listen=10.0.0.10 --port=9800 --coordinator-endpoints="$KYTE_COORDINATOR_ENDPOINTS"
```

在 `.21`、`.22`、`.23` 上将 `CS_IP` 分别设为本机地址。将支持直接 IO 的全新持久化磁盘挂载到 `/srv/kyte`，授予服务账号写权限。每台主机共用一个[节点配置目录](../design/build.md#chunkserver-storage-target)。每增加一块盘需单独指定数据和元数据目录及端口对。

```sh
export KYTE_COORDINATOR_ENDPOINTS=10.0.0.10:9000 CS_IP=10.0.0.21
export KYTE_DISK_DATA_DIR=/srv/kyte/data KYTE_DISK_META_DIR=/srv/kyte/meta KYTE_NODE_CONFIG_DIR=/srv/kyte/node
mountpoint -q /srv/kyte || exit 1
mkdir -p "$KYTE_DISK_DATA_DIR" "$KYTE_DISK_META_DIR" "$KYTE_NODE_CONFIG_DIR" || exit 1
test ! -e "$KYTE_DISK_DATA_DIR/device.img" || exit 1
fallocate -l 32G "$KYTE_DISK_DATA_DIR/device.img" || exit 1
kytestore_chunkserver 19000 --coordinator-endpoints="$KYTE_COORDINATOR_ENDPOINTS" \
  --listen-address="$CS_IP" --advertise-address="$CS_IP" --admin-port=19001 --format-spdk
```

**`--format-spdk` 仅用于新镜像。** 示例为每块磁盘分配 32 GiB。等待 `registered node=`，在本机运行 `chunk_tools status --admin 127.0.0.1:19001`，再通过 [Topology](cluster-admin.md#read-the-cluster-overview) 确认有三个不同的在线节点可接受新副本。

### 注册命名空间

在运维主机上选择未使用的[命名空间 ID 和名称](blob-namespaces.md)。创建前检查命名空间注册表，创建后确认 Blob 列举成功且结果为空。命名空间 ID 仅用于隔离名称目录，不能用来控制访问。将 `neofs.superblock.` 和 `neofs.shard.` 前缀保留给文件系统。不要直接修改插件管理的 Blob。测试负载使用独立命名空间。

```sh
export KYTE_COORDINATOR_ENDPOINTS=10.0.0.10:9000
blob_tool namespace-list
blob_tool namespace-create --namespace-id 10 --name neofs --description "Training and analytics"
blob_tool list --namespace-id 10
```

选择[资源预算](#ch06)，然后[执行一次格式化、启动 NM 并列举根目录](#ch07)。上线前通过[原生 SDK](#ch08) 验证写入和读回。

### 安全停机与重启

1. 停止提交新任务，等待 IO 完成，检查同步和关闭结果，卸载 FUSE 并关闭客户端。记录结果不确定的写入偏移量，供[核对](#ch12)使用。
2. 全部停机时用 `SIGTERM` 或 `Ctrl+C` 停止 NM 并等待退出。只有在整个存储集群停机且其他用户均已停止访问时，才依次停止 CS、MS 和 CO。最后停止数据库。
3. 用原有身份和目录依次重启数据库、CO、MS 和 CS。只执行服务启动命令，去掉 `--format-spdk`。重启 NM 时不使用 `mkfs`。核对文件系统 ID 未变，所有预期分片均已就绪，[健康报告](#ch15)正常，原有数据可读。

[返回目录](#contents) · [English](plugin-neofs.md#ch05)

<a id="ch06"></a>

## 06. 配置与调优

### 查看生效配置

`mkfs` 和 NM 均需提供 `--coordinator`、`--cpus` 和 `--memory-mib`。`--namespace` 默认为 1，请显式指定。每个 `--name=value` 选项只传一次。在实际服务使用的容器或运行环境中执行以下命令，可离线校验配置并查看取值来源。

```sh
neofs_metaserver mkfs --generate-config
neofs_metaserver --coordinator=10.0.0.10:9000 --namespace=10 --cpus=2 --memory-mib=1024 --check-config
neofs_metaserver --coordinator=10.0.0.10:9000 --namespace=10 --cpus=2 --memory-mib=1024 --dump-config=json
```

查看 `settings` 各行的 `requested`、`value`、`source` 和 `dependencies`。标记为 `superblock` 且值为 `at mount` 的项目需在打开文件系统时读取。离线检查布局时可加上预期的 `--shards`。挂载后检查标准错误输出中的生效配置。[配置测试](../../plugin/neofs/tests/config_contract.py)列出了可设置的选项和派生字段。

### 为每个进程和客户端分配资源

[资源规划器](../../plugin/neofs/src/resources.cc)在启动时根据可见的 CPU 和内存上限调整请求值，考虑 Linux CPU 亲和性、地址空间上限和 cgroup v2。分别为每个实例规划资源，并为线程栈、内存映射、页缓存、应用程序和数据加载进程留出余量。

| 作用范围 | 必需预算 | 约束内容 |
| --- | --- | --- |
| NM 或格式化进程 | 至少 1 个逻辑 CPU 和 512 MiB | 限制 CPU 亲和性，并降低 `RLIMIT_AS` 的软、硬上限。即使常驻内存很少，虚拟内存分配也可能失败。高负载 NM 可从每核 2 GiB 开始试配，并在恢复期间实测。 |
| 原生 SDK | `Options::resources = {cores, bytes}`，至少 1 核、64 MiB | 每次 `Client::Open` 单独管理并发和内存。应用缓冲区与其他 SDK 另计。独占进程可在线程启动前调用 `SetProcessLimits`。 |
| Java | 每个原生客户端配置 `fs.neofs.cpu.cores` 和 `fs.neofs.memory.mib` | 另计 JVM 堆、直接缓冲区和执行器线程。[Hadoop 配置](../../plugin/neofs/bindings/java/README.md#configure-one-client)使用 MiB 指定总预算。 |

以下是连接数自动配置时，按有效资源预算计算的 [NM 默认值](../../plugin/neofs/src/server/sizing.h)。内嵌 Blob SDK 通常使用四分之一的预算。各挂载分片共享总预算的六十四分之一用于 [WAL 准入](../../plugin/neofs/src/server/wal_budget.h)。页缓存最多预留其自身四分之一的页用于接管。

| NM 配置 | 1 核、512 MiB | 2 核、1 GiB | 4 核、1 GiB |
| --- | ---: | ---: | ---: |
| Blob IO 线程数 / 物理 RPC 并发数 / 每盘连接数 | 1 / 32 / 6 | 2 / 64 / 12 | 4 / 128 / 24 |
| Peer 处理并发数 / 读并行度 | 8 / 1 | 16 / 2 | 16 / 4 |
| 单个对端连接数 / 出站连接数 / 入站连接数 | 9 / 32 / 128 | 17 / 64 / 256 | 17 / 128 / 256 |
| 页缓存 / WAL 准入预算 | 64 / 8 MiB | 128 / 16 MiB | 128 / 16 MiB |
| 读窗口 / 每组条目数 | 32 / 128 | 64 / 256 | 64 / 256 |
| 提交载荷 / 条目数 | 2 MiB / 256 | 4 MiB / 512 | 4 MiB / 512 |

### 每次只调整一个限制

| NM 启动选项 | 默认值与取舍 |
| --- | --- |
| `--max-inflight-rpcs` | 自动计算共享的物理 CS RPC 并发上限。磁盘已饱和时提高上限可能增加排队时间。 |
| `--connections-per-peer`、`--peer-max-outbound`、`--peer-max-inbound` | 自动计算。出站上限按传输连接池生效。单个对端的上限不能超过池上限。入站连接包括空闲连接。每个池最多 4,096 个连接。 |
| `--cache-pages` | 默认使用八分之一的内存，最多四分之一，单位为 8 KiB 页。零关闭干净页缓存，脏页操作仍需内存。 |
| `--inlined-filesize-upper-limit`、`--deltas` | 默认 1,024 字节（范围 0–1,024）和 `on`。设为零会禁止新的非空内联写。关闭增量页后在检查点合并变更的叶页，仍然记录 WAL。 |
| `--gc-ms`、`--space-report-ms` | 默认分别为 1,000 和 60,000 毫秒。前者为零停止周期性数据回收。所有 NM 使用相同的上报周期（1,000–600,000 毫秒）。 |
| `--verify-on-open`、`--pack-on-open` | 均默认为 `off`。正向引用扫描和重打包检查点均增加启动 IO。维护时预留时间和存储空间。 |
| `--lease-ms`、`--takeover` | 默认 15,000 毫秒和 `on`。调整[所有权策略](#ch12)前评估续约延迟和进程暂停时间。 |

`peer-workers`、`blob-io-threads`、`read-parallelism`、`read-window`、`read-group-items`、`commit-items` 和 `commit-bytes` 是 NM 的诊断字段。将其作为 NM 参数传入会失败。`--commit-wait-us` 已移除。[文件系统布局](#ch07)由超级块保存。

客户端可用 `GetClientStats().settings`、`GetConfigJson(text)` 或 Java 的 `getConnectionSettings()` 查看配置。有效预算为 4 核、128 MiB 时，[SDK 默认配置](../../plugin/neofs/include/neofs/sdk/options.h)允许 32 个前台调用，每次 RPC 读取 128 项或查询 256 个名称，读写各容纳 256 个排队或运行中的异步请求，Extent 缓存为 16 MiB。内存不足时可能提前拒绝请求。扩大映射缓存时须为其他分配保留 56 MiB。

[缓存预算](../../plugin/neofs/src/resources.cc)同时涵盖 extent 映射和缓存的内联数据。`extent_cache_capacity_bytes = 0` 表示自动计算容量。默认情况下，SDK 在符合条件的只读打开中预取起始数据布局。设置 `auto_renew_files = false` 或 `cache_extents = false` 都会跳过此次预取。前者要求应用手动[续租文件句柄](#ch08)，后者会关闭 SDK 的 extent 缓存。

`neofs_mount` 的 [`--metadata-ttl-ms`](../../plugin/neofs/bindings/fuse/main.cc) 取值为 0–10,000 ms，私有可写挂载点默认 10,000 ms。在可变数据挂载点，设为零或使用 `--allow-other=true` 即关闭这项复用。[不可变数据集模式](#ch10)使用独立的固定策略。此参数不改变 SDK 的 extent 缓存和 Linux 页面校验策略。

挂载参数 `--profile-dispatch` 默认关闭。诊断[小文件读取](#ch16)时可以设为 `true`，正常卸载后查看[分阶段耗时](#ch14)。计时需要额外的时钟采样，请用关闭计时的相同负载验证吞吐。

若要短时[联查内核与挂载进程](#ch14)，请在专用挂载上设置 `--trace-requests=N`。默认值为 0。正数最大为 65,536，会同时开启分阶段计时并预分配固定缓冲区，在 x86-64 上最多约 7.5 MiB。日志请保存在挂载点外。

### 按负载选择起始配置

以下是试验起点。保持硬件、数据和持久化时机一致，在[独立测试文件系统](#ch16)上比较变更前后相同时间段的表现。若有效吞吐量未提高，尾延迟或恢复耗时却上升，则回退变更。

| 负载 | 首轮试验 | 观察项 |
| --- | --- | --- |
| 大量小文件 | 启用内联写、自动目录宽度和批量导入。遇到 `BUSY` 时减少每次调用的文件数。 | 每秒文件数、WAL 等待数、创建 P99、NM 读页数 |
| 顺序训练读取 | 保留 64 KiB 流预读。长扫描可试用 256 KiB。随机范围读取可试用 `streams.read_ahead_bytes = 0`。 | 有效吞吐量、额外读取的 Blob 字节、映射命中数、客户端 CPU |
| 并行检查点 | 每个工作进程使用独立文件，保留 256 KiB 流写入目标，限制 `async_write_depth`，验证最终同步结果。 | 待写字节、发布失败数、CS 压力、同步 P99 |
| 元数据密集扫描 | 在预算内对比自动页缓存和更大的 `--cache-pages`，保留接管余量。 | `page_hits`、`page_reads`、虚拟内存大小、重启耗时 |

[返回目录](#contents) · [English](plugin-neofs.md#ch06)

<a id="ch07"></a>

## 07. 文件系统管理

### 启动文件系统

使用[已注册且未使用的命名空间](#ch05)，准备三个满足放置条件的存储节点。下文的单分片和六分片示例均使用命名空间 10，**请选择其中一种**。在启动任何分片所有者前执行一次格式化。

```sh
neofs_metaserver mkfs --coordinator=10.0.0.10:9000 --namespace=10 --shards=1 --cpus=4 --memory-mib=1024
```

保存 `NeoFS superblock id=` 日志行。核对集群 ID、文件系统 ID、命名空间、格式版本和分片数。五台主机部署在 `.10` 上启动 NM。重启时复用这条服务启动命令。

```sh
neofs_metaserver --coordinator=10.0.0.10:9000 --namespace=10 --ip=10.0.0.10 --port=19100 \
  --shard=0 --cpus=4 --memory-mib=1024 --metrics-ip=10.0.0.10 --metrics-port=9109
```

等待 `NeoFS ready namespace=10 shard=0/1`，核对 `role=preferred`、`peer` 和 `fence`。恢复期间 HTTP 端口可能已响应。在客户端主机的仓库根目录编译并运行[独立 C++ 示例](../../plugin/neofs/examples/list.cc)。

```sh
plugin/neofs/examples/list.sh 10.0.0.10:9000 10.0.0.14 10 2 128 1
```

依次传入 CO 种子地址、本机 Peer IPv4、命名空间、SDK 核数、内存预算（MiB）和可选的预期分片数。空根目录返回退出码 0，列表无输出。后续每行包含 inode、类型、大小和名称。自定义安装需先设置 `NEOFS_ROOT` 和 `KYTESTORE_SDK_ROOT`。

### 读取超级块

[格式化程序](../../plugin/neofs/src/format/catalog.cc)写入三副本 Blob，同步元数据、关闭 Blob，再用 MS 的租约序号发布其 ID。[超级块](../../plugin/neofs/src/format/superblock.cc)将文件系统与此 ID、集群和命名空间绑定。超级块记录根 inode、名称散列算法、格式和段版本、功能标志以及以下设置。

| 格式化选项 | 默认值 | 含义 |
| --- | ---: | --- |
| `--shards` | 1 | 1–65,535 个逻辑分片。改变 NM 数量不会重新划分分片。 |
| `--capacity-bytes` | 0 | 仍有链接的文件长度总和的软上限，零表示不限。另查[物理空间](#ch13)。 |
| `--segment-bytes` | 4,294,967,296 | 每个 Meta Blob 或 Data Blob 含记录封装的最大字节数，范围 32 KiB–128 GiB。 |
| `--segments` | 8 | 触发重打包前的检查点代数，范围 1–64，实际至少两代。也限制空闲 Data Blob 读取器数。一代可跨多个 Blob。 |
| `--rpc-merge-filesize-upper-limit` | 262,144 | 可合并到同一导入 RPC 的文件大小上限，含边界，范围 4,096–1,048,576 字节。更大的文件仍可导入。 |

`Client::Open` 读取超级块，`GetFilesystemInfo` 返回缓存结果。保持 `Options::shard_count` 为零可自动发现分片数。显式指定的分片数和启动布局必须与超级块相符。只有 `mkfs` 接受 `--capacity-bytes`。按相同布局重复执行 `mkfs` 会保留原 ID 和数据。布局冲突或只有分片而无已发布超级块时返回 `CONFLICT`。**不要通过格式化修复或升级。** 应恢复对原始元数据的访问并检查[兼容性](#ch17)。

### 部署多个 NM

对于**全新**的六分片文件系统，运行一次以下格式化命令。各 NM 使用相同的 CO 种子地址。此高可用示例在 `.10` 和 `.15` 运行 CO。请按实际服务调整地址列表。

```sh
neofs_metaserver mkfs --coordinator=10.0.0.10:9000,10.0.0.15:9000 --namespace=10 \
  --shards=6 --cpus=4 --memory-mib=1024
```

在每台 NM 主机上运行以下命令，按表设置 `NM_IP` 和 `NM_ID`。分片 ID 对 `--nm-count` 取余等于 `--nm-id` 的分片由该进程优先服务。

```sh
export NM_IP=10.0.0.11 NM_ID=0
neofs_metaserver --coordinator=10.0.0.10:9000,10.0.0.15:9000 --namespace=10 \
  --ip="$NM_IP" --port=19100 --nm-id="$NM_ID" --nm-count=3 --cpus=4 --memory-mib=8192 \
  --metrics-ip="$NM_IP" --metrics-port=9109
```

| NM 地址 | NM ID | 首选分片 | NM 0 故障且接管完成后 |
| --- | ---: | --- | --- |
| `10.0.0.11` | 0 | 0, 3 | 离线 |
| `10.0.0.12` | 1 | 1, 4 | 0, 1, 4 |
| `10.0.0.13` | 2 | 2, 5 | 2, 3, 5 |

手动放置时，用 `--shard=0,3` 这样的列表替换**两个** NM 参数。每个分片只能指定一个首选所有者。CO 拒绝重叠声明。`--takeover=off` 使该 NM 不参与临时接管。等待每个分片打印就绪日志，检查[所有 NM 报告](#ch15)，然后更新列目录示例的种子地址并将最后一个参数改成 `6`。调整所有者前参阅[所有权变更](#ch12)。

### 选择目录条带宽度

宽度为 1 时，目录项集中在归属分片。根目录横跨所有逻辑分片。新建目录的默认宽度是 SDK 缓存的 CO 视图中不同 NM 写入进程的数量。故障期间创建的较窄目录在恢复后仍保留原宽度。`MkdirAll` 自动创建缺失的父目录时使用默认布局，指定宽度仅用于末级目录。如需重新分布目录项，先按目标宽度创建新目录，移动并核对所有条目后再移除原目录。

此 C++20 示例在六分片文件系统上请求六条条带。即使成功也要检查返回的 ID，因为原有目录会保留原宽度。C 使用 `neofs_mkdir_all(c, "/job/staging", 6)`，Java 使用 `fs.mkdirs(new Path("/job/staging"), 6)`。

```cpp
#include <neofs/sdk.h>

neofs::sdk::Status PrepareStaging(neofs::sdk::Client& client, std::vector<uint16_t>& shards) {
  auto s = client.MkdirAll("/job/staging", {.stripe_count = 6});
  if (!s.ok()) return s;
  return client.GetDirectoryShards("/job/staging", shards);
}
```

对于包含大量名称的目录，优先选择可被计划 NM 数整除的分片数，并交错分配。较宽的目录可分散名称，但完整列举和删除的代价更高。用 `ShardFor` 查询单个名称的位置。`ListFiles` 按布局顺序遍历条带，在每个条带内按名称散列顺序列举。即使某页为空，也应继续直到不透明游标为空。并发重命名可能改变后续页。[目录句柄](../../plugin/neofs/include/neofs/sdk/directory.h)可在重命名后继续指向原 inode，但不会阻止删除。

### 删除作业目录

1. 停止写入作业并记录作业目录的 inode。删除空目录使用原生 `client.Rmdir("/job-42")` 或 HDFS `fs.Delete("/job-42", false)`。非空目录返回 `BUSY`。根目录受保护。
2. 递归删除使用 `client.RemoveTree("/job-42")` 或 `fs.Delete("/job-42", true)`。遍历到每个目录时将其冻结。此时创建、移动、链接和发布上传可返回 `BUSY`。删除最后一个链接会撤销独占 HDFS 写入者的权限。读句柄有效期间可继续读取原文件。[属主恢复](#ch12)可能使读句柄失效。其他硬链接会保留文件。
3. 每次删除独立提交。中断后冻结状态可一直保留。所有者恢复后，先核对当前 inode 与记录一致，再用健康的 SDK 重新发起同一递归调用。仅重启 NM 无法继续遍历。路径指向变化时应停止操作。确认原路径已不存在后才能复用。参阅[删除与恢复协议](../../plugin/neofs/README.md#deleting-a-directory)。

[返回目录](#contents) · [English](plugin-neofs.md#ch07)

<a id="ch08"></a>

## 08. 原生 SDK

需要指定分片布局、批量导入、异步 IO 或管理租约时，可使用 [C++20 客户端](../../plugin/neofs/include/neofs/sdk/client.h)。[C11 API](../../plugin/neofs/include/neofs/c/sdk.h) 提供不透明句柄。在 CMake 的 `CMAKE_PREFIX_PATH` 中指定两个安装前缀（本例为 `output/neofs` 和 `output/release/sdk`），调用 `find_package(NeoFS CONFIG REQUIRED)`，链接 `NeoFS::neofs_sdk` 或 `NeoFS::neofs_c`。[HDFS 接口](#ch09) 也使用这两个库。

### 打开客户端并验证写入

打开一个客户端供应用的多个线程共享。为每个 SDK 单独设置 [CPU 和内存预算](../../plugin/neofs/include/neofs/sdk/options.h)。连接自己的集群时，替换 CO 地址，并将 `options.ipv4` 设为其他节点可达的本机 IPv4 地址，使用主机字节序。`shard_count` 保持为零即可自动发现分片数。生产作业开始前，用 `GetUri` 和 `GetFilesystemInfo` 核对目标文件系统。

下面的函数连接[五机集群](#ch05)的命名空间 10，在 `/train` 下新建文件，检查写入和发布结果，关闭写入句柄后调用 `OpenRead` 核对 inode 和大小，再读取文件。预期调用成功，读到 4,096 字节的 `x`。使用同名文件再次运行应返回 `ALREADY_EXISTS`。

```cpp
#include <neofs/sdk.h>

neofs::sdk::Status VerifySample() {
  using namespace neofs::sdk;
  Options options;
  options.coordinator_endpoints = "10.0.0.10:9000";
  options.ipv4 = 0x0a00000e;  // 10.0.0.14 in host byte order.
  options.namespace_id = 10;
  options.resources = {2, 256ull << 20};
  Client sdk;
  auto s = sdk.Open(options);
  if (!s.ok()) return s;
  s = sdk.MkdirAll("/train");
  if (!s.ok()) return s;
  DirectoryHandle dir;
  s = sdk.OpenDir("/train", dir);
  if (!s.ok()) return s;
  FileHandle file;
  s = sdk.OpenFile(dir, "sample-01", file,
                   {.create = true, .exclusive = true, .writer_mode = WriterMode::kExclusive});
  if (!s.ok()) return s;
  const auto written_inode = file.inode;
  const std::string expected(4096, 'x');
  auto pending = sdk.PWriteAsync(file, 0, expected);
  s = pending.get();
  if (s.ok()) s = sdk.FSync(file);
  auto closed = sdk.CloseFile(file);
  if (!s.ok()) return s;
  if (!closed.ok()) return closed;
  FileHandle reader;
  FileInfo info;
  s = sdk.OpenRead(dir, "sample-01", reader, info);
  if (!s.ok()) return s;
  std::string actual;
  if (info.inode != written_inode || info.size != expected.size())
    s = {KYTESTORE_IO_ERROR, "sample identity or size changed"};
  else
    s = sdk.ReadFully(reader, 0, expected.size(), actual);
  closed = sdk.CloseFile(reader);
  if (!s.ok()) return s;
  if (!closed.ok()) return closed;
  if (actual != expected) return {KYTESTORE_IO_ERROR, "sample mismatch"};
  return {};
}
```

示例返回第一个错误。服务程序还应记录随后发生的关闭错误。销毁客户端之前，先停止发起新调用，收齐尚未完成的结果，关闭文件。使用 C 接口时，先用 `neofs_options_init` 初始化选项，再填写种子地址和资源预算。将输出指针初始化为 `NULL`，检查 `neofs_open` 的结果，每个 future 用 `neofs_future_get` 取一次结果。先调用 `neofs_close_file`，再调用 `neofs_file_free`。用配套的释放函数清理所有包装对象，包括只完成了一部分的批次。最后调用 `neofs_client_free`。参见 [C 接口生命周期测试](../../plugin/neofs/tests/c_api/native.c)。

### 选择路径、句柄和 IO 操作

| 需求 | 操作及生命周期 |
| --- | --- |
| 只解析一次父目录 | `OpenDir` 返回的 [DirectoryHandle](../../plugin/neofs/include/neofs/sdk/directory.h) 可跨重命名使用，无租约，无需关闭。删除目录后，句柄无法保留该目录。每次相对于父目录查找时传入单个原始名称。原生路径不跟随符号链接。 |
| 遍历目录 | 打开 `DirectoryStream`，反复调用 `ReadDir`，直到成功且 optional 为空，再调用 `CloseDir`。获取失败时游标不变。`TellDir` 的书签只在原来打开的流中有效。并行扫描应使用独立的流或 `ListShard` 游标。遍历过程中可能看到并发修改。 |
| 管理名称 | `Mkdir(path)` 接受已存在的目录，返回条目的重载要求名称不存在。`MkdirAll` 失败后可能保留已经创建的祖先目录。`Link` 增加别名，`Rename` 默认不覆盖，`Unlink` 删除名称。递归删除前请参阅[目录操作](#ch07)。 |
| 读取或替换小文件 | `CreateFile` 要求名称未被占用，`ReadFile` 读取整个文件，`WriteFile` 更新已有文件。这些调用的上限为 4 KiB。`CreateOrReplace` 在该名称下打开新 inode。旧读者和原有硬链接仍指向原来的 inode。 |
| 保持文件打开 | `OpenFile` 默认以读写方式打开已有文件，消费者应选 `FileAccess::kReadOnly`。`FStat` 查询打开的 inode。普通 C++ 副本一起关闭。`Dup` 创建可独立关闭的描述符，共享租约、偏移量和追加标志。分别打开的描述符有独立偏移量。 |
| 打开普通文件并查询属性 | C++ `OpenRead(path, reader, info)` 或 `OpenRead(dir, name, reader, info)` 在同一次授权中返回只读句柄和 `FileInfo`。SDK 填入路径的末级名称。用 `CloseFile` 关闭句柄。 |
| 顺序或定位读写 | `Read` 和 `Write` 推进游标，`Seek` 和 `Tell` 管理游标。`PRead`、`PWrite`、显式 `Append` 和 `Truncate` 保持游标不变。`Append` 返回属主分配的偏移量。追加标志只影响顺序写。稀疏空洞读出为零。 |
| 传输区间 | 单次定位 IO 上限为 256 KiB。遇到 EOF 时短读也算成功。`ReadFully` 可跨请求读取，字节不足返回 `READ_PAST_END`。`ReadRanges` 接受 1–4,096 个非空且互不重叠的区间，总量不超过 16 MiB。`MultiPWrite` 对单个打开的文件执行一次原子修改，最多 64 个区间、共 256 KiB，重叠部分以后面的区间为准。 |

在 [`OpenRead`](../../plugin/neofs/include/neofs/sdk/client.h) 的最后一个参数传入 `&fields`，可同时取得包含权限模式、属主和时间戳的 [`InodeAttributes`](../../plugin/neofs/include/neofs/sdk/attributes.h) 属性头。此项要求卷启用 `inode_attributes`。返回的 `extended` 为空。要读取 `user.*` 的值，请另行调用 `GetAttributes(info.inode, fields)`。[属主不支持打开时返回属性](#ch17)，或卷不支持所请求的属性头时，调用会返回 `UNSUPPORTED`。

### 选择写入模式和完成条件

[OpenOptions](../../plugin/neofs/include/neofs/sdk/file.h) 中有两种独立的独占设置。`exclusive = true` 必须与 `create` 一起使用，拒绝已被占用的**名称**。`WriterMode::kExclusive` 排斥同一 **inode** 上的其他写者，覆盖所有硬链接。原生默认模式为 `kShared`。应用需要为重叠写入排序。两种模式都允许并发读者。SDK 默认自动续租仍在使用的打开句柄。设为 `auto_renew_files = false` 时，应在 60 秒租期结束前留足时间调用 `RenewFile`。

* 先提交各个独立的 `PReadAsync`、`ReadFileAsync` 或 `MultiPReadAsync`，再等待结果。读取结果自带数据。即使调用成功，也要检查 `status` 和每一条批处理结果。使用回调版 `PReadAsync` 时，提交成功会调用一次回调，可能在当前调用栈中执行。提交失败不会触发回调。回调中应避免阻塞或再次调用 SDK。
* `PWriteAsync` 复制输入，按句柄上的提交顺序执行已接收的请求。检查**每一个** future。丢弃 future 后请求仍会执行。执行依赖它的读、重命名或关闭前应等待完成。先测量队列拒绝次数和内存使用量，再调整 `async_read_depth` 和 `async_write_depth`。参见[读测试](../../plugin/neofs/tests/sdk/async_read.cc)和[写测试](../../plugin/neofs/tests/sdk/async_write.cc)。
* 共享写或非整块写会等待发布。使用自动续租的独占句柄写入对齐的 4 KiB 整块时，CS 确认追加后 `PWrite` 或其 future 即可完成。`Flush` 排空待发布的描述符。`FSync` 和 `FDataSync` 还会检查租约。其他客户端消费数据前，必须确认同步或 `CloseFile` 成功。目录 `FSync` 检查目录及其布局涉及的分片，子文件需要单独同步。参见[发布与恢复](#ch12)。

### 导入文件和恢复作业

1. 保存清单，记录名称、长度以及预期内容或校验值。使用独立的暂存目录，每次调用 `IngestFiles` 都传入新的 `std::vector<BatchResult>`。一个窗口可包含同一已有父目录下的 1–4,096 个不同名称。导入要求独占创建文件。
2. 按路径传入稳定的本地普通文件。输入缺失、最后一级为符号链接或基本名重复都会导致预检失败。也可以提供 [FileSource](../../plugin/neofs/include/neofs/sdk/batch.h) 回调，每个文件按递增偏移量读取，每次必须填满请求的字节数，最多 256 KiB。空文件无需读取回调。
3. 检查调用结果及按输入顺序排列的每一项。即使某个请求失败，其他独立请求仍可能提交。保留已核实的成功项。遇到名称冲突或结果不确定时，用 `Stat` 和 `PRead` 或 `MultiPRead` 核对原父目录、inode、长度和内容。仅重试已确认缺失的条目。大文件上传未完成时没有可见名称，且会过期。新的生产者无法按名称接续上传。
4. 核验整份清单后，将暂存目录重命名为尚未使用的最终名称，供读者从同一入口获取已发布数据。打包限制及示例见[导入选项](../../plugin/neofs/README.md#ingesting-files)、[本地输入校验](../../plugin/neofs/src/sdk/io/local_file.cc)和[导入测试](../../plugin/neofs/tests/ingest.cc)。

### 判断何时重试

再次调用前记录 `Status.code`、`message` 和 `cause_code`，或读取 C 接口的线程局部诊断信息 `neofs_last_error` 和 `neofs_last_cause`。

| 现象 | 处理方法 |
| --- | --- |
| 本地队列拒绝接收并返回 `BUSY` | 收齐待处理的 future，降低并发度，仅重新提交被拒绝的请求。 |
| 写者冲突或目录冻结返回 `BUSY` | 检查 `GetWriterLease` 或正在执行的目录树操作。在有限时间内退避等待。恢复操作可能撤销仍在使用的授权。 |
| 接管期间读取返回 `UNAVAILABLE` | 服务发现更新后，在截止时间内从原偏移重试。出错无法证明已到 EOF 或文件不存在。 |
| 只读句柄返回 `CLOSED` | 获取新句柄，用 `FStat` 将 inode 与保存的身份比对。核实内容版本后再[继续读取](#ch12)。 |
| 修改返回 `OUTCOME_UNKNOWN` | 暂停依赖该操作的写入。恢复后核对 inode、名称、长度和受影响的字节。最后一段数据可能已经提交，即使它未计入已确认的前缀。避免仅凭超时重放追加或替换操作。 |
| 完整性或协议错误 | 保留状态、路径、偏移量、属主和日志。使用结果前先按[诊断流程](#ch15)排查。 |

### 读取训练数据集

批量加载可使用 [IngestFiles](../../plugin/neofs/README.md#ingesting-files)，随机抽样可使用[定位读取](../../plugin/neofs/README.md#asynchronous-data-reads)。反复访问深层路径时，复用已打开的目录或文件句柄。通过 `Options::resources` 分别设置各 SDK 的 CPU 和内存预算。

在支持 inode 属性的卷上，同一客户端并发调用具名 `Stat` 查询 POSIX 字段时，同一父目录、同一名称分片的请求可以共用一次 [`StatNode` RPC](../../plugin/neofs/src/sdk/rpc/inode_client.cc)。单个查询直接发给属主。运行时只在同一工作线程内聚合，普通线程的请求单独分组。发送时若组内只有一个名称，仍使用单名称 RPC。SDK 只合并尚未发送的请求，数量上限取 `max_lookups_per_rpc` 与 64 中的较小值，不设等待定时器。[NM](../../plugin/neofs/src/index/attributes.cc) 按名称分别返回状态和本地 inode 属性，不携带扩展属性的值。跨分片 inode 可单独重定向，分片目录可能需要额外查询。若下一步就是打开文件，建议直接使用 `OpenRead`。

打开已有普通文件时，[`OpenRead` 和普通只读 `OpenFile`](../../plugin/neofs/src/sdk/file.cc) 都可预取完整内联数据或从偏移量零开始的首段连续 extent 映射。[inode 属主](../../plugin/neofs/src/index/filesystem.cc)已持有这些信息。打开时无需额外遍历 extent 树或读取 Data Blob。[跨分片硬链接](../../plugin/neofs/tests/integration/sdk_cluster.cc)仍可能需要重定向到 inode 属主。

`PRead` 或 `PReadAsync` 请求的范围若已被缓存覆盖，可以跳过 NM 查询。内联数据可在本地直接返回，外部数据仍需读取 Blob。文件开头有空洞、请求超出已缓存的 extent、授权过期或缓存空间不足时，可能仍需查询属主。无法缓存布局时，SDK 不会重复已经成功的打开操作。

参见[读取路径](#ch04)和[直读实现](../../plugin/neofs/src/sdk/io/data_reader.cc)。映射的数据源消失或区间短读时，SDK 丢弃所有片段，回到属主重新解析一次原始读请求。数据源退出使用后，打开时可能返回 `NOT_FOUND`，打开后可能返回 `CHUNK_DELETED`。两种情况都允许由属主重放一次读取。校验或协议错误会直接返回给调用方。

SDK 约每秒刷新一次活跃分片，空闲十秒后停止轮询。通过句柄写入后，SDK 丢弃自身指向同一 inode 的所有句柄缓存的内联数据和映射，包括硬链接。刷新前，其他 SDK 仍可能读到旧版本。完整的变更 inode 列表可让它们保留无关条目。属主或元数据头变化、变更历史不全、刷新失败或三秒未获确认，都会使分片授权失效。打开其他文件不会延长该期限。参见 [extent 缓存](../../plugin/neofs/src/sdk/io/extent_cache.cc)和[客户端隔离测试](../../plugin/neofs/tests/integration/tokens.cc)。

读完后关闭每个文件。`Dup` 共享原令牌及其缓存条目。最后一个重复描述符关闭后释放该条目。分别打开的原生句柄可保留各自的缓存。`GetClientStats().extent_cache_bytes` 包含句柄和路径条目，因此关闭所有句柄后仍可能大于零。

缓存预算默认为 SDK 有效内存上限的八分之一。需要调整时，在打开客户端前设置 `extent_cache_capacity_bytes`，为前台缓冲区留出空间。详见[缓存选项](#ch06)、[资源限制](../../plugin/neofs/README.md#resource-limits)和[缓存规则](../../plugin/neofs/README.md#reader-tokens-and-cached-extents)。

[返回目录](#contents) · [English](plugin-neofs.md#ch08)

<a id="ch09"></a>

## 09. HDFS API 和 Java SDK

### 使用 HDFS 适配器

引入 `<neofs/hdfs/filesystem.h>`，把已经打开的原生客户端传给 `neofs::sdk::hdfs::FileSystem`。适配器共享客户端的连接、工作目录和租约。使用 C 时，引入 `<neofs/c/hdfs.h>`，将同一个 `neofs_client_t*` 传给两套 API。这些适配器直接使用原生 SDK，无需挂载或 HDFS 协议服务。

**HDFS 的 `Create` 默认覆盖已有文件。** 示例拒绝意外覆盖，要求作业目录的父目录已存在，并假定作业名称尚未使用。写入或关闭失败后，输出文件可能仍然存在。重试前先检查它。

```cpp
#include <neofs/hdfs/filesystem.h>

neofs::sdk::Status WritePart(neofs::sdk::Client& client, std::string_view data) {
  neofs::sdk::hdfs::FileSystem fs(client);
  auto s = fs.Mkdir("/job-42");
  if (!s.ok()) return s;
  neofs::sdk::hdfs::OutputStream stream;
  s = fs.Create("/job-42/part-00000", false, stream);
  if (!s.ok()) return s;
  s = stream.Write(data);
  auto closed = stream.Close();
  return s.ok() ? closed : s;
}
```

成功后，`GetFileStatus` 返回的路径形如 `neofs://<cluster>-<namespace>-<filesystem>/job-42/part-00000`。`GetHomeDirectory` 返回该文件系统的根目录。重命名后，`GetVisibleLength` 仍返回打开文件的长度。`GetUsed("/job-42", bytes)` 按名称汇总文件长度。使用 `GetStatus` 查询文件系统软上限和逻辑用量估计值。副本空间估算见[检查文件系统空间](#ch13)。URI 转义、C 结果缓冲区和重试规则见 [HDFS 路径和流约定](../../plugin/neofs/README.md#paths-and-logical-usage)。

### 迁移 Hadoop 工作负载

[C++ 视图](../../plugin/neofs/include/neofs/hdfs/filesystem.h) 借用客户端。所有流和迭代器结束使用前，客户端必须保持有效。使用 [C 接口](../../plugin/neofs/include/neofs/c/hdfs.h)时，先显式关闭每个流并检查错误，再释放它。[Java 实现](../../plugin/neofs/bindings/java/src/main/java/io/kytestore/neofs/NeoFileSystem.java) 通过 JNI 和 C 适配器提供 Hadoop 的 `FileSystem` 和 `LeaseRecoverable`。迁移前检查应用是否依赖 `DistributedFileSystem`、`HdfsDataInputStream`、`hdfs` 方案名或 NameNode 服务。

| Hadoop 操作 | NeoFS C++ 对应接口 | 迁移注意事项 |
| --- | --- | --- |
| `getUri`、`makeQualified`、`resolvePath` | `GetUri`、`MakeQualified`、`ResolvePath` | Java 客户端可从 `neofs:///` 开始，使用发现的文件系统身份生成限定路径。解析要求条目已存在。默认 C++ 视图返回转义后的 URI，C 状态记录使用原始绝对路径。 |
| `mkdirs`、`listStatusIterator`、`listFiles` | `Mkdirs`、`ListStatusIterator`、`ListFiles` | 分页获取结果，并发重命名可能改变后续页面。Java 迭代器需读完，提前停止时应通过 `Closeable` 关闭。 |
| `create`、`createNewFile` | `Create`、`CreateNewFile` | 默认覆盖会换用新 inode，旧读者和硬链接保留原 inode。用 `create(path, false)` 拒绝覆盖，用 `createNewFile` 原子创建空文件以占用名称。`CreateNonRecursive` 需要已有父目录。 |
| `open`、`seek`、`readFully`、`readVectored` | `Open`、`Seek`、`ReadFully`、`ReadVectored` | 要求精确长度的读取越过 EOF 时失败。定位读取保留顺序游标。C++ 向量读取最多支持 4,096 个互不重叠的区间，共 16 MiB。关闭前等待 Java 所有区间的 future 完成。输入句柄失效后，核实文件版本，将新打开的流定位到上次确认的偏移。参见[读取恢复](#ch12)。 |
| `append`、`truncate` | `Append`、`Truncate` | 输出流申请独占写租约。追加从获得租约时的 EOF 开始。截断只允许保持或缩短文件长度。写者竞争可能返回 `BUSY`。 |
| `write`、`flush`、`hflush`、`hsync`、`close` | `WriteBuffered`、`Flush`、`HFlush`、`HSync`、`Close` | Java 的小块写入可能暂留在原生内存中。刷新会排空缓冲区和待发布的描述符。两种 Hadoop 同步屏障还会校验租约。一次大写入包含多个独立片段。即使失败也要检查关闭结果。 |
| `rename`、`delete` | `Rename`、`Delete` | 双参数重命名遇到已有目录时会移入该目录。检查 Java 布尔结果以发现源缺失或名称冲突。若要原子操作一个精确的目标路径，使用 `NeoFileSystem.rename` 并指定 `Options.Rename.NONE` 或 `OVERWRITE`。复用路径前请参阅[递归删除](#ch07)。 |
| `getFileBlockLocations`、`getDefaultReplication` | `GetFileBlockLocations`、`GetDefaultReplication` | 128 MiB 逻辑分块不提供主机或机架位置。正数块大小提示不会改变布局。副本数应保持文件系统默认值 3。 |
| `setTimes`、`setPermission`、`setOwner` | 用 `SetTimes` 设置 mtime | 调用 `setTimes(path, mtime, -1)`。Java 权限信息仅作占位。不支持自定义模式、修改属主、更新访问时间、自定义校验和或按文件修改副本数。 |

迁移演练时，在独立目标目录运行作业，关闭并校验每个输出分片，重命名发布，再由另一个 JVM 重新打开。检查文件内容、目录列表、故障恢复及清理结果是否符合应用预期。参见混合使用两套接口的 [C 测试](../../plugin/neofs/tests/c_api/hdfs.c)和 [C++ 测试](../../plugin/neofs/tests/hdfs/filesystem.cc)。

### 使用 Java SDK

在 Linux 上使用 JDK 17 或更高版本构建可选的 Hadoop 客户端。它和原生插件使用同一套已安装的 Blob SDK。默认 NeoFS 构建跳过 Java。首次构建 Java 时，会从 Maven Central 下载已固定校验值的 Hadoop 3.4.2 构建和测试依赖。离线构建时，将 `NEOFS_HADOOP_CLASSPATH` 设为包含运行时及日志库的本地 Hadoop 客户端类路径。

```sh
./build_plugins.sh --plugin neofs --with-java
```

将 Hadoop 加入 PATH 或设置 `NEOFS_HADOOP_CLASSPATH` 后，列出前例中运行的命名空间的根目录。参数依次为 CO 端点、本地 SDK IPv4 地址、命名空间 ID、CPU 预算、以 MiB 计的原生内存预算和目录。

```sh
./output/neofs/java/examples/list.sh 10.0.0.10:9000 10.0.0.14 10 2 512 /
```

预期先输出文件系统 URI，随后列出各条目的长度和限定路径。连接远端节点时，提供可达的 SDK 地址。每个 JVM 的类路径都要包含应用所用的 Hadoop 库和 `output/neofs/java/neofs-hadoop.jar`。将 `output/neofs/lib` 加入 `java.library.path`，保留匹配的 Blob SDK 目录布局。自定义的 SDK 安装前缀需要加入原生动态库搜索路径。

要读取上例的输出，请向 `WritePart` 传入至少四个字节。使用 `java.net.URI`、Hadoop 的 `Configuration` 和 `org.apache.hadoop.fs` 中的类型。访问远端集群时，在每台主机设置 `fs.neofs.bind.address`，原生内存、堆和直接缓冲区分别预算。

```java
Configuration conf = new Configuration();
conf.set("fs.neofs.coordinator", "10.0.0.10:9000");
conf.set("fs.neofs.bind.address", "10.0.0.14");
conf.setInt("fs.neofs.namespace.id", 10);
conf.setInt("fs.neofs.cpu.cores", 2);
conf.setInt("fs.neofs.memory.mib", 512);
try (FileSystem fs = FileSystem.newInstance(URI.create("neofs:///"), conf);
     FSDataInputStream input = fs.open(new Path("/job-42/part-00000"))) {
    byte[] header = new byte[4];
    input.readFully(0, header);
}
```

JAR 将 `io.kytestore.neofs.NeoFileSystem` 注册为 Hadoop 服务提供者。打包 JAR 时如果丢弃了服务描述文件，可将 `fs.neofs.impl` 设为该类。后续查找使用 `fs.getUri()` 返回的 URI。Hadoop 按 URI 和用户缓存客户端，因此不同命名空间应使用不同的限定 URI，或各自通过 `newInstance` 创建独立客户端。

[Java 配置、支持的操作、恢复和兼容性限制](../../plugin/neofs/bindings/java/README.md)

### 恢复 Hadoop 输出流

若 [NeoIOException](../../plugin/neofs/bindings/java/src/main/java/io/kytestore/neofs/NeoIOException.java) 的 `isOutcomeUnknown()` 为真，停止提交写入。保留限定路径、文件身份和最后确认的偏移量。通过 `getFileIdentity` 比较目标和临时名称对应的文件，核验实际字节。后续屏障即便成功也无法确定此前结果不明的写入是否生效。

只有在确认应撤销写权限后才执行恢复。`isFileClosed` 用于检查是否存在活跃写者。普通 `recoverLease(path)` 可以撤销健康写者的租约。调用结果不确定时，在同一个客户端使用相同绝对路径重试。若需要跨重启有条件地恢复，请在检查点中保存 `getExclusiveWriterLeaseId(path)` 返回的非空字节串，再用同一字节串调用 `recoverLease(path, expected)`。若 inode 被替换或存在新的活跃独占授权，则返回冲突。确认独占作业后，核验已确认的前缀，截去多余后缀，检查追加位置再恢复写入。参见[租约恢复](../../plugin/neofs/README.md#recovering-an-abandoned-writer)、[Java 接口测试](../../plugin/neofs/bindings/java/src/test/java/io/kytestore/neofs/Contract.java)和[框架测试](#ch11)。

[返回目录](#contents) · [English](plugin-neofs.md#ch09)

<a id="ch10"></a>

## 10. Linux FUSE

### 在 Linux 上挂载 NeoFS

使用已经格式化且正在运行的 NeoFS 文件系统。挂载程序不会执行 `mkfs`。使用匹配的 Blob SDK、pkg-config 和 libfuse3 开发头文件（3.10 及以上版本）构建。在 Debian 或 Ubuntu 上安装 `pkg-config`、`libfuse3-dev` 和 `fuse3`。检查挂载用户能否访问 `/dev/fuse` 并运行 `fusermount3`。容器也需要允许 FUSE 挂载。

在客户端主机的仓库根目录为[示例命名空间](#ch07)启动前台挂载程序。选择挂载用户拥有的空目录。替换 Coordinator 地址，并将 `--ip` 设为其他节点可达的客户端 IPv4 地址。

```sh
./build_plugins.sh --plugin neofs --with-fuse
mkdir -p "$HOME/neofs"
output/neofs/bin/neofs_mount --coordinator=10.0.0.10:9000 --ip=10.0.0.14 --namespace=10 \
  --cpus=2 --memory-mib=256 --mount-target=~/neofs
```

必须指定 `--mount-target`。客户端将开头的 `~/` 展开为 `HOME` 对应的目录。路径含空格时请使用引号，例如 `--mount-target="$HOME/NeoFS data"`。使用 `--check-config` 离线验证选项。实际挂载时，目标必须是已有的空目录。

等待出现 `NeoFS mounted`。在第二个终端确认挂载成功，再创建独立的临时目录。以下命令只删除示例及其空目录。

```sh
cd "$HOME/neofs" && mountpoint -q . || exit 1
work="sample-$$"
mkdir "$work" || exit 1
printf 'NeoFS\n' > "$work/file"
printf 'append\n' >> "$work/file"
mv "$work/file" "$work/saved"
ln -s saved "$work/latest"
cat "$work/latest"
ls -l "$work"
df -h .
rm "$work/latest" "$work/saved"
rmdir "$work"
cd "$HOME"
fusermount3 -u "$HOME/neofs"
```

预期读出两行，分别为 `NeoFS` 和 `append`。在不支持符号链接的旧卷上，跳过 `ln`，直接读取 `"$work/saved"`，只删除 `"$work/saved"`，然后执行 `rmdir`。卸载会停止前台客户端。若要检查持久性，可保留示例直到第二次挂载后再删除。若挂载报错 `Operation not permitted`，请检查主机挂载策略。仅存在 `/dev/fuse` 并不能保证可以挂载。

| 操作 | 行为 |
| --- | --- |
| 目录和文件名 | `mkdir` 沿用 SDK 的分片布局规则。`rmdir` 只删除空目录。取消链接和重命名后，已打开的描述符仍有效。硬链接共享数据、属主、属性和锁。 |
| 符号链接 | `ln -s`、`lstat` 和 `readlink` 保留目标的原始字节。内核解析相对和绝对路径，打开悬空链接时报告 `ENOENT`，并检测循环。移动或删除链接不影响其目标。 |
| 建议锁 | BSD `flock` 和 POSIX `F_GETLK`、`F_SETLK`、`F_SETLKW` 均支持跨挂载点协调。两套锁相互独立。非阻塞加锁遇到冲突时返回 `EAGAIN`。 |
| 重命名和移动 | 一次 SDK 重命名即可发布移动结果，包括跨分片移动。Linux `RENAME_NOREPLACE` 拒绝覆盖已有目标。目录可替换空目录，包括条带化目录。目标目录非空返回 `ENOTEMPTY`。交换和 whiteout 返回 `EOPNOTSUPP`。 |
| 文件 IO | 支持定位读写、追加、截断、`copy_file_range`、稀疏文件的 `SEEK_DATA` 和 `SEEK_HOLE`、文件及目录同步。区间复制在 256 KiB 后可能短返回。按实际返回字节数推进，直到 EOF 或复制完成。 |
| 属性 | Linux 检查权限位。`chmod`、`chown` 和显式 `utimensat` 的变更会持久化。时间戳精度为毫秒。`UTIME_NOW` 由 inode 所在分片的属主提供时间。读取不更新 atime。条带化目录会汇总各可达条带上的活动。 |
| 扩展属性 | 支持创建、替换、列举和删除 `user.*` 名称及其二进制值。单个 inode 的全部名称、值和固定字段共用 4 KiB 上限。单值过大返回 `E2BIG`，总空间耗尽返回 `ENOSPC`。 |
| 空间分配 | `fallocate` 可扩展稀疏文件、将区间清零，或配合 `KEEP_SIZE` 打洞。边缘块保留区间外的字节。操作不预留物理空间。插入和折叠区间返回 `EOPNOTSUPP`。 |
| 特殊文件 | Linux 可以在同一个挂载点使用 FIFO 或 Unix 套接字。其他挂载点能看到 inode，数据通道仅在本机可用。设备节点只保存元数据。 |
| 空间 | `df` 以 4 KiB 为单位报告逻辑软上限和估计剩余空间。未配置上限时块数为零。报告不完整或过期时返回错误。SDK 最多可复用完整报告 30 秒。 |

### 挂载权限和兼容性

默认仅挂载用户可访问挂载点。Linux 应用 `default_permissions`、`nosuid` 和 `nodev`。如需让可信的本地用户共享挂载点，可在 FUSE 策略允许的主机上指定 `--allow-other=true`。所有客户端应使用一致的数字 UID 和 GID。该选项要求卷支持 inode 属性。原生 SDK 不执行 Linux 属主权限检查。请使用可信的命名空间。绝对路径符号链接可以指向挂载点之外。

应成套升级 NM、SDK、挂载程序和离线工具。新卷在超级块中分别记录符号链接和 inode 属性两项特性。旧软件拒绝未知特性。已有卷保持原格式。不支持 inode 属性的卷仍仅允许挂载用户访问，并拒绝新增的属性修改、特殊文件和建议锁操作。挂载和重启都不会改写超级块。

### 元数据请求的并发处理

Linux 支持 `FUSE_CAP_PARALLEL_DIROPS` 时，挂载程序会启用同一目录内的并行查询和目录读取。旧内核保持原有行为。挂载线程每次最多接收 8 个已排队的请求，随后检查已完成的操作和锁重试。队列为空时立即结束本轮接收。

挂载程序执行 `LOOKUP`、`GETATTR` 以及只读句柄的 `OPEN` 和 `RELEASE` 时，复用 `BlobSdkRuntime` 的工作线程。[SDK](#ch08) 可以把不同名称的待发 POSIX 属性查询合并到一次 RPC 中，无需等待凑批。

挂载线程管理句柄表并验证缓存页。队首阻塞时，它最多检查包含队首在内的 8 个请求。已完成的只读 `OPEN` 和基于文件描述符的 `GETATTR` 可以先于其他已知 inode 的请求回复。若前面有相同 inode 的请求（包括硬链接），或有尚未确定 inode 的 `LOOKUP`，则保留原有顺序。变更命名空间前，挂载程序会等待未完成的元数据请求结束。返回文件属性前需要发布待处理的本地写入。重新打开文件时，先等待同一 inode 上的读取完成，再使缓存页失效。

挂载程序可以在发送前合并 inode、父目录和名称都相同的排队目录 `GETATTR` 请求。后续请求不能加入已经发出的批次。文件属性查询、文件描述符查询、`LOOKUP` 和 `OPEN` 各自独立校验。

[元数据队列](../../plugin/neofs/bindings/fuse/metadata_window.cc) 使用 SDK 并发调用预算的一半作为执行槽，向下取整，至少保留一个槽位，上限为异步读队列深度。执行槽用完后，挂载线程仍能接收元数据请求，处理无关文件的读取和关闭。待发请求不创建协程，也不占 SDK 调用额度。挂载线程收到 SDK 完成通知，就能把最早的待发请求投递给原有运行时，即使刚完成的结果还要等待前序回复。

额外保留的请求数为执行槽数的一半，向上取整。按每项 2 KiB 估算，预算上限为 SDK 工作内存的 1/64。待发请求与已完成但尚未回复的结果共享可用空间。例如，8 个执行槽加 4 个额外位置，最多可保留 12 个未回复的元数据请求。空间用完时，挂载线程先处理完成通知和锁重试，再接收新请求。同一 inode 的等待、命名空间修改和卸载都会覆盖尚未投递的请求。

正常卸载时可对照以下计数。

| 计数器 | 含义 |
| --- | --- |
| `metadata_peak`、`metadata_limit` | 执行槽峰值和上限。已暂存的目录查询和参与合并的每个请求均占一个槽位。 |
| `metadata_deferred`、`deferred_peak`、`deferred_limit` | 累计进入待发队列的请求数、待发峰值和额外保留的请求数上限。 |
| `metadata_retained_peak` | 所有阶段未回复的元数据请求总数峰值，最多为 `metadata_limit + deferred_limit`。 |
| `metadata_submitted`、`metadata_rejected`、`sdk_rejected` | 队列接收的请求数、因运行时拒绝投递而失败的请求数、整个 SDK 的准入失败次数。 |
| `metadata_merged`、`metadata_wakeups`、`metadata_bypassed` | 合并到待发查询的额外目录请求数、完成通知次数、越过阻塞队首的独立回复数。多个完成结果可以共用一次通知。 |

在读取和元数据操作完成后，`RELEASE` 可以把普通只读令牌交给 [SDK 队列](../../plugin/neofs/src/sdk/lease/reader_releases.h)。Linux 收到成功回复时，NM 可能尚未确认释放。发送中的批次后面最多再排一批，每批最多 64 个令牌。SDK 按 inode 分片分组，在关闭前处理完已接收的任务并记录失败。若回复丢失，未释放的令牌会到期失效。队列拒绝接收、尝试过加锁或文件描述符可写时，仍走等待确认的关闭流程。原生显式调用 `CloseFile` 仍等待操作结果。

### 可写挂载点上的写者

使用常规挂载命令即可。普通可写打开会固定 inode，在首次定位写入或改变文件大小时申请 SDK 独占写权限。因此带 `O_TRUNC` 的打开操作可能在打开阶段就失败。无需指定写者模式选项。

| 场景 | 行为 |
| --- | --- |
| 同一挂载点多次以可写方式打开 | 挂载程序按 inode 排序写入，包括硬链接。分别打开时，偏移量和 BSD 锁持有者相互独立。重复描述符共享原来的打开文件描述。如果需要确定重叠写入的最终结果，应用必须自行排序。 |
| 两个挂载点以可写方式打开同一文件 | 两者都可在不截断的情况下打开。普通定位写入时只有一个挂载点获得数据写权限，另一个在竞争时收到 `EBUSY`，可以用原描述符重试这次被拒绝的写入。不要重放结果不确定的写入。 |
| 关闭一个描述符，其他描述符仍打开 | 成功的关闭操作会发布先前写入。挂载程序会保留授权，直到最后一个可写的打开文件描述释放，包括映射持有的引用。Linux 可能在关闭返回稍后才发出最终释放通知。竞争授权时应有限退避。 |
| 通过可写描述符追加或申请建议锁 | 属主分配追加偏移量。成功取得追加授权或建议锁后，该挂载点上的写入改为共享模式，直至最终释放。锁使用自己的描述符固定 inode，无需数据写授权。加锁失败不会改变已有写入模式。协作的写者必须遵守锁约定。 |
| 删除或替换最后一个名称 | 原有描述符仍使用固定的 inode。在原路径新建文件会获得不同的 inode 和独立的写者。 |

对齐的 4 KiB 整块写入可在 SDK 追加数据后、发布 extent 映射前返回。同一挂载点发生缓存未命中时，会先排空待处理的写入再填充页面。检查每次写入和同步屏障的结果。发布失败可能通过同一挂载点上的另一个可写描述符报告。

SDK 可合并同一分片上已排队且互不重叠的独占写入，每组用户数据最多 256 KiB。它不会等待凑满一组。挂载程序串行处理同一 inode 的写入，因此并发写入不同文件时受益最大。共享写者或非整块覆盖仍需等待发布。

两条路径都会在后台关闭闲置的 Data Blob 追加句柄，使 NM 可以在保持挂载的情况下回收废弃段。文件描述符、inode 租约和应用锁仍然有效。检查 SDK 指标 `sdk_direct_idle_closes` 或挂载程序退出日志中的 `idle_closes`。可写打开协议要求成套部署匹配的 NM、SDK、挂载程序和 fsck 二进制文件。

### 锁的生命周期

BSD 锁属于打开文件描述，直到最后一个重复描述符关闭。进程关闭指向某 inode 的任意描述符，都会释放该进程在此挂载点上对该 inode 持有的 POSIX 记录锁。NM 将授权与文件打开租约一起持久化。挂载程序失联后，新的持有者可能需要等待租约过期。租约失效可能导致句柄无效。恢复工作前重新打开文件并重新加锁。

每个 inode 最多有 128 条锁记录，每个挂载点最多有 1,024 个等待中的调用。超过上限返回 `ENOLCK`。调度器负责重试阻塞请求，在此期间仍可处理解锁或中断。应用应统一加锁顺序以避免死锁。字节区间应使用传统的进程锁。打开文件描述锁没有单独的互操作性保证。

多个进程协作访问同一文件时，**先加锁，再定位文件尾或读取记录**。两个进程可能在加锁前都已打开文件。在可变挂载点上，[成功加锁](../../plugin/neofs/bindings/fuse/locks.cc)会在系统调用返回前，使该 inode 的 SDK Extent 缓存、Linux 属性缓存和干净的数据页失效。等长覆盖和元数据 TTL 为零时也执行这一步。[通知线程](../../plugin/neofs/bindings/fuse/lookup_cache.cc)负责等待内核，调度器仍可处理缺页请求。普通不加锁的读写不经过这一步。

授予锁后，[挂载进程](../../plugin/neofs/bindings/fuse/metadata.cc)停止给该 inode 的后续正向目录项和属性设置缓存时间，直到内核忘记该 inode。已缓存的名字仍需校验。锁跟随打开的文件，名称被替换后，旧描述符上的锁不能保护新文件。训练集的其他文件保持原有缓存策略。

所有参与者都要使用同一类锁，并锁定相同的字节范围。解锁前先刷新应用缓冲区，同步共享映射的脏页。若加锁过程中缓存失效失败并返回 `EIO`，远端可能已经授予锁。此时应停止读写，关闭该描述符及其副本，再重新加锁。详见[双挂载测试](../../plugin/neofs/tests/fuse/locking.py)。

### 页缓存和可见性

默认挂载支持共享只读、共享可写和私有映射。Linux 管理文件页面，占用的内存独立于 SDK 预算。缺页时，只读和读写描述符都使用 SDK 的有界异步读队列。内核关闭 FUSE 回写缓存，将普通写入发送给挂载程序。SDK 仍可[在后台发布对齐写入](#ch12)。不同 inode 可在已有的 SDK 工作线程上并发发布。

为保证关闭后重新打开的一致性，可变数据挂载点会等待该 inode 的未完成读取结束，并使所有打开句柄的旧 SDK 缓存条目失效，包括通过硬链接打开的句柄。这样，重新打开后旧描述符就无法用过期的内联数据或 extent 映射重新填充 Linux 页面。新句柄可使用自己[预取的数据或映射](#ch08)。诊断时可用 `--cache-extents=false` 关闭这一 SDK 缓存，Linux 页缓存仍然启用。

私有可写挂载点默认允许 Linux 复用单链接普通文件的名称（`entry_timeout`）和属性（`attr_timeout`），最长 **10 秒**。[调度器](../../plugin/neofs/bindings/fuse/metadata.cc)只在重新查询时、且本地没有活跃读写句柄时授予该有效期，从查询开始计时。非根目录只缓存属性。目录、符号链接、特殊文件和已知硬链接不授予正向名称缓存时间，未找到的名称也不缓存。挂载程序收到基于描述符的属性查询时，回复的属性 TTL 为零。Linux 仍可在先前的有效期内直接使用已有属性。需要即时检查属性或权限时，请设置 `--metadata-ttl-ms=0`。

| 操作 | 应用可以依赖的行为 |
| --- | --- |
| 同一挂载点先写后读 | 写入成功后，同一 inode 的其他句柄和共享映射可以读到结果。重叠 IO 需要排序。大写入可能分成多个 256 KiB 请求。 |
| 通过映射写入 | 使用 `MAP_SHARED`，文件描述符须以 `O_RDWR` 打开。发布前调用 `msync(MS_SYNC)` 和 `fsync`，检查两者的结果。即便使用 `O_APPEND`，脏页仍按映射偏移量写回。`MAP_PRIVATE` 的修改仅自己可见。 |
| 发布给另一个挂载点 | 检查写入以及 `close`、`fsync` 或 `fdatasync` 的结果。屏障成功后，在另一个挂载点打开文件即可看到已发布的字节和长度。检查每个结果，包括写入失败之后的关闭结果。 |
| 另一个挂载点已有描述符或映射 | 消费新版本前重新打开并重新映射。旧映射不保证实时更新或快照隔离。并发截断后，在 EOF 之外发生缺页时可能触发 `SIGBUS`。 |
| 通过重命名替换 | 已有的打开文件描述和映射保留旧 inode。替换后按名称打开会解析到新 inode。发生竞争的查找可能返回 `ESTALE`。 |
| NM 不可用或更换属主 | 新的打开操作可能失败，已有只读描述符可能返回 `ESTALE`。关闭旧描述符，[核对重新打开的文件](#ch12)，必要时重新映射。已有缓存页和 `mmap` 区域仍可能可读。不要把 IO 错误当成 EOF，也不要盲目重放结果不确定的写入。 |

可变数据挂载点命中缓存时可以跳过 `LOOKUP` 和 `GETATTR`。只读 [`OPEN`](../../plugin/neofs/bindings/fuse/metadata.cc) 仍按父目录和名称向 NM 取得新授权，在同一回复中获得 inode、长度和版本。命中名称缓存时，核对文件长度无需额外的 `Stat` RPC。若 inode 或长度不符，Linux 必须重新解析路径，因为打开操作的回复无法更新内核中的文件长度。权限和时间戳可以在 TTL 内短暂滞后，等长覆盖仍须检查版本。

若同一缓存 inode 出现在另一个名称下，挂载程序会[使旧目录项失效](../../plugin/neofs/bindings/fuse/lookup_cache.cc)，并要求重新查询。Linux 处理通知时可能等待父目录锁，因此挂载程序按需启动一个辅助线程发送通知。该线程不执行 SDK 请求。名称绑定不明确或通知失败时，应用可能收到 `ESTALE`，此时请重新解析路径。可写打开可能需要单独核对长度，截断操作则先核对已固定的 inode。本地写入、区间修改和截断会使记录的长度和页缓存版本证明失效。

只有 inode 和版本均相同，才允许 Linux 复用页面。仅大小和修改时间相同不足以复用。元数据头变化或变更历史不完整时，可能需要冷打开。SDK 的缓存命中由独立的[分片授权](../../plugin/neofs/src/sdk/io/extent_cache.cc)控制。Linux 页缓存命中时，两项检查都无需额外的 RPC。请[先升级 NM 再升级挂载程序](#ch17)。旧版 NM 可能拒绝版本请求。

卸载时，`cache_reuse` 统计允许保留页面的打开次数，`cache_cold` 统计需要重新获取页面的打开次数。两者记录打开决策，与页面是否驻留无关。`fuse_reads` 和 `fuse_read_bytes` 分别统计内核读请求及请求的字节数，包括预读和缺页。将 `owner_reads` 和 `extent_hits` 与 `fuse_reads` 对比，可区分属主查询和 SDK 内联数据或映射命中。`read_peak` 和 `write_peak` 是对应于 `read_limit` 和 `write_limit` 的峰值。还应同时检查队列拒绝、分组读取、发布和同步次数。

### 训练数据集和检查点

用 `np.load(path, mmap_mode="r")` 读取已有的 NumPy 数据集，或用 `torch.load(path, mmap=True, weights_only=True)` 读取 PyTorch 检查点。在新卷上，两个 Gloo 进程可通过各自的挂载点使用同一个文件进行会合。每个作业使用新路径。发布检查点时，同步并关闭临时文件，检查两个结果，重命名后同步父目录。每个消费者都要重新打开已发布名称。

若所有发布者都会保持数据集不变，可选用 `--immutable-dataset=true` 强制只读挂载。此模式允许无条件复用页面，Linux 最多可复用名称和属性 60 秒。在支持 `readdirplus` 的内核上，目录扫描同时提供名称、类型和属性。该优化会跳过文件关闭后再次打开时的校验。文件会变化时保留默认设置。

### 验证两个挂载点

在满足[集群测试前提](../../plugin/neofs/README.md#plugin-and-cluster-tests)且构建时已启用 FUSE 的 Linux 开发主机上，运行双挂载测试。使用启用故障注入的核心测试构建，单独运行第二条命令验证故障恢复。

```sh
./plugin/neofs/test-cluster.sh build-release-libcxx-ut plugin/neofs/build --fuse-only --limited
./plugin/neofs/test-chaos.sh build-release-libcxx-ut --build plugin/neofs/build --fuse-coherence --disk-mib 512
```

[小文件用例](../../plugin/neofs/tests/fuse/metadata_races.py)通过硬链接等长覆写 1,024 字节的内联文件和 4,096 字节的单 extent 文件，并恢复原修改时间。检查跨挂载点重新打开后的首次读取，包括接管、回切和重启后的情况。同名重建后，原硬链接仍应指向原来的内容。

检查[写者竞争](../../plugin/neofs/tests/fuse/writers.py)、[锁归属](../../plugin/neofs/tests/fuse/locking.py)、[映射写入](../../plugin/neofs/tests/fuse/mapped_write.py)和[页面复用](../../plugin/neofs/tests/fuse/page_cache.py)。[一致性测试](../../plugin/neofs/tests/chaos/fuse_coherence.py)在接管和恢复期间保持映射打开。预期完全中断期间新打开失败，两个分片的隔离令牌均推进，离线检查通过。实现细节见[挂载选项](../../plugin/neofs/bindings/fuse/main.cc)、[内核回调](../../plugin/neofs/bindings/fuse/operations.cc)、[写者表](../../plugin/neofs/src/adapters/posix/writers.h)、[POSIX 兼容性](../../plugin/neofs/README.md#posix-compatibility)和[插件测试脚本](../../plugin/neofs/README.md)。

[返回目录](#contents) · [English](plugin-neofs.md#ch10)

<a id="ch11"></a>

## 11. 应用集成

### 应用兼容性

通过 Linux 路径打开文件的应用可以使用[挂载点](#ch10)。[原生客户端](#ch08)允许应用直接控制异步 IO、导入和写者模式。使用流和目录操作的 Java 作业请参阅[使用 Java SDK](#ch09)。

| 工作负载 | 访问模式 | 验证依据和限制 |
| --- | --- | --- |
| PyTorch DataLoader | 每个工作进程使用独立的只读描述符。读取多个样本时复用描述符。收到 `ESTALE` 时，先核对数据集版本，再重启受影响的工作进程。 | CPU 测试覆盖 ImageFolder、符号链接、0、2 和 4 个工作进程、两个训练轮次、NumPy 映射和映射读取 PyTorch 检查点。 |
| 分布式检查点 | 为每个进程分配独立文件。所有进程完成后再发布检查点。 | 两个 Gloo 进程通过独立挂载点保存并重新加载了两次检查点。每次使用新的会合路径。GPU 通信和多机训练需要另行验证。 |
| Safetensors 和 vLLM | 挂载按版本组织的模型目录。先用映射加载，内存充足时再测试一次性读入。 | 四个分片的测试按已知数值校验并发读取的切片和完整张量，覆盖权重文件访问。模型初始化、CUDA 传输、GPUDirect Storage 和推理仍未验证。 |
| NumPy 和映射数据集 | 对不可变数组使用只读映射。切换版本时关闭并重新映射。 | Linux 可从内存响应重复访问。首次缺页可能等待远程 IO。截断已映射文件可能触发 `SIGBUS`。 |
| Hugging Face 数据集和模型 | 暂存完整快照，包括符号链接目标。为消费者提供稳定的目录。 | 挂载测试覆盖符号链接、替换、独占创建和 FileLock。共享可变仓库前需要测试实际下载器、缓存淘汰和锁策略。 |
| Spark、Flink、Iceberg 和 Paimon | 使用 [Java SDK](#ch09) 和应用适配器。 | 下文的可选测试覆盖以 NeoFS 为存储的本地作业。实际框架版本、分布式部署和恢复策略需另行验证。 |

[vLLM 权重加载器](https://github.com/vllm-project/vllm/blob/main/vllm/model_executor/model_loader/weight_utils.py)可映射文件或将一个分片读入内存。预取策略取决于版本和文件系统识别结果。确认挂载点上实际使用的加载器。分别测量模型启动时间和稳定运行时的 token 吞吐量。编译缓存和频繁改写的临时文件尽量放在本地。

### 发布检查点

发布单文件时，在目标目录中写入名称唯一的临时文件。确认同步和关闭都成功后再替换已发布名称。以下示例假定父目录已存在于可写挂载点中。

```python
import os
from pathlib import Path
from tempfile import NamedTemporaryFile

import torch

def publish(state, target):
    target = Path(target)
    with NamedTemporaryFile(dir=target.parent, delete=False) as tmp:
        torch.save(state, tmp)
        tmp.flush()
        os.fsync(tmp.fileno())
    os.replace(tmp.name, target)
    parent = os.open(target.parent, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(parent)
    finally:
        os.close(parent)
```

发布后让读者重新打开该名称。若调用失败，重试前检查两个名称并确认检查点身份。替换后的操作即使失败，新文件也可能已经可见。

对于分片模型，将每个分片写入新版本目录，等待所有写者同步并关闭，最后发布一份指向该版本的小型索引。在消费者释放映射之前保留旧版本。各分片的写入是独立操作。读者应从已发布的索引中一次选定要读取的版本。

### 检查训练工作流程

使用启用 FUSE 且满足[集群测试前提](../../plugin/neofs/README.md#plugin-and-cluster-tests)的开发主机。安装支持 Gloo 且版本匹配的 CPU 版 PyTorch 和 torchvision，以及 Pillow、NumPy、safetensors 和 filelock。[训练测试](../../plugin/neofs/tests/fuse/training.py)会报告实际的 Python 和 PyTorch 版本。使用两个独立挂载点运行测试。

```sh
./plugin/neofs/test-cluster.sh build-release-libcxx-ut plugin/neofs/build --fuse-pytorch --limited
```

检查映射检查点重新加载、四个并发权重读取、三代 NumPy 数据、每种 DataLoader 工作进程数和两轮分布式检查点的 `PASS` 结果。确认替换后，先前映射的检查点仍保留旧值。按 [IO 对比方法](#ch16)分别测量冷启动和缓存命中时的读取。

检查 `four PyTorch FileStore instances` 和 `Gloo file rendezvous` 两行结果。前一项用两个挂载点上的 4 个实例并发递增同一个计数器，要求返回值恰好覆盖 1 到 48，且对端能读到所有记录。后一项启动两个进程，验证会合和分布式检查点。两种测试都在 CPU 上运行。

### 测试数据格式、引擎和表提交

[可选生态测试](../../plugin/neofs/tests/ecosystem/README.md)使用真实库、本地引擎和临时 NeoFS 集群。[Maven 配置](../../plugin/neofs/tests/ecosystem/pom.xml)固定 Hadoop 3.4.2，并隔离各套测试的依赖。常规 Java 构建不包含这些测试。Linux 开发主机需要 JDK 17 或 21、Python 3、Maven 3.9、PostgreSQL 客户端和服务端工具、完整的核心测试构建和已安装的 Java SDK。为四个 512 MiB 磁盘镜像、日志、数据库文件和 Maven 缓存预留空间。

```sh
./build_plugins.sh --plugin neofs --with-java
./plugin/neofs/test-ecosystem.sh --suite parquet,orc
./plugin/neofs/test-ecosystem.sh --suite spark-iceberg,flink-paimon
```

不指定测试套件直接运行 `./plugin/neofs/test-ecosystem.sh` 即可执行全部八套测试。为每个 Flink 配置选择匹配的适配器。

| 测试及版本 | 验证内容 |
| --- | --- |
| [Parquet 1.17.1](../../plugin/neofs/tests/ecosystem/ParquetCase.java) | 可空列、逆序读取行组、不相交区间读取、游标保持和 EOF 后重新定位。 |
| [ORC 2.1.3](../../plugin/neofs/tests/ecosystem/OrcCase.java) | 多个条带、16 MiB 块大小提示、行内容和跨索引边界定位。 |
| [Spark SQL 4.0.1](../../plugin/neofs/tests/ecosystem/SparkCase.java) | 重试一次失败任务。通过 FileOutputCommitter v1 写入分区 Parquet，使用 v2 覆盖，动态替换单个分区并检查值、提交标记和暂存目录清理结果。 |
| [Iceberg 1.12.0](../../plugin/neofs/tests/ecosystem/IcebergCase.java) | HadoopCatalog 拒绝过期元数据。两个 JVM 基于同一版本竞争时只有一个成功。从当前快照移除文件后仍能读取历史快照。 |
| [Flink 2.3.1](../../plugin/neofs/tests/ecosystem/FlinkCase.java) | FileSource、已完成的 NeoFS 检查点、注入任务故障后的恢复和 FileSink 输出的 8,193 行有序记录。 |
| [Paimon 2.1.1](../../plugin/neofs/tests/ecosystem/PaimonCase.java) | 提交前的可见性、更新或插入、以同一写者身份重放、合并、删除和重新打开后保留的 768 个值。 |
| [Spark SQL 4.0.1 + Iceberg 1.12.0](../../plugin/neofs/tests/ecosystem/SparkIcebergCase.java) | 发布中断后检查两个各含 1,024 行的批次、所有键和值、快照继承关系及历史读取。 |
| [Flink 2.2.2 + Paimon 2.1.1](../../plugin/neofs/tests/ecosystem/FlinkPaimonCase.java) | 从已完成的检查点恢复流式写入端，检查提交身份、快照总数和仅追加表中的 4,096 行不同记录。 |

### 部署 Flink 适配器

Flink 2.3.1 默认的 Hadoop 可恢复写入器检查 URI 方案名，并要求 HDFS 类。需要可恢复的 FileSink 输出时，使用 [NeoFS 适配器](../../plugin/neofs/bindings/flink/README.md)。FileSource 和文件系统检查点可通过 Hadoop 桥接层使用限定路径。按部署的运行时版本选择构建配置。

```sh
./plugin/neofs/test-ecosystem.sh --suite flink --build-only
./plugin/neofs/test-ecosystem.sh --suite flink-paimon --build-only
```

Flink 2.3.1 使用 `plugin/neofs/build-ecosystem/flink/neofs-flink.jar`，Flink 2.2.2 搭配 Paimon 2.1.1 时使用 `plugin/neofs/build-ecosystem/flink-paimon/neofs-flink.jar`。仅安装与运行时匹配的适配器，并在提交客户端、JobManager 和每个 TaskManager 上同时提供 `neofs-hadoop.jar`、Hadoop 和匹配的 `flink-hadoop-fs`。每台主机都要提供 JNI 和 Blob SDK 库。配置本地绑定地址、限定的文件系统 URI，并为每个作业设置独立输出目录。流式作业应启用检查点。

[可恢复写入器](../../plugin/neofs/bindings/flink/src/main/java/io/kytestore/neofs/flink/NeoRecoverableWriter.java)在每个输出分片的同一目录使用隐藏文件。生成检查点时记录 inode、租约和已同步偏移量。恢复时撤销对应授权，删除未提交的后缀，核验续写位置。发布时使用精确目标且禁止覆盖的重命名。回复丢失后，同时核对 **inode 和长度**。只要保留的检查点仍可能引用隐藏文件，就应保留它们。适配器会在收到明确的繁忙或不可用错误时[重试创建目录](../../plugin/neofs/bindings/flink/src/main/java/io/kytestore/neofs/flink/MkdirRetry.java)。表提交仍由连接器负责。

### 解读恢复测试结果

两套联合测试在元数据重命名之前和之后、NM 接管期间以及重命名已成功但调用方丢失结果时注入故障。原属主恢复接管后，测试将两个 NM 冷重启，并在新的 JVM 中验证全部仓库。[故障矩阵](../../plugin/neofs/tests/ecosystem/README.md#table-commit-failures)和[控制程序](../../plugin/neofs/tests/ecosystem/commit_faults.py)列出了各阶段的预期结果。

进程退出状态应为零，`results.json` 中选定套件的结果应为 `PASS`。联合测试还应在 `faults.json` 中显示预期的属主变更，`fsck.json` 应显示全部四个分片离线检查通过。Spark 和 Flink 会有意记录任务失败。判断这些消息前先检查恢复后的行数据和检查点身份。文件系统检查通过后仍可能存在孤立的暂存文件，应按表格式的保留策略处理。

Spark 联合测试对每张表只安排一个写者。并发部署时，在重新提交结果不确定的追加操作前，用唯一批次 ID 核对提交状态。仅凭快照数无法识别批次。Flink 联合测试使用有界数据源，从已完成的检查点显式重启。投入生产前，应演练实际重启策略、检查点保留、网络故障及多机负载。

[返回目录](#contents) · [English](plugin-neofs.md#ch11)

<a id="ch12"></a>

## 12. 一致性与可靠性

### 成功返回意味着什么

| 事件 | 已经可以依赖的行为 | 应用仍需完成的操作 |
| --- | --- | --- |
| 异步请求已提交 | 调用方得到一个 Future。 | 检查完成状态和实际字节数。显式安排有依赖关系的请求顺序。 |
| 符合条件的独占覆盖写已完成 | Data Blob 追加已确认。新映射可能尚未向其他客户端发布。 | 检查每个操作结果，包括之后的同步或关闭。 |
| 挂载写入成功 | 同一挂载的其他句柄能看到写入内容。 | 协调重叠写。通过映射修改的脏页需要另行同步。 |
| 写入者成功同步或关闭 | 该屏障覆盖的、此前已确认的写入已经发布。 | 跨挂载交接时，等屏障成功后再打开。旧句柄需要重开，旧映射需要重建。 |
| 可变数据挂载点的路径 `stat` 成功 | 符合条件的文件或目录属性可能来自[元数据 TTL](#ch06) 内较早的查询。 | 轮询远端变更时使用 `--metadata-ttl-ms=0`。读取内容前，应等待发布屏障成功后再打开文件。 |
| 单次重命名提交成功 | 目标名解析到移入的 Inode。已打开的被替换文件仍指向原 Inode。 | 多文件检查点应在所有文件成功后才发布清单。 |

已有的原生读句柄若缓存了内联数据或 extent 映射，可能要等令牌刷新才看到变更。另一个挂载点的已有映射既不保证实时更新，也不提供快照隔离。交接映射文件时，先结束写入并检查 `msync(MS_SYNC)` 和 `fsync` 的结果，再由使用方重开文件并重新映射。追加、加锁和不可变数据集的要求见[挂载规则](#ch10)。

[检查点回归](../../plugin/neofs/tests/fuse/checkpoint.py)连续发布 24 个版本，每次让 16 个读任务打开新版本，并保留旧描述符和映射，直到删除最后一个名称。[挂载进程退出测试](../../plugin/neofs/tests/chaos/fuse_coherence.py)在下一份临时文件已同步、尚未重命名时终止发布进程。恢复时按已发布名称打开最近一次成功替换的版本，单独检查临时文件。仅凭临时文件存在无法判定发布成功。

### 发布写入与恢复未发布的尾部

![对齐的独占覆盖写可在 CS 追加确认后返回。MS 确认 Blob 长度，NM 随后提交新 Extent 并确认发布。](images/neofs/write_CN.svg)

1. NM 的 [Data Blob 管理器](../../plugin/neofs/src/storage/data_blob_manager.cc)可提前准备空 Blob。分配时在分片日志登记流与 SDK 成员。SDK 打开追加会话。新的写 Token 在此流上使用前需要 NM 确认。
2. 开启自动续约并持有独占句柄时，对齐的 4 KiB 整块写可延迟发布。SDK 追加恢复头和数据，头部标识 Inode、块和写入者。[队列](../../plugin/neofs/src/sdk/io/write_prefix.h)只聚合已到达且兼容的非重叠请求。内联转换、非整块写和共享写可能走同步路径。
3. SDK 在同一 Blob 句柄上按追加顺序调用 `SyncBlobMetaAsync`。只有连续且已确认的区间可以一起发布。NM 验证所有者、授权及前缀，使用受信 SDK 提供的 MS 确认位置，省去每次发布时再次查询长度。释放和恢复时仍检查实际长度。
4. [一次提交](../../plugin/neofs/src/storage/commit.cc)同时更新映射、存活字节数和流的 ACK 位置。ACK 指向第一个仍待发布的字节。重启时，所有者在隔离旧写入者后，从该位置读取 Data Blob 稳定的尾部并重放符合条件的记录。处理完之前该流不会被回收。若记录无效或实际末尾早于已提交前缀，应保留 Blob 和日志并排查。

[发布窗口](../../plugin/neofs/src/sdk/io/publish_window.h)允许每个流最多保留 8 个待确认回执和 8 MiB 未发布的用户数据。[一次发布](../../plugin/neofs/src/format/aligned_batch.h)最多描述 1,024 块（4 MiB）。[写入模块](../../plugin/neofs/src/sdk/io/data_writer.cc)按 5 ms 的定时机制检查，连续写中间片段可以保留到 100 ms 再调度发布。批量上限、换卷或同步屏障可提前触发。这些时间是调度阈值，高负载下前台仍可能等待窗口、前序确认或屏障。

### 跨分片事务决议

![分片 0 持久化决议。参与分片先准备，提交后应用，全部释放后才返回成功。](images/neofs/transaction_CN.svg)

**分片 0** 的所有者协调跨分片目录变更。**槽位 0** 是其 [17 个决议槽位](../../plugin/neofs/src/transaction/types.h)之一，串行执行移动及目录环路检查。符合条件的删除可使用槽位 1 至 16。未完成的移动可能阻塞另一次移动，但不会占满全部删除槽。涉及同一目录项或受影响子树的操作仍可能冲突。即使参与分片健康，分片 0 不可用时也无法发起新的协调变更。

[事务管理器](../../plugin/neofs/src/transaction/manager.cc)在参与分片准备前持久化准备状态。校验通过后先持久化提交决议，再应用变更。恢复流程释放未决的准备状态，继续完成已提交操作。[参与方回执](../../plugin/neofs/src/transaction/participant.cc)用来安全重放。决议回执丢失时必须重新加载决议。即使重命名已提交，调用方也可能收到 `OUTCOME_UNKNOWN`。重试前先核查源和目标的身份。参见[事务测试](../../plugin/neofs/tests/transaction/manager.cc)与[重启场景](../../plugin/neofs/tests/chaos/transaction_recovery.py)。

### 接管期间重试读取

![存活 NM 获得新 MS 租约并恢复分片，随后发布就绪状态。客户端刷新路由快照。](images/neofs/takeover_CN.svg)

[分片管理器](../../plugin/neofs/src/server/shard_manager.cc)撤下故障分片。成员丢失或分片撤下后，符合条件的 NM 计算临时分配。接管方须持有 MS 租约、恢复元数据和 Data Blob 尾部、复核分配并发布新租约序号。旧所有者无法沿用原授权。首选所有者恢复后需等待临时所有者排空并释放。参见[隔离分片恢复](#ch15)与[接管测试](../../plugin/neofs/tests/chaos/shard_handoff.py)。

路由变化可能导致缓存映射失效。路由缺失或执行前遭拒时，SDK 会短暂重试。应用应根据每个请求或批量操作中各项的结果分别处理。

| 读取结果 | 应用处理方式 |
| --- | --- |
| `UNAVAILABLE` 或 `IO_TIMEOUT` | 对无副作用的读取，在限定时间内加入随机抖动并退避，使用同一句柄从原偏移重试。收到 `BUSY` 时降低并发度。填充缓冲区失败不能视为 EOF。 |
| `CLOSED` 或 FUSE `ESTALE` | 丢弃失效的句柄及其输入缓冲区，显式获取新句柄。SDK 无法安全地按原名称自动重新绑定旧句柄。 |

处理文件时保存文件系统 ID、inode、预期版本和下一个未读字节的偏移量。使用 `OpenRead` 或 `FStat` 返回的 `FileInfo`，或对挂载点上的新描述符调用 `fstat`，与保存的身份比对。同一 inode 的内容也可能被原地修改，还需根据可信清单或校验和核实版本。两项检查都通过后，才能从保存的偏移量继续读取。如果最后一个链接已删除，或原名称已指向其他文件，停止读取并确认应使用的输入。参见 [NM 重启测试](../../plugin/neofs/tests/integration/tokens.cc)和[流切换测试](../../plugin/neofs/tests/chaos/handoff_client.cc)。

### 恢复写入者

1. 遇到 `BUSY` 时调用 `GetWriterLease`，确认原写入者已停止。独占原生写入者或 HDFS 写入者通常会自动续约 60 秒的文件租约。该租约与 NM 的分片租约分开管理。
2. 等待到期，或使用观测到的授权调用 `RecoverLease(path, lease.lease_id)`。该操作可能中断活跃写入者。恢复繁忙时用同一 ID 重试。旧追加会话或未处理的记录可能延迟恢复。
3. 遇到 `CONFLICT` 时重新检查当前 Inode 和授权。不要自动改为撤销新写入者。发布失败后停用受影响句柄，重新读取并核对预期字节，再打开新句柄。切勿盲目重放结果未知的写入。参见[条件恢复](../../plugin/neofs/README.md#recovering-an-abandoned-writer)和[写入故障注入](../../plugin/neofs/tests/chaos/writer_chaos.py)。

[返回目录](#contents) · [English](plugin-neofs.md#ch12)

<a id="ch13"></a>

## 13. 空间管理与垃圾回收

### 检查文件系统空间

若要设置 1 TiB 软目标，将 `--capacity-bytes=1099511627776` 加入**首次**执行的 `mkfs` 命令。零表示不设限。超过目标后剩余逻辑字节数保持为零，底层仍有空间时可以继续写入。请单独监控每台 CS 的可用空间。

| 问题 | 接口 | 解释 |
| --- | --- | --- |
| 用户逻辑数据有多大？ | `GetStatus` / Java `getStatus()` | `user_bytes` 汇总仍有名字的文件长度，包含空洞。硬链接只计一次，覆盖写不会累加。 |
| 汇总是否完整？ | `GetSpaceUsage` / `neofs_get_space_usage` / Java `getSpaceUsage()` | 检查分片覆盖、过期数与报告年龄。不完整的结果中可能含有旧值。 |
| 当前可达空间有多少？ | `StatFS` / `FStatFS` | `meta_bytes + data_bytes` 包含已发布元数据和扣除已确认丢弃区间后的 Data Blob 字节数。`FStatFS` 还校验文件租约。 |
| 这些数据占用多少物理空间？ | `GetSpaceUsage` | `meta_physical_bytes + data_physical_bytes` 按页取整并计入副本，估算可达数据的物理占用。排除超级块、未发布写入、孤立和已退役的 Blob。 |
| GC 积压多少？ | `GetSpaceUsage` | 可达 Blob 中的 `obsolete_data_bytes` 加上已退役 Blob 的 `pending_gc_bytes`。二者均为单副本字节数，各计一次。 |
| 底层目录统计了什么？ | Blob SDK `GetNamespaceUsage` | 独立扫描名称，可能计入未清扫的 Blob 和已发布末尾以内已丢弃的空洞。 |

各 NM 默认每 60 秒定期将分片绝对值上报给分片 0 的所有者。[汇总表](../../plugin/neofs/src/space/registry.h)检查租约序号和报告序号，重复报告无法刷新采样时间。新所有者依靠新报告重建汇总。汇总不完整时，`GetStatus`、`StatFS` 和 `FStatFS` 返回 `UNAVAILABLE`。通过 `GetSpaceUsage` 查看覆盖情况，使用总量前检查 `Complete()`。

SDK 最多缓存完整报告 30 秒。`GetSpaceUsage(usage, 0)` 和 `StatFS` 绕过该缓存，但不会强制各分片重新采样。已发布的变更可能到下个报告周期才可见。参见[空间测试](../../plugin/neofs/tests/space.cc)和[报告定义](../../plugin/neofs/README.md#filesystem-space-reports)。

### 跟踪失效 Extent 的回收

![清理器依据存活引用和可用空洞，在整 Blob 退役、Discard 和搬迁之间选择。](images/neofs/reclaim_CN.svg)

假设两个文件共享一个 Data Blob。覆盖其中一个文件会追加新记录，发布映射后原记录才失效。删除最后一个名字会减少用户字节数，但被打开句柄保留的 Inode 仍可能拥有有效区间。删除一个名字不能据此删除另一个文件的数据。

[删除或替换](../../plugin/neofs/src/index/unlink.cc)最后一个名称时，如果文件仍有普通读者，属主在同一次提交中为该 inode 写入一个孤儿标记。通过协调事务删除普通文件的最后一个链接时，即使没有读者，也会写入标记。重放后，属主可将旧映射保留 [3 秒](../../plugin/neofs/src/lease/readers.h)。这段时间会延迟回收，旧句柄仍然失效。

读者保护结束后，[后台维护](../../plugin/neofs/src/index/handles.cc)会移除标记。若无其他句柄保留该 inode，属主在同一次提交中释放不超过 4 KiB 的文件映射，将更大的文件排队分批清理。没有孤儿标记时，删除最后一个链接或移除最后一条持久保留记录可立即清理的文件上限为 1 MiB。最后一个读者关闭文件后，空间可能不会立即释放。

[FUSE 释放请求排队](#ch10)时，清理可能推迟到 NM 收到请求或读租约到期。单纯缓存名称不会延迟空间回收。

1. **退役。** [GC 策略](../../plugin/neofs/src/gc/policy.h)优先选择无存活引用的 Blob。所有者将候选退役，在有效租约保护下发布检查点，之后再清扫失效存储。尚待恢复的写入流受到保护。
2. **区间丢弃。** 对已封存且无写授权的 Blob，若后端支持，[清理器](../../plugin/neofs/src/gc/cleaner.cc)可提交至少 4 MiB 的精确失效区间。执行前复核区间仍在空洞内，并检查所有权。只有已确认的 Discard 才会减少估算值。Blob 长度不变。MS 调度物理回收，CS 随后释放符合条件的完整分配单元。
3. **搬迁。** 对其他部分存活的候选，常规后台选择一般要求至少四分之一字节已失效。在本轮扫描范围内优先选择存活比例低的候选。所有者核对 Extent 引用，复制存活数据并提交新映射。搬迁期间要为新旧数据同时留出空间。参见[丢弃回归测试](../../plugin/neofs/tests/discard.cc)和[崩溃测试](../../plugin/neofs/tests/chaos/discard_chaos.py)。

元数据 GC 依据已发布的 KyteTree 根和 WAL 判断可达性。新检查点可能继续引用旧 Meta Blob 中的页。只有所有者可以判定旧段何时不再可达。恢复期间保留整个引用集合。

### 容量规划

1 TiB 无空洞的外部文件内容，仅三副本就约需 3 TiB。还须计入元数据、记录头、页取整、检查点重叠、修复与 GC 余量。持续覆盖写时检查每块盘的可用空间。仅当报告完整且 `user_bytes` 非零时，用物理占用估算值除以它得到空间放大倍数。稀疏空洞可能使该比值偏低。估算下降时磁盘可用空间未必同步上升，应对照 [CS 磁盘指标](cluster-admin.md#read-the-capacity-dashboard)。

[返回目录](#contents) · [English](plugin-neofs.md#ch13)

<a id="ch14"></a>

## 14. 监控与可观测性

### FUSE 请求调度耗时

打开 `--profile-dispatch=true` 后，正常卸载时标准错误流会输出 [`NeoFS dispatch`](../../plugin/neofs/bindings/fuse/dispatch_profile.cc)。`phase` 按接收、处理、等待和回复统计调度线程各阶段的墙钟时间，嵌套操作只计一次。`poll` 包含空闲时间。`capacity` 记录[元数据队列](#ch10)存储空间耗尽时调度线程的等待时间。可与 `submit_ns` 对照。后者包含请求等待执行槽的时间，此时调度线程仍可处理其他请求。

`op` 按异步操作累计纳秒数。用各阶段的总时间除以非零的 `jobs` 可得均值。`execute_ns` 包括 SDK 和 RPC，`ordered_min_ns` 是 `ready_ns` 中能确定由回复顺序造成的等待下限。读请求单独统计到回调入口的 `callback_ns` 和回复内核的 `reply_ns`。任务之间可以重叠，不能与调度线程耗时相加。详见[指标定义](../../plugin/neofs/bench/README.md#profile-fuse-dispatch)。

首次读取时可在同一台 Linux 客户端[联查内核与挂载进程](../../plugin/neofs/bench/README.md#trace-one-cold-fuse-read-pass)。`open_first_receive` 从系统调用入口计到挂载进程首次收到请求。`open_handoff` 累加该次打开中文件查找、属性查询和打开等请求的交付时间。`read_execute` 从提交异步读取计到进入回调。元数据窗口满时可能同时延迟 OPEN 和 READ 的接收。`*_capacity` 记录与暂停接收重叠的时间，已包含在 `*_handoff` 中。请将采样结果与关闭采样的性能基线分开。

### 接入 Prometheus 和 Grafana

1. 在每个 NM 上启用可达的回环或内网 IPv4 监听地址。[三台 NM](#ch07) 中第一台使用 `--metrics-ip=10.0.0.11 --metrics-port=9109`。默认端口 0 表示关闭。仅需只读浏览和热力图时才加 `--inspect=on`。限制为管理网络访问。此端口**不提供身份验证**。检查接口会显示名称、路径和存储位置，不返回文件内容或内联字节。也要保护 HTTP 日志。
2. 在 Linux x86-64 上从仓库根目录运行 `./build_admin_server.sh --with-monitoring`。解压软件包，使用独立的 PostgreSQL 数据库和 CO RPC 种子地址[部署 AdminServer](cluster-admin.md)，启用监控并填写浏览器访问地址。[监控包](../../adminserver/README.md#deploy)包含 Prometheus 和 Grafana OSS。要查看 Blob 与磁盘详情，需为 MS 和 CS 配置可达的仪表板地址，例如在第一台 CS 设置 `--dashboard-address=10.0.0.21 --dashboard-port=9810`。同一主机上每个进程应使用独立的管理端口。
3. 进入解压后的安装目录，确认各 `/metrics` 响应均以 `# EOF` 结尾。使用与 `serve` 相同的状态目录注册**所有**可能接管的 NM。此命令会替换整个 NeoFS 目标列表。单 NM 部署仅填写 `10.0.0.10:9109`。

```sh
curl -fsS http://10.0.0.11:9109/metrics | tail -n 1
./bin/kytestore-admin plugin-targets --plugin neofs --state admin-data \
  10.0.0.11:9109 10.0.0.12:9109 10.0.0.13:9109
```

等待两个 15 秒周期以完成发现和采集。Prometheus 任务 `kytestore-neofs` 监视 `admin-data/plugin-targets/neofs.json`。外部 Prometheus 可直接采集这些 HTTP 端点的 `/metrics`。SDK 不自行监听。应用可在该路径以 OpenMetrics 1.0 格式暴露 `Client::GetMetricsText`、`neofs_get_metrics_text` 或 `NeoFileSystem.getMetricsText()` 的结果，并将端点加入目标列表。

对比同一时段内 [`GetClientStats()`](../../plugin/neofs/include/neofs/sdk/statistics.h) 的计数增量。`extent_cache_hits` 统计命中的读取区间，包括内联数据命中。`data_blob_reads` 统计 SDK 读取外部数据的调用次数。`peer_rpcs` 包含重定向和重试。缓存命中可省去映射查询，读取 Blob 仍可能耗时。

[NM 计数器](../../plugin/neofs/src/server/rpc_telemetry.cc)分别记录 RPC 次数和处理项数。`kytestore_neofs_rpc_requests_total` 统计已完成的请求，包括失败请求。`kytestore_neofs_nm_stat_nodes_total` 统计成功 `StatNode` 回复的结果行数，包括批内单个名称查询失败的行。`kytestore_neofs_nm_closed_tokens_total` 按令牌统计成功关闭的数量。在无错误的时段内，用各项计数增量除以对应的 `stat_node` 或 `close` RPC 次数增量，可得到每次 RPC 的平均项数。分母为零时跳过。

[卸载日志](../../plugin/neofs/bindings/fuse/mount.cc)中，`cached_entries` 统计授予正向名称 TTL 的回复次数，`retirements` 统计提交失效通知的旧名称数，`open_revalidations` 统计要求重新解析路径的打开次数。授予缓存有效期不代表发生了缓存命中。可对比多轮读取中每个文件的 `lookup` 和 `getattr` 次数。Linux 自行完成的请求不会到达 FUSE。请另行检查[页面复用和完成通知计数](#ch10)。

### 检查文件或目录

打开 **Plugins → NeoFS**（`/plugins/neofs`）。在 **Filesystem** 中对照已保存的超级块信息核对集群 ID、命名空间和文件系统 ID。控制台显示实际采集的数据。下文的地址和路径均为示例，请输入当前部署中存在的路径。

| 视图 | 操作 | 如何解读 |
| --- | --- | --- |
| **Storage capacity** | 查看 **Current**、**Space breakdown**、**History** 和 **Shard heatmap**。点击分片色块。 | 分片缺失、重叠或样本过期会使汇总无效。检查[容量与回收](#ch13)。热力图每页最多比较 64 个分片。 |
| **NM & Shards** | 按分片 ID 筛选。点击 NM 端点查看历史，或在分片索引选择 **Files**、**Directories** 和 **Meta Blob**。 | 检查现任所有者、本地 inode 列表和日志头。链接数为零的 inode 可能仍有打开的句柄或等待清理。 |
| **File browser** | 点击 **Browse /**，打开目录并使用 **Parent** 或 **Next**。**Filter this page** 仅搜索当前页。 | **Name shard** 存储目录项，**Home shard** 管理 inode。移动文件或创建硬链接后两者可能不同。**On open** 表示打开时才远程查询大小。 |
| **Inspect path** | 输入绝对文件路径，如 `/train/part-0001`，点击 **Inspect path**。核对 NM、inode、链接数和文件长度。 | 空文件、内联内容和稀疏空洞没有对应的 Data Blob 字节。重命名或所有者变化后重新解析。 |
| **Extent map** | 选择覆盖目标文件偏移的区间。进入其 Data Blob 并核对 **Payload offset**、**Record start** 和 **Stored**。 | 载荷位于记录头之后。**Open Blob inspector** 定位到载荷首字节所属的 Chunk Group。核对副本绑定和 UID，用 **Check** 查看指定副本，再从 **Topology** 打开对应磁盘。 |

[目录页](cluster-admin.md#browse-neofs-files-and-extents)最多显示 24 项。空页也可能有 **Next**。直接查询最多支持 4,096 字节和 256 个路径分量。更深的路径可逐层浏览。授权过期后等待下一轮采集，点击 **Refresh view** 并重新查询。[Blob 检查](cluster-admin.md#inspect-a-blob)显示副本放置和某一时刻的 CS 状态。文件内容需单独校验。

#### 示例文件系统排查过程

以下 AdminServer 截图来自独立测试环境。排查时请先核对实际 Namespace 和文件系统 ID。

![容量页面展示 12 个上报分片、逻辑大小、估算物理空间、GC 积压和分片热力图。](images/neofs/admin-capacity.png)

本例中 12 个分片的报告均有效。8.72 MiB 的逻辑文件对应约 30.54 MiB 物理占用。点击热力图中高亮的分片 10，可查看哪些文件造成数据集中。

![根据路径定位分片 10 的 Inode 65546，查看文件偏移 512 KiB 对应的 Data Blob。](images/neofs/admin-file.png)

文件偏移 524,288 处的 Extent 对应的数据起点为 12,566,664，记录头在该位置之前。通过 **Open Blob inspector** 按数据起点定位，再核对三个副本的放置情况。副本符合放置条件不代表数据内容已经通过校验。

### 解读仪表板与设置告警

点击 **NeoFS metrics** 或 **Metrics → NeoFS** 打开 [Grafana 面板](../../adminserver/monitoring/neofs.json)。按文件系统和 NM 筛选。在同一时间段对比 **NM handler P99**、**NM WAL admission**、**NM Peer concurrency**、**NM Blob RPC pressure** 和 **NM queue and publication latency**。处理时间不含客户端网络耗时和直达 CS 的数据传输。后者应查看 SDK 指标。

以下 PromQL 示例使用五分钟窗口。第一条按操作计算处理耗时 P99，单位为秒。第二条统计服务故障次数。正常的未命中和冲突也计入 `kytestore_neofs_rpc_errors_total`。批量操作应另查逐项状态。

```promql
histogram_quantile(0.99, sum by (cluster_id, namespace_id, filesystem_id, nm_id, op, le) (
  rate(kytestore_neofs_rpc_latency_seconds_bucket{job="kytestore-neofs"}[5m])
))

increase(kytestore_neofs_rpc_faults_total{job="kytestore-neofs"}[5m]) > 0
```

以下为告警建议，请按负载和监控系统调整。始终单独检查采集目标是否缺失。指标序列消失可能掩盖所有者故障。

| 信号 | 首要操作 |
| --- | --- |
| `up{job="kytestore-neofs"} == 0` 持续两轮，或预期实例消失 | 检查目标注册、监听端口、网络和进程。区分采集故障与所有权故障。 |
| `kytestore_neofs_nm_isolated_shards > 0` 或 `kytestore_neofs_nm_topology_current == 0` | 执行[在线诊断](#ch15)，检查 CO 并确认受影响分片及其租约序号。 |
| `kytestore_neofs_space_complete == 0` 或本地样本年龄达到三个上报周期 | 使用汇总值前检查分片 0、上报失败和在线分片覆盖情况。 |
| `kytestore_neofs_nm_wal_queue_waiters > 0` 持续且 P99 上升或发布失败增加 | 对比准入延迟、组大小、同步耗时和 CS 错误。增加并发前检查租约。 |
| `kytestore_neofs_local_gc_backlog_bytes` 和积压时长同时上升，或 CS 可用字节下降 | 检查打开的句柄、Discard 进度、物理回收和磁盘水位。 |

### 关联日志与跟踪记录

通过服务管理器保存标准输出和标准错误。按命名空间、NM、Peer、分片、租约序号、操作与时间关联。启用指标或跟踪后，`nm_rpc stage=handle` 记录耗时至少 100 毫秒的 RPC 和顶层服务故障，按各操作分别限频。显式采样不受此限。短时诊断后应恢复原配置。

- NM 设置 `--trace-every=100` 可采样元数据请求和 `nm_write stage=group`。对比排队时间总和与每组应用、提交时间。零关闭采样。
- 在 SDK 和 NM 环境设置 `NEOFS_DIRECT_TRACE_EVERY=100` 可跟踪直写。跟踪空间 RPC 时，在 SDK 设置 `NEOFS_SPACE_TRACE_EVERY=100` 并启用 NM 采样。按序号匹配 `sdk_space` 和 `nm_space`。客户端缓存命中不会产生 RPC。

[返回目录](#contents) · [English](plugin-neofs.md#ch14)

<a id="ch15"></a>

## 15. 运维与故障排查

### 检查 NM 所有权和上报状态

先在安装 Python 3.9 以上版本的管理主机运行 [`neofs_doctor`](../../plugin/neofs/tools/neofs_doctor.py)。提供**同一个文件系统**的全部 NM 内网或回环 IPv4 [监控端点](#ch14)。工具只读 OpenMetrics，无需 CO 或 Blob 凭据。以下调用任选其一。仅当目标文件只列出了这些 NM 且不含应用 SDK 时才使用该文件。

```sh
neofs_doctor 10.0.0.10:9109
neofs_doctor --json 10.0.0.11:9109 10.0.0.12:9109 10.0.0.13:9109
neofs_doctor --json --targets-file admin-data/plugin-targets/neofs.json
```

| 退出码 | JSON 状态 | 下一步 |
| --- | --- | --- |
| 0 | `current` | 每个分片都观察到一个所有者。本地样本和分片 0 的唯一全局报告完整且未过期。对照基线检查接管数、WAL 等待数与 GC 积压。 |
| 1 | `degraded` | 检查 `issues`、`missing`、`overlapping` 和 `nodes[endpoint].isolated`。一个上报周期后复查。仅超过软容量仍可写入。 |
| 2 | `incomplete` 或命令行错误 | 检查 `failures` 和标准错误。核对地址、重复 NM、文件系统身份、HTTP 响应和插件版本。参数无效时可能不输出 JSON。 |

采集可能跨越所有权交接。在判定中断前先核对实际目标列表。积压时长取当前已挂载分片中观测到的最长连续非空时间。旧版 NM 可能缺少 GC 指标。健康报告不能证明数据可读、各副本完好或特定写入租约已经到期。

### 恢复被隔离的分片

1. 保存 `NeoFS shard isolated` 日志中的命名空间、分片、Peer、租约序号、原因和状态。关联 MS 续租、日志、存储和检查点错误。核对 `kytestore_neofs_shard_isolation` 及在线诊断的分配结果。原 NM 记录隔离时，备用 NM 可能已正常接管。
2. 在存活的 NM 上查找 `NeoFS ready`，检查是否有 `role=takeover`。候选者发现空缺后先等待三秒再尝试恢复。`NeoFS position pending` 表示等待重试 CO 更新。`mount deferred` 可能表示原 MS 授权仍有效。无关分片仍可工作。分片 0 不可用时，跨分片决策和全局上报可能中断。
3. 处理根因。怀疑损坏时停止写入，保留现场，安排下文的离线检查。不要删除租约或 Blob、强制释放租约或重跑 `mkfs`。在本次注册期间，被隔离的分片仍受阻。如果整个 NM 已退出，另查批量续租失败、CO 注册丢失和剩余健康分片。
4. 按原布局重启受影响的 NM。为其余分片预留中断时间。确认新 Peer、`role=preferred`、更高的租约序号、分片完整覆盖和报告更新。读回已知数据，恢复修改前逐项对照已提交状态核实 `OUTCOME_UNKNOWN`。参阅[接管与写入者恢复](#ch12)。

### 离线检查已发布的元数据和文件数据

[`neofs_fsck`](../../plugin/neofs/src/fsck/check.cc)读取已发布的元数据和所有存活数据区间。请安排维护窗口，预留存储带宽和本地临时空间。它不会获取分片租约、更新日志头、修复尾部或删除 Blob。

1. 停止生产者，检查同步和关闭结果，卸载并停止所有客户端。禁用 NM 自动重启，停止该命名空间的**全部 NM**。保持 CO、MS 和 CS 运行。崩溃后等待 MS 授权过期。
2. 使用匹配版本的检查程序。默认预算为 2 核、1,024 MiB。`--dump-config=json` 显示派生的 `max-inodes`，按有效内存预算的四分之一除以每个不同 inode 的 128 字节估算。若跨分片统计超过上限，可增大 `--memory-mib`。
3. 在新报告目录中保存 JSON、标准错误和退出码。第一条命令只检查配置。

```sh
neofs_fsck --coordinator=10.0.0.10:9000 --namespace=10 --dump-config=json
rc=0
neofs_fsck --coordinator=10.0.0.10:9000 --namespace=10 >fsck.json 2>fsck.log || rc=$?
printf '%s\n' "$rc" >fsck.exit
cat fsck.exit fsck.json
```

| 退出码 | JSON 结果 | 含义与操作 |
| --- | --- | --- |
| 0 | `clean` | 所有已发布分片通过检查。复核 `candidates` 和 `counter_drift`，然后重启所有者并验证读取。 |
| 1 | `corrupt` | 稳定视图中存在不变量或校验和错误。保留数据与日志，恢复写入前调查 `stage`、`shard`、`inode`、`blob` 和 `offset`。 |
| 2 | `incomplete` | 所有者仍在线、日志头变化、分片从未发布、读取失败或资源受限。消除原因后重新完整检查。参数无效也返回 2。 |
| 3 | `recovery_required` | 存在未决事务记录或持久化的写入授权。让 NM 按正常流程取得新授权并完成恢复，再停止所有者并重新检查。 |

检查程序重放 KyteTree 检查点和 WAL，检查祖先关系、链接、句柄引用、上传、待回收项、回收记账和记录地址，再次核对租约序号、日志头 ID 和长度。已发布的日志头在第二次检查时仍缺失表示损坏。未决命名空间操作会推迟全局链接判定。通过检查只覆盖已发布状态，无法证明每个副本或业务载荷均正确。

`unpublished_records` 统计在 Data Blob 中可见但 NM 尚未确认的记录。超过 Blob 已发布 EOF 的字节只能通过正常恢复发现。`candidates` 可能包括预分配段和待回收对象。**切勿手动解除这些对象的链接。** `counter_drift` 表示参考计数器与 inode 扫描结果不符的分片数。检查失败时计数可能不完整。

### 排查吞吐量与恢复问题

若共享文件会合卡住，先确认所有进程使用同一卷、本次作业独有的路径和相同的锁类型。检查挂载日志中的 `NeoFS FUSE lock cache refresh failed`，记录 inode 和 errno。出现该消息时，请按[锁的生命周期](#ch10)关闭出错描述符及其副本，在重试前核对已发布记录。不要直接清空仍有进程使用的会合文件。

使用 [`GetClientStats()` 和 `GetStats(shard, out)`](../../plugin/neofs/include/neofs/sdk/statistics.h) 对比同一负载时段内的计数器增量。进程重启或所有权交接前后分开统计。将时间、版本、相关 ID、生效配置、最终状态和原因与[日志及指标](#ch14)一同保存。

| 症状 | 诊断与恢复 | 验证 |
| --- | --- | --- |
| 未出现 `NeoFS ready` | 检查 `stage=initialize`、`read_superblock` 和 `peer_open`。核实 CO 种子、MS 就绪状态、命名空间、布局和重复所有者。注册直接返回 `CONFLICT` 可能表示已有在线所有者。 | 原超级块匹配，每个分片有一个就绪所有者。 |
| `BUSY` 或 RPC P99 偏高 | 检查 SDK 的 `rejected`、`queue_rejected`、`write_rejected`、NM Peer 限流、FIFO 延迟和 WAL 等待数。减少在途调用或批次大小。 | 在同等请求负载下比较完成数、拒绝数和 P99。 |
| FUSE 并发增加后吞吐不再增长 | 对比调度线程 CPU、`capacity`、`queue_ns`、`ready_ns` 和 NM 耗时。若排队增加，先降低读取并发度。 | 关闭计时并复测文件数/秒和 P99，确认没有拒绝请求。 |
| 路径仍显示旧大小或旧权限 | 检查挂载 TTL 和 `open_revalidations`。等写入方关闭后重新打开，用 `fstat` 核对。如需轮询，请使用 `--metadata-ttl-ms=0` 重新挂载。 | 通过新描述符核对已发布的 inode、大小及内容。 |
| `extent_cache_hits` 较多但读慢 | 检查 `data_blob_reads`、`data_blob_bytes`、CS 延迟、客户端 CPU 和网络。对照 `extent_invalidations` 检查 `token_failures`、并发写和所有权变化。将 `data_blob_retries` 与 GC 对照。 | 校验数据、最终状态和吞吐量。另查 NM 的 `page_reads`、`page_hits` 和 `content_ranges`。 |
| 元数据提交或检查点缓慢 | 比较 `appended_bytes`、`syncs` 和 `sync_us`。同步成功时计算每次成功同步的新增 WAL 字节。单独检查 `collections`、`copied_bytes` 和 `cleaning_us`。 | 缓解存储压力后比较同步耗时和检查点开销。 |
| 直写或分配慢 | 比较 `direct_appends`、`direct_syncs`、`direct_publishes`、`direct_prefetches` 和 `direct_prefetch_hits`。检查可放置的 CS 磁盘与 NM 的 `data_ready`、`data_writing`、`data_unpublished`。空闲分片的预留量可以为零。 | 检查最终 `FSync` 和关闭结果，重新打开并读回。 |
| 重启慢或写入者恢复返回 `BUSY` | 比较 `replay_bytes` 和 `recovery_page_bytes`。按分片和 Blob 匹配 `recovery_wait` 与 `recovery_stage`。检查旧会话并按[写入者恢复](#ch12)处理。 | 确认暂存位置达到 EOF 且日志已提交后再采用恢复长度。 |

[启动发现](../../plugin/neofs/src/format/bootstrap.h)遇到暂时错误时，SDK 初始化和超级块读取合计最多尝试 13 次，退避等待合计最多 15.15 秒，另计 RPC 时间。[Peer 注册](../../plugin/neofs/src/peer_bootstrap.h)只重试已确认的事务中止（`BUSY` 的原因为 `CONFLICT`）。这些重试不会重放文件系统修改。

仅在独立的临时文件系统上使用 [API 负载工具](../../plugin/neofs/bench/README.md)，它会创建和删除文件。提交与数据路径的测量方法见[性能测试步骤](#ch16)。

[返回目录](#contents) · [English](plugin-neofs.md#ch15)

<a id="ch16"></a>

## 16. 性能基准测试

使用 `neofs_fio` 在已有的测试文件系统上比较应用的 IO 路径，使用 `bench.sh` 测量小文件导入性能，使用 `nm_bench` 单独测量元数据发布性能。下文列出各次历史测试的构建版本、硬件和工作负载。自行测试时也请记录这些信息和验证结果。

### 比较原生和挂载 IO

[`neofs_fio`](../../plugin/neofs/bench/fio/main.cc) 是 NeoFS 软件包内独立运行的 Linux 程序，无需另装 fio。它通过 C++ SDK、挂载点上的系统调用和共享映射，按相同的文件布局与访问顺序执行测试。所有引擎都由 SDK 准备和校验文件。请使用测试命名空间，为副本和延迟回收预留足够空间。程序将专用目录 `/neofs-fio-*` 的名称输出到标准错误流。测试成功后会自动删除这些目录。如果测试失败，先检查原因再清理。

#### 运行对比测试

启动[可写挂载](#ch10)并保持运行。另开一个 Bash 终端，进入仓库根目录，使用相同的 Coordinator 和命名空间。连接远端 Coordinator 时，挂载进程和基准测试进程均应通过 `--ip` 指定集群可达的客户端 IPv4 地址。根据主机资源分别调整两个进程的预算。每次只运行一个测试进程。

```bash
set -e
mount_path="$HOME/neofs"
mountpoint -q "$mount_path"
bench=(output/neofs/bin/neofs_fio --coordinator=127.0.0.1:9000 --namespace=10
       --cpus=6 --memory-mib=12288 --engine=all --mount-target="$mount_path"
       --jobs=8 --files=8 --file-mib=4)
"${bench[@]}" --check-config
for seed in 42 43 44; do
  "${bench[@]}" --seed="$seed" --bs=4096 --rw=randread --advice=random --operations=512 --passes=2
  "${bench[@]}" --seed="$seed" --bs=4096 --rw=randwrite --operations=192
  "${bench[@]}" --seed="$seed" --bs=65536 --rw=randread --operations=48 --passes=2
  "${bench[@]}" --seed="$seed" --bs=65536 --rw=randwrite --operations=32
done
```

| 设置 | 作用 |
| --- | --- |
| `--engine=sdk`、`fuse`、`mmap`、`all` | 分别使用原生 `PRead/PWrite`、挂载点上的 `pread/pwrite`、`MAP_SHARED`，或按此顺序依次运行三种引擎。挂载测试会核对文件系统类型、inode 编号和文件大小。只运行 SDK 测试时无需挂载。 |
| `--writer-mode=shared`、`exclusive`、`both` | 默认为 `shared`。`exclusive` 和 `both` 仅适用于 `--engine=sdk` 下的写入测试。这些选项不会改变挂载点的写租约。 |
| `--rw=read`、`write`、`randread`、`randwrite` | 顺序或随机访问**预先写入数据的文件**。写入会覆盖已有区间。测试不含创建和追加。 |
| `--bs=4096` 或 `65536` | 对齐读写的字节数。每次读取均校验全部数据。一次较大的映射读取可能引发多次缺页。 |
| `--jobs` 和 `--files` | 每个任务同时只执行一个操作。任务数为 1–128，且必须是文件数的整数倍。设为 `--files=1` 可测量共用单文件时的竞争。每轮各任务的偏移互不重叠。 |
| `--file-mib` | 每个文件的逻辑大小，单位为 MiB。每种引擎的合计大小上限为 16 GiB。先确定文件大小，再选择操作次数。 |
| `--operations` 和 `--passes` | 每轮每个文件的操作次数，零表示遍历整个文件。可运行 1–32 轮。各轮复用已打开的描述符和相同的偏移。 |
| `--advice=normal`、`random`、`sequential` | Linux 的 `posix_fadvise` 或 `madvise` 提示。比较顺序访问时使用常规预读。原生 SDK 忽略此提示。 |
| `--cache-extents` | 配置基准测试进程的 SDK。测试 extent 缓存时，需单独设置挂载进程的选项。 |

#### 比较写租约

使用相同的原生定位写入调用比较写租约模式。以下命令需要已运行的文件系统，无需挂载。

```bash
output/neofs/bin/neofs_fio --coordinator=127.0.0.1:9000 --namespace=10 \
  --cpus=2 --memory-mib=4096 --engine=sdk --rw=randwrite --writer-mode=both \
  --bs=4096 --jobs=8 --files=1 --file-mib=32 --operations=1536 --seed=42
```

选用 `both` 时，工具在每种模式开始前将同一组 inode 的数据恢复到初始状态，并重放相同的偏移序列。偶数种子先测试共享写，奇数种子先测试独占写。写入同一文件的所有任务共用一个打开的句柄。两种模式均通过整文件校验后才输出成对结果。4 和 64 KiB 的完整组合见[写租约对比脚本](../../plugin/neofs/bench/README.md#compare-shared-and-exclusive-sdk-writers)。

共享写入方要等待每个已接受的请求组完成发布。独占写入方执行对齐的整块 `PWrite` 时，数据追加后即可返回，由后台发布映射。请比较计入最终同步的 IOPS。两种模式下单次调用的延迟对应不同的确认时点。可见性规则见[发布与恢复](#ch12)。

#### 复现挂载写入对比测试

在仓库根目录运行 [`compare_mount.py`](../../plugin/neofs/bench/fio/compare_mount.py)，挂载点应可写且指向同一测试文件系统。示例采用五台主机测试中的客户端预算。请单独设置挂载进程的预算。跨主机运行时，填入实际 Coordinator 地址，并通过 `--ip` 指定集群可达的客户端地址。

```bash
set -e
mount_path="$HOME/neofs"
mountpoint -q "$mount_path"
results=$(mktemp -d)
for run in 1 2 3; do
  python3 plugin/neofs/bench/fio/compare_mount.py output/neofs/bin/neofs_fio \
    --mount-target="$mount_path" --full --coordinator=127.0.0.1:9000 \
    --namespace=10 --cpus=16 --memory-mib=8192 >"$results/run-$run.jsonl"
done
printf '%s\n' "$results"
```

每次运行包含八种组合，轮换最先执行的引擎。使用种子 42，八个任务分别对一个或八个文件执行 4 或 64 KiB 的随机或顺序覆盖写。启用 `--full` 后，每轮覆盖整个数据集，16 MiB 数据集使用 4 KiB 块，64 MiB 数据集使用 64 KiB 块。各引擎分别使用新建文件，关闭文件后通过 SDK 重新打开并核对 inode。成功运行一次，两种引擎共输出 48 条 JSON 记录，标准错误流显示三轮 IOPS 的中位数。

要得到与下表相同的样本数，按引擎和测试组合汇总三次运行中的九轮数据。分别取九个 IOPS 值的中位数和九个单轮 P99 值的中位数。需要对照旧版客户端时，只在其中一次运行中加上 `--baseline-mount=/path/to/old-mount`。使用兼容的客户端，将同一文件系统挂载到另一个可写挂载点。这样每种组合会多出三轮基线数据。

#### 解读结果

标准输出中的每条 JSON 记录对应一轮测试。各引擎使用由 SDK 写入初始数据并完成同步的新文件。准备、打开、关闭和写后最终校验都在计时区间之外。`writer_mode` 记录已确认的 SDK 写租约模式，读取测试和挂载引擎的值为 `null`。最后一轮写入结束后，工具通过 SDK 重新打开每个文件，校验全部内容，包括未修改的块。请同时保存输出和进程退出状态。

* `iops` 和 `mib_s` 按总耗时计算。写入总耗时包含每个文件的最终 `fsync`，映射写入还包含此前的 `msync(MS_SYNC)`。`submit_ms` 和 `sync_ms` 分别记录执行操作和最终同步的耗时。
* `p50_us`、`p95_us` 和 `p99_us` 测量单次调用的延迟，读取包含数据校验，映射写入包含内存复制和可能发生的缺页。它们不计入最终同步。比较完整写入负载时应使用总耗时。
* `sdk_appends`、`sdk_syncs` 和 `sdk_publishes` 分别统计计时区间内的 Data Blob 追加次数、MS 确认的长度更新次数和 NM 确认的发布组数。各阶段耗时（`sdk_append_us`、`sdk_sync_us`、`sdk_publish_us`）可能重叠，不能相加作为实际总耗时。
* 这些计数器以及 `sdk_read_rpcs` 和 `sdk_extent_hits` 只反映测试进程内的 SDK。分析挂载 IO 时应查看挂载进程的[计数器](#ch10)。
* 新 inode 的**客户端文件页**起初未缓存。元数据服务和底层存储可能已将数据缓存在内存中。工作集能放入内存时，可在相同偏移重复测试，观察页面复用效果。

在单独的 [SDK 直连 IO 测试](../../plugin/neofs/bench/README.md#direct-io-trial)中，[`neofs_trial`](../../plugin/neofs/bench/trial.cc) 计算随机写和顺序写吞吐量时均包含最终的 `FSync`，并通过 `final_fsync_us` 记录最终同步的总耗时。单次调用和异步结果完成时间的直方图不包含这次同步。评估检查点能否在期限内完成时，请比较完整耗时。

### 性能实测

下表仅记录列明版本和机型的历史实测。评估新版本时，请在目标硬件上重新测量。区分首次读取与可能命中客户端页缓存的重复读取。

#### 五节点本地 NVMe 集群的训练与并行读写

2026-12-26 的实测版本基于 `b5d7c7a`，包含 FUSE 文件锁交接修复。挂载程序、`neofs_training`、`neofs_fio` 和 NM 的 SHA-256 前缀依次为 `d6c5dbd64d26`、`766ecee0186e`、`4db43bf118ec`、`7765c33e81c7`。主机位于阿里云同一可用区，均运行 Linux 6.8。文件数据使用 TCP 和 3 副本。

| 角色 | 主机 | 配置 |
| --- | --- | --- |
| 客户端 | 1 × `ecs.g9i.16xlarge`，64 vCPU | SDK 和可写 FUSE 挂载各分配 16 vCPU 和 8 GiB。开启 Extent 缓存。允许缓存的挂载目录项 TTL 为 10 秒。 |
| 元数据 | 1 × `ecs.c9i.2xlarge`，8 vCPU | 混部 PostgreSQL、CO、MS 和单个 NM。NM 使用 4 vCPU 和 8 GiB 管理 4 个 Shard，每个 Shard 缓存 32,768 页，段大小为 256 MiB，内联上限为 1 KiB。 |
| 存储 | 3 × `ecs.i4.2xlarge`，每台 8 vCPU | 每个 CS 配置 8 GiB、6 个 RTC Worker 和 24 个分区，在 1,788 GiB 本地 NVMe 上使用 512 GiB 镜像。 |

客户端与全部存储主机并行运行 `iperf3`，实测接收 36.09 Gbit/s、发送 37.69 Gbit/s。下列各项取种子 42、43、44 的 3 轮校验通过结果的中位数。每次只测一种客户端路径，两次测试之间未清空服务端缓存。

##### 逐个读取训练样本

使用 `neofs_training` 打乱分布在 4 个 Shard 上的 65,536 个独立 4 KiB 文件，每批 8 个样本。工作线程依次打开、读取、校验和关闭每个文件，应用不额外调用 `stat`。图中单文件 P99 取延迟直方图对应分组的下限，每文件 NM RPC 数计入本轮的批量关闭和后台请求。测试不含图像解码和 GPU 计算。

![32 并发下，SDK 和 FUSE 首读分别为 53,565 和 35,106 文件/秒，复读为 54,908 和 96,729 文件/秒。](images/neofs/training-nvme_CN.svg)

32 并发首读时，SDK 和 FUSE 平均打开文件耗时分别为 167 和 532 µs，平均读取耗时分别为 269 和 322 µs。两条路径的差距主要出现在打开文件时。复读时 FUSE 可以复用 Linux 页缓存，属性查询也明显减少。评估超过客户端内存的数据集时，应优先参考首读。

##### 读取和覆盖已有文件

每格按 **SDK / FUSE** 排列。`neofs_fio` 使用 16 个同步任务访问 8 个预填充的 256 MiB 文件。每对任务按顺序或打乱后的列表交替取块，位置互不重叠。每轮使用新建的 Inode，读数据取首遍。FUSE 使用相应的随机或顺序访问提示。顺序读时，Linux 预读可以用一次较大的读取满足多次小请求。

写入使用独占写者，覆盖已有偏移。吞吐计入全部文件的最终同步，单次调用的延迟分位数不计入该阶段。每次读都按文件和偏移核对内容。写入后关闭文件，再通过 SDK 打开并完整校验，校验过程不计入写入耗时。

| 操作 | IOPS | MiB/s | P50 (ms) | P99 (ms) | 最终同步 (ms) |
| --- | ---: | ---: | ---: | ---: | ---: |
| 4 KiB · 随机读 | 60,442 / 50,272 | 236.1 / 196.4 | 0.255 / 0.315 | 0.446 / 0.441 | — |
| 4 KiB · 随机覆盖写 | 28,951 / 17,114 | 113.1 / 66.8 | 0.473 / 0.374 | 1.823 / 6.735 | 3.442 / 3.438 |
| 4 KiB · 顺序读 | 60,715 / 464,627 | 237.2 / 1,815.0 | 0.254 / 0.001 | 0.431 / 0.462 | — |
| 4 KiB · 顺序覆盖写 | 28,903 / 17,307 | 112.9 / 67.6 | 0.471 / 0.374 | 1.815 / 6.712 | 3.468 / 3.618 |
| 64 KiB · 随机读 | 41,666 / 31,678 | 2,604.1 / 1,979.9 | 0.355 / 0.492 | 0.543 / 0.739 | — |
| 64 KiB · 随机覆盖写 | 6,138 / 6,606 | 383.6 / 412.9 | 2.134 / 1.037 | 4.529 / 8.517 | 4.957 / 4.340 |
| 64 KiB · 顺序读 | 41,510 / 33,549 | 2,594.4 / 2,096.8 | 0.354 / 0.419 | 0.557 / 2.884 | — |
| 64 KiB · 顺序覆盖写 | 5,737 / 6,528 | 358.6 / 408.0 | 2.167 / 1.027 | 9.988 / 8.930 | 4.071 / 5.435 |

为评估多个任务共写文件的影响，另用 16 个任务分别随机覆盖 16 个独立的 128 MiB 文件。两种布局每轮均写入 2 GiB。

| 客户端 | 8 个文件 IOPS | 16 个文件 IOPS | 8 个文件 P99 (ms) | 16 个文件 P99 (ms) |
| --- | ---: | ---: | ---: | ---: |
| 4 KiB · SDK | 28,951 | 28,606 | 1.823 | 1.826 |
| 4 KiB · FUSE | 17,114 | 26,418 | 6.735 | 1.902 |
| 64 KiB · SDK | 6,138 | 6,135 | 4.529 | 4.772 |
| 64 KiB · FUSE | 6,606 | 6,157 | 8.517 | 4.669 |

在这组负载下，改为每个写者独占文件后，4 KiB 写入时 FUSE 吞吐达到 SDK 的 92.4%，FUSE 单次调用 P99 从 6.735 降至 1.902 毫秒。并行写入检查点时，优先拆分输出文件，并保留最终同步。

##### 如何选择读并发度

再用同样的 8 文件布局，将同步读任务数翻倍。表中只比较新文件的首遍随机读。

| 客户端 | 16 并发 IOPS | 32 并发 IOPS | 16 并发 P99 (ms) | 32 并发 P99 (ms) |
| --- | ---: | ---: | ---: | ---: |
| 4 KiB · SDK | 60,442 | 90,577 | 0.446 | 0.917 |
| 4 KiB · FUSE | 50,272 | 49,982 | 0.441 | 1.342 |
| 64 KiB · SDK | 41,666 | 72,003 | 0.543 | 0.837 |
| 64 KiB · FUSE | 31,678 | 31,635 | 0.739 | 1.695 |

SDK 提高到 32 并发后吞吐增加。在这组挂载配置下，FUSE 的 IOPS 基本不变，尾延迟却上升。相同布局可以先用 16 并发，确认首读收益后再提高并发。SDK 在 32 并发、64 KiB 下只用 0.46 秒就读完 2 GiB，评估持续带宽需要更长的测试时间。

在 16 并发下，汇总 FUSE 两遍随机读期间各 CS 的读请求字节数，负载最高的 CS 在 4 KiB 时占总量的 98.0%，在 64 KiB 时占 33.6%。单组小请求优先使用现有连接，64 KiB 读在副本健康时可以分散到多个副本。为单个挂载点规划容量时，建议同时检查各 CS 的计数器和客户端吞吐。

##### 训练期间的元数据更新

另用 32 个线程读取 32,768 个样本，通过同一挂载点轮流更新其他目录下 16 个无关文件的时间戳，每次调用完成后等待 25 毫秒。SDK 首读中位数从每秒 51,653 个文件降至 43,378 个，NM 的 `PRead` 请求从 0 次升至 5,130 次。FUSE 复读从每秒 96,085 个文件降至 59,908 个。样本内容始终不变。如果生产中训练与检查点写入并行，请在压测中加入同类并发活动。

##### 校验和排除项

初次测试中，操作系统更新重启了元数据服务，随机覆盖写返回 `PWrite unavailable`。该组计时全部排除，恢复后重新测试。逐块核对 524,288 个块，其中 191,970 个匹配原值，332,318 个匹配对应文件和偏移的新值。故障发生时该轮尚未完成最终同步，不能据此判断哪些未同步写入会在故障后保留。

同一主机上的两个挂载进程验证了 24 次检查点替换，16 个并发读者打开新文件，同时保留旧文件描述符和只读映射。8 个写者轮流持锁写入，两个挂载点均读到了 3 轮的全部 864 条记录。

在两台独立主机之间又验证了 24 次发布。原文件描述符和映射仍可读取原内容，两端读出的 288 条加锁写入记录完全一致。

测试结束后停止客户端和 NM，离线 `neofs_fsck` 检查全部 4 个 Shard，结果为 `clean`。重启 NM 并重新挂载后，逐一核对了 64 个已同步文件及 16 个额外硬链接的 Inode、大小、链接计数和 SHA-256。检查器列出的 8 个候选对象可能包括预分配段或待回收对象，应交由 NeoFS 处理。

#### 五节点独占写入测试

**并行写检查点时，建议每个工作进程写一个独立文件。** 八个任务分别写八个文件时，FUSE 的随机覆盖写吞吐量在 4 KiB 时达到原生 SDK 的 99.4%，在 64 KiB 时达到 95.4%。八个任务共写一个文件时，比例分别降至 26.5% 和 43.0%。挂载进程对同一 inode 的写入按顺序执行，包括经过硬链接的写入。原生 SDK 可以并发排队并合并同一 inode 上互不重叠的写入。

![八线程随机覆盖写。分写八个文件时 FUSE 在 4 KiB 和 64 KiB 下分别达到 19,956 和 6,618 IOPS。两列各用独立刻度。](images/neofs/writers_CN.svg)

##### 集群与测试方法

2026-12-25，在同一组五台阿里云主机上对比了 `f83befd` 中的 NeoFS 代码与 `c79745a` 中较早的共享写挂载版本。两个挂载进程使用相同的 NM 和存储服务。文件系统使用 TCP 和三副本。

| 角色 | 主机 | 配置 |
| --- | --- | --- |
| 客户端 | 1 × `ecs.g9i.16xlarge`，64 vCPU | Linux 6.8。基准测试 SDK 和挂载进程各分配 16 vCPU 和 8 GiB。每次只有一种引擎执行计时 IO。 |
| 元数据 | 1 × `ecs.c9i.2xlarge`，8 vCPU | PostgreSQL、CO、MS 和一个 NM。NM 使用 4 vCPU 和 8 GiB 管理四个分片。 |
| 存储 | 3 × `ecs.i4.2xlarge`，每台 8 vCPU | 每台运行一个 CS，配置六个 RTC 工作线程。每个 CS 在 1,788 GiB 本地 NVMe SSD 上使用 512 GiB 数据区。 |

客户端与三台存储主机并发运行 `iperf3`，测得客户端出站 37.69 Gbit/s、入站 36.10 Gbit/s。文件数据在客户端与 CS 主机之间直接传输。

八个任务共用一个描述符，或各自写一个文件。每轮按互不重叠的偏移覆盖整个预填充数据集，采用种子 42 的随机顺序或顺序访问。顺序负载使用定位写入。追加语义另行测试。

* 使用 4 KiB 块时，每轮写入 4,096 块（16 MiB）。使用 64 KiB 块时，每轮写入 1,024 块（64 MiB）。
* IOPS 计入每个文件的最终 `fsync`。FUSE 在首次写入时获取租约。原生 SDK 在打开文件时获取租约，此时尚未开始计时。P99 测量挂载点上的单次 `pwrite` 调用，不含最终同步。
* 每次完成三轮测试后，程序关闭所有文件，通过 SDK 逐个重新打开并逐字节校验。准备、打开、关闭和校验均不计时。

##### 八个并发写入任务

SDK 和 FUSE 两列分别取九轮结果的中位数。FUSE 指测试版本 `f83befd` 的挂载进程。旧版 FUSE 列取三轮结果的中位数。SDK 使用独占写租约。加速比使用两版挂载进程未经四舍五入的中位数计算。P99 列给出各轮 P99 的中位数。

随机覆盖写 8 个文件时，FUSE 在计时区间内的吞吐量中位数为 4 KiB 下 77.95 MiB/s、64 KiB 下 413.60 MiB/s。逐轮统计挂载点写调用的 P50 和 P95 后取中位数，4 KiB 下分别为 0.33 和 1.32 ms，64 KiB 下分别为 0.89 和 2.00 ms。

| 覆盖写 | 文件数 | SDK IOPS | 旧版 FUSE IOPS | FUSE IOPS | FUSE / SDK | 加速比 | FUSE P99，ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 4 KiB 随机 | 1 | 19,724 | 367 | 5,227 | 26.5% | 14.3× | 6.41 |
| 4 KiB 随机 | 8 | 20,083 | 1,444 | 19,956 | 99.4% | 13.8× | 1.46 |
| 64 KiB 随机 | 1 | 6,819 | 339 | 2,935 | 43.0% | 8.7× | 7.04 |
| 64 KiB 随机 | 8 | 6,936 | 341 | 6,618 | 95.4% | 19.4× | 2.78 |
| 4 KiB 顺序 | 1 | 19,671 | 366 | 5,260 | 26.7% | 14.4× | 6.33 |
| 4 KiB 顺序 | 8 | 20,265 | 1,439 | 19,491 | 96.2% | 13.5× | 1.48 |
| 64 KiB 顺序 | 1 | 7,425 | 353 | 2,975 | 40.1% | 8.4× | 6.85 |
| 64 KiB 顺序 | 8 | 7,005 | 359 | 7,167 | 102.3% | 20.0× | 2.28 |

##### 随机写延迟和最终同步

在同一组五台主机上，共写单文件时的延迟在最终同步前就已出现。下表沿用每种接口的九轮随机覆盖写。前两列耗时为单次调用的 P99，后两列为每轮末尾同步全部文件的总耗时。每个单元格取九轮中位数，单位为毫秒。

| IO | 文件数 | SDK P99 | FUSE P99 | SDK 最终同步 | FUSE 最终同步 |
| --- | ---: | ---: | ---: | ---: | ---: |
| 4 KiB | 1 | 1.47 | 6.41 | 2.52 | 2.23 |
| 4 KiB | 8 | 1.51 | 1.46 | 3.20 | 3.19 |
| 64 KiB | 1 | 3.03 | 7.04 | 3.02 | 2.87 |
| 64 KiB | 8 | 2.54 | 2.78 | 3.50 | 3.71 |

4 KiB 写入从共写一个文件改为分写八个文件后，FUSE 的 P99 从 6.41 毫秒降到 1.46 毫秒，最终同步耗时却从 2.23 毫秒增加到 3.19 毫秒。评估检查点完成时间时，仍应计入最终同步。

##### 独立文件上的随机覆盖写

每个任务写一个文件。八任务一行沿用主测试数据，其余各行均测三轮。工作集随并发度而变，请在同一行内比较不同引擎。这些短时间测试用于衡量客户端开销。规划生产环境时，请按应用实际的同步间隔持续施加负载。

| 任务数 / 文件数 | 4 / 64 KiB 时的总量（MiB） | 4 KiB SDK IOPS | 4 KiB FUSE IOPS | 64 KiB SDK IOPS | 64 KiB FUSE IOPS |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1 / 1 | 8 / 32 | 5,755 | 5,457 | 3,265 | 2,954 |
| 8 / 8 | 16 / 64 | 20,083 | 19,956 | 6,936 | 6,618 |
| 16 / 16 | 32 / 128 | 32,439 | 30,339 | 6,479 | 6,488 |
| 32 / 32 | 64 / 128 | 41,663 | 41,929 | 6,188 | 6,056 |

在 64 KiB 随机写入测试中，任务数超过八个后继续增加并发度，对吞吐量提升有限。挂载点的 P99 从八个任务时的 2.78 ms 升至 16 个任务时的 9.23 ms 和 32 个任务时的 10.08 ms。64 个任务的测试触及原生 SDK 配置的 32 个并发调用上限，返回 `BUSY`，未获得可比较的吞吐量数据。

##### 合并排队写入的效果

旧版挂载进程每次写入都要等待元数据发布。[独占写入路径](#ch10)允许 SDK 在后台发布对齐的整块覆盖写。SDK 还会合并同一分片上已排队且互不重叠的写入，每组最多 256 KiB，不会为凑批等待更多请求。

另一项三轮测试保持独占写入开启，比较 64 KiB 随机覆盖写在启用多块合并前后的表现。追加次数来自配对的原生 SDK 测试。挂载进程只有在多个文件同时有写入请求时才能从合并中获益。

| 任务数 / 文件数 | 每轮写入次数 | 合并前 FUSE IOPS | 合并后 FUSE IOPS | 原生 SDK 追加次数，合并前 → 合并后 |
| --- | ---: | ---: | ---: | ---: |
| 8 / 1 | 512 | 2,963 | 2,768 | 512 → 129 |
| 8 / 8 | 512 | 3,301 | 7,050 | 512 → 129 |
| 32 / 32 | 1,024 | 2,540 | 6,347 | 1,024 → 257 |

##### 排除的测试与校验结果

早期两次测试在目录检查期间中止，当时 NM 日志记录了回收旧 Blob 超时。这两次未完成的测试均已排除。SDK 开始关闭空闲的共享追加流后，457 组属性与目录检查在 92 秒内全部成功（P99 为 3.00 ms）。随后原描述符也成功追加了数据。卸载后，[离线校验](#ch15)覆盖四个分片和 8,224 个 extent，结果为 `clean`，无未发布记录、待处理事务或计数器偏差。

#### 早期双节点共享写入测试

这项短时间测试在两台阿里云 `ecs.t6-c1m4.2xlarge` 突发性能实例上测量客户端开销，日期为 2026-12-25。测试版本包含基于 KyteStore `70def42` 的 FUSE 改动。每台主机配有 8 vCPU、32 GiB 内存和 Intel Xeon Platinum 8269CY 处理器，运行 Ubuntu 24.04 和 Linux 6.8。挂载进程和基准测试进程各有 6 vCPU 和 12 GiB 的 SDK 预算。每次只有一种引擎执行计时操作。

存储主机运行一个管理四个分片的 NM，预算为 3 vCPU 和 6 GiB。同一主机还运行 CO、MS、PostgreSQL 16 和三个 CS 进程。每个 CS 使用一个 RTC 工作线程和独立的 3,900 MiB 内存 AIO 镜像。三个副本处于同一物理故障域。这些客户端测量结果无法证明生产环境下的存储带宽、介质持久性或跨机器冗余能力。

##### 八个任务访问八个文件

挂载进程和 SDK 均使用共享写入。下表取上文对比脚本中三个种子的测试结果中位数。随机读取数据来自对新文件的首次访问。每个文件大小为 4 MiB。百分比为 FUSE 与原生 SDK 的 IOPS 之比。延迟列为三个 FUSE P99 测量值的中位数。

| 工作负载 | SDK IOPS | FUSE IOPS | FUSE / SDK | FUSE P99，ms | 共享映射 IOPS |
| --- | ---: | ---: | ---: | ---: | ---: |
| 4 KiB 随机读 | 12,702 | 12,126 | 95% | 1.39 | 11,682 |
| 4 KiB 随机覆盖写 | 397 | 398 | 100% | 49.81 | 122 |
| 64 KiB 随机读 | 3,673 | 3,597 | 98% | 7.48 | 3,563 |
| 64 KiB 随机覆盖写 | 88 | 96 | 110% | 118.48 | 140 |

第二轮 4 KiB 读取时，挂载点达到 857,038 IOPS，共享映射达到 1,318,243 IOPS。Linux 可以直接从内存提供整个 32 MiB 工作集。SDK 再次通过存储客户端读取，达到 13,216 IOPS。请勿用重复读取的速率估算存储或网络吞吐能力。

##### 顺序 IO 与竞争

以下各行均为单次诊断测试。顺序测试沿用相同的文件大小和操作次数，设置 `--advice=normal`。共享文件测试使用一个 32 MiB 文件和八个任务，分别执行 768 次或 128 次操作，对应 4 或 64 KiB 块。

| 工作负载 | SDK IOPS | FUSE IOPS | 共享映射 IOPS |
| --- | ---: | ---: | ---: |
| 4 KiB 顺序读 | 10,516 | 39,510 | 49,802 |
| 4 KiB 顺序覆盖写 | 381 | 268 | 2,730 |
| 64 KiB 顺序读 | 2,277 | 1,588 | 3,856 |
| 64 KiB 顺序覆盖写 | 68 | 77 | 183 |
| 4 KiB 随机覆盖写，单文件 | 383 | 102 | 104 |
| 64 KiB 随机覆盖写，单文件 | 93 | 92 | 105 |

重复读取可能命中 Linux 页缓存。内存映射可以省去一次复制，但对 64 KiB 映射使用随机访问提示，一次操作可能引发十六次 4 KiB 缺页。评估模型启动耗时时应计入首次访问引发的缺页。映射写入可能很快完成，同步仍可能耗时较长。发布检查点前要核对同步结果。

这些测试校验了返回数据，并在清理后对全部四个分片完成离线检查。小数据集、CPU 积分和短时间采样均可能影响相对排名。请按目标检查点大小、并行进程数和工作集复测。

#### 压测并发度

用 `--check-config` 核对 SDK 实际预算。如果并发调用原生 SDK 的同步线程数超过 `max_calls`，`neofs_fio` 和 `neofs_training` 会发出警告。工具不会降低并发度或自动重试 `BUSY`。仅走挂载点时，挂载进程有自己的请求上限。对比两个接口时也要配置挂载进程的资源。

### 测量小文件训练读取

使用 [neofs_training](../../plugin/neofs/bench/README.md#measure-small-file-training-io) 测量逐个打开和关闭样本的成本。基准将独立文件打乱，模拟 PyTorch DataLoader 的存储访问。多个工作线程共享客户端或挂载点，逐字节校验读取内容，测试不含解码和 GPU 计算。请在仓库根目录运行，提前准备好核心测试程序、NeoFS 构建产物、PostgreSQL 和 FUSE 挂载权限。

```bash
python3 plugin/neofs/bench/training/local.py --with-fuse --files=4096 --file-bytes=4096 \
  --workers=4 --batch-size=8 --epochs=2 --lookup=true >training.jsonl
```

在上面的命令中增加 `--profile-dispatch` 并改用 `--epochs=1`，即可同时取得每轮 FUSE 的 `mount_cpu` 和覆盖整个挂载周期的[计时日志](#ch14)。调度线程平均使用的核数为 `dispatcher_ticks / ticks_per_second / (window_ns / 1e9)`，进程总量 `process_ticks` 已包含该线程。已有挂载可将前台进程的 `--mount-pid=PID` 传给 [run.py](../../plugin/neofs/bench/training/run.py)。

要逐文件测量，请用 `--trace-requests=16384` 新建专用挂载，单轮读取 2,048 个不同的 4 KiB 文件。按[采集步骤](../../plugin/neofs/bench/README.md#trace-one-cold-fuse-read-pass)准备 tracefs 权限、传入 `--kernel-trace` 并离线分析。确认 `matched` 等于文件数、`excluded` 为空且挂载日志显示 `lost=0`。每轮都用新的挂载和输出文件。

省略 `--with-fuse` 可对比原生客户端使用和不使用文件句柄的开销。使用挂载点时，可加上 `--immutable-dataset` 评估固定只读数据集。请分别观察首次读取和重复读取。使用 `--lookup=false` 可跳过每次打开前的显式属性查询。输出中的 `latency_us` 记录各阶段耗时，`nm.rpc_requests_by_op` 记录各类已完成的 NM 请求，`wal.appends` 和 `wal.syncs` 记录合并提交后的日志追加和同步次数。Linux 页缓存命中后可以免去数据读取，句柄操作仍可能访问 NM。普通只读句柄操作不会逐次追加 WAL。解读计数时，要考虑[序列号预留](#ch04)和后台维护的影响。

[测试程序](../../plugin/neofs/bench/training/run.py)计算完整一轮的 NM 计数器增量，等待逐个令牌的关闭确认后再接受样本，包括后台释放的令牌。请将 `nm.nm_stat_nodes` 与 `nm.rpc_requests_by_op.stat_node` 对照，将 `nm.nm_closed_tokens` 与 `nm.rpc_requests_by_op.close` 对照。缺少某个操作键表示该操作次数为零。`nm.rpc_requests` 可能包含后台操作、重定向和续租。报告中请注明挂载模式和 TTL，将这些计数与前台 `latency_us.close` 分开解读。重新打开时，若名称缓存命中且预取布局覆盖读取范围，路径最后一级可能只需一次前台 NM 调用。inode 重定向、缓存未命中或属性变更都可能增加调用。

要对比 C++ 先调用 `Stat` 再调用 `OpenFile` 与直接调用 `OpenRead` 的开销，请针对每种大小分别运行两次[本地 SDK 基准](../../plugin/neofs/bench/training/local.py)。`--stat-on-open=true` 要求同时设置 `--engine=sdk` 和 `--lookup=false`。每条命令都会新建集群。保持种子、缓存设置和并发度一致。默认 NM 会内联较小的一组文件。

```bash
set -e
for size in 1024 4096; do
  common=(--engine=sdk --files=4096 --file-bytes="$size" --workers=4 --batch-size=8
          --epochs=2 --seed=42 --cache-extents=true)
  python3 plugin/neofs/bench/training/local.py "${common[@]}" \
    --lookup=true --stat-on-open=false >"separate-$size.jsonl"
  python3 plugin/neofs/bench/training/local.py "${common[@]}" \
    --lookup=false --stat-on-open=true >"combined-$size.jsonl"
done
```

用 `files_s` 和 `latency_us.file` 对比相同轮次。启用 `stat_on_open` 时，`latency_us.open` 包含检查 inode、类型和大小的耗时，`latency_us.lookup` 为 `null`。两种方式都可预取。对比 `sdk_peer_rpcs`、`extent_hits` 和 `data_blob_reads`。要评估 SDK 缓存的影响，可将两组都改为 `--cache-extents=false` 后重跑，结果另存。

### 测量小文件导入性能

在仓库根目录使用 [`bench.sh`](../../plugin/neofs/bench/README.md#small-file-ingest)。请安装匹配版本的 SDK 和 NM，准备本地 PostgreSQL 和 `build-release-libcxx-ut` 中的核心测试程序（也可通过 `--core PATH` 指定目录）。每次运行都会在本机回环网络上创建临时集群，包含四个 AIO ChunkServer。本地文件测试还需额外的 64 MiB 空间和 16,384 个本地 inode。

```bash
set -e
for source in ingest ingest-local; do
  ./plugin/neofs/bench.sh --streams "$source" --shards 2 --threads 4 \
    --files 16384 --bytes 4096 --batch 1024 --range-batch 32 --passes 1 \
    --reopen-cache-pages 4096 --metrics
done
```

比较 [`ingest-files` 和 `ingest-files-local`](../../plugin/neofs/bench/streams.cc) 两个阶段。前者计入回调函数生成数据的时间，后者在计时前准备文件，将打开和读取文件的时间计入测试。本地文件可能已在页缓存中。请比较 `files_s`、`mib_s`、`create_rpcs` 和 `syncs`。`--batch` 指定每次 SDK 调用的文件数。可单独调整 `--ingest-rpc-files` 改变单次 RPC 合并的文件数。确认[分片属主重启](../../plugin/neofs/bench/run.py)后，`many-sequential` 和 `many-random-4k` 两项校验均通过，程序成功退出。

### 使用 nm_bench 检查元数据提交

构建包含 `KyteStore::tree` 的匹配版本 KyteStore SDK。在仓库根目录运行 [NM 基准测试](../../plugin/neofs/bench/nm/README.md)。第一条命令通过内存存储模型测试生产代码中的 NM 请求路径。第二条命令在回环网络上启动包含 PostgreSQL、CO、MS 和三个 AIO ChunkServer 的临时集群。该命令需要核心测试程序，以下较小规模的示例要求 `TMPDIR` 中约有 7 GiB 可用空间。

```sh
./plugin/neofs/nm_bench.sh --file-mib=2048 --operations=262144 --batch-blocks=256 --verify=524288 --probe-failures=true
./plugin/neofs/nm_bench.sh --local-blob --file-mib=256 --operations=32768 --batch-blocks=256 --verify=65536
```

确认程序成功退出，输出包含 `"nm_index":"kyte_tree"`，最后一条记录包含 `"phase":"verified"`。第一项测试在重新挂载前后及故障探测后校验每个 4 KiB 块的映射。请在计时样本中比较 `publishes`、`publish_groups` 和 `syncs`。`ops_per_s` 反映每秒更新的块映射数。文件数据准备和客户端传输均不计时。应用写入性能请通过 [SDK 测试](../../plugin/neofs/bench/README.md#direct-io-trial)测量。

[返回目录](#contents) · [English](plugin-neofs.md#ch16)

<a id="ch17"></a>

## 17. 升级与兼容性

### 核对三类兼容性

| 边界 | 变更运行环境前的检查 |
| --- | --- |
| 存量文件系统 | [解码器](../../plugin/neofs/src/format/superblock.cc)要求[超级块 9、段格式 22](../../plugin/neofs/src/format/superblock.h)、受支持的目录哈希和可识别的特性位。9/21 和 8/20 卷须继续使用原来的兼容版本。当前没有原地转换工具。 |
| 卷特性 | 符号链接和 Inode 属性有独立的特性位。更新程序不会修改原有位。旧卷可以在相应操作不可用的情况下继续运行。遇到未知特性位时打开失败。 |
| 进程和库 | 使用相互匹配的 CO、MS、CS、Blob SDK 和 NeoFS 包。NM、原生客户端、FUSE、Java JAR 与 JNI、离线工具使用同一经过验证的版本。[Peer RPC 编码](../../plugin/neofs/src/protocol.cc)和[可写描述符保留标记](../../plugin/neofs/src/format/open.h)可能独立于超级块发生变化。 |

存储版本、产品版本与 C++ ABI 解决不同的兼容性问题。变更前保存 Git 版本、安装包清单、编译器和 C++ 运行库、有效配置、文件系统标识与分片分配。[格式化测试](../../plugin/neofs/tests/format_contract.cc)覆盖发布失败和并发创建，不能据此推断支持混合版本滚动升级。

**只读打开的能力协商。** [SDK](../../plugin/neofs/src/sdk/rpc/inode_client.cc) 在发送请求前检查[属主能力](../../plugin/neofs/src/protocol.h)，重定向后也会检查。缺少 `kOpenInfoV1` 时，`OpenRead` 返回 `UNSUPPORTED`。普通只读 `OpenFile` 可使用原有请求格式。可变数据挂载点仍要求返回文件版本。缺少 `kReadExtentsV1` 或 `kReaderTokensV1` 任一能力时，SDK 跳过布局预取。有效布局未能存入缓存只影响缓存使用。授权响应格式错误时可能返回 `OUTCOME_UNKNOWN`。这些变更仅涉及通信协议，无需转换卷格式。

**批量请求。** 请先升级 NM。对于 `StatNode` 或只读 `CloseFile` 批请求，若属主返回 `INVALID_ARGUMENT` 或 `UNSUPPORTED`，SDK 可以回退到逐项请求。批回复丢失不会触发此回退。这些扩展不改变存储格式。对于旧版 NM，[基准采集程序](../../plugin/neofs/bench/training/nm_metrics.py)按一次 RPC 一项计算成功的属性查询次数和关闭次数。

**读句柄兼容性。** 旧版本已持久化的读句柄可保持有效，直至关闭或租约到期。新版本的普通读句柄会在属主重启时失效。切换版本前，应关闭所有读写句柄。零链接 inode 上可能保留[孤儿标记](../../plugin/neofs/src/index/lease_record.h)。即使超级块版本相同，旧版 NM 或[离线检查工具](../../plugin/neofs/src/fsck/namespace.cc)也可能拒绝该记录。启动旧版软件前，应先在副本上验证降级兼容性。

### 维护窗口

1. 先用有代表性的数据副本演练。保留经过恢复验证的关键业务数据副本和旧安装包。三副本无法抵御客户端误删。
2. 停止新作业，等待异步请求完成并检查刷新、同步和关闭结果。核实结果未知的写入。卸载客户端，停止该 Namespace 的全部 NM 并暂停自动重启。[离线检查](#ch15)期间保持底层 KyteStore 服务可用，记录检查结果。
3. 对兼容卷，安装匹配的组件。确认底层集群健康后，再用原 Namespace 启动 NM。**升级过程中切勿执行 `mkfs`。** 核对文件系统 ID 未变、每个分片只有一个就绪所有者、空间报告完整且新鲜，再接入客户端。
4. 重开已知文件并核对长度和内容。在测试目录执行创建、同步、关闭和重命名，再从另一客户端读取。检查未完成事务和错误计数。逐步恢复作业，对比升级前后的延迟和容量。

### 迁移与回退

格式不兼容时，保留原卷及其匹配的软件栈。在独立、未用的 Namespace 上准备目标环境。通过受支持的文件接口复制，核对数据和必要元数据，停写完成最后比对后再切换使用方。逐项检查硬链接关系、符号链接目标、稀疏区间、时间戳、权限和扩展属性。仅复制文件字节可能丢失这些信息。

若验证失败，暂停切换并保留两份副本。只有在旧程序能识别**全部**持久化变更时才能恢复旧程序。新环境一旦接收写入，直接切回会造成新增数据丢失。应保存日志和最新的权威副本。切勿通过修改特性位、强制解除租约或删除 Blob 来强行启动。

[返回目录](#contents) · [English](plugin-neofs.md#ch17)

<a id="ch18"></a>

## 18. 技术参考

### 术语

| 术语 | 本文含义 |
| --- | --- |
| CO / MS / CS | KyteStore 的 Coordinator、MetaServer 和 ChunkServer，分别提供成员管理、Blob 元数据与存储服务。 |
| NM / 分片 | 一个 NeoFS MetaServer 进程可以管理多个逻辑元数据分片。分片在所有者切换后仍保留原 ID。 |
| RTC | CS 的工作线程，负责分配给它的磁盘分区 IO。盘内分区与 NeoFS 元数据分片彼此独立。 |
| Inode / Extent | 前者是文件系统内稳定的文件身份，后者是逻辑字节区间的映射。一个 Inode 可以有多个名字。 |
| Meta Blob / Data Blob | 前者保存元数据和内联的小文件内容。后者保存外部记录及其恢复头。 |
| KyteTree / WAL | 每个分片的元数据索引及其预写日志。检查点记录可恢复状态，重启后从该状态继续重放后续提交。 |
| Grant / Fence | 租约授予所有者操作权。租约序号区分先后授权，旧消息无法借用新所有者的授权。 |
| 文件版本 / 分片读授权 / 打开文件的保留记录 | 文件版本用于验证同一 inode 的 Linux 缓存页。分片短期授权用于验证 SDK 缓存的映射和内联数据。打开文件的保留记录维持 inode 的生命周期。普通读者的记录只保存在属主内存中。写租约授权变更。 |
| [`--metadata-ttl-ms`](../../plugin/neofs/bindings/fuse/main.cc) | 仅适用于私有可写挂载点。取值 0–10,000 ms，默认 10,000。零关闭[名称和属性的短时复用](#ch10)，不关闭 Linux 页缓存。 |
| [`--profile-dispatch`](../../plugin/neofs/bindings/fuse/main.cc) | 默认 `false`。设为 `true` 后在正常卸载时报告 [FUSE 各阶段耗时](#ch14)。 |
| [`--trace-requests`](../../plugin/neofs/bindings/fuse/main.cc) | 默认 0。每次挂载最多采集 65,536 条请求，用于[内核与挂载进程分段计时](#ch14)。 |
| ACK 位置 | Data Blob 中已提交映射的连续前缀末尾。实际追加数据可能超过此位置。 |

### 状态码与重试决策

参见[状态码定义](../../include/kytestore/c/status.h)和 [POSIX 适配层](../../plugin/neofs/src/adapters/posix/file.cc)。下表列出常用转换。具体操作和 Linux 内核可能进一步调整 errno。仅凭 `EIO` 无法确定写入是否已经提交。

| SDK 结果 | 常见 errno | 首先采取的操作 |
| --- | --- | --- |
| `NOT_FOUND` / `ALREADY_EXISTS` | `ENOENT` / `EEXIST` | 重命名回执丢失后核对两个名字。 |
| `BUSY` / `CONFLICT` | `EBUSY` / `EAGAIN` | 检查队列深度、竞争写入者和已观测授权。仅在确认被拒时重试变更。 |
| `CLOSED` | `ESTALE` | 停用失效句柄。读取时，[重新打开并核对 inode 和内容版本](#ch12)后再继续。 |
| `UNAVAILABLE` / `IO_TIMEOUT` | `EHOSTUNREACH` / `ETIMEDOUT` | 检查所有权，限时重试安全读取。核实变更结果。 |
| `OUTCOME_UNKNOWN` | `EIO` | 暂停有依赖的变更，必要时[恢复写入者](#ch12)。 |
| `REQUEST_TOO_LARGE` / `UNSUPPORTED` | `EFBIG` / `EOPNOTSUPP` | 修改操作前查看[限制和替代方式](#ch03)。 |
| `NO_SPACE` / `METADATA_LIMIT_EXCEEDED` | `ENOSPC` | 分别核查元数据限制和 CS 实际可用空间。 |
| `CORRUPTION` / `CRC_FAILED` | `EIO` | 保留操作、路径、标识与日志。按[离线检查](#ch15)处理。 |

### 命令、公开接口与测试

| 任务 | 参考 | 验证依据 |
| --- | --- | --- |
| 格式化或启动 NM | [命令](#ch07) · [注册参数](../../plugin/neofs/src/server/registration.h) | [配置](../../plugin/neofs/tests/config_contract.py) · [格式](../../plugin/neofs/tests/format_contract.cc) |
| 原生文件与批量 API | [C++](../../plugin/neofs/include/neofs/sdk/client.h) · [C](../../plugin/neofs/include/neofs/c/sdk.h) · [选项](../../plugin/neofs/include/neofs/sdk/options.h) | [契约](../../plugin/neofs/tests/sdk/filesystem_contract.cc) · [异步写入](../../plugin/neofs/tests/sdk/async_write.cc) |
| 只读打开与首次读取 | [`OpenRead`](../../plugin/neofs/include/neofs/sdk/client.h) · [属性](../../plugin/neofs/include/neofs/sdk/attributes.h) · [布局](../../plugin/neofs/src/format/open_layout.h) | [属主协议](../../plugin/neofs/tests/service.cc) · [缓存有效性](../../plugin/neofs/tests/sdk/tokens.cc) · [首次读取检查](../../plugin/neofs/tests/integration/tokens.cc) |
| HDFS 流与应用 | [C++](../../plugin/neofs/include/neofs/hdfs/filesystem.h) · [C](../../plugin/neofs/include/neofs/c/hdfs.h) · [Java](../../plugin/neofs/bindings/java/README.md) | [HDFS](../../plugin/neofs/tests/hdfs) · [生态测试](../../plugin/neofs/tests/ecosystem) |
| 挂载与恢复 | [Linux 挂载](#ch10) · [写入策略](../../plugin/neofs/src/adapters/posix/writers.h) | [写入测试](../../plugin/neofs/tests/fuse/writers.py) · [接管](../../plugin/neofs/tests/chaos/fuse_coherence.py) |
| FUSE 元数据及释放 | [挂载参数](../../plugin/neofs/bindings/fuse/main.cc) · [名称缓存](../../plugin/neofs/bindings/fuse/lookup_cache.h) · [释放队列](../../plugin/neofs/src/sdk/lease/reader_releases.h) | [元数据并发测试](../../plugin/neofs/tests/fuse/metadata_races.py) · [RPC 统计](../../plugin/neofs/tests/training_metrics.py) |
| 指标和检查 | [NM](../../plugin/neofs/src/server/telemetry.cc) · [SDK](../../plugin/neofs/src/sdk/metrics.cc) · [诊断与离线检查](#ch15) | [指标](../../plugin/neofs/tests/telemetry.cc) · [一致性](../../plugin/neofs/tests/fsck.cc) |
| 性能基准 | [neofs_fio](../../plugin/neofs/bench/README.md) · [neofs_training](../../plugin/neofs/bench/training/main.cc) · [nm_bench](../../plugin/neofs/bench/nm/README.md) | [文件 IO](../../plugin/neofs/tests/bench_contract.py) · [训练](../../plugin/neofs/tests/bench/training.cc) · [NM](../../plugin/neofs/tests/nm_bench_contract.py) |

组件编译、集群测试和故障注入命令见[开发者参考](../../plugin/neofs/README.md#validation)。破坏性测试仅在可丢弃的实验环境中执行。返回[使用指南目录](README.md)。

[返回目录](#contents) · [English](plugin-neofs.md#ch18)
