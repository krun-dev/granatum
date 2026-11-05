# 运行与配置

按 2026-11-05 当前代码核对。架构语义见[当前架构](sqlite-remote-storage-production-design.md)，多 voter 启动和成员管理见[多节点 Keeper](multi-node-raft.md)。以下配置不是生产规模验证结论。

## 存储模式与身份

默认 `StoragePolicy::S3Required`，必须配置 `S3_BUCKET`。本地测试可以显式使用 `GRANATUM_UNSAFE_LOCAL_NO_S3=1`，此时必须移除 `S3_BUCKET`；不会静默降级。对象存储凭证通过运行环境或底层 SDK 支持的凭证来源提供，不放入仓库配置。

| 环境变量 | 默认/含义 |
| --- | --- |
| `S3_BUCKET` | S3Required 必填 |
| `S3_ROOT` | `granatum`，所有逻辑对象 key 的操作根 |
| `S3_REGION` | `us-east-1` |
| `S3_ENDPOINT` | 可选自定义端点；使用测试环境时显式传入对应内网端点 |
| `S3_VIRTUAL_HOST_STYLE` | `false`；只接受 `true` / `false` |
| `S3_ACCESS_KEY_ID` / `S3_SECRET_ACCESS_KEY` | 显式配置时必须成对出现 |
| `CLUSTER_ID` | `granatum-local`，参与对象命名空间与集群身份 |
| `TENANT_ID` / `DB_ID` / `TIMELINE_ID` | `tenant-default` / `db-000001` / `main` |
| `STORAGE_SHARD_ID` / `SHARD_INCARNATION` / `PLACEMENT_EPOCH` | 均为 `1`，必须为正整数 |

已有本地目录与持久身份绑定。不能用不同 cluster/stream 身份复用目录，也不能在已存在 S3 历史的 namespace 下新建空 Region。旧持久格式与不匹配的 RPC 版本明确拒绝，没有自动迁移或混合版本运行流程。

代码来源：[S3 配置](../src/storage/s3.rs)、[CLI 身份](../src/app/cli.rs)。

## 正常管理入口

以下命令均由 `target/debug/granatum` 或已安装的 `granatum` 执行，ROOT 为对应独立本地目录。

| 命令 | 作用 |
| --- | --- |
| `run ROOT SQL_FILE` | 嵌入式 Keeper + Compute 执行 SQL 文件，主要用于调试/集成 |
| `status ROOT` | 查看 head、水位、积压、缓存、worker 与资源状态 |
| `request-key` | 生成请求幂等 key |
| `sql-request ROOT REQUEST_JSON` | 执行类型化完整请求；schema 见 `model/request.rs` |
| `journal-archive ROOT` | 手动执行归档流程，不代表等待全部未来积压清空 |
| `compact ROOT` | 对已归档前缀规划并安装 Page Base |
| `recovery-checkpoint ROOT` | 先调用归档，再强制发布完整恢复切点；不是 SQLite checkpoint |
| `restore-region ROOT SOURCE_CLUSTER [UNIX_MICROS]` | 恢复指定源 Region 到新的目标 cluster/目录；目标身份来自环境 |
| `recover-open ROOT` | 打开并检查已导入的恢复目录 |
| `keeper-node ROOT CLUSTER CONFIG_JSON` | 独立 KeeperHost |
| `raft-admin ENDPOINT CLUSTER ADMIN_JSON` | 查询或修改指定 Raft group |
| `remote-run ROOT SEEDS_JSON SQL_FILE` | Compute 连接远程 Keeper 的 SQL 调试入口 |

`run`/`remote-run` 执行脚本不等价于业务请求幂等 API，也没有 HTTP 调度器自动划分请求。嵌入式业务调用使用 `RuntimeManager`、`Database::execute_request` 和连接边界的 `RuntimeLease::maintain_wal`。

旧 frozen-generation/catalog 管理命令仍在 CLI 中，但不作为正常 Journal 归档、Page Base 合并或 S3-only Region 恢复的操作示例。不要把命令名中的 checkpoint 与 SQLite WAL 回写混为一谈。

## WAL、归档与背压配置

直接 Runtime 从环境读取资源参数；`RuntimeManager` 从 `RuntimeManagerConfig` 字段读取资源与 `archive` 配置。当前 `remote-run` 采用 Manager 默认资源配置，不能假定下面所有环境变量会覆盖它。Keeper 的准入/恢复追赶参数在 Region 初始化时从环境读取。

| 参数 | 默认值 | 约束/实际作用 |
| --- | ---: | --- |
| `GRANATUM_WAL_SESSION_ROTATION_BYTES` | 64 MiB | 1 字节至 64 MiB；实际配置还须不超过 WAL 容量一半 |
| `GRANATUM_WAL_IDLE_ROTATION_BYTES` | 16 MiB | 正数且不大于强制阈值；小容量默认值随阈值收缩 |
| `GRANATUM_WAL_IDLE_ROTATION_MS` | 1000 | 0–86400000；调用方传入空闲时长，不自动创建定时器 |
| `GRANATUM_MAX_COMPUTE_WAL_BYTES` | 128 MiB | 64 KiB–128 MiB；会话本地暂存容量，不能混作归档额度 |
| `GRANATUM_ARCHIVE_INTERVAL_MS` | 10000 | 0–3600000；0 为手动归档 |
| `GRANATUM_ARCHIVE_TARGET_BYTES` | 64 MiB | 1 字节至 64 MiB；大小触发目标 |
| `GRANATUM_COMPACTION_INTERVAL_MS` | 60000 | 0–3600000；0 关闭周期 compaction，与归档开关独立 |
| `GRANATUM_ARCHIVE_ADMISSION_WAIT_MS` | 20000 | 1–25000；容量不足等待上限，保留原事务身份 |
| `GRANATUM_ARCHIVE_ADMISSION_POLL_MS` | 25 | 1–1000，且不大于等待上限 |
| `GRANATUM_JOURNAL_BACKLOG_BYTES` | 128 MiB | 64 KiB–128 MiB；Region 写入准入预算，不改变 Raft 128 MiB 安全上限 |
| `GRANATUM_ARCHIVE_BATCH_BYTES` | 64 MiB | 1 字节至 64 MiB，且不超过准入预算；实际分批目标，单个完整事件可超过目标 |
| `GRANATUM_RECOVERY_INTERVAL_MS` | 250 | 10–3600000；独立恢复线程每 Region 的调度间隔 |
| `GRANATUM_RECOVERY_CHECKPOINT_INTERVAL_MS` | 60000 | 1–3600000；按已归档提交时间判断发布间隔 |
| `GRANATUM_RECOVERY_QUEUE_BYTES` | 64 MiB | 0–256 MiB/Region；交接缓存预算，0 禁用缓存；不含正在处理的一批 |
| `GRANATUM_RECOVERY_CATCHUP_BATCHES` | 2 | 1–16；每个恢复维护轮次最多处理的批数 |
| `GRANATUM_PITR_RETENTION_SECS` | 2592000 | 60 秒至 30 天；恢复请求窗口，不是远程物理删除期限 |

以上新增参数在 Region 初始化时读取；集群各节点应使用一致配置。准入预算可调低，但本轮没有扩大持久状态、快照与 Raft 的安全限制，不能设置超过 128 MiB 来掩盖停顿。归档触发目标应不大于准入预算；benchmark 会检查这一关系。恢复线程随自动归档启停，手动归档本身不等待恢复维护。

所有 `*_BYTES` 使用整数 byte，`*_MS` 使用整数毫秒。轮转阈值按事务完成后的已提交 WAL 检查，允许合法事务越过阈值，下次请求前维护；容量/单命令限制仍独立生效。其他连接未释放时不能强行轮转。

代码来源：[Runtime 配额](../src/runtime/engine/config.rs)、[Manager 字段](../src/app/manager.rs)、[Keeper worker 配置](../src/keeper/node/config.rs)。

## 缓存、TEMP 与固定限制

| 直接 Runtime 配置 | 默认 |
| --- | ---: |
| `GRANATUM_PAGE_CACHE_BYTES` / `GRANATUM_PAGE_CACHE_PAGES` | 64 MiB / 16384 页；同时受两项约束 |
| `GRANATUM_MAX_TEMP_FILE_BYTES` | 256 MiB/文件 |
| `GRANATUM_MAX_TEMP_BYTES` | 512 MiB/库 |

Manager 默认最多 64 个活跃 Runtime，节点预算为页缓存 4 GiB / 1048576 页、WAL 8 GiB、TEMP 单文件预算总额 16 GiB / 总额 32 GiB；按配置的最大活跃数分摊成每 Runtime 限额，不能把每库默认值重复乘出无限预算。有 live lease 时不淘汰；所有槽位都被使用时返回 ResourceExhausted。节点预算不等于进程 RSS 上限。

以下目前是代码常量，不是可随意调整的环境变量：

| 限制 | 当前值 |
| --- | ---: |
| 每 Host Region 数 | 64 |
| 单库逻辑大小 | 100 GiB |
| 单 WAL record | 64 MiB |
| 未归档 Journal | 128 MiB |
| 单 Segment | 128 MiB |
| S3 恢复 checkpoint | 256 MiB |
| 本地状态机 snapshot | 512 MiB、最多 2000000 行 |
| SQL 请求回执 | 每 Region 65536 条 / 16 MiB，key 窗口 1 小时 |

固定缓存与并发限制见[读取与缓存](sqlite-remote-storage-production-design.md#5-读取与缓存)。大量冷库、长读、快照和重启追赶的 RSS/尾延迟仍需独立容量测试。

## 验证入口

| 命令 | 范围 |
| --- | --- |
| `cargo test --locked` | Rust 单元/模块测试；ignored 外部存储或长测须显式运行 |
| `make check-structure` | 代码分层依赖 |
| `make fmt clippy` | 格式及 all-targets/all-features 静态检查 |
| `make test-all` | 常规 SQL 集成、failpoint、多节点进程、混沌及静态检查 |
| `make test-full` | 另加 SQLTest 与 SQLite upstream 门禁，需对应外部源码/runner |
| `make test-minio` | 本地 MinIO 集成与故障路径，环境前提见脚本 |
| `make test-journal-s3` | 外部对象存储的多库/多 Region 归档恢复 |
| `make test-journal-failpoints` / `make test-compaction-failpoints` | 归档/合并发布边界 |
| `make test-recovery-failpoints` | RecoveryRoot/导入崩溃边界 |
| `make test-multinode` | 多进程复制、换主、重启 |

这些是可运行入口，不表示本次重新执行了全部门禁。本轮完成 212 项 Rust 测试（8 项忽略）、Clippy、格式/分层、SQL 集成、本地 MinIO 的恢复与 Journal 崩溃边界检查，以及内网 TOS 单 Keeper 的自定义参数小测、三轮对照和重启长写；见[本轮报告](../benchmarks/2026-11-05-independent-recovery/README.md)。
