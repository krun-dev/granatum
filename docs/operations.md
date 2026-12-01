# 运行与配置

代码基线 `main@83c36af`；2026-11-11 更新缓存入口与测试约定。架构语义见[当前架构](sqlite-remote-storage-production-design.md)，多 voter 启动和成员管理见[多节点 Keeper](multi-node-raft.md)。以下配置不是生产规模验证结论。

## 存储模式与身份

默认 `StoragePolicy::S3Required`，必须配置 `S3_BUCKET`。远程开发机上的无 S3 单机测试可以显式使用 `GRANATUM_UNSAFE_LOCAL_NO_S3=1`，此时必须移除 `S3_BUCKET`；不会静默降级。对象存储凭证通过运行环境或底层 SDK 支持的凭证来源提供，不放入仓库配置。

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
| `diagnostic ENDPOINT CLUSTER GROUP_JSON OPERATION` | 独立 JSON 管理载荷；仅 benchmarks 构建的服务端执行，普通构建明确拒绝，均不改变正式 RPC 编码 |
| `journal-archive ROOT` | 手动执行归档流程，不代表等待全部未来积压清空 |
| `compact ROOT` | 对已归档前缀规划并安装 Page Base |
| `checkpoint ROOT` | 归档命令捕获的 Region 切点，合并该库的 Page Base，归档安装事件，再发布 RecoveryRoot |
| `recovery-checkpoint ROOT` | 归档命令捕获的 Region 切点并发布 RecoveryRoot，跳过主动合并 |
| `restore-region ROOT SOURCE_CLUSTER [UNIX_MICROS]` | 恢复指定源 Region 到新的目标 cluster/目录；目标身份来自环境 |
| `recover-open ROOT` | 从当前 namespace 的 RecoveryRoot 重建缺失的 Keeper 状态；源 Keeper 必须已停用 |
| `keeper-node ROOT CLUSTER CONFIG_JSON` | 独立 KeeperHost |
| `raft-admin ENDPOINT CLUSTER ADMIN_JSON` | 查询或修改指定 Raft group |
| `remote-run ROOT SEEDS_JSON SQL_FILE` | Compute 连接远程 Keeper 的 SQL 调试入口 |

`run`/`remote-run` 执行脚本不等价于业务请求幂等 API，也没有 HTTP 调度器自动划分请求。嵌入式业务调用使用 `RuntimeManager`、`Database::execute_request` 和连接边界的 `RuntimeLease::maintain_wal`。

手动 checkpoint 与后台维护共用 Journal、Page Base 和 RecoveryRoot 协议。SQLite WAL 回写仍由 Compute 的原生 checkpoint 处理。旧 catalog 的 `archive`、`restore` 和 `set-current` 命令已移除；新部署使用新的本地目录和 S3 namespace。

远程 Compute 的一个 RuntimeManager 在所有库和 Keeper 端点之间共享 TCP 连接池，按需建连，最多保留 128 个空闲连接。下一次取连接时会清理闲置达到 15 秒的连接。该上限控制可复用的空闲 socket 数，业务并发和 Keeper 的入站连接数各自计量。`GRANATUM_KEEPER_RPC_MAX_CONNECTIONS` 设置每个 Keeper 的入站连接上限，默认 128。观察多个 Compute 连接同一 leader 时，应统计该 Keeper 的全部客户端和副本连接。[连接复用](../src/keeper/rpc/transport.rs)

## WAL、归档与背压配置

直接 Runtime 从环境读取资源参数；`RuntimeManager` 从 `RuntimeManagerConfig` 字段读取资源与 `archive` 配置。当前 `remote-run` 采用 Manager 默认资源配置，不能假定下面所有环境变量会覆盖它。Keeper 的准入/恢复追赶参数在 Region 初始化时从环境读取。

| 参数 | 默认值 | 约束/实际作用 |
| --- | ---: | --- |
| `GRANATUM_WAL_SESSION_ROTATION_BYTES` | 64 MiB | 1 字节至 64 MiB；实际配置还须不超过 WAL 容量一半 |
| `GRANATUM_WAL_IDLE_ROTATION_BYTES` | 16 MiB | 正数且不大于强制阈值；小容量默认值随阈值收缩 |
| `GRANATUM_WAL_IDLE_ROTATION_MS` | 1000 | 0–86400000；调用方传入空闲时长，不自动创建定时器 |
| `GRANATUM_MAX_COMPUTE_WAL_BYTES` | 128 MiB | 64 KiB–128 MiB；会话本地暂存容量，不能混作归档额度 |
| `GRANATUM_ARCHIVE_INTERVAL_MS` | 10000 | 0–3600000；0 为手动归档 |
| `GRANATUM_ARCHIVE_TARGET_BYTES` | 32 MiB | 1 字节至 64 MiB；归档触发水位，独立于实际分批目标 |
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

所有 `*_BYTES` 使用整数 byte，`*_MS` 使用整数毫秒。轮转阈值按事务完成后的已提交 WAL 检查，允许合法事务越过阈值，下次请求前维护；容量/单命令限制仍独立生效。维护使用原生 PASSIVE checkpoint，连接保持打开；SQLite 读锁阻止 reset 时保留 WAL，不能强行截断。

代码来源：[Runtime 配额](../src/runtime/engine/config.rs)、[Manager 字段](../src/app/manager.rs)、[Keeper worker 配置](../src/keeper/node/config.rs)。

后台归档每个活跃 Region 最多预备两个连续 Segment。当前批上传时可以构建并上传下一批。Segment 保留前一批摘要，单 Region 的 Raft Decide、元数据发布和 Confirm 仍按连续前缀推进。只有已确认的批次释放写入准入额度。Keeper 最多并行处理两个活跃 Region，未归档容量及单批大小配置沿用原值。

## 缓存、TEMP 与固定限制

当前使用有界整对象缓存与 Range 缓存。旧 fast-window 实验的 `GRANATUM_BASE_FAST_WINDOW_BYTES` / `GRANATUM_BASE_FAST_GETS_PER_SECOND` 已无生产实现，不能作为当前配置；空统计占位 `archive_reads.fast_cache` 也已删除。实验记录仅保留在[历史报告](../benchmarks/2026-11-05-fast-path/README.md)。

Keeper 默认启用 1 GiB 的 Page Base 不可变对象磁盘缓存，等价于 `GRANATUM_BASE_DISK_CACHE_BYTES=1073741824`。缓存位于每个 Keeper root 的 `object-cache-v1/`，应将 Keeper root 放在数据盘。容量属于整个 Keeper Host，跨 Region 共用，不是每库各一份；最大 4096 个对象。显式设置为 `0` 可关闭磁盘缓存并使用范围读取，但不会自动删除既有缓存文件。

常规正确性、集成和性能测试显式使用同样的 1 GiB Keeper 缓存预算；专项容量或故障测试可以覆盖该值。冷缓存测试保持缓存功能开启，通过新的或安全清空的缓存目录制造未命中。前后性能对照必须使用相同预算与初始缓存状态，并覆盖恢复后首次完整读取。

缓存以 endpoint、region、bucket、S3 root、对象 key、size 和 digest 定位。首次缺页完整获取不超过 64 MiB + 64 B 的 Bundle 或索引，校验对象后 fsync 临时文件、原子改名并同步目录。后续按需读取本地块，保留原有内存缓存和快照/截断判断。重启后首次访问重新验证整个对象，驻留期间每次物理读取验证 64 KiB 块内容校验值（XXH3）；损坏文件移除后重新下载。缓存目录必须独占，符号链接和未知文件会阻止打开。

同一 Host 同时最多一个整对象下载。读取当前 Bundle 的缺页请求可共享下载，所需 chunk 落盘且通过 Page Index 校验后即可返回。下载继续填满整对象，只有完整验证并安装的对象才算驻留。其他对象的缺页等待下载槽，缓存命中不等待网络。按 LRU 在下载前腾出空间，使驻留对象与当前临时下载的逻辑文件字节之和不超过预算；最大对象下载 payload 约 64 MiB，另有 S3 客户端缓冲和块校验元数据。预算太小或对象太大时继续原范围读取。缓存安装失败时，尚未取得数据的请求及此进程后续请求退回范围读取，并增加 `object_cache_install_failures`。

Journal Segment 另有每 Keeper 256 MiB 的磁盘预算，目录为 `journal-cache-v1/`。可用 `GRANATUM_JOURNAL_DISK_CACHE_BYTES` 调整，设置为 `0` 时跳过缓存。归档上传后、确认前，Keeper 尽力将已有的 Segment 字节保留到本地，单对象最多 128 MiB。读取已确认的归档时先查本地，缺失或损坏时继续用 S3 Range GET。缓存安装失败不影响归档确认，恢复对象仍沿用原路径。

尚无磁盘空闲水位、租户公平配额、4/8 MiB 窗口策略和跨 Keeper 的 S3 QPS 限速。单下载并发限制不等于每秒请求限制。Page Base 整对象缓存可能放大稀疏读取的下载量，应同时检查 GET 数、冷查询首包和总耗时。

`archive_reads` 增加 `object_cache_hits/downloads/download_bytes/evictions/corruptions/install_failures/resident_bytes`。其中驻留字节是瞬时值，其余是进程累计计数；`base_range_requests` 和 `range_bytes` 记录实际存储读取，不把磁盘命中计成 S3 请求。HTTP 重试仍以 `s3_http` 计数为准。

| 直接 Runtime 配置 | 默认 |
| --- | ---: |
| `GRANATUM_PAGE_CACHE_BYTES` / `GRANATUM_PAGE_CACHE_PAGES` | 直接 Runtime 打开的缓存池 L2 数据预算 64 MiB / 16384 页；同时受两项约束 |
| `GRANATUM_PAGE_CACHE_RAM_BYTES` | 直接 Runtime 的池 RAM 预算，默认等于 L2 数据预算；可为 0，上限为 L2 数据预算 |
| `GRANATUM_NODE_CACHE_ROOT` | 可选共享缓存目录；不设置时，Manager 使用其根目录下 `node-pages`，直接 Runtime 使用自己的页缓存目录 |
| `GRANATUM_NODE_METADATA_BYTES` | 每缓存池 64 MiB，包含页索引、MAIN 驻留节点和工作缓冲的额度 |
| `GRANATUM_MAIN_METADATA_RAM_BYTES` | 每 MAIN 目录 8 MiB，同时受缓存池元数据总预算约束 |
| `GRANATUM_MAIN_METADATA_DISK_BYTES` | 每 MAIN 派生目录文件 1 GiB，脏节点落盘后才能回收 |
| `GRANATUM_COMPUTE_MMAP_BYTES` | 0；显式启用时通过 xFetch 借用不可变 RAM 页，不映射本地 anchor |
| `GRANATUM_MAX_TEMP_FILE_BYTES` | 256 MiB/文件 |
| `GRANATUM_MAX_TEMP_BYTES` | 512 MiB/库 |

Manager 默认最多 64 个活跃 Runtime，所有库动态借用同一缓存池；默认 RAM 与 L2 数据各 4 GiB、最多 1048576 页，不按最大活跃数静态平分缓存。Manager 的缓存容量来自 `RuntimeManagerConfig`，不由直接 Runtime 的 `GRANATUM_PAGE_CACHE_*` 环境变量覆盖。WAL 8 GiB、TEMP 单文件预算总额 16 GiB / 总额 32 GiB 仍按最大活跃数分配；缓存共享没有改变这些暂存限制。有 live lease 的 Runtime 不淘汰，所有 Runtime 槽位都在使用时返回 ResourceExhausted。

需要跨独立 Manager/Compute 进程共享时，设置相同的绝对路径 `GRANATUM_NODE_CACHE_ROOT`，并使用一致的 RAM、元数据、在途和磁盘预算；活跃进程之间配置不一致会拒绝打开。该池用于同一主机的合作进程，不是跨机器共享内存。owner credit 由内核文件锁保护，进程退出后可回收；淘汰后仍被引用的页继续计入物理 pin 额度。

L2 使用 `extents/` 下的不可变 sealed extent，包含页身份、内容校验值和可见性证明。后台有界写入、小文件合并与磁盘压力下的大文件废页回收；合并先计费复制缓冲，在同一节点磁盘锁内封装替换文件，不扩大数据配额。CLOCK 回收冷候选，文件删除必须取得排他锁，读者的共享锁阻止删除。数据/proof 分别最多 3584/512 个文件，proof 有独立的有界空间；数据预算不等于目录全部文件的精确字节数。重开先确认权威 ReadView，符合身份与可见区间的候选才可使用。`CONTROL`、`DISK`、`LIMITS` 与 `owners/` 属于共享池控制状态，不能在其他进程使用期间单独删除。旧缓存格式不迁移。

RAM、元数据、在途和 pin 额度分别核算；SQLite pager、Raft、网络、分配器保留及 OS page cache 仍影响 RSS。服务二进制使用固定版本 mimalloc，库调用方自行选择分配器。部署的总内存上限仍应使用 cgroup 等进程资源控制。[2026-11-06 验收记录](../benchmarks/2026-11-06-final-architecture/README.md)保留当时未完成项；[2026-11-11 远程实测](performance.md)使用各自明确的缓存预算，不等同于聚合 4 GiB 容量验收。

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

所有产品测试统一在远程开发机 `10.132.0.5/.6/.7` 执行。常规测试显式设置 `GRANATUM_BASE_DISK_CACHE_BYTES=1073741824`，保持 Compute 缓存开启；例外专项单独记录。完整约定见 [AGENT.MD](../AGENT.MD)。

| 命令 | 范围 |
| --- | --- |
| `cargo test --locked` | Rust 单元/模块测试；ignored 外部存储或长测须显式运行 |
| `make check-structure` | 代码分层依赖 |
| `make fmt clippy` | 格式及 all-targets/all-features 静态检查 |
| `make test-all` | 常规 SQL 集成、failpoint、多节点进程、混沌及静态检查 |
| `make test-full` | 另加 SQLTest 与 SQLite upstream 门禁，需对应外部源码/runner |
| `make test-minio` | 远程开发机上启动 MinIO 的集成与故障路径，环境前提见脚本 |
| `make test-journal-s3` | 外部对象存储的多库/多 Region 归档恢复 |
| `make test-journal-failpoints` / `make test-compaction-failpoints` | 归档/合并发布边界 |
| `make test-recovery-failpoints` | RecoveryRoot/导入崩溃边界 |
| `make test-multinode` | 多进程复制、换主、重启 |

这些是可运行入口，不表示默认命令会执行全部环境专项。本轮 `0835925` 的默认/all-features、SQLTest、真实 S3、PITR/GC、故障注入及三机验收见[架构收敛正确性记录](../benchmarks/2026-11-11-architecture-consolidation/correctness.md)。[2026-11-06 正确性验收](../benchmarks/2026-11-06-final-architecture/correctness.md)保存对应版本的源码、二进制指纹与原始日志；[2026-11-11 远程对照](../benchmarks/2026-11-11-master-review/README.md)只覆盖该轮读写及维护校验，没有重跑完整故障套件。不能把历史通过记录当作当前改动的验收。

SQLTest 使用独立的 `sqlite-shell` example：先 `cargo build --example sqlite-shell`，再运行 `scripts/test-sqltests.sh`。生产 CLI 不解释未知单参数为数据库路径。
