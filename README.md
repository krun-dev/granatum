# Granatum

**低成本的 SQLite over HTTP 解决方案。**

Granatum 致力于让应用通过 HTTP 使用独立的 SQLite 数据库，面向需要管理大量数据库、但只有部分数据库同时活跃的场景，例如多租户应用、每用户或每项目一个数据库。

通过按需运行、共享计算资源，以及基于 OSS/S3 的日志和页面存储，Granatum 旨在降低数据库的托管与运维成本。每个数据库保留独立的 SQL、事务和数据空间，无需为每个库配置独立的服务进程或完整本地副本。具体成本优势将通过压测和成本模型验证。

项目按阶段实现：当前已接通存储、归档、页面合并、请求幂等、S3-only 恢复、时间点恢复，以及多节点 Raft 通信、成员变更和故障切换。HTTP 服务层、自动放置和 writer lease/在线迁移仍待实现。单节点与多节点共用同一套协议、状态机和对象格式；多节点部署及验证方法见[多节点 Keeper](docs/multi-node-raft.md)。

## 当前存储路径

- 保留 SQLite WAL/FULL 与 `xSync` 提交钩子，Compute 本地 WAL 不做同步刷盘；WAL 提交先经 Region/Raft 确认；后台把多库事件聚合为 Region 级 Journal Segment，并通过 `DecideArchive/ConfirmArchiveCommit` 发布。归档只推进 `archived_lsn`，本机 compaction 通过 `InstallBase` 单独推进 `base_lsn`。
- MAIN 固定视图按 Page Base、S3 archived Journal 和 Region live tail 三层解析；compaction 把最多 16 页的 chunk 聚合到目标约 64 MiB 的 Bundle，复用未修改 chunk，不物化完整本地数据库。
- 本地 WAL 在空闲连接边界轮转，有效目标为 `min(配置目标, Compute WAL 配额 / 2)`。配置目标默认 64 MiB，默认 32 MiB WAL 配额对应 16 MiB；轮转不要求前台 checkpoint、S3 归档或 compaction。
- MAIN 页缓存按不可变 LSN 隔离，会话切换保留有界缓存。Keeper 节点共享 8 MiB Segment 物理范围缓存；随机读保持精确 Range，确认连续扫描后按 256 KiB 窗口读取/预取，前台至多 4 个 Range 在途，单次 GET 至多 1 MiB。
- Journal v4、Page Base v2 和恢复对象使用显式版本化二进制编码。新集群 S3-only/PITR 恢复已接通；archive generation 切换、远程 GC 和原地在线灾备切换仍待实现。

当前能力、旧工具边界和剩余工作统一维护在[生产设计文档第 3 节](docs/sqlite-remote-storage-production-design.md#3-当前实现与目标边界)。

## 代码结构

`src/lib.rs` 是核心库入口，`src/main.rs` 负责启动命令行。生产代码按以下方向依赖：

```text
app → sqlite → runtime → keeper → storage → formats → model
                          所有层 → support
```

每层可以直接使用下层模块，禁止反向依赖上层模块。

| 目录 | 职责 |
| --- | --- |
| `src/app/` | 命令行、多库 RuntimeManager 和恢复流程编排 |
| `src/sqlite/` | SQLite 连接、SQL 限制、VFS 回调和内部 FFI 绑定 |
| `src/runtime/engine/` | 单库的本地 WAL、MAIN 视图、资源配置、Keeper 连接和重启恢复 |
| `src/keeper/node/` | Region 生命周期、RPC 服务、归档发布、compaction 编排和后台调度 |
| `src/keeper/state/` | Raft 命令应用、元数据、归档与合并决策、固定视图读取、本地 GC 和 Raft 快照 |
| `src/keeper/{client,rpc,log,files}.rs`、`src/keeper/log/` | 路由、TCP 通信、独立 Raft 顺序日志、内存状态机及原子恢复快照 |
| `src/storage/` | 对象存储接口与 S3 实现、页面和索引缓存、归档与基线读取、compaction 执行和日志重放 |
| `src/formats/` | Journal、Segment、Page Base、Index、Bundle 的规范编码，不执行存储 I/O |
| `src/model/` | WAL、身份与状态类型、对象引用、二进制编解码及 compaction 接口约定 |
| `src/support/` | 文件路径检查和进程崩溃故障注入 |

旧的 `checkpoint/archive/restore/set-current` 命令仍使用 frozen-generation、page pack 和 JSON catalog，代码位于 `src/storage/checkpoint.rs`、`src/runtime/engine/checkpoint.rs` 和 `src/app/restore.rs`，不再扩展为日常存储协议。规范 EmptyBase 初始化和旧基线回退仍使用 page-pack/JSON；已使用旧 frozen checkpoint 的 Region 与新 Journal 归档互斥，不提供两套协议间的迁移。

Keeper 提交只等待多数派 Raft 日志持久化和内存 apply；redb 使用内存 backend，WAL/Journal 共享内存内容。后台完整快照持久化后才允许回收相应 Raft 日志，重启通过快照、日志和一致性读取屏障恢复。内存开销见[500 库测量](benchmarks/2026-11-04-memory-state-machine.md)。

两个关键职责边界：

- 存储读取器接收固定的 `PageReadPlan`，通过 `ExtentCursor` 接口遍历历史目录，不直接依赖 Keeper 或 redb 状态机。
- Compaction 执行器负责上传不可变输出，基线安装由 Keeper 的 Raft 状态机完成。后台 S3 I/O 在状态机锁之外执行。

单元测试放在各模块的 `tests.rs` 或 `product_tests.rs` 中，允许跨层复用测试数据和辅助函数。命令行级别的 SQL、恢复、S3 和崩溃测试放在 `tests/` 与 `scripts/` 中。

## 构建与验证

```sh
cargo build --locked
cargo test --locked
make check-structure
make fmt clippy
```

`make test-all` 还会运行本地 SQL 集成、崩溃恢复和混沌测试。配置独立的 S3 测试 bucket/prefix 后，可运行：

```sh
make test-journal-s3
make test-journal-failpoints test-compaction-failpoints test-recovery-failpoints
```

`make test-full` 在 `test-all` 基础上增加选定 SQLTest corpus 和匹配源码版本的 SQLite 官方 veryquick 测试，需要先准备 CI 所固定的外部源码和 SQLTest runner。SQLTest 经过 Granatum 的 Runtime/VFS；官方 veryquick 验证 SQLite 引擎基线，两者不能相互替代。

SQLite 官方源码默认位于 `third_party/sqlite-src`；放在其他目录时，通过 `SQLITE_SOURCE_DIR=/path/to/sqlite-source make test-full` 指定。测试脚本会核对源码 `manifest.uuid` 与项目 SQLite header 的 source id，拒绝混用版本。

当前不支持同一 SQLite 连接通过 `ATTACH` 跨库访问。混合测试文件中的 12 个相关用例在 [排除清单](tests/sqltest-exclusions.txt) 中逐一列出，runner 会显式报告为 skipped；同文件的其余用例继续执行，上游 corpus 不修改。清单中的名称失效或用例不再包含 ATTACH 时门禁失败，新增用例不会被自动忽略。请求测试另外验证 ATTACH 被拒绝时，整笔请求回滚且重复提交仍返回原失败回执。

`make test-minio` 会启动真实 MinIO，并运行原有 S3 链路、Journal/Page Base 多 Region 测试，以及 Journal、compaction、RecoveryRoot 和请求回执的故障测试。

真实对象存储的性能对照方案、采样条件及执行方法见 [benchmarks/README.md](benchmarks/README.md)。压测入口需显式开启 `--features benchmarks`；普通构建不包含该入口或 HTTP 请求计数。S3 默认使用 path-style 寻址，需要 virtual-host 寻址的服务（如本轮 TOS）可设置 `S3_VIRTUAL_HOST_STYLE=true`。

常用命令：

- `granatum run ROOT SQL_FILE`：执行 SQL 文件。
- `granatum status ROOT`：查看运行状态。
- `granatum journal-archive ROOT`：手动归档一批 Region 日志。
- `granatum compact ROOT`：手动合并已归档页面并安装新基线。

请求级接口使用 `granatum request-key` 生成带创建时间的 key，再通过 `granatum sql-request ROOT REQUEST_JSON` 提交完整事务，例如：

```json
{"key":"替换成 request-key 输出的 32 位十六进制值","statements":[{"sql":"INSERT INTO items(value) VALUES (?)","params":[{"type":"text","value":"hello"}]}]}
```

同一 key 在创建后的 1 小时内返回原状态及提交位置；不同 SQL/参数返回冲突，过期 key 永远不能重新执行。回执与 WAL 原子提交，零行更新、只读请求和已回滚的 SQL 失败使用独立完成事件。重试不重复返回原查询/RETURNING 行。事务边界由服务管理，用户 SQL 中的事务命令和 PRAGMA 会被拒绝。每 Region 当前最多保留 65,536 条、16 MiB 有效回执，达到容量时在执行前拒绝新请求，并在提交时再次检查；不会淘汰尚有效的回执。

`granatum recovery-checkpoint ROOT` 发布已确认归档位置的 RecoveryRoot；普通启动发现已有远程历史时会拒绝静默新建空库。首次恢复根尚未发布的故障可在显式恢复时从完整 g0 归档链重建。后台归档也会自动发布，检查点间隔约一分钟，后续归档仍可恢复。恢复只读取 S3：

```sh
# 其余 S3、TENANT_ID、DB_ID、STORAGE_SHARD_ID 等配置与源 Region 一致。
# 目标 CLUSTER_ID 必须是新的命名空间，本地 ROOT 必须没有 Keeper 数据。
CLUSTER_ID=recovered granatum restore-region NEW_ROOT source-cluster
# 指定 Unix 微秒时间，恢复到不晚于该时间的最后一个已归档完整事务。
CLUSTER_ID=recovered granatum restore-region PITR_ROOT source-cluster 1793577600000000
```

默认 PITR 窗口为 30 天；`GRANATUM_PITR_RETENTION_SECS=60` 可用一分钟窗口验证恢复和窗口外拒绝，允许范围为 60 秒至 30 天。时间是 Region 单调提交时间，尚未归档的尾部不在 S3-only 恢复范围内；命令输出实际恢复切点。当前保留全部远程历史，尚未实施远程 GC。单个状态检查点目前上限为 256 MiB，面向大 Region 的元数据分片和流式检查点仍待实现。

恢复会导入同一 Region 的全部数据库、页面目录和幂等回执，并启动新的本地 WAL 会话；不会下载完整数据库。本地导入后可以继续读写。多 Region 管理由 `RuntimeManager::open_recovered` 和 `register_recovered_region` 接入；调用方需要已知源 Region 标识。RecoveryRoot 已发布但本地初始化中断时，可以用 `recover-open` 在另一个新目录导入该根。此命令用于刚创建的恢复目标；再次从灾难中恢复一个已使用的集群，应选择另一个新的目标集群。

当前恢复采用新集群隔离，原地在线切换、旧集群 writer fencing 和自动路由切换仍属于后续控制面工作。HTTP 服务需要调用 `Database::execute_request` 才能获得上述请求幂等语义；`run` 是 SQL 调试入口。

已实现能力和剩余生产工作见[生产设计文档](docs/sqlite-remote-storage-production-design.md)。
