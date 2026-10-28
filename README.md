# Granatum

Granatum（石榴）是面向高密度多库部署的 SQLite over S3 项目。本仓库目前是存储核心的
Rust 单节点可执行原型：验证 SQLite VFS/WAL 提交切口、崩溃恢复和 S3 归档协议；HTTP、
多数据库调度、reader 节点和多节点一致性尚未实现。

它使用仓库内未修改的上游 SQLite amalgamation，
通过 SQLite 公共 VFS ABI 接管 main database 与 WAL 文件：main database 的读取来自
page-server 基线，WAL 的 `xSync` 是提交切口。事务只有在带校验和的 WAL record 已
`fsync` 后才向 SQLite 返回成功。

对象存储使用 Apache OpenDAL 的 S3 service。不可变 image、WAL、state、manifest、
catalog delta 和 catalog commit 都使用 `if_not_exists` 条件创建；`CURRENT` 只是可
覆盖的提示。恢复不使用 LIST，而是读取 `CURRENT` 后依次探测确定的 `r{n+1}` key，
验证前驱摘要，并通过 Range GET 检查 SQLite page 1。

## 已实现的持久协议骨架

- VFS 在 WAL `xSync` 中校验 WAL header、salt、frame checksum 和 commit frame，
  再构造唯一的 `WalTxnRecordV1`；`sqlite3_wal_hook()` 不参与持久性判断。
- `WalTxnRecordV1` 解码和恢复会独立重算 WAL header 及每个 frame 的滚动 checksum，
  同时验证跨事务 frame/salt/checksum 链；不能只靠外层 CRC 把内部无效 WAL 当成有效提交。
- WAL 事务包含 tenant/database/timeline、存储分片及 incarnation/placement epoch、
  writer epoch、generation、连续 LSN、原始 WAL header/frame、page size、db size、
  checksum 起止值和提交时间。
- 单机日志写入 `RaftCommandV1::CommitWal` 的版本化二进制 envelope，带长度、CRC32、
  固定 magic 和保留字段；只有完整写入并 `fsync` 后才向 SQLite 返回成功。该 command
  可直接作为后续单 voter/多 voter Raft 的状态机输入，不另做一套多机格式。
- 已实现 `ShardStateV1`、`ConfirmArchive`、`SealAndOpenGeneration` 和状态机 snapshot
  编解码，强制 `base_lsn <= archived_lsn <= commit_lsn`、连续未归档队列及 generation
  切换前必须归档到 head。目前运行路径只接入了 `CommitWal`；归档确认和切代仍由下一
  阶段接到 OpenDAL publisher，不能据此提前清理日志。
- 启动恢复只截断不完整的日志尾部；完整记录 CRC 错误、未知格式、LSN 空洞或数据库
  身份不匹配都会拒绝启动。协议测试包含固定编码摘要，防止无意改变持久格式。
- 连接使用 SQLite authorizer 锁定 `synchronous`、`journal_mode`、checkpoint、page size、
  mmap 等影响存储语义的 PRAGMA；普通查询、DDL、DML 和 TEMP PRAGMA 不受影响。否则用户
  把 `synchronous` 改为 `OFF/NORMAL` 后，WAL `xSync` 就不再是每个事务的持久提交切口。

## 仓库结构

```text
src/                 Rust 存储协议、运行时、VFS 和 CLI
tests/integration/   端到端 SQL 场景
tests/               故障注入、VFS 压测及 SQLTest 清单
scripts/             本地、MinIO、SQLTest 和 SQLite 官方测试入口
vendor/sqlite/       固定版本的未修改 SQLite amalgamation
```

## 构建和验证

日常构建只需要 C 编译器、Rust stable、GNU Make 和 Python 3；不依赖仓库外的源码目录。

```sh
make test
make test-all
MINIO_BIN=/path/to/minio make test-minio
make fmt
make clippy
```

SQLTest 语料和 SQLite 官方 TCL 源码树体积较大，因此作为可选外部测试输入：

```sh
SQLTEST_ROOT=/path/to/turso make test-sqltests
SQLITE_SOURCE_DIR=/path/to/sqlite make test-upstream-sqlite
```

`make test-all` 是不依赖外部语料的日常门禁；配置好上述两份外部源码后可运行
`make test-full`。

`make test` 包含持久协议单元测试、VFS/WAL 定向测试和确定性故障注入。协议测试固定
envelope 编码摘要，并覆盖 WAL checksum 链、状态约束和 snapshot round-trip。定向测试
覆盖事务、DDL、索引、触发器、外键、savepoint、TEMP spill、约 5 MiB 数据库、切代，
以及删除全部 Compute
文件后从持久日志恢复。故障注入固定随机种子执行 30 次进程重启和 900 次写操作，期间
反复切代、删除本地文件，并在 Compute WAL 和 command log 尾部注入不完整写；每轮都用
独立内存模型、触发器计数和 `PRAGMA integrity_check` 校验结果。

`make test-sqltests` 强制 SQLTest runner 使用 `--backend cli`，因此每条语句都会真实经过
本项目的 SQLite、VFS 和 WAL 提交路径，而不是 runner 内置的 Rust backend。当前清单有
74 个文件、2,051 条测试：2,042 条通过、0 条失败，另有 9 条由上游语料标记跳过。
覆盖 STRICT table、DDL/DML、事务与回滚、外键、触发器、生成列、表达式/部分索引、
CTE、窗口函数、JOIN、UPSERT、RETURNING、TEMP object 和 WITHOUT ROWID 等能力。

清单只作为“标准 SQLite SQL 兼容性”门禁，明确排除 Turso 专属函数/MVCC、sqlite3 shell
点命令与文本浮点格式快照、ATTACH，以及本产品为保护持久协议而禁用的存储 PRAGMA。
这不是 SQLite 官方 TCL 测试套件的替代品；上游引擎基线由下述
`make test-upstream-sqlite` 单独覆盖，后续仍需增加项目 VFS 的崩溃点矩阵和 fuzz/SQLancer
长稳测试。`make test-all` 汇总日常本地门禁；官方 TCL 和 MinIO 因耗时或依赖外部环境，
分别单独执行。

`make test-upstream-sqlite` 使用与项目 amalgamation 完全相同的 SQLite `SOURCE_ID` 构建
官方 TCL `veryquick` 基线。最近一次执行了 382,651 条：382,650 条通过；唯一失败是
测试工具额外静态编入、但产品没有启用的 `zipfile` 扩展错误文案差异
（`zipfile-25.0`）。该测试验证上游引擎和编译配置，不能冒充 Rust VFS 测试；VFS 仍由
`make test` 和 `make test-sqltests` 覆盖。官方脚本要求 Tcl 8.6 或更高版本，并会严格核对
测试源码与项目 `sqlite3.h` 的 `SOURCE_ID`，避免跨版本误测。

MinIO 测试验证两次归档、条件写幂等、Range GET、恢复后继续写，以及 `CURRENT`
被回写到旧 revision 时仍能恢复最新 revision。bucket 创建属于部署时 provisioning；
归档、catalog 和恢复请求全部通过 OpenDAL。

## OpenDAL 配置

必填：

- `S3_BUCKET`

常用可选项：

- `S3_ENDPOINT`：MinIO、OSS 或其他 S3-compatible endpoint；AWS S3 可不填。
- `S3_REGION`：默认 `us-east-1`。
- `S3_ROOT`：bucket 内前缀，默认 `granatum`。
- `S3_ACCESS_KEY_ID` 与 `S3_SECRET_ACCESS_KEY`：必须同时提供；均不提供时使用
  OpenDAL/AWS 默认凭证链。
- `TENANT_ID`：默认 `tenant-default`。
- `DB_ID`：默认 `db-000001`。
- `TIMELINE_ID`：默认 `main`。
- `STORAGE_SHARD_ID`、`SHARD_INCARNATION`、`PLACEMENT_EPOCH`：默认均为 `1`，且必须
  为正整数。这些身份字段写入每个持久 WAL record，恢复时必须完全一致。

示例：

```sh
target/debug/granatum run /tmp/db tests.sql
target/debug/granatum rollover /tmp/db
target/debug/granatum archive /tmp/db 1
target/debug/granatum restore /tmp/restored-db
```

## 原型边界

- page-server 目前仍是本地完整 `main.db` 的模拟器；生产版要替换成按 LSN 远程取页
  加有界本地 page cache，Compute 不保存完整数据库。
- 单节点 WAL service 当前是本地顺序 command log 加 `fsync`，不是单 voter Raft；
  已实现的 command、state machine DTO、snapshot、LSN 和提交切口会原样放入未来的
  Raft storage，单机/多机不分叉两套 VFS。
- 归档当前按 revision 上传完整 image/WAL，用来验证协议，不是 10 万库生产形态；生产
  版仍需 pack、multipart、增量归档、GC、30 天历史和跨库批处理。
- 尚未实现 HTTP、多数据库调度、reader 节点和多节点一致性。
