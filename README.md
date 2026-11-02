# Granatum

**低成本的 SQLite over HTTP 解决方案。**

Granatum 致力于让应用通过 HTTP 使用独立的 SQLite 数据库，面向需要管理大量数据库、但只有部分数据库同时活跃的场景，例如多租户应用、每用户或每项目一个数据库。

通过按需运行、共享计算资源，以及基于 OSS/S3 的日志和页面存储，Granatum 旨在降低数据库的托管与运维成本。每个数据库保留独立的 SQL、事务和数据空间，无需为每个库配置独立的服务进程或完整本地副本。具体成本优势将通过压测和成本模型验证。

项目按阶段实现：当前已接通存储、归档和页面合并链路，HTTP 服务层、多节点 Raft 通信、成员管理及故障切换仍待实现。目标支持多节点部署，单节点与多节点共用同一套协议、状态机和对象格式。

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
| `src/keeper/{client,rpc,log}.rs` | 路由与客户端协议、TCP 通信协议、基于 redb 的 Raft 日志存储 |
| `src/storage/` | 对象存储接口与 S3 实现、页面和索引缓存、归档与基线读取、compaction 执行和日志重放 |
| `src/formats/` | Journal、Segment、Page Base、Index、Bundle 的规范编码，不执行存储 I/O |
| `src/model/` | WAL、身份与状态类型、对象引用、二进制编解码及 compaction 接口约定 |
| `src/support/` | 文件路径检查和进程崩溃故障注入 |

旧的 frozen-generation checkpoint 工具位于 `storage/checkpoint.rs`、`runtime/engine/checkpoint.rs` 和 `app/restore.rs`，与日常 Journal/Page Base 路径分开维护。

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
make test-journal-failpoints test-compaction-failpoints
```

常用命令：

- `granatum run ROOT SQL_FILE`：执行 SQL 文件。
- `granatum status ROOT`：查看运行状态。
- `granatum journal-archive ROOT`：手动归档一批 Region 日志。
- `granatum compact ROOT`：手动合并已归档页面并安装新基线。

已实现能力和剩余生产工作见[生产设计文档](docs/sqlite-remote-storage-production-design.md)。
