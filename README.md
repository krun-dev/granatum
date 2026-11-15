# Granatum

Granatum 用未修改的 SQLite 执行 SQL，通过 VFS 把 WAL 事务提交到 Raft Keeper，并将日志异步归档到 S3 兼容对象存储。Compute 的 MAIN 页面按固定 LSN 从缓存、Keeper 日志和对象存储读取，不保存完整本地数据库。

当前提供 Rust API、CLI 和 SQL HTTP 服务，支持多 Region、多节点 Raft、请求幂等、页面 compaction、S3-only 恢复和时间点恢复。Compute 使用分页 MAIN、节点共享页缓存、可续租 WriterSession 与持久 ReadView；远端历史 GC 受保留凭证和恢复依赖约束。自动放置和在线迁移控制面尚未实现。

## 架构入口

```mermaid
flowchart LR
    A["Rust API / CLI / HTTP"] --> B["Compute：SQLite + VFS"]
    B --> C["Keeper：Raft 持久提交 + 内存状态机"]
    C --> D["异步归档与页面合并"]
    D --> E["S3：归档日志 / Page Base / 恢复状态"]
    E --> F["固定 LSN 页面读取"]
    C --> F
    F --> B
```

正常 SQL 成功返回前等待 Keeper 多数派日志持久化与状态应用；不直接等待 S3。未归档积压达到上限时，Keeper 会等待后台释放容量。单 voter 部署永久丢盘，或多 voter 部署的整个 Region 副本全部丢失，只能恢复已归档的完整事务前缀。

- [写入链路与持久化边界](docs/write-path.md)覆盖 SQL 提交、容量准入、TOS 归档、本地快照、日志回收和崩溃恢复。
- [当前架构与存储协议](docs/sqlite-remote-storage-production-design.md)：提交、读取、WAL 轮转、归档、恢复与能力边界。
- [SQL HTTP 接入](docs/sql-http.md)：Turso/libSQL 和 Cloudflare D1 REST 兼容接口。
- [运行与配置](docs/operations.md)：CLI、环境变量、资源上限与验证入口。
- [多节点 Keeper](docs/multi-node-raft.md)：启动、路由、成员变更与故障恢复。
- [性能与剩余瓶颈](docs/performance.md)：最新实测、计时边界、待验证的优化点。
- [架构收敛方案](docs/superpowers/specs/2026-11-11-architecture-consolidation-design.md)：保留多 Region/PITR，已完成正式读取、缓存加载、compaction 接口、状态规则与诊断边界收敛。
- [Compute 读取与缓存长期设计](docs/compute-read-path-design.md)：2026-11-05 设计背景与目标。
- [读取路径实现与验证](docs/compute-read-path-implementation.md)：2026-11-05/06 实现和测试历史。
- [PRAGMA 支持矩阵](docs/sqlite-pragma-support.md)：可查询、可修改、不开放的项目及错误建议。
- [复测方法与历史记录](benchmarks/README.md)：相同负载对照原生 SQLite。
- [2026-11-11 远程对照数据](benchmarks/2026-11-11-master-review/README.md)：三台开发机上的重构前后、SQLite 与自建 Neon 对照。
- [2026-11-06 架构验收与图表](benchmarks/2026-11-06-final-architecture/README.md)：历史版本的正确性记录及当时尚未完成的性能验收，不与最新轮次混合汇总。

## 构建与验证

测试统一在远程开发机 `10.132.0.5`、`10.132.0.6`、`10.132.0.7` 执行。以下验证命令在远程 checkout 运行，常规缓存配置和同机对照规则见 [AGENT.MD](AGENT.MD)。

```sh
cargo build --locked
GRANATUM_BASE_DISK_CACHE_BYTES=1073741824 cargo test --locked
make check-structure
```

仓库通过 `build.rs` 编译 [vendored SQLite](vendor/sqlite/README.md)。Rust 工具链和 C 编译器为构建前提。在远程开发机上做无 S3 的单机功能验证，可使用一个新的独立目录：

```sh
# UnsafeLocal 与 S3_BUCKET 不能同时配置。
cat > /tmp/granatum-demo.sql <<'SQL'
CREATE TABLE kv(id INTEGER PRIMARY KEY, value TEXT);
INSERT INTO kv VALUES(1, 'hello');
SELECT * FROM kv;
SQL
env -u S3_BUCKET GRANATUM_UNSAFE_LOCAL_NO_S3=1 \
  target/debug/granatum run /tmp/granatum-demo /tmp/granatum-demo.sql
```

示例目录需首次使用；重复执行同一建表脚本会报表已存在。UnsafeLocal 不提供对象存储归档/灾备，真实 S3 和多节点配置见运行文档。

## 性能对照

在远程开发机执行；常规测试保持缓存开启：

```sh
./scripts/compare-sqlite.sh --smoke --base-disk-cache-mib 1024
```

脚本构建 release 二进制、启动临时 MinIO，并运行同机三 Keeper 与原生 SQLite；需要 Python、Docker 及 C/Rust 构建环境。正式默认数据集为 64 MiB payload、三轮。`--topologies one` 测单 Keeper；`--native-baseline` 复用历史 SQLite 样本。

[最新远程对照](benchmarks/2026-11-11-master-review/README.md)保留版本、缓存条件及逐轮统计；[性能分析](docs/performance.md)区分短负载、冷启动、归档恢复和三机结果，不将其外推为生产容量。

## 代码导航

| 层 | 主要职责 |
| --- | --- |
| `app` | CLI、SQL HTTP、RuntimeManager、恢复导入、benchmark |
| `sqlite` | SQLite FFI、连接策略、VFS、请求事务 |
| `runtime` | Compute 状态、WAL 提交/会话同步、MAIN 视图 |
| `keeper` | 路由/RPC、Raft、内存状态机、后台维护 |
| `storage` | 对象接口、读取/缓存、合并与恢复执行 |
| `formats` / `model` | 对象 codec、身份、WAL/幂等/compaction 协议 |

依赖只能向下层；`support` 提供底层辅助。完整验证入口见[运行与配置](docs/operations.md#验证入口)。
