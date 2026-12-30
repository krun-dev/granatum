# Granatum

Granatum 使用未修改的 SQLite 执行 SQL，通过 VFS 将 WAL 事务提交给 Raft Keeper，并将已提交历史异步归档到 S3 兼容对象存储。Compute 按固定读取视图从缓存、Keeper 和对象存储获取页面。

当前提供 Rust API、CLI 和 SQL HTTP 服务，支持多 Region、多节点 Raft、请求幂等、页面 compaction、对象存储恢复和时间点恢复。Compute 使用可续租 WriterSession 与 ReadView。自动放置和在线迁移控制面尚未实现。

## 架构与运行

- [当前架构和数据模型](docs/architecture.md)介绍组件、持久性、身份、会话和归档。
- [写入、查询与恢复链路](docs/data-flow.md)逐步说明前台与后台路径及性能观察点。
- [多节点 Keeper](docs/multi-node-raft.md)介绍启动、路由、成员变更和故障恢复。
- [SQL HTTP 接入](docs/sql-http.md)介绍 Turso/libSQL、D1 SQL、按库授权和单 Compute 在线管理。
- [运行与配置](docs/operations.md)介绍 CLI、环境变量、资源限额和验证入口。
- [SQLite PRAGMA 支持](docs/sqlite-pragma-support.md)列出可查询、可修改和不开放的项目。
- [性能测试流程](benchmarks/README.md)与[最新容量报告](benchmarks/latest/README.md)。

## 构建与验证

仓库通过 build.rs 编译 vendored SQLite。构建需要 Rust stable 和 C 编译器。正常缓存配置与远程测试约定见 [AGENT.MD](AGENT.MD)。

```sh
cargo build --locked
GRANATUM_BASE_DISK_CACHE_BYTES=1073741824 cargo test --locked
make check-structure
```

远程开发机的单机功能验证可使用新的独立目录：

```sh
cat > /tmp/granatum-demo.sql <<'SQL'
CREATE TABLE kv(id INTEGER PRIMARY KEY, value TEXT);
INSERT INTO kv VALUES(1, 'hello');
SELECT * FROM kv;
SQL
env -u S3_BUCKET GRANATUM_UNSAFE_LOCAL_NO_S3=1 \
  target/debug/granatum run /tmp/granatum-demo /tmp/granatum-demo.sql
```

该示例使用 UnsafeLocal 存储模式。S3 和多节点配置见运行文档。

## 代码导航

| 层 | 职责 |
| --- | --- |
| app | CLI、SQL HTTP、RuntimeManager、benchmark |
| sqlite | SQLite FFI、连接策略、VFS、事务 |
| runtime | Compute 会话、WAL 提交、MAIN 视图与缓存 |
| keeper | RPC、Raft、状态机、归档和 compaction |
| formats / model / storage | 协议、持久格式、对象访问与恢复 |
