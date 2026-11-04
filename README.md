# Granatum

Granatum 是以 SQLite、Raft Keeper 和 S3 兼容对象存储为基础的数据库存储实现，面向大量独立数据库、部分数据库活跃的场景。仓库地址：[krun-dev/granatum](https://github.com/krun-dev/granatum)。

Compute 通过 SQLite VFS 读写；写入经 Keeper 多数派持久化确认，日志后台归档到对象存储，页面合并后按需读取。已实现请求幂等、S3-only 恢复、时间点恢复及多节点 Raft。HTTP 服务、自动放置与在线迁移尚未实现。

## 最小性能对照

准备 Rust stable、C 编译器、Python 3.9+ 和 Docker，执行：

```sh
./scripts/compare-sqlite.sh
```

一次跑完 **同机三 Keeper Granatum 与单机原生 SQLite**：自动构建、启动临时 MinIO、生成相同数据、测热点读/单行写/冷点查/冷范围读，并生成汇总。默认 64 MiB payload、3 轮；快速验证用 `--smoke`。结果保存在 `benchmarks/results/`。

[测试说明](benchmarks/README.md) 包含环境条件、SQLite 编译来源、数据生成、SQL、采样/校验方法和真实 S3/TOS 复测方式。本地 MinIO 结果只代表本机环境。

## 构建和功能验证

```sh
cargo build --locked
cargo test --locked
make check-structure
make fmt clippy
```

仓库自带 SQLite amalgamation，由 `build.rs` 编译链接，详情见 [SQLite 源码说明](vendor/sqlite/README.md)。常用 CLI：

- `granatum run ROOT SQL_FILE`：执行 SQL。
- `granatum status ROOT`：查看运行状态。
- `granatum journal-archive ROOT`：归档 Region 日志。
- `granatum compact ROOT`：合并页面并安装基线。

`make test-all` 运行 SQL 集成、恢复和混沌测试；`make test-full` 另需 CI 固定的 SQLTest runner 和 SQLite 上游源码。外部测试源码默认放在 `third_party/`，官方 veryquick 会核对 SQLite source ID。`ATTACH` 尚不支持，SQLTest 排除项列于 [清单](tests/sqltest-exclusions.txt)。

## 实现文档

- [存储设计与当前实现边界](docs/sqlite-remote-storage-production-design.md)
- [多节点部署与故障验证](docs/multi-node-raft.md)

代码依赖方向为 `app → sqlite → runtime → keeper → storage → formats → model`；`support` 提供底层辅助能力。模块内测试位于各模块的 `tests.rs`，进程级验证位于 `tests/` 与 `scripts/`。
