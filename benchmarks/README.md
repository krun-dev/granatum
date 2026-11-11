# Granatum 性能对照与测量记录

最新结果：[2026-11-11 架构收敛验收](2026-11-11-architecture-consolidation/README.md)，覆盖完整正确性门禁、同机四轮读写/维护对照及恢复 I/O。[收敛前的 SQLite/Neon/三机对照](2026-11-11-master-review/README.md)保留为历史。当前结论见[性能分析](../docs/performance.md)，架构见[当前架构](../docs/sqlite-remote-storage-production-design.md)。

所有测试在远程开发机 `10.132.0.5/.6/.7` 执行。常规缓存开启，Keeper 每节点显式 1 GiB；冷缓存保持功能开启但初始为空。以下命令在远程 checkout 运行；专项关闭/容量测试和历史基线单独标注，遵守 [AGENT.MD](../AGENT.MD)。下面的 11 月 5–6 日记录均为历史样本。

历史 Fast 路径实验（当前生产实现已移除）：[目标块优先与后台窗口缓存的数据盘对照](2026-11-05-fast-path/README.md)。使用 `--base-disk-cache-mib 1024 --fast-window-mib 4 --fast-gets-per-second 32 --cache-reuse-probes`，分别统计前台返回与后台下载完成的成本。

冷读缓存专项：[2026-11-05 数据盘上的单 Keeper、三机 Keeper 与 SQLite 对照](2026-11-05-cold-object-cache/README.md)。使用 `--base-disk-cache-mib 1024 --cache-reuse-probes` 比较首次空磁盘缓存、Compute 重启和 Keeper 重启；设为 0 即为原范围读取对照。测试输出目录决定 SQLite/Compute/Keeper 数据所在文件系统。

历史结果：[轻量校验与验证复用的端到端复测](2026-11-05-lightweight-checksums/README.md)。不与新版本混合汇总。

## 默认运行与单 Keeper 复测

```sh
# 快速检查环境、端到端 SQL 和结果校验
./scripts/compare-sqlite.sh --smoke --base-disk-cache-mib 1024

# 默认：64 MiB payload、3 轮、原生 SQLite 与同机三 Keeper
./scripts/compare-sqlite.sh --base-disk-cache-mib 1024

# 单 Keeper：只重跑自身，SQLite 使用仓库内保存的历史样本
./scripts/compare-sqlite.sh --topologies one --rows 262144 --repeats 3 \
  --native-baseline benchmarks/2026-11-05-independent-recovery/native-baseline.jsonl.gz
```

脚本使用同一 release 二进制中链接的 vendored SQLite，不使用系统 `sqlite3`，也不修改 SQLite 内核。SQL 入口是进程内 C API；Keeper 使用 TCP。默认两后端串行运行，三 Keeper 仍在同一台主机，不代表三机网络或独立故障域。

构建需要 Rust stable、C 编译器和 Python；本地 MinIO 还需要 Docker。通常使用 Python 3.9+；历史测试机使用 Python 3.6 时需要可用的 UTF-8 locale，例如 `LC_ALL=en_US.utf8`，以正确保存含中文的源码补丁。`--help` 查看完整参数。

`--native-baseline` 只导入数据集大小匹配且已校验的 SQLite 样本，不重跑 SQLite；与 `--topologies native` 不能同时使用。历史基线不是同时 A/B。名为 `native protocol_preflight` 的阶段只验证对象接口，不是 SQLite 性能负载。

## 外部 S3/TOS

已有 bucket 时，通过环境提供 `S3_ACCESS_KEY_ID`、`S3_SECRET_ACCESS_KEY`，再显式指定端点和 bucket：

```sh
./scripts/compare-sqlite.sh --topologies one --rows 262144 --repeats 3 \
  --native-baseline benchmarks/2026-11-05-independent-recovery/native-baseline.jsonl.gz \
  --endpoint "$S3_ENDPOINT" --bucket "$S3_BUCKET" --region "$S3_REGION" \
  --virtual-host-style
```

按后端需要选择是否使用 virtual-host-style；内网测试必须使用内网端点。每轮生成独立 `dev/sqlite/perf/<run-id>/` 前缀，预检条件 PUT 和 Range GET。不要把凭证写进命令文件、报告或提交。

正常退出会停止本轮 Keeper。外部存储对象清理使用 `python3 scripts/cleanup-performance.py /path/to/run.json`，只清理该元数据记录的测试前缀；保留清理结果和 `verified_empty`。历史正式报告包含对应证明。生产对象存储 GC 尚未实现，不能把这个测试清理工具当生产生命周期管理。

## 负载与计时口径

表为 `kv(id INTEGER PRIMARY KEY, payload BLOB NOT NULL, n INTEGER NOT NULL)`，每行 payload 1024 字节；默认 65536 行即 64 MiB payload，文件总大小不等于 payload 大小。加载每 100 行提交。正式写负载更新前 1024 个热点行的 `n`，不是插入新行。

| 阶段 | 默认每轮样本 | 行为 |
| --- | ---: | --- |
| 加载 | 独立计时 | 建库、写入数据、校验行数与 n 总和 |
| 热点点查 | 10000 | 预热后查询前 128 行，校验 payload 长度/前缀 |
| 1 行/事务 | 1000 | 共 1000 次行更新 |
| 10 行/事务 | 1000 | 共 10000 次行更新 |
| 100 行/事务 | 100 | 共 10000 次行更新 |
| checkpoint / archive / compact | 独立计时 | SQLite checkpoint；Granatum 归档与基线合并，均在写入阶段外 |
| 起始冷点查 | 500 | Granatum 重启 Keeper/Compute、丢弃应用缓存，校验页面来源 |
| 起始冷范围读 1000 行 | 20 | 校验范围长度和结果 |
| 可选 rotation stress | 默认 1000 笔百行事务 | 冷读后重启 Keeper 并启用后台归档，单列长写结果 |

`--rotation-stress --stress-samples 10000` 表示 10000 笔事务、100 万次行更新；不是 100 万个不同新行。范围读只有 20 个样本时，p99 基本是该轮最大值，不适合作 SLA。

SQL 延迟包含 SQL 调用前必须完成的 WAL 维护；TPS 按整个循环墙钟时间计算，包含 SQL 构造、逐条结果检查和轮转，不包含启动/预热或阶段间显式合并。各轮 p50/p99/TPS 分别取中位数，不混池，也不能用 `1/p50` 推导 TPS。

SQLite 使用 4 KiB 页、WAL、FULL、关闭 mmap/自动及连接关闭 checkpoint；写完阶段后显式 checkpoint。Granatum 保留 FULL 提交回调，但 Compute 不做本地 WAL fsync，等待 Keeper 持久化和 apply。两者的缓存和进程预算不相同。

SQLite 冷读没有清 OS page cache；Granatum 的对象存储冷读与其条件不同。测试串行单客户端，不能据此推断并发容量、跨机延迟或最大数据库规模。

## 维护参数

| CLI 参数 | 默认 |
| --- | ---: |
| `--wal-rotate-mib` | 64 |
| `--wal-idle-mib` / `--wal-idle-ms` | 16 / 1000 |
| `--wal-capacity-mib` | 128 |
| `--archive-interval-ms` | 10000 |
| `--archive-target-mib` | 64 |
| `--journal-backlog-mib` / `--archive-batch-mib` | 128 / 64 |
| `--recovery-interval-ms` / `--recovery-checkpoint-ms` | 250 / 60000 |
| `--recovery-queue-mib` / `--recovery-catchup-batches` | 64 / 2 |
| `--admission-wait-ms` / `--admission-poll-ms` | 20000 / 25 |
| `--stress-samples` | 1000 |

加载和写循环不按事务数重连、不人工同步归档。WAL 维护按已提交大小触发；Keeper 积压达到配置的准入预算（默认 128 MiB）时按实际准入规则等待，默认最多 20 秒。后台竞争与真实容量等待自然进入测量，不为测试提前清空积压或隐藏错误。

周期 compaction 在 benchmark 中关闭，冷读准备阶段显式运行。冷读时暂时关闭后台维护以检查来源，长写时重新启用后台归档。这个设置与默认每 60 秒运行 compaction 的部署配置不同。

吞吐和延迟以客户端端到端调用及完整循环墙钟为准，包含实际背压和轮转。后台恢复时间独立记录，不能与端到端时间相加、相减或用来代替实测收益。

每 2 秒只读采样积压/worker 状态，不触发归档。`maintenance_ms` 与 `connection_maintenance.archive_work_ms` 在正常写阶段应为 0；WAL 轮转单独计入 `wal_rotation_ms`。短测仍须结合积压判断，不能直接当作长期可持续吞吐。

## 结果与可追溯记录

| 文件 | 内容 |
| --- | --- |
| `run.json` | 成功/失败、数据集、配置、环境、源码/二进制指纹、基线来源 |
| `samples.jsonl` 或 `.gz` | 每轮各阶段延迟、SQL 校验、前后计数器和积压采样 |
| `summary.csv` / `summary.md` | 三轮中位数，CSV 另有轮间范围 |
| `runner/`、`source.patch` | 实际脚本和相对提交的源码差异 |
| `source-provenance.json` / `binary.json` | 正式导出报告的完整源码/二进制指纹 |
| `cleanup.json` | 测试对象前缀清理与空前缀检查 |

以下均为历史测量，不能把某轮的设置或缺陷当成当前架构：

| 记录 | 用途 |
| --- | --- |
| [WAL 整块字节编解码](2026-11-05-bulk-bytes/README.md) | RPC/日志整块字节处理与 Raft 共享缓冲，历史端到端对照 |
| [独立恢复维护](2026-11-05-independent-recovery/README.md) | 恢复线程与归档解耦，端到端对照 |
| [RPC 与恢复回放](2026-11-04-rpc-recovery/README.md) | 借用 RPC 请求、恢复回放复用；恢复仍与归档串行 |
| [WAL 编码与验证复用](2026-11-04-wal-reuse/README.md) | 前一轮：Compute 大缓冲/clone 与 Keeper apply 去重 |
| [归档准入与有界追赶](2026-11-04-archive-admission/README.md) | 修复积压上限直接报错，验证重启长写 |
| [正常后台归档](2026-11-04-async-archive/README.md) | 去掉 benchmark 人工归档等待，保留当时失败现场 |
| [WAL 维护](2026-11-04-wal-maintenance/README.md) | 旧测试仍有 32 MiB 人工同步归档，不代表正常后台写入 |

原始样本、旧 SQLite 基线和历史源码指纹用于追溯，不随当前架构文档更新而改写。不同轮次源码、维护策略或数据集不一致时，必须说明比较限制。
