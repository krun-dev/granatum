# Granatum 与单机 SQLite

默认对照为同一台机器上的 **3 个独立 Keeper 进程 + 1 个 Compute 进程**，对比 **1 个原生 SQLite 进程**。两边使用同一个 release 二进制内链接的 SQLite，以相同 SQL 和数据串行运行；每轮交替先后顺序。SQL 入口是进程内 C API，Keeper 走回环 TCP。这里没有 HTTP 服务，也不代表三台独立机器的可用性或跨机网络性能。通过 `--topologies one` 可只跑单 Keeper；`--native-baseline` 可导入旧 SQLite 样本，不重测 SQLite。

最新提交路径优化与单 Keeper 对照见 [2026-11-04 WAL 编码与验证复用](2026-11-04-wal-reuse/README.md)，SQLite 继续使用历史样本。

归档修复和细分计时见 [2026-11-04 归档背压与有界恢复追赶](2026-11-04-archive-admission/README.md)：原先失败的重启后 10,000 笔百行事务现已通过。

正常后台归档下的单 Keeper 测量见 [2026-11-04 异步归档对照](2026-11-04-async-archive/README.md)，SQLite 复用历史数据。此前 [WAL 维护对照](2026-11-04-wal-maintenance/README.md) 保留了 32 MiB 人工同步归档，不能作为正常异步写入的吞吐结论。

## 一键复测

前置条件：Linux 或 macOS、64 位环境、Rust stable/Cargo、C 编译器、Python 3.9+、Git，以及可运行 Linux 容器的 Docker。首次构建需下载 Cargo.lock 中的依赖，首次本地运行需构建 MinIO 镜像（下载 Debian 基础镜像及固定版本的官方 MinIO 二进制并核对 SHA-256）；无需系统 sqlite3 或 Python 第三方包。

```sh
git clone https://github.com/krun-dev/granatum.git
cd granatum
./scripts/compare-sqlite.sh
```

默认生成 65,536 行（64 MiB **payload**，不等于数据库文件大小），每组独立建库、重复 3 轮。脚本依次构建、启动临时 MinIO、建 bucket、验证 S3 条件写和 Range GET、启动三节点、生成数据、测量并校验、汇总结果，最后停止自己启动的 Keeper 并删除临时 MinIO 容器及卷。本地数据库和测量文件保留在 `benchmarks/results/run-*/`，每次使用独立 UUID，不覆盖旧结果。

```sh
# 小规模冒烟：1,024 行、1 轮，确认环境与流程可用
./scripts/compare-sqlite.sh --smoke

# 256 MiB payload、3 轮；可指定同一块测试磁盘
./scripts/compare-sqlite.sh --rows 262144 --repeats 3 --output /path/to/test-disk/results

# 查看全部选项，不触发编译或运行
./scripts/compare-sqlite.sh --help
```

Docker MinIO 适合功能复测和本机对照，尤其 macOS Docker 的对象存储在 Linux 虚拟机里，不能把结果称作真实云对象存储性能。默认按 [Dockerfile](../scripts/benchmark-minio.Dockerfile) 构建固定版本的 MinIO（amd64/arm64），后续复用 Docker 构建缓存；也支持 `--minio-image` 指定已有镜像。实际镜像 ID 会写入结果。异常和 Ctrl-C 也会触发进程清理，失败记录不会标成完成。

要测真实 TOS，准备已有的测试 bucket，通过环境变量提供 `S3_ACCESS_KEY_ID`、`S3_SECRET_ACCESS_KEY`，然后运行：

```sh
./scripts/compare-sqlite.sh \
  --endpoint https://tos-s3-cn-beijing.ivolces.com \
  --bucket YOUR_TEST_BUCKET --region cn-beijing --virtual-host-style
```

这要求测试机能连接该内网端点。其他兼容 S3 的服务也可指定 endpoint/region，默认 path-style。脚本不继承代理、旧 BENCH/GRANATUM 配置或其他 S3 配置，避免测试条件被当前 shell 改写；凭证不写入报告。S3 必须支持不可变条件创建和 ETag 条件更新，预检失败就停止。每轮使用 `run.json` 中的独立 `s3_root` 前缀，外部存储对象保留用于排查；TOS 可使用现有清理工具（另需 boto3）：

```sh
python3 scripts/cleanup-performance.py benchmarks/results/run-.../run.json
```

清理工具只接受已结束运行记录里的 TOS UUID 前缀；其他 S3 服务请按 `s3_root` 精确清理，包括开启版本控制时的对象版本。

## SQLite 是怎么生成的

**引擎**：仓库已包含 `vendor/sqlite/sqlite3.c`、`sqlite3.h`、`sqlite3ext.h`，不在测试时下载或调用系统 SQLite。版本为 3.54.0，源码 ID 和 SHA-256 见 [vendor/sqlite/README.md](../vendor/sqlite/README.md)。[build.rs](../build.rs) 通过 `cc` 编译这份 amalgamation 并静态链接进 Granatum，启用 `SQLITE_THREADSAFE=1`、FTS5、RTREE、数学函数和 URI。一键入口清除 `SQLITE_DIR` 覆盖，两组实际 `sqlite_source_id()` 必须一致。

**数据库**：每一轮、每个后端都从空目录执行同一份 Rust 生成逻辑，见 [benchmark.rs](../src/app/benchmark.rs)。本地文件为 `native-轮次/compute/native.sqlite`；Granatum 用同样 SQL 经 VFS 写入 Keeper，并归档到对象存储，不预先复制 SQLite 文件。

```sql
CREATE TABLE kv(id INTEGER PRIMARY KEY, n INTEGER NOT NULL, payload BLOB NOT NULL);
CREATE INDEX kv_n ON kv(n);
-- id 从 1 到 rows，初始 n=id；每 100 行一个 INSERT 事务。
```

每行 payload 固定 1,024 字节：以 `id XOR 0x5a17927439af8bc1` 为状态，用 64 位 xorshift（左移 13、右移 7、左移 17）产生 128 个小端 u64。数据可重现，不使用全零或重复字符串。查询 trace 每阶段以 `0xf6371aab6c92041d` 为随机种子。两组生成后的行数、`sum(n)` 和 SQLite source ID 都会校验。

## 测试条件与步骤

| 条件 | 单机 SQLite | 三节点 Granatum |
| --- | --- | --- |
| SQLite 配置 | 4 KiB 页、WAL、FULL、约 2,000 KiB pager、关闭 mmap | 相同 SQLite 页和 pager 配置、WAL/FULL 提交回调 |
| 提交持久化 | 本地 WAL 同步落盘；禁用自动及连接关闭 checkpoint | Compute WAL 不做本地 fsync；等待 Keeper Raft 多数派持久化及 apply |
| 额外缓存 | OS page cache | Compute 页缓存 4 MiB；Segment 索引、Base 索引、Base chunk、节点共享 Segment 物理缓存各至多 8 MiB；compaction 临时窗口 32 MiB；总预算不与 SQLite 相等 |
| 后台维护 | 写后显式 checkpoint(TRUNCATE) | 后台归档默认 64 MiB / 10 秒；周期 compaction 关闭，冷读准备阶段显式归档与合并 |
| 连接 | 阶段内保持一个连接，阶段间新进程 | 阶段间新 Compute；写入前按已提交 WAL 大小检查维护，默认 64 MiB 强制阈值、128 MiB 容量 |
| 存储 | 本机文件系统 | 三个 Keeper 共用本机文件系统；对象存储按运行配置 |

加载阶段每 100 行提交，加载与写循环都不主动同步归档、不按事务次数重连；WAL 轮转按大小单独触发。Keeper 后台按正常阈值归档，测试不提前清空积压，也不自动重试积压上限错误。未归档积压硬上限仍为 128 MiB；Keeper 在容量不足时等待后台释放容量，默认最多 20 秒，超时才失败。测试不额外等待归档。加载时间独立记录，没有多客户端并发。此前 32 MiB 人工同步归档模式的历史结果不能视为后台归档下的正常写入吞吐。

| 顺序 | 场景 | 默认每轮样本 | 测量方法 |
| --- | --- | ---: | --- |
| 1 | 热点点查 | 10,000 | 预热前 128 行，随机查询其中一行的 payload 长度与前 8 字节 |
| 2 | 1 / 10 / 100 行写入 | 分别 1,000 / 1,000 / 100 笔事务 | `BEGIN IMMEDIATE; UPDATE kv SET n=n+1 WHERE id=…; COMMIT;`，循环更新前 1,024 行 |
| 3 | checkpoint / archive / compact | 单独计时 | SQLite checkpoint；Granatum 归档、生成 Page Base、再归档 |
| 4 | 起始冷点查 | 500 | 全表均匀随机主键查询；Granatum 重启三个 Keeper 和 Compute |
| 5 | 起始冷范围 | 20 | 再重启，随机连续 1,000 行，`SELECT sum(length(payload)) …`，不传回 BLOB |

每个冷阶段只在开始时重置进程缓存，后续请求可复用缓存；**不清 OS page cache**。SQLite 是 pager 起始冷，Granatum 要从对象存储读取 Page Base；脚本断言归档已追上提交位置、有 Base 且发生了实际 Base Range GET，失败即停止。两组缓存条件和持久化语义有上述差异。

冒烟改为热点 100 次、写入 20 笔、冷点查 20 次、范围 2 次。范围 p99 默认只有 20 个样本，等于该轮最大值，不能用作 SLA。

## 怎样看结果

- `run.json`：完成/失败状态、机器/系统/CPU 数、Git commit/工作区状态、二进制与源码哈希、实际 SQLite source ID、对象存储条件、清理状态。
- `runner/`：本轮使用的测试脚本与 MinIO Dockerfile 副本。
- `source.patch`：相对 commit 的 Rust/构建代码改动，用来识别未提交版本。
- `samples.jsonl`：逐轮阶段原始数据，包括每条 SQL 耗时、初始化/维护耗时、正确性校验、Keeper 与对象存储统计。
- `summary.csv` / `summary.md`：按后端和场景汇总各轮 p50/p99/QPS 的中位数；CSV 另有各轮最小/最大值，不混池各轮样本。
- `native-*` / `three-*`：测试数据、节点配置及阶段日志。正常退出后节点已停止；保留本地数据便于检查。

SQL 延迟计 SQL 调用及请求开始前必须完成的 WAL 维护；QPS/TPS 按整个循环墙钟时间计算，包含 SQL 构造、逐条校验和 WAL 轮转，不包含启动、预热和阶段间归档/compaction。后台工作与请求的资源竞争自然反映在结果里，但不等待后台全部完成才结束计时。不能用 `1/p50` 推导吞吐。加载核对全库行数与 n 总和，读操作逐条核对 payload 长度/前缀或范围长度和，写后核对全部热点行累计 n；没有全库 BLOB 哈希或断电故障注入。

旧轮次、Neon/PostgreSQL、改造前后对照已从本目录移除，避免把不同源码、缓存与时间批次的数据混在一起。默认脚本现场生成两组结果；显式传入 `--native-baseline` 时只复用指定文件中的已验证 SQLite 样本，记录原始样本和 SHA-256，不能把历史样本称为同时复测。

## WAL 维护配置与单 Keeper 复测

```sh
./scripts/compare-sqlite.sh --topologies one --rows 262144 --repeats 3 \
  --native-baseline /path/to/sqlite-supplement/samples.jsonl.gz \
  --wal-idle-mib 16 --wal-idle-ms 1000 --wal-rotate-mib 64 \
  --wal-capacity-mib 128 --rotation-stress
```

生产 Runtime 对应 `GRANATUM_WAL_IDLE_ROTATION_BYTES`、`GRANATUM_WAL_IDLE_ROTATION_MS`、`GRANATUM_WAL_SESSION_ROTATION_BYTES`、`GRANATUM_MAX_COMPUTE_WAL_BYTES`；嵌入式 Manager 使用配置字段设置。空闲维护由连接所有者调用 `RuntimeLease::maintain_wal`，当前无 HTTP 调度器，不创建每库定时线程。连续写压测没有空闲期，只走强制阈值。64 MiB 不是事务截断点；当前事务可以使 WAL 越过阈值，下一笔写入前才维护。另有 64 MiB 单命令协议限制及独立会话容量限制。

`--rotation-stress` 额外执行每笔 100 行更新，默认 1,000 笔，可用 `--stress-samples 10000` 延长。该阶段在冷读后重新开启后台归档，单列结果，不与普通 100 样本阶段混合。`connection_maintenance` 记录主动轮转次数、总耗时及最大耗时。加载和写入时，独立采样线程每 2 秒读取一次 Keeper 积压及归档状态，记录于 `backlog_samples` 和各阶段 `.backlog.json`；采样不触发归档。短测 TPS 必须结合积压趋势判断，不能直接当作长期可持续吞吐。

`--archive-interval-ms`（默认 10000）和 `--archive-target-mib`（默认 64）配置后台归档。冷读准备阶段的显式归档/compaction 与写入计时分离；冷读阶段暂时关闭后台维护以保持来源断言。`manual_archive_ms` / `maintenance_ms` 保留为兼容字段，正常写循环为 0；WAL 维护耗时仍计入 SQL 延迟。

## 历史 macOS 示例（2026-11-04，旧维护策略）

以下归档数据使用改动前的固定次数重连和 1 MiB 轮转目标；它不是新策略的测量结果。

在 Apple M3 Pro（11 个逻辑 CPU、18 GiB RAM）、macOS 14.4.1 上运行默认命令；Keeper/SQLite 使用本机文件系统，对象存储为 Docker/OrbStack 中的 MinIO。64 MiB payload、两组各 3 轮，共 6 个数据库、43 个阶段、69,120 次计时操作，约 127 秒（不含 Rust 构建）。全部 SQL 校验、冷读来源断言通过，临时 MinIO 已删除。

下表每格为 **p50 ms / p99 ms / QPS**，写入为 TPS。它只描述这台机器和上述维护/缓存条件，云对象存储与跨主机部署需要另行用同一脚本测量。

| 场景 | 单机 SQLite | 三 Keeper Granatum |
| --- | ---: | ---: |
| 热点点查 | 0.00358 / 0.00500 / 240826.28 | 0.00342 / 0.01833 / 217409.23 |
| 1 行/事务 | 0.07296 / 0.26571 / 10710.19 | 7.24300 / 22.07679 / 117.26 |
| 起始冷点查 | 0.00504 / 0.01712 / 161485.67 | 1.34279 / 8.06617 / 581.68 |
| 起始冷范围 1,000 行 | 0.26892 / 0.40833 / 3555.63 | 36.56942 / 74.10083 / 26.39 |

[逐轮原始样本](example/samples.jsonl.gz) · [汇总及轮间范围](example/summary.csv) · [环境与来源](example/run.json) · [本轮构建改动](example/source.patch)
