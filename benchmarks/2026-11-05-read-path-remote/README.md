# 远程读取与写入：Granatum vs SQLite

2026-11-05，正式测试使用 `https://tos-s3-cn-beijing.ivolces.com`。一轮完整矩阵，不是多轮中位数。未运行小缓存场景。

生产源码：`10a7ada6a22954bf39c54047ae92f1e462c02164`，其中读取实现来自 `9835927`；后续提交只增加图表/文档。远程原生构建 `cargo build --locked --offline --release --features benchmarks`，Rust 1.99.1、GCC 8；没有给生产代码额外打补丁。

本轮结果：热读基本接近 SQLite；冷启动和持久写入仍有明显差距。尤其不能用热读结果宣称整体数据库性能已经达标。

## 配置与口径

- 同一远程 Linux 主机、同一 ext4 数据盘，Intel Xeon Platinum 8457C、64 逻辑 CPU、约 495 GiB 内存；共享机器，未设置进程总内存上限。
- 单连接串行 SQL；Granatum 使用同机独立进程中的一个 Keeper 和北京 TOS。这里的“远程测试”指在远程 Linux 基准机运行，不是 Compute/Keeper 三机拓扑。
- SQLite 与 Granatum 使用同一个新构建二进制中的 SQLite：`2026-10-07 23:07:55 eaec2f7f3744d4cdf0cdafce22e1909208f93734bf55263a042938919bd81310`。双方 pager 为 2000 KiB，mmap=0，synchronous=FULL。
- 262144 行，每行 1024 字节 payload；点查每阶段 10000 次，范围查询每阶段 1000 次、每次 1000 行。范围 QPS 按完整 SQL 计数，不是行数。
- Compute RAM 与 L2 各 512 MiB，覆盖工作集；Keeper 磁盘缓存 1 GiB，窗口 8 MiB，窗口 GET 限制 32/s。原生 SQLite 使用 pager 和 OS cache；不是等总内存对照。
- 每种冷查询前先完成 seed WAL checkpoint/reset、归档和 Page Base compaction，停止 Keeper，清空本次 Compute 缓存候选及 Keeper 对象/window 缓存，再启动。原生 SQLite 对本次数据文件执行 POSIX_FADV_DONTNEED；这是 advisory eviction，没有清全机 OS cache，也不保证设备缓存为空。
- 冷启动序列会边读边升温，不是每条 SQL 都冷。热读在独立进程中先 checkpoint，再执行同样的全表扫描，之后才开始 SQL 计时；不会只把第二遍当作已完全预热。
- 写入更新已有热点行，每事务 BEGIN IMMEDIATE/COMMIT，batch=1/10/100；各两遍，每遍 1000 事务。每遍独立预热，Granatum 开启后台归档（1 秒间隔）及恢复维护；SQL 计时包括事务边界必要的 WAL 维护。TPS 按两遍总事务数/总耗时合并。不是 INSERT、批量导入或多客户端峰值测试。
- 启动、checkpoint/全表预热和后台窗口 drain 独立记录，不计入查询 QPS。Granatum 写成功等待 Keeper 持久 ACK；不等待每笔事务上传 S3。

## 读取

![读取 QPS](reads.png)

| 场景 | SQLite QPS | Granatum QPS | Granatum / SQLite | SQLite P99 ms | Granatum P99 ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| 冷启动序列点查 | 3,782.19 | 2,355.21 | 62.3% | 0.63805 | 0.28450 |
| 热读点查 | 148,457.31 | 141,591.35 | 95.4% | 0.01028 | 0.01163 |
| 冷启动序列范围 | 494.80 | 237.01 | 47.9% | 24.25202 | 99.16258 |
| 热读范围 | 2,633.26 | 2,848.99 | 108.2% | 0.48042 | 0.38886 |

Granatum 两个热读阶段的取页 RPC、查询期 S3 GET、缓存写入字节增量均为 **0**。每个新 Compute 进程仍有 1 次元数据 GET；不能称整个进程零 S3 请求。

| 冷启动指标 | 点查 | 范围查询 |
| --- | ---: | ---: |
| SQLite 首条 SQL ms | 0.97 | 5.23 |
| Granatum 首条 SQL ms | 487.24 | 228.84 |
| Granatum 进程启动 ms | 298.09 | 520.61 |
| Granatum 查询期取页 RPC | 9669 | 2608 |
| Granatum 查询期 S3 GET | 86 | 84 |
| Granatum 完整阶段 S3 GET（含启动/drain） | 89 | 87 |

冷点查首条接近 0.49 秒，而 P99 只有约 0.28 ms：长序列中较少的高延迟请求不足 1%，P99 和平均 QPS都不能代替首次访问延迟。进程启动耗时另计。

## 持久写入

![写入 TPS](writes.png)

| 每事务更新行数 | SQLite TPS | Granatum TPS | Granatum / SQLite | SQLite 行/s | Granatum 行/s |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 1,451.53 | 601.20 | 41.4% | 1,452 | 601 |
| 10 | 1,310.00 | 360.45 | 27.5% | 13,100 | 3,605 |
| 100 | 710.96 | 285.27 | 40.1% | 71,096 | 28,527 |

这是单 Keeper 的持久写入结果，不代表三副本吞吐。两遍存在明显波动：Granatum batch=1 为约 849/465 TPS，batch=10 为约 563/265 TPS。报告保留全部样本，不选较快一遍；单轮不能判断稳定吞吐或把差距归因到某一个组件。

## 正确性、清理与证据

- 小规模远程冒烟通过；正式 20 个计时阶段均通过逐条读结果校验或写后聚合校验。含装载/归档/compaction 的记录总计 25 条。
- 两个冷读阶段均验证实际读取了远端 Page Base；两个热读阶段均验证取页 RPC 为 0。
- 独立列举确认本次 UUID 对象前缀为空；本次 Keeper 进程为 0。本地数据保留但其测试对象后备已经清理，不能作为可恢复数据库使用。
- 起初错误环境凭证的预检失败未进入正式计时；使用用户提供配置后先跑过公网端点，随后按指示以 ivolces.com 全新前缀重新跑完整矩阵。公网端点证据单列在 `public-endpoint/`，不混入本报告。

二进制 SHA-256：`7d34bb86528d47d20f86210db122f81e9d45f79797ae10aafd50e4568841fd0e`。

[逐阶段 CSV](per-stage.csv) · [汇总 JSON](summary.json) · [原始逐条延迟与计数快照](formal-samples.jsonl.gz) · [运行状态](formal-status.json) · [源码/二进制/机器指纹](provenance.json) · [冷缓存准备记录](cache-preparation.jsonl) · [冒烟状态](smoke-status.json)

## 复现

使用 database-benchmarks harness 提交 `e8adb5cf72b6572fc39a5a65a60697358e083147` 的 runner.py / keeper_nodes.py / storage.py / neon.py，文件指纹见 provenance.json。部署相同 release binary 与可选的 glibc loader 包装器。通过环境提供 S3_ENDPOINT、S3_REGION、S3_BUCKET、AWS_ACCESS_KEY_ID、AWS_SECRET_ACCESS_KEY、S3_VIRTUAL_HOST_STYLE=true、S3_PREFIX、唯一 BENCH_RUN_ID，以及 BENCH_STORAGE_PROFILE=s3。凭证不写入源码或报告。

```sh
python3 scripts/benchmark-remote-read-write.py \
  --harness /path/to/database-benchmarks/benchmarks \
  --binary /path/to/run-granatum --binary-artifact /path/to/granatum \
  --source 10a7ada6a22954bf39c54047ae92f1e462c02164 \
  --out /mnt/data/new-owned-run
```

先加 `--smoke` 验证，再以新输出目录和新 BENCH_RUN_ID 跑正式矩阵。脚本仅删除本轮标记下的对象与已知缓存，不修改全机内核缓存或其他服务。图表由 `scripts/report-remote-read-write.py` 从原始记录生成。
