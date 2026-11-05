# WAL 捕获修复后的远程重测

2026-11-05。修复提交 `e97db9282e6cde2fea56669d7ceaafca19bb4b74`，分支 `codex/compute-read-path`。

修复了 SQLite 复用 WAL 文件时，Compute 将物理文件旧尾部重复读取和复制的问题。VFS 只使用本次成功 xWrite 的末端界定捕获范围；新 WAL header、成功提交和截断更新该边界。Keeper 持久 ACK、校验链、FULL 部分 padding 帧处理保持原有语义；解码直接构造有效提交 payload，去掉中间尾部副本。没有修改 SQLite vendor 代码。

## 测量口径

沿用[上一轮](../2026-11-05-read-path-remote/README.md)完整协议：同一远程 Linux 主机与 ext4 数据盘、同机独立单 Keeper、内网 TOS（ivolces.com）、262144 行 × 1 KiB、单连接、SQLite FULL、双方 pager 2000 KiB。Compute RAM/L2 各 512 MiB，Keeper 磁盘缓存 1 GiB。没有小缓存测试或全机 OS 缓存清理，也没有限制双方相同总内存。

写入为已有热点行的 `UPDATE n=n+1`，每事务 1/10/100 条 UPDATE，各两遍 × 1000 事务；后台归档开启，预热在计时外。不是 INSERT、重写整个 payload 或峰值并发测试。冷热读取独立准备；冷序列会随访问升温。新旧轮次都保留 SQLite 对照，结果是单轮矩阵，不是多轮统计置信区间。

远程构建 `cargo build --locked --offline --release --features benchmarks`，耗时 1m37s；123 个 Rust/构建输入文件与本地逐项核对，harness 及 runner 哈希与上一轮完全一致。二进制与原始样本中的 SHA-256 一致，见 `provenance.json`。

## 写入结果

![写入前后对照](write-comparison.png)

| 行/事务 | SQLite 前轮 TPS | SQLite 本轮 TPS | Granatum 修复前 TPS | 修复后 TPS | 提升 | 本轮 Granatum / SQLite |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 1,451.53 | 1,344.87 | 601.20 | 822.35 | 36.8% | 61.1% |
| 10 | 1,310.00 | 1,252.77 | 360.45 | 702.77 | 95.0% | 56.1% |
| 100 | 710.96 | 707.75 | 285.27 | 309.69 | 8.6% | 43.8% |

TPS 按两遍总事务数 / 总耗时计算，未选择较快一遍。修复后的 Granatum 两遍 TPS：
- 1 行：829.97 / 814.88
- 10 行：699.28 / 706.29
- 100 行：315.29 / 304.29

## 根因验证与剩余差距

| 10 行批量第二遍（1000 事务） | 修复前 | 修复后 |
| --- | ---: | ---: |
| 新增 WAL | 20.82 MB | 20.82 MB |
| Compute 进程累计读取 rchar | 10,426.20 MB | 20.88 MB |
| 事务总耗时 | 3,772.76 ms | 1,415.85 ms |
| 其中 RPC | 1,361.42 ms | 1,295.48 ms |
| RPC 之外 | 2,411.34 ms | 120.37 ms |

MB 为十进制。rchar 是进程读取字节，不是物理磁盘读取；该阶段物理读取为 0。大量旧尾部读取与复制消失，第二遍的异常衰退消失。不是仅凭 TPS 猜测原因。

100 行批量只提高 8.6%，因为这组修复前旧尾部的占比本来较低。本轮每事务平均约 3.23 ms，其中 RPC 约 2.44 ms（约 76%），RPC 包含 Keeper 持久化等待；Keeper sync 计时折合约 1.44 ms/事务。RPC 之外约 0.79 ms，包含 SQL、WAL 捕获/编码及 ACK 后缓存填充，现有计时不能再拆出各自比例。Keeper 计时包括少量后台操作，且嵌套阶段不能相加当成总耗时。

当前 100 行批量仍只有本轮 SQLite 的 43.8%，不能宣称写入性能已经接近 SQLite。后续应拆解 Keeper 提交的持久化、调度/应用，以及 Compute 的同步缓存填充；本修复没有改变这些路径。

## 冷热读取复测

![读取对照](reads.png)

| 场景 | SQLite QPS | Granatum QPS | 比例 |
| --- | ---: | ---: | ---: |
| 冷启动序列点查 | 3,792.88 | 2,465.84 | 65.0% |
| 独立预热后点查 | 151,192.09 | 138,402.76 | 91.5% |
| 冷启动序列范围查询 | 492.41 | 238.60 | 48.5% |
| 独立预热后范围查询 | 2,599.21 | 2,810.22 | 108.1% |

两个热读阶段的取页 RPC、查询期 S3 GET、缓存写入均为 0。热读点查本轮约为 SQLite 的 91.5%（前轮 95.4%）；单轮差异不能视为稳定回归或改善。查询冷启动与热态不能混合解释。

## 正确性与证据

- Rust：247 通过、0 失败、8 忽略；其中 100 MiB 大事务测试另行执行通过。新增 VFS 回归测试保留 64 MiB 旧文件，检查连续提交、重复 sync 和 header 重置的读取边界。
- SQLTest：2030 通过、0 失败、21 跳过、0 错误。
- sparse VFS / Region 恢复集成通过；19 项提交、WAL 重建、checkpoint/reset 崩溃恢复检查通过。
- 远程冒烟与正式 20 个计时阶段结果校验全部通过，原始记录共 25 条。
- UUID 对象前缀已清理并独立列举确认空；本次专用根目录下 Keeper 进程数为 0。保留的本地基准文件已经没有对象后备，不能作为可恢复数据库使用。

`formal-samples.jsonl.gz` 保留所有样本和前后计数；`write-comparison.json` 保留逐遍读字节及时间拆分；`verification.json` 和压缩日志保留测试结果。`source-hashes.json`、`provenance.json`、`build.log` 保留源码和构建证据。

图表复现：

```sh
python scripts/report-remote-read-write.py benchmarks/2026-11-05-wal-capture-fix-remote
python scripts/compare-remote-writes.py benchmarks/2026-11-05-read-path-remote benchmarks/2026-11-05-wal-capture-fix-remote
```
