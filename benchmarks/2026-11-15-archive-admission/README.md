# 32 库归档关键路径

以 PR #17 的本地快照与日志重构为基线，拆开单 Region 归档按序发布和写入准入的等待。三台独立 NVMe 主机分别运行一套单 Compute、单 Keeper、单 Region、单副本，经内网直连同一 TOS 服务。三台主机分别是 `10.132.16.74`、`10.132.20.114`、`10.132.32.4`。32 个常驻写库分别测每事务 1 行和 10 行更新，每库一个 writer。

继续使用 128 MiB Region 未归档预算、64 MiB 归档触发和批次配置、10 秒低流量触发、20 秒准入等待和 25 ms 重查。Raft 快照默认每 1024 条日志。Compute cache 128 MiB，Keeper Base cache 1 GiB，Journal cache 256 MiB，整体 cgroup 上限 8 GiB。自动归档和灾备发布开启，自动 Base compaction 关闭。每档使用新目录和 TOS prefix，测量结束后读回校验。

## 版本与追踪口径

- 产品基线 `fc65eb9`。基线追踪版 `752cb59` 只添加打点，SHA-256 为 `22d4c7e97aa4c97673ba7314665c48ddc9c6fe703c5248fb3be3d37dbf2c0eb7`。
- 对照版 `4c302a1`，SHA-256 为 `98738a7f8bbc8ef5e406c916cf5913aa3bec598cdb131d0b01caf75c323a8bb1`。后台归档把 64 MiB 批次配置分配给两个 32 MiB 目标的连续上传槽。用 Region 字节计数决定何时取后继，完整事件保留。手动单批归档用原批次目标。
- 追踪采用同机 `CLOCK_MONOTONIC`，按归档 revision 关联 Journal 选批、构建、Segment PUT、Decide、本地缓存安装、ArchiveCommit PUT/读回、Confirm 和额度释放。发布操作、读请求和后继上传可交叠。各阶段 P95 不可相加。
- `release` 标记 Confirm 的已应用状态已更新，观测点在释放状态锁前。 `admitted` 只记录先遇到容量不足、后来成功准入的批次。按观察到的 archive revision 对齐，并按同一批次的时间区间统计与释放段各阶段重叠了多久。它是前台批次等待的分解，不是 SQL 事务百分位。PUT 是应用看到的对象调用耗时，包含客户端、传输和服务响应。
- `put_busy_fraction` 是至少一条 PUT 在途的墙钟比例，`overlap_fraction` 是同 Region 两条 PUT 同时在途的比例。`schedule_minus_prev_release` 还包括剩余输入达到归档触发条件的时间。窗口内完成的 PUT 用时间边界裁剪，窗口末尾尚未完成的 PUT 最多遗漏一小段覆盖。

基线的三机诊断窗口各 40 秒。三个机器同时执行，相同机器内依次完成两种事务大小。完整统计见 [baseline-trace.json](baseline-trace.json)。

| 基线阶段 | 单行事务，三机各自中位数范围 | 十行事务，三机各自中位数范围 |
| --- | ---: | ---: |
| 首段选批，含线性化检查 | 49–60 ms | 42–44 ms |
| 后继选批成功 | 16–17 ms | 18–20 ms |
| 构建 Segment | 34–43 ms | 34–37 ms |
| Segment PUT | 382–399 ms | 431–458 ms |
| Decide Raft | 0.8–1.1 ms | 1.0–1.1 ms |
| 本地 Journal 缓存安装 | 31–32 ms | 36–41 ms |
| ArchiveCommit PUT | 13–14 ms | 13–14 ms |
| ArchiveCommit 读回核对 | 17–19 ms | 18–19 ms |
| Confirm Raft | 1.3–1.4 ms | 1.1–1.3 ms |
| 额度释放到等待批次观察到 | 12–17 ms | 13–15 ms |
| 至少一路上传在途 | 64–72% | 70–71% |
| 同时两路上传在途 | 13–17% | 36–41% |

单行和十行档的 Segment PUT P95 分别约 700 ms 和 690 ms，Segment 大小的 P95 都在 65 MiB 左右。容量等待起点到释放之间，与释放段 PUT 重叠的比例分别为 65–71% 和 74–81%。缓存安装和 ArchiveCommit 发布/读回也在释放前发生，常态合计数十毫秒，个别读回/Decide 更慢。按槽加总的 PUT 时间不能当作单段串行墙钟时间。

基线已经有实际的后继并行。问题在于长的前序 PUT 仍然阻塞连续前缀，后继即使先上传完也要等。流水线每次重进先取最多 64 MiB，且在发布中途反复扫描不足半批的后继。40 秒窗口内，单行档有 349–455 次此类扫描，合计约 3.9–4.4 秒的扫描墙钟，部分与 PUT 重叠。流水线退回调度后，还会有阈值、调度轮询和首段选批的空档。

## 同样预算下的因果对照

追踪版只改后台批次如何分配给两个已有上传槽。单段保留完整事件，继续先上传 Segment、再顺序执行 Decide / ArchiveCommit / Confirm。选后继前检视剩余 Journal 字节，靠已有游标和计数等待工作，省掉不足量时反复读取、复制和解析。

| 40 秒诊断 | 单行事务 | 十行事务 |
| --- | ---: | ---: |
| 单段 PUT P95，基线 → 新版（三机范围） | 700–703 → 370–438 ms | 690–691 → 369–377 ms |
| 两路 PUT 同时在途，基线 → 新版 | 13–17% → 18–21% | 36–41% → 44–49% |
| 容量等待批次数，每台 | 12–15 → 3–6 | 35–45 → 62–73 |
| 每次容量等待中位数 | 326–442 → 26–104 ms | 340–522 → 104–105 ms |
| 整个窗口累积容量等待，每台 | 4.3–7.2 → 0.5–0.6 s | 13.7–17.2 → 10.8–12.1 s |

诊断版的十行档，较大段的长等待变短，同时触及额度的次数增加。更细的段也增加了对象请求数。40 秒追踪窗口中，十行档的 TOS PUT（含归档元数据及恢复对象）从 170–178 增加到 269–288，同期吞吐上升 10%～14%。Segment PUT 字节率从约 98–102 MiB/s 升到 109–117 MiB/s。因此应把 P99、P99.9 和 TOS 请求成本分别评估。完整样本见 [candidate-trace.json](candidate-trace.json)。

![同 Region 两段上传和额度释放实测时序](ten-row-timeline.png)

图选取 10.132.20.114 十行档各版本窗口内能对齐完整前后文的最长一次等待。基线这次卡在前序约 0.69 秒的 PUT。新版选中的最慢一次则卡在 ArchiveCommit 读回约 1.32 秒，后继段已经上传完，仍需顺序等待。该极端值与多数写入的 P99.9 是不同的统计量。当前读回包含 HEAD 和有界 GET，保留精确字节校验。

## 正式复测

关闭追踪后，每台按轮换顺序跑基线、新版、SQLite。每档 5 秒预热和 60 秒测量，共 18 个正式样本。全部通过读回，归档失败与 cgroup 限额触发均为 0。表中绝对值取三台中位数。改善率先同机配对再取中位数。

| 32 库场景 | 基线 TPS | 新版 TPS | SQLite TPS | 同机提升 | P99 基线 → 新版 | P99.9 基线 → 新版 | 新版 / 同机 SQLite |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 每事务 1 行 | 11,453 | 12,044 | 43,875 | +8.1% | 5.62 → 6.85 ms | 176.18 → 19.67 ms | 27.0% |
| 每事务 10 行 | 6,175 | 6,737 | 34,171 | +9.1% | 12.01 → 30.83 ms | 709.08 → 382.78 ms | 18.1% |


单行档三台同机提升 3.3%～11.8%，十行档 0.5%～13.5%。同机 P99.9 分别下降中位数 87.9% 和 42.2%，P99 分别上升 15.7% 和 156.8%。十行档 10.132.20.114 只从 5,774 到 5,801 TPS，同时窗口内上传字节率约 94.5 → 93.2 MiB/s，接近原吞吐。该轮关闭逐段追踪，只能确认上传没有得到其它两台的字节吞吐收益。

| 32 库场景 | TOS PUT / 千事务，基线 → 新版 | TOS GET / 千事务，基线 → 新版 |
| --- | ---: | ---: |
| 每事务 1 行 | 0.34 → 0.41 | 0.34 → 0.21 |
| 每事务 10 行 | 0.70 → 1.00 | 0.62 → 0.51 |


PUT/GET 为进程总计数，包含归档、恢复投影和取页。与同机 SQLite 比，新版单行还需比目前提高约 85%，十行约 176%，才到一半吞吐。以上为三台单副本 60 秒窗口结果。细分数据和每台对应样本见 [formal/writes.json](formal/writes.json) 与 [formal/comparison.json](formal/comparison.json)。

新版通过 298 个库单元测试和五组进程恢复门禁，涵盖三个 Keeper 进程换主、TOS 恢复、归档发布失败、崩溃注入和 1 MiB 更新。低积压时序的回归测试让初始积压能装进原来的单批，但必须在首段被阻塞时上传后继，并在发布失败后复用已上传的 Segment。严格 Clippy、默认检查和格式检查通过。 [恢复门禁](validation/results.json)

## 复现

使用[上一轮的 runner](../2026-11-15-snapshot-log/runner.py)，复制到测试根目录，同时复制 `scripts/keeper-test-cluster.py`。该目录的 `main` 与 `delta` 指向两个被测二进制。TOS 凭证用 stdin 传递。

```sh
GRANATUM_BENCH_ARCHIVE_TRACE=1 GRANATUM_ARCHIVE_TARGET_BYTES=67108864 \
  python3 "$ROOT/runner.py" --root "$ROOT" --host "$HOST" --slot "$SLOT" \
    --variant delta --case counter-b1-w32 --case counter-b10-w32 --seconds 40

python3 benchmarks/2026-11-15-archive-admission/analyze.py "$RAW" --output trace.json
```

正式吞吐测试关闭追踪，用 5 秒预热和 60 秒测量。每台同机顺序轮换两版本与原生 SQLite。SQLite 用相同链接版本，开启 WAL + FULL，关闭自动 WAL checkpoint。口径和限制见[上一轮报告](../2026-11-15-snapshot-log/RESULTS.md)。


最终样本与阶段日志在 [evidence.tar.gz](evidence.tar.gz) 中。解包到仓库的 `benchmarks/results/` 后，`formal/writes.json` 中的 artifact 路径可直接使用。传入各二进制校验值到 `analyze.py --sha256` 和 `plot.py --baseline-sha256 ... --candidate-sha256 ...` 可分版本重建统计与图。
