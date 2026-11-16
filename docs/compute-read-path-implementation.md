# Compute 读取路径：实现与验证

> 2026-11-05/06 实现与验证历史。下文的“最新”仅指当时轮次；当前接口与能力见[架构文档](sqlite-remote-storage-production-design.md)，2026-11-11 远程实测见[性能分析](performance.md)。历史测试通过不等于当前版本已重跑全部故障测试。

日期：2026-11-05。分支：`codex/compute-read-path`。基于 `943413027f698f143285a4fa889daf61100b2064`。

2026-11-06 的实现更新在本文末尾；最新实现与正确性记录见[最终架构验收](../benchmarks/2026-11-06-final-architecture/README.md)，最终性能与扩展稳定性进度在该页单列。前文保留首版实现的历史记录。

这版落地了长期设计的核心读取路径：稳定虚拟 MAIN、SQLite 原生 checkpoint、按最后修改 LSN 寻址的两级缓存，以及重启后复用已确认的页版本。日常 WAL 维护不再关闭连接、替换全库 MAIN 或重新建立 SQLite 会话。SQLite 内核与数据库文件格式未修改。

这是可以运行并验证的首版实现；下列结果不代表[最终设计](compute-read-path-design.md)中所有节点资源管理、writer lease、读视图保留和启动协议均已完成。

## 实现

### 稳定 MAIN 与原生 WAL 维护

- MAIN 是共享的页引用目录，保留稳定文件身份。SQLite 原生读锁和 WAL end mark 保护旧事务；VFS 不为每个连接冻结 MAIN。
- 只有 Keeper ACK 后，事务中每页的最终 WAL 帧才进入帧目录。checkpoint 的 WAL 读与 MAIN 写核对 salt、帧号、页号及 CRC；成功的每次 MAIN 写入立即发布，后续失败不撤回已完成的写入。
- `RuntimeLease::maintain_wal` 执行 PASSIVE checkpoint，允许时执行原生 TRUNCATE reset。连接保持打开，BUSY 不强行截断。WAL 帧号复用前先确认 Keeper 会话边界；header-only sync 与 checkpoint sync 不误认作业务提交。
- 截断 fence 阻止旧基线的尾页在扩容后复活。Compute 全部本地状态仍可由 Keeper/S3 重建，不增加本地持久性依赖。

实现：[virtual_main.rs](../src/runtime/engine/virtual_main.rs)、[wal.rs](../src/runtime/engine/wal.rs)、[vfs.rs](../src/sqlite/vfs.rs)。

### 缓存有效性与跨切点复用

缓存按 `(cluster, tenant, database, timeline, shard_incarnation)` 隔离；内部键为 `(page_no, source_lsn)`。writer/placement epoch 不改变已提交页的内容身份。Page Base 索引保存每页 source LSN，compaction 重写一个 chunk 时未修改页保留原身份。

缓存能复用的依据是已确认的页版本和可见区间，不是时间 TTL。例如固定 ReadView 120 确认第 7 页最后修改于 90，则该页在 `[90,120]` 内有效；不能据此声称它在 121 仍有效。MAIN 完整 checkpoint 到新切点后，读取时按需扩大已证实区间，不遍历全缓存重新换键。没有真实修改版本的 absent 页仅在精确切点复用。

- RAM 保存已验证的不可变页。命中直接复制到 SQLite buffer，无临时 Vec、文件 I/O 或重复全页 CRC。
- L2 使用有界固定槽位和 CLOCK 淘汰。禁用 RAM 时完整页直接 pread 到 SQLite buffer 并校验 CRC；槽位 pin 防止读取时被覆盖。
- `cache.index` 保存带 CRC 的候选身份与可见区间，`cache.identity` 隔离历史。重启时先取得权威切点，再选择区间覆盖该切点的候选；页字节懒校验。损坏缓存退回权威读取。
- 固定 LSN 取页不再逐批 quorum read；接收端拒绝超过本地已应用 head 的切点。最新 RegionView 仍执行线性化检查。

实现：[page_cache.rs](../src/storage/page_cache.rs)、[Page Index](../src/formats/page_base.rs)、[Keeper 读服务](../src/keeper/node/service.rs)。

### 删除与格式变化

移除了正常维护的 idle MAIN transition、旧连接释放检查、整会话轮转重建路径，以及冻结 MAIN 的连接句柄语义；使用 `MainHandle` 表示稳定文件句柄。Page Index 升为 v4，RPC 为普通 21 / benchmark 22，缓存候选为 GPC3。旧协议和旧持久格式直接拒绝，不提供兼容分支；无身份文件的旧缓存候选丢弃。

手动 `checkpoint` 使用 Region Journal、Page Base 和 RecoveryRoot；Compute 的原生 WAL checkpoint 继续按页更新虚拟 MAIN。

## 正确性验证

先完成以下正确性门禁，再运行 release 性能测试。测试使用当前分支代码，未修改 SQLite upstream。

| 门禁 | 结果 |
| --- | --- |
| Rust all-features | 252 passed，0 failed，8 ignored；需外部环境/大数据的项目另跑 |
| SQLTest | 74 文件，2051 项：2030 passed，0 failed，21 skipped，0 errors |
| SQLite upstream veryquick | 382651 项；仅 `zipfile-25.0` 失败，被仓库既有 macOS/Tcl 9 扩展允许清单接受；门禁退出 0 |
| 稀疏 VFS、重启、存储容量集成 | 通过 |
| 旧 EmptyBase/WAL rebuild/commit failpoints | 11 个崩溃边界通过 |
| 新原生 checkpoint/reset failpoints | 4 个边界 × 保留/丢弃本地状态 = 8 个场景通过 |
| 三进程 Raft | SQL、SIGKILL failover、整集群重启、少数派读门禁通过；本地与 S3 两组 |
| 确定性混沌 | seed `0x5a172026`，30 batches，137 rows / 70 blobs，通过 |
| 大事务 | 显式运行 100 MiB 事务边界测试，通过 |
| 累计归档容量 | 显式运行累计超过 128 MiB 的 backlog 回收测试，通过 |
| S3 集成全门禁 | 归档/恢复/restore、5 个 region journal roundtrip、6 个 journal publication/pruning、4 个 compaction、5 个 RecoveryRoot、首个 Root 永久丢失、4 个 request/file-apply 场景全部通过 |
| 静态检查 | fmt、clippy all-targets/all-features `-D warnings`、模块依赖边界、diff 空白检查通过 |

新增真实 SQLite 测试覆盖：旧读事务跨 24 次提交与部分 checkpoint；未修改页身份保持；中途 MAIN 写入失败后重试；rollback/savepoint 与 20 代 WAL 帧复用；auto-vacuum 截断/扩容；缓存清空后的权威重建；重启后预热工作集 **取页 RPC 为 0**。

[测试日志摘录](experiments/read-path-validation-20261105.txt)保留各门禁的原始汇总行。SQLTest 跳过项包含产品明确不支持的 ATTACH 场景及 upstream 自身跳过项。不能把 upstream 的已允许扩展失败写成“全部测试零失败”。

## 性能方法

最新远程 Linux + 内网 TOS 的冷热读与持久写入结果见[远程对照报告](../benchmarks/2026-11-05-read-path-remote/README.md)。下文保留最初的本机 macOS 测量，两组不混合汇总。


同一个 release binary 内链接同一 SQLite sourceid：

```text
2026-10-07 23:07:55 eaec2f7f3744d4cdf0cdafce22e1909208f93734bf55263a042938919bd81310
```

262144 行，每行 1024 字节 payload；同一确定性 SQL/随机序列。点查每轮 10000 次，范围查询每轮 1000 次、每次 1000 行；逐次校验结果。每组 5 轮，交替后端执行顺序。SQLite pager 为 2000 KiB，mmap 为 0。

测试平台为本机 macOS ARM64，单个嵌入式 Keeper 与本机 MinIO。加载阶段开启归档，以遵守 128 MiB backlog 上限；正式读前归档并 compaction，关闭周期归档。初次尝试因加载时关闭归档触及背压失败，该准备失败不纳入性能结果，也没有放宽容量限制。

- RAM：512 MiB L2 / 512 MiB RAM，每次进程启动后全表扫描预热，扫描不计入查询时间。
- L2：512 MiB L2 / RAM 0，启动后扫描预热；OS cache 已热。
- restart-L2：相同 L2，RAM 0；每次新进程，不做全表预扫描，复用先前保存的 L2 候选。启动成本单列。
- small-cache：4 MiB L2 / 4 MiB RAM，不能容纳约 346 MiB 数据库；单列远程 miss，不套用本地命中目标。

没有设置进程/容器内存上限，也没有可靠的 macOS RSS 采样。Granatum 额外拥有显式 RAM/L2 缓存，原生 SQLite 使用 pager 与 OS cache；本报告不是同资源预算认证，也不是原 Linux 三机 fast8 的直接前后对照。纯热查询计数取 `measured_after - measured_before`，不将启动、预热和测量快照自身的状态 RPC 计作取页 RPC。

## 性能结果

下表为每组 5 轮总耗时的中位数；倍数 = Granatum / SQLite，越小越好。点查列对应 10000 次，范围列对应 1000 次。p99 倍数为各轮 p99 中位数之比。

| 场景 | 查询 | SQLite ms | Granatum ms | 耗时倍数 | p99 倍数 |
| --- | --- | ---: | ---: | ---: | ---: |
| RAM 热读 | 点查 | 59.475 | 58.764 | 0.988× | 1.277× |
| RAM 热读 | 范围 | 314.568 | 195.632 | 0.622× | 0.837× |
| L2 命中 | 点查 | 60.030 | 67.020 | 1.116× | 1.276× |
| L2 命中 | 范围 | 314.623 | 457.453 | 1.454× | 1.410× |
| 重启，无预扫描 | 点查 | 60.851 | 68.656 | 1.128× | 1.425× |
| 重启，无预扫描 | 范围 | 314.683 | 487.511 | 1.549× | 2.185× |
| 4 MiB 小缓存 | 点查 | 59.103 | 8863.778 | 149.971× | 276.918× |
| 4 MiB 小缓存 | 范围 | 319.731 | 16436.520 | 51.407× | 66.482× |

RAM、L2 与重启组全部 30 次 Granatum 测量中，取页 RPC、S3 GET、缓存 miss、缓存写入字节增量均为 **0**。RAM 范围查询比原生文件读取快，主要是该路径用进程内页复制替代文件系统调用；这不证明等内存预算下更快。

RAM 组的总耗时与 p99 中位数满足设计中的热读门槛，但某些单轮点查 p99 仍超过 1.5×。重启组范围总耗时 1.549×，没有满足 1.5× 目标，p99 也较高；不能宣称完整性能验收通过。重启组保留正常恢复的活跃 WAL，读取可来自 WAL 或 L2，并非所有页都走 L2。

4 MiB 小缓存组使用 Keeper 默认 Range 读取，**未启用原 fast8 的 Keeper 磁盘/window 缓存**。每轮点查产生 11313 次取页 RPC、11291 次 S3 GET；范围查询产生 12653 次取页 RPC、约 18594 次 S3 GET，并写入约 1.49 GB 缓存数据。它展示工作集不驻留时的远程和同步缓存写入成本，不能拿该倍数直接判断相对原 fast8 的回归。

Granatum 各组进程启动中位数约 498–560 ms，原生约 1 ms；本次未解决启动重建协议。RAM 全表预热中位数约 239–288 ms，L2 约 141–142 ms；均不包含在表内查询耗时中。

测量二进制 SHA-256：`3795121fbef86eede844ce506d9b34c9156be66cf90b7fdad3a7c6815d067ad2`。

[完整标量与逐轮结果](experiments/read-path-performance-20261105.json)保存运行环境、原始数据哈希、全部轮次、计数与延迟分位数。原始 JSONL/每条延迟及 stderr 位于本机 `/private/tmp/granatum-read-path-perf-20261105-full-v2`。本报告没有计算跨硬件的“相比 fast8 提升 N 倍”。

### QPS 对照图

QPS 取每轮完成 SQL 数除以查询墙钟时间，再取 5 轮中位数；不是逐条延迟倒数的平均。每次范围查询读取 1000 行，吞吐单位仍为完整 SQL/秒。这是前述已完成测量的可视化，没有另跑或外推并发吞吐。

![Granatum 与 SQLite 的 QPS 对照](experiments/read-path-qps-20261105.png)

细线表示 5 轮的最小–最大 QPS，并非置信区间。各场景中原生 SQLite 使用相同 pager 与 OS cache，图中 L2/RAM 配额仅指 Granatum。RAM 热读点查基本持平，范围吞吐约为 SQLite 的 1.61 倍；L2 命中时点查约为 89.6%、范围约为 68.8%。4 MiB 小缓存场景仍有大量远程缺页。

[QPS 汇总 CSV](experiments/read-path-qps-20261105.csv) · [矢量图](experiments/read-path-qps-20261105.svg)。安装 matplotlib 后，可从仓库根目录运行 `python3 scripts/plot-read-path.py` 重建图表。

## 复现

先运行正确性门禁，再停止并发构建/测试。准备独立 S3 测试前缀和全新输出目录，配置 `S3_ENDPOINT`、`S3_BUCKET`、`S3_REGION`、凭证和 `S3_ROOT`；不要配置 `GRANATUM_UNSAFE_LOCAL_NO_S3`。

```sh
cargo build --locked --release --features benchmarks
python3 scripts/benchmark-read-path.py \
  --binary target/release/granatum \
  --output /private/tmp/granatum-read-path-new-run
```

原始每条延迟、计数快照和 stderr 保留在输出目录，不删除或覆盖已有数据库。`startup_ms`、`warmup_ms` 与计时查询分开记录。

## 最终架构落地进度（codex/compute-final-architecture）

本节更新实现状态。生产源码 `e2b90fb` 已经 PR #2 合并至 main（合并提交 `e5f28ad7`）；前文性能数字来自旧版本，不能用于证明最终实现的性能。核心正确性门禁已通过，扩展稳定性和完整性能矩阵尚待验收，不再为性能数字继续修改核心代码。

已落地：

- MAIN 使用四层分页 radix 目录；脏节点先写回再淘汰。目录 RAM/磁盘分别限额，节点和工作缓冲同时计入节点元数据预算。目录仍是可丢弃的本地派生状态，不作为恢复权威。
- RuntimeManager 的所有库动态借用一个节点缓存池。独立 RuntimeManager 和直接 Runtime 都可设置相同的绝对路径 `GRANATUM_NODE_CACHE_ROOT`，跨进程接入同一节点池；未设置时池位于各 Manager 根目录。多个 Compute 进程通过带内核文件锁的 owner credits 共享 RAM、元数据和在途配额；进程崩溃后回收 credit，不按 PID 或心跳超时猜测。RAM pin 在条目淘汰后仍计费，最后一个引用释放后才归还。活跃池保留可复用的空闲 credit，在其他进程发出额度压力时归还，避免每 10 ms 归还再申请引起前台文件 I/O；本进程用量已达节点上限时直接拒绝申请。池关闭后残留 pin 逐个释放也会立即归还对应 credit，不依赖已退出的后台线程。
- L2 改为不可变 sealed extent；跨进程复用，读取持共享文件锁，删除必须取得排他锁。后台有界队列写 L2；磁盘发布使用独立 DISK 锁，不持有内存额度互斥锁或 CONTROL 锁。前台额度申请/释放不等待后台磁盘 I/O，回归测试用阻塞发布验证。仅扫描尚未封存的候选集合，空闲维护不遍历全缓存。每个条目的保守元数据计费包含该集合。自身发布的 extent 不再重复导入，CLOCK 淘汰不会触发旧文件重载；元数据配额先于页数上限耗尽时，先回收本进程冷条目再申请额度。MAIN 按实际申请字节回收并在索引锁内预留；跨进程可回收额度采用 2 秒重试窗口。后台 L2 按约 100 ms 节奏合并待写工作，使用有界元数据缓冲和 vectored I/O，避免小文件频繁与 WAL fsync 竞争；显式 drain/关闭仍立即 flush。候选索引须经权威版本或可见区间选中后才能使用。最多 4096 个 extent，数据/proof 分别保留 3584/512 个文件槽位并独立限制 proof 空间。后台每周期最多发布一个 4 MiB 批次；达到小文件维护阈值后，最多选择 32 个未被 pin 的小数据文件，使用有额度的缓冲合并，避免文件数量先于字节额度耗尽。磁盘使用量加待写数据超过配额的 75% 时，也按有效页比例回收大 extent 内的旧版本，不能只靠整文件淘汰；每次最多 32 个输入、4 MiB 有效记录及记账缓冲，复制先计入在途额度，在 DISK 锁内立即封装替换文件。后台合并与普通发布互斥，避免发布与索引安装之间的空窗。读取 FD 缓存最多 64 个，合并额外持有最多 32 个输入 FD。
- 每个历史身份/页号仅索引最新候选。写入 ACK 复用已计算的 FrameRef CRC，不重复计算全页 checksum；唯一候选通过一张按 history/page 定位的 HashMap 直接访问，删除重复的有序版本索引和 latest 关联表；读、删、后台队列和 CLOCK 淘汰仍核对精确版本。同页换版本时复用索引 credit，只有 Arc 和 Bytes 都独占时才复用原内存字节；RAM pin 或后台 L2 任务仍引用的旧字节保持不可变。新版本替换旧候选并跳过尚未落盘的过期队列项，避免写入旧版本挤掉未修改工作集；旧读者已持有的 RAM pin 保持有效和计费，历史 miss 仍按 ReadView 从权威存储重建。CLOCK 清理摊销执行，不在每次提交时遍历整个缓存。 连续 ACK 链以共享切点证明未修改候选在新视图仍可见；先使所有修改页失效（包括未准入新字节的页），截断和提交缺口不继承证明，迟到历史读只能认证其实际切点。drain/Runtime 关闭批量持久化固定切点证明。L2 维护 extent 的当前候选计数，优先删除过期版本占比高的文件；不在每次提交时扫描全缓存。
- Compaction 在远端 anchor 读取期间遇到归档推进，且 Raft 明确拒绝过期计划时，最多重新取得上下文规划 8 次；未知提交结果不进入此重试。
- WriterSession 接管时，在同一状态机更新中清除旧 owner 的持久 compaction plan；新 owner 从当前权威状态重新规划。旧 owner 的在途安装仍由 epoch 拒绝，避免接管后旧计划永久阻塞压实。
- S3 私有缓冲 Range GET 保留 OpenDAL 临时错误分类，接收部分响应后断连会丢弃该次缓冲并按既有有界策略重试。权限错误保持永久失败，已交给流式调用方的数据不自动重试。
- WriterSession 的 owner/epoch 经 Raft 持久化并进入归档事件。Compute 在后台按 Region 批量续租，每批最多 256 库，同时最多处理 4 个 Region。Keeper 为每批共享两次 ReadIndex，逐库校验 owner/epoch。获取、释放和接管沿用原协议。ReadView 回收有独立线程。
- Compute 以续租请求发送时刻起算 4 秒有效期，Keeper 保留 5 秒，leader 换届对其他 owner 隔离 5 秒。使用包含休眠时间的 elapsed clock，两端 elapsed-clock 漂移需低于 1 秒余量。新 SQL 和读结果检查本地会话，过期时立即拒绝，同一 owner/epoch 经后台确认后恢复。SQLite 成功且当前语句已收到匹配的持久提交回执时，直接返回该语句的提交结果。SQL 脚本的下一条语句重新建立自己的回执状态。
- 接管以已提交 head 开始新的本地 WAL session，打开 SQLite 前丢弃旧 WAL/SHM；删除了启动下载和重放整个活跃 WAL 的路径。未知提交仍通过原有 request receipt 机制解析。
- xFetch/xUnfetch 借用不可变 RAM 页，引用和元数据计入节点预算；不映射本地 anchor。通过 `GRANATUM_COMPUTE_MMAP_BYTES` 显式启用，基准默认仍为 0。
- Compute 顺序预取使用每缓存池 2 个 worker、最多 8 个排队任务，并对编码/解码缓冲预留在途 credit。迟到响应只填充不可变缓存，不修改 MAIN。显式预热 drain 等待预取和 L2 写入完成。
- Keeper window 命中复用最多 64 个 FD，使用 pread，去掉逐次 open/seek/mtime 更新；仍按权威 chunk checksum 验证返回数据。
- Keeper payload 回收按 MVCC 读者代际追踪退休对象，较新的重叠读者不再阻止旧对象回收；每次回收最多 1024 个对象，新发布对象由扫描高水位保护。服务二进制采用固定版本 mimalloc 管理 Rust 分配，减少跨工作线程的大缓冲释放后保留；库调用方保留选择进程分配器的权利。逻辑额度仍不能单独代表进程 RSS。

阶段验证：全功能 Rust 单元测试 macOS 293 通过、11 条环境/规模或子进程辅助测试跳过，Linux release 288 通过、10 条跳过；SQLite SQLTest 2030 通过、21 条已登记跳过、0 错误。专项覆盖跨进程 extent/pin、崩溃 credit 回收、跨库元数据回收、mmap 指针生命周期、失效 Compute 热读拒绝、writer 接管、lazy head 启动、leader 切换和归档回放。最终生产实现完成后重新通过 100 MiB 事务、累计超过 128 MiB journal、完整 MinIO 故障链和六组真实 TOS 集成；11 个提交/恢复及 8 个 native checkpoint/reset 崩溃专项记录也一并保留。逐项证据与运行版本见[最终正确性验收](../benchmarks/2026-11-06-final-architecture/correctness.md)。

ReadView 保留凭证已进入 Raft、快照和归档回放，批量取页校验 token 与保留切点。每个 stream 最多 64 个 token。完整 native checkpoint 后才发布新的 MAIN resolver 和 token；部分回填保持旧 floor。已复制的页引用和异步预取持有旧 token 的 Arc，后台仅在最后一个 I/O 引用释放后注销 token。发布失败仍保留旧 floor，不把成功的 SQLite checkpoint 改成失败。接管后旧 epoch 的 WAL reset/freeze 请求也被 Raft 状态机拒绝。

专项验证包括：Keeper 重启后 token 仍可读取旧切点、释放后拒绝读取、未知 token 拒绝、长事务阻止推进 floor、最后一个 I/O pin 释放后注销、缓存清空后新视图重读，以及旧 epoch 的控制请求拒绝。跨进程 sealed extent 扫描在临时解码 credit 不足时保留重试，不能误记为已完整扫描。RAM、元数据、在途缓冲和磁盘分别发布回收压力，避免在途额度竞争误淘汰 L2 索引；共享缓存专项连续 12 轮通过，最后缓存专项 11 项通过。显式 drain 会等 RAM-only 候选完成落盘或返回额度超时；后台索引扫描仍可持有已计费的解码缓冲。Raft 日志 owner 关闭时主动解锁，覆盖子进程临时继承 FD 后父进程重开的情况。

远端历史 GC 已落地：

- Keeper 通过 Raft 推进单调 `gc_floor`，受持久 ReadView、已安装 Base、冻结 generation 和 PITR 锚点约束。新读者抢先取得保留凭证时，拒绝推进并取消未开始删除的计划。
- 先把 floor 归档并发布可恢复的 RecoveryRoot，再允许物理删除。S3 条件更新持久化计划、删除开关和批次游标；每批最多 16 个精确引用对象，响应丢失时幂等重试。不依赖 LIST 判断对象是否可删。
- 复用 bundle、恢复分支和 PITR lineage 都参与存活引用检查。恢复先取得带随机 nonce 的构建预约，在发布目标指针前登记持久依赖根；过期的构建者不能使用后来的预约发布。独立历史 token 和已发布分支的依赖保留属于显式保留契约，不自动超时删除。
- 已完成的 archive revision 进入高水位；仍被分支引用的候选单独保存，后续重新检查。Keeper 元数据和恢复 checkpoint 中低于 floor 的历史索引也分批清理。
- 本地测试实际删除对象、注入删除回包丢失，销毁所有 Keeper 本地状态后，仍能重建当前库和旧恢复分支，并拒绝已经越过保留边界的历史读取。

本分支不做旧格式兼容；Keeper 状态格式为 v18，RPC 为 27/28（普通/基准）。单个 stream 最多 64 个 ReadView token；远端 GC 控制记录最多 1 MiB、恢复依赖最多 1024 个、单次引用图最多 200000 个对象，超过限额明确停止 GC，不放宽存活判断。GC plan 和 deferred 引用文件属于维护元数据，不计为用户历史数据的回收量。

数据、元数据及 pin 配额不等于整个进程 RSS 上限；SQLite pager、Keeper、网络缓冲和 OS page cache 由性能验收的 cgroup 总内存上限共同约束。正式对比使用 4 GiB 聚合内存：单机与 SQLite 各 4 GiB，三机分别 2/1/1 GiB。五轮交替顺序，冷/热分开，含持续混合、长读事务和提交缓存开关对照。

最终五轮单机/三机/SQLite 对比、持续混合、长事务和后台压实仍待验收，完成后按实际结果更新[验收记录](../benchmarks/2026-11-06-final-architecture/README.md)。当前已完成的单机前台线程 CPU 对照中，100 行事务额外成本中位数约 12.3%，仍高于 10% 参考线；这不等于端到端写入耗时，也不能由正确性门禁通过推断全部性能目标通过。
