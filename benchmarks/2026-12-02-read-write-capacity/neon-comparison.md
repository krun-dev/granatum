# 与自建 Neon PG17.5 的同负载对照

4 个 Compute、256 个活跃库、三副本、相同索引更新，以 3 个存储进程起步。Granatum 两个正式窗口的成功 TPS 中位数为 34,137，Neon 为 206,311，相差 6.04 倍。六个存储进程时相差 6.48 倍。Neon 与 Granatum 都同步等待跨三台宿主的多数派。

独立环境读预热后再次测写，Neon 三 / 六个 Safekeeper 为 218,376 / 209,113 TPS。两对实验都看到两种系统相差约六倍。Neon 在固定计算和工作集时，单加 Safekeeper 的收益随轮次波动。

![主写窗的吞吐与尾延迟，独立复测另列](neon-comparison.png)

## 固定四个 Compute 的写入

| 存储进程 | 引擎与入口 | 窗数 | 成功 TPS | p99.9 ms | 复制前 KiB/笔 | Compute CPU ms/笔 | 存储 CPU ms/笔 | 设备写 IOPS | 设备写 MiB/s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 3 | Granatum，D1 进程内 | 2 | 34,137 | 65.75 | 1.79 | 0.334 | 0.523 | 19,940 | 434 |
| 3 | Neon，持久 libpq | 1 | 206,311 | 3.02 | 1.59 | 0.135 | 0.094 | 45,218 | 1,916 |
| 6 | Granatum，D1 进程内 | 2 | 34,536 | 62.48 | 1.79 | 0.337 | 0.516 | 20,834 | 449 |
| 6 | Neon，持久 libpq | 1 | 223,700 | 2.90 | 1.59 | 0.136 | 0.093 | 46,874 | 2,039 |

两边都是每库一条闭环顺序写流，主键查找，更新计数器并维护同一二级索引，校验 RETURNING。Neon 使用 4 条 timeline，每条承载 64 个 PostgreSQL 物理库。Granatum 使用 4 个 Region，每个负责 64 个物理库。每轮预热 12 秒、测量 40 秒。Granatum 写者直接调用产品 D1 handler，Neon 用同宿主持久 libpq 连接逐条执行文本 SQL。两者都检查 262,144 行。Granatum 的成功延迟包含窗内发起、在排空阶段完成的请求，Neon 精确直方图只含截止前成功的事务。Granatum 重开 Compute 核账，Neon 在原 PG 连接读回计数和完整载荷。

Granatum 表中分子来自差分编码计数。Neon 分子来自四条 timeline 的提交 LSN 增量。Granatum 存储 CPU 包含 Keeper 全部工作，Neon 存储 CPU 含 Safekeeper 和 Pageserver。Neon 的设备计数另含第四台宿主上的 Pageserver 盘，PG CPU 包含同一 cgroup 的 libpq 客户端。Granatum Compute 在单独的 K8s 宿主运行。网络距离、入口与引擎均有差异。

上表为 Neon 首组三副本和双组三副本的主写窗。读实验另外新建两套同规模数据库，按 4k/s、8k/s、16k/s、32k/s、8k/s 做 SELECT，最后再各跑一次相同 SQL 的写入预热、40 秒计时和逐行审计。下表给出这两次独立复测。

| 存储进程 | 主写窗 TPS / p99.9 ms | 独立读组结束后 TPS / p99.9 ms | 独立复测核账行数 |
| --- | ---: | ---: | ---: |
| 3 | 206,311 / 3.02 | 218,376 / 3.04 | 262,144 |
| 6 | 223,700 / 2.90 | 209,113 / 2.77 | 262,144 |

另在无 SQL 压力时，对每对地址发 8 个 ICMP 请求。Granatum 从三台 Keeper 到四个独立 Compute Pod，按地址对计算平均 RTT 后取中位数为 1.064 ms（12/12 对可测）。Neon 的 PG 到异宿主 Safekeeper 为 1.058 ms（9/9 对可测），同宿主为 0.022 ms（3/3 对可测）。这是空载网络基线，未扣除 SQL RPC 或 Raft 等待。

Neon 使用官方优化版 PG 17.5 Compute（-O2，未启用 cassert）。四个 PG 进程使用 tmpfs、关闭本地 PG fsync，开启同步提交并要求 walproposer。Safekeeper 执行持久化。Linux 5.4 上的 Pageserver 使用 closefrom 兼容补丁。每条 timeline 始终有三个跨宿主投票副本，六个 Safekeeper 对应两组独立磁盘。

## 对象存储与归档

| 存储进程 | 系统 | 对象操作/s | PUT/s | 归档积压峰值 |
| --- | ---: | ---: | ---: | ---: |
| 3 | Granatum | 33.9 | 12.8 | 41.4 MiB，最深 Region |
| 3 | Neon | 23.9 | 23.9 | 207.5 / 2092.8 MiB，四 timeline 合计 |
| 6 | Granatum | 32.4 | 12.8 | 34.1 MiB，最深 Region |
| 6 | Neon | 26.0 | 26.0 | 345.8 / 2493.4 MiB，四 timeline 合计 |

Neon 指标由同窗口每台宿主的 Safekeeper 与 Pageserver 方法计数差分。Neon 的两个积压值分别为 WAL 备份和 Pageserver 远端一致点相对前沿的 LSN 差，Granatum 使用单 Region 尚未确认归档的实际 Journal 字节。四个 timeline 的 Pageserver 可在回包后继续写入对象存储，表内存储 CPU 只覆盖 SQL 计时窗。滞后值和短窗 CPU 均不能换算为后台完全追平后的总资源消耗。

独立读组最后的写窗结束并逐行核账后停止发压。3 个 Safekeeper 的四 timeline 备份 LSN 差在正式窗最后一个样本为 331.5 MiB，空载最后一次采样为 46.4 MiB。Pageserver 同口径由 2617.9 变为 359.5 MiB，后一个样本在正式窗结束约 34 秒。

独立读组最后的写窗结束并逐行核账后停止发压。6 个 Safekeeper 的四 timeline 备份 LSN 差在正式窗最后一个样本为 308.2 MiB，空载最后一次采样为 39.1 MiB。Pageserver 同口径由 1899.7 变为 790.0 MiB，后一个样本在正式窗结束约 34 秒。

Neon 主写窗的成功 PUT 平均时延，三 / 六个 Safekeeper 分别为 434 / 419 ms。对象调用错误数为 0 / 0，取消数为 1 / 10。SQL 已确认后，两种系统的归档边界和可吸收的积压不同，因此本报告的 TPS 都标注了测量时长。

## Neon 增加第二组三副本的收益

| Safekeeper | 活跃 Compute | 活跃物理库 | 成功 TPS | p99.9 ms |
| --- | ---: | ---: | ---: | ---: |
| 3 | 2 | 128 | 120,625 | 2.56 |
| 3 | 4 | 256 | 206,311 | 3.02 |
| 6 | 2 | 128 | 131,552 | 2.37 |
| 6 | 4 | 256 | 223,700 | 2.90 |

固定 4 Compute、256 库，从 3 到 6 Safekeeper 提升 8.4%。独立的新建读组完成 SELECT 后再测写，3→6 的变化则为 -4.2%。两组方向相反，固定四条 timeline 时，没有重复观察到仅增加 Safekeeper 就能稳定提高吞吐。Granatum 固定相同的 Compute、库数和 4 Region 时提升 1.2%。在第一对写组里，Neon 从 3 Safekeeper、2 个活跃 Compute、128 个活跃库一起扩至 6、4、256，TPS 为原来的 1.85 倍。两种扩法的区别可以直接在这个 2×2 实验里看到。2 个活跃 Compute 的窗口另外两个 PG 实例保持空闲。

为定位差额，另把 Granatum 的 4 个 Region 各切成两个，分别留在原 leader 和原三台投票节点，保持 4 个 Compute、256 个库、SQL 和预热过程相同。两次成功 TPS 为 45,443、45,187，中位数 45,315，p99.9 中位数 38.49 ms。相对原 4 Region，吞吐变化 +32.7%，与同一 Neon 三副本结果的比值变为 22.0%。[同拓扑拆分 Region 验证](neon-region-control.json)

4 Region 的 Granatum 正式窗中，Raft 提案等待约 2,323 次/s，均值 2.37 ms。业务写成功数除以提案调用数约 14.7，接近每批 16 个独立写者的上限。按调用率乘均值估算，集群平均同时有 5.5 个提案在等待，每 Region 允许最多两个提交批次。设备日志 sync 均值 0.132 ms，副本 apply 均值 0.446 ms。这里的 sync、apply 和提案是不同统计对象，相互包含的时间不能相加。

八个 Region 同两窗，提案率 6,036 次/s，平均 Raft 等待 1.31 ms，业务 ACK / 提案约 7.5。每次确认 Keeper CPU 从 0.523 ms 变化到 0.595 ms。拆分后仍要同时看每笔 CPU 和尾延迟，才能判断提升来自更多重叠，还是单笔工作本身变少。

## 热读与热点租户

| 存储进程 | 计划/s | 入口 | 按时成功/s | 计划到达至成功 p99.9 ms | 显式错误 | 未在窗内成功 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 3 | 8000 | Granatum HTTP | 7,999 | 10.24 | 0 | 26 |
| 3 | 8000 | Neon libpq | 7,998 | 2.10 | 0 | 46 |
| 3 | 16000 | Granatum HTTP | 5,797 | 198.61 | 247,011 | 255,065 |
| 3 | 16000 | Neon libpq | 15,998 | 1.00 | 0 | 45 |
| 3 | 32000 | Granatum HTTP | 5,676 | 208.74 | 379,047 | 658,089 |
| 3 | 32000 | Neon libpq | 31,999 | 0.87 | 0 | 28 |
| 6 | 8000 | Granatum HTTP | 7,999 | 10.24 | 0 | 25 |
| 6 | 8000 | Neon libpq | 7,998 | 2.17 | 0 | 45 |
| 6 | 16000 | Granatum HTTP | 5,909 | 198.61 | 244,987 | 252,276 |
| 6 | 16000 | Neon libpq | 15,998 | 1.10 | 0 | 44 |
| 6 | 32000 | Granatum HTTP | 5,764 | 206.68 | 380,110 | 655,894 |
| 6 | 32000 | Neon libpq | 31,999 | 0.86 | 0 | 30 |

两边的正式热读均在建库后先用 4k/s 均匀 SELECT 预热 10 秒，再按相同的 8k / 16k / 32k 档位测量。Neon 在这一读组单独新建时间线。均匀读为 8k/s。16k、32k/s 的 90% 分给均匀散布在四个 Compute 的 100 个热库。两边都读取计数器、1 KiB 载荷长度、前四字节并校验。PG 发压器本机长连接、每库独立计划，Granatum 由独立 Pod 用 HTTP 持久连接和有界队列调度。两边都有计划到达时间和截止前成功数。结果适合识别入口排队、热点与拒绝，无法单独量化两种存储引擎的纯读页差距。Granatum 的对象冷启动另见主报告，本对照没有清空 Neon Pageserver 缓存。

三节点均匀热读 8k/s，Granatum 的 Compute 合计 12.6 核，Keeper 约 9,060 次 RPC/s，Keeper 对象 GET 0.8/s。Neon 的 PG（含 libpq 发压器）合计 0.7 核，对象 GET 0.0/s。Granatum 几乎每笔热读仍对应一次跨 Compute 边界的 Keeper 调用，计数包含后台流量。CPU 和入口开销比对象 GET 更值得先查。

三 Keeper 配置在 32k/s 的 25 秒内，客户端收到 379,047 次 D1 的 HTTP 503（SQL service is busy），发压队列另有 278,407 次未发出。D1 的并发许可在派给阻塞工作线程之前用 try_acquire 获取，已知的拒绝点在 Compute。两边的入口和连接调度不同，端到端损失可以直接观测，单靠此组不能对 SQLite 和 PostgreSQL 的缓存查找做速度排序。[D1 准入代码](../../src/app/sql_http/d1.rs)

在 3 Safekeeper 上，另一个场景是高强度写窗口结束后立即切到随机 SELECT。同样的 8k/s，首窗 p99.9 为 824.06 ms。独立读组的预热首窗为 2.10 ms（实际发送到响应 1.81 ms），同组最后重复为 1.87 ms。将写转读、稳态热读和远端冷启动分别保留，避免把切换长尾归给同一个原因。

在 6 Safekeeper 上，另一个场景是高强度写窗口结束后立即切到随机 SELECT。同样的 8k/s，首窗 p99.9 为 1099.72 ms。独立读组的预热首窗为 2.17 ms（实际发送到响应 1.81 ms），同组最后重复为 1.36 ms。将写转读、稳态热读和远端冷启动分别保留，避免把切换长尾归给同一个原因。

## 哪些开销有实测依据

1. **一次确认的等待时间。** 256 个闭环写者对应 Granatum 平均约 7.50 ms/笔，Neon 约 1.24 ms/笔，通过并发除以吞吐估算。Granatum 在另一组 8 Region 的同请求 trace 中，有一笔 164.47 ms 的提交在 Region 网关等了 118.87 ms，提案耗时 45.12 ms。固定八盘、固定写者数，把 Region 从 16 加到 32 单独提高了约 30% 吞吐。分流已经验证有效。本次没有证据把两种系统的全部差额归到这一笔慢样本。[同请求阶段](matched-commit.json)

2. **编码后的字节和每笔 CPU。** 三存储进程的本轮 Granatum 每笔复制前约 1.79 KiB，Neon 约 1.59 KiB。各自的每笔 CPU 及物理写量见首表。Granatum 在 Compute 编码 SQLite WAL，Keeper 验证页及基页、按 Region 提交和 apply，并做检查点与归档。Neon PostgreSQL 可以把同一 timeline 内多个库的提交合并到连续 WAL 上，Safekeeper 确认 WAL 多数派，Pageserver 消费并物化页面。差分已经缩小线上的字节，仍应优先测在途批次、网关等待和状态物化的单位成本。

三节点正式窗，Granatum 每成功一次 UPDATE 用 Compute CPU 0.334 ms、Keeper CPU 0.523 ms。Neon 分别为 0.135 和 0.094 ms，前后台角色的单位开销相差 2.5 倍和 5.6 倍。Granatum 三盘合计设备写入约 13.0 KiB/笔、0.58 次/笔。Neon 含 Pageserver 的四盘合计约 9.5 KiB/笔、0.22 次/笔。Granatum 按盘平均排队深度的两窗中位数 0.92，归档准入等待 0.0 次/s。短窗数据支持优先缩减每次确认所做的工作并改善提交并行度。

Neon 这一版本由 walproposer 将 PostgreSQL WAL 流发给 Safekeeper，事务提交位置获得多数派确认后才回复客户端。Pageserver 后台消费 WAL 并物化页面，Compute 的热页优先命中本地缓存。以上描述来自协议文档和架构文档。[对应版本的 Safekeeper 协议](https://github.com/neondatabase/neon/blob/77e22e4bf09d88b70b4a83a38c2f6de6301816b4/docs/safekeeper-protocol.md) · [Neon 架构](https://neon.com/docs/introduction/architecture-overview)

3. **读路径里的所有者和会话。** 多库 Granatum 路由在命中常驻 runtime 前检查远端 RegionView。万库工作集大于常驻槽时，回收与重新打开还触发 writer owner 的 Raft 变更。在相同只读 SQL 上，同版 64 槽的万库均匀读约 86,765 写 IOPS，而增加常驻容量后同样查询只有约 35 写 IOPS 已经把这一条路径暴露出来。Neon 的热查询可以用 PG 的 shared buffers 和 Compute 本地缓存。这里最值得分开验证的是本地有效路由命中的热读，以及按快照打开冷门库时免于建立写会话。

同拓扑另跑 Granatum 3 Keeper / 4 Region / 4 Compute / 256 库的诊断窗。按同一请求 ID 和 Raft index，可完整匹配到的最慢 UPDATE 耗时 36.83 ms，Compute 阻塞线程分派 0.01 ms、获取库 runtime 与路由校验 23.43 ms、SQLite 语句 13.40 ms。语句内主提交 RPC 11.84 ms，其中 Keeper 网关 7.30 ms、提案 3.33 ms，leader 本盘 sync 0.136 ms、apply 1.15 ms，服务端把回包写入连接用时 0.010 ms。样本按最慢事务选择，分位数与正式吞吐另算。这个窗口的等待分布比用不同拓扑的单个慢例解释固定 256 库的差额更直接。[匹配拓扑同笔事务与覆盖](matched-neon-control-trace.json)

四个 Region 各自最多选择 75 个已保留的最慢 SQL 请求，其中 133 个同时有完整 Compute、网关和 leader 刷盘 / apply 记录。对每笔先计算阶段占 SQL 总耗时的占比再取中位数，线程分派 0.0%，实例获取 19.4%，网关排队 12.8%，Raft 提案 15.4%。这些观察属于选出的慢尾，未按所有成功请求加权。

单看 Compute 侧完整的阶段，每个 Region 各取已保留的最慢 75 笔，仍可覆盖所有四个 Region，包括在 leader 的有界追踪缓存里找不到对应请求的情况。下表是每阶段分别取中位数，不能按行相加。

| Region | SQL 总计 ms | 获取实例及路由 ms | 提交 RPC ms | SQLite 语句 ms | 阻塞线程池分派 ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1 | 16.55 | 3.51 | 13.86 | 14.25 | 0.01 |
| 2 | 11.35 | 1.83 | 9.03 | 9.33 | 0.01 |
| 3 | 30.50 | 20.42 | 11.84 | 13.17 | 0.01 |
| 4 | 22.46 | 3.66 | 18.01 | 18.41 | 0.01 |

Region 3 的慢尾首先暴露获取实例和路由校验的等待，另外三组提交 RPC 的耗时更突出。路由校验可能涉及远端调用，这组追踪无法再把实例获取阶段分摊到本地锁和远端响应。

正式窗口全部关闭 CPU profiler，随后原负载重跑 15 秒，单独保留 PostgreSQL 各 backend 等待事件、最慢 UPDATE 和存储角色 CPU 采样。PG 瞬时视图只能说明采到时正在等什么，短事务可能一次都采不到。每个角色的样本数和跟慢请求能可靠对应的观察数保存在对照数据。

3 个 Safekeeper 的独立回放采到 8,053 个活跃 backend 状态，其中常见状态为 IPC/SyncRep 6,745 次、运行中或未记录等待事件 512 次、LWLock/SyncRep 435 次。两个采样边界都落在同一慢 UPDATE 内的观察有 0 个，分布为 未采到。

6 个 Safekeeper 的独立回放采到 7,745 个活跃 backend 状态，其中常见状态为 IPC/SyncRep 6,333 次、LWLock/SyncRep 613 次、运行中或未记录等待事件 445 次。两个采样边界都落在同一慢 UPDATE 内的观察有 0 个，分布为 未采到。

三节点回放的 PG 在宿主 1 采到 1,327 个用户态样本，叶函数中 LWLockAttemptLock 有 88 个、LWLockRelease 有 73 个。Safekeeper 宿主 1 的 1,399 个样本中，ZSTD_compressBlock_fast 有 84 个。Pageserver 的 1,047 个样本包含内存层写入与批量页面更新。共享锁和压缩在较快的对照系统上也能被采到，是否值得优化取决于每笔 CPU 和阻塞的具体来源。[PG CPU](profiles/neon-pg17/pg-cpu.svg) · [PG 阻塞栈](profiles/neon-pg17/pg-kernel-waits.svg) · [Safekeeper CPU](profiles/neon-pg17/sk1-cpu.svg) · [Safekeeper 阻塞栈](profiles/neon-pg17/sk1-kernel-waits.svg) · [Pageserver CPU](profiles/neon-pg17/ps-cpu.svg)

## 架构优先级

1. **写入先缩短同一 Region 内独立库之间的等待。** 当前网关空闲时直接发批，已有在途提案时，要凑够 16 个队首请求且它们都不与在途库重叠，才能发第二批。下一组单变量对照应固定 Region 数，分别改在途批数和可选的独立库取批策略，记录每批实际笔数、队首等候时长和每笔 CPU。保持同库顺序、epoch fencing、回执幂等与多数派持久化，继续用换主、回执丢失和重启核账作门禁。[Region 提交网关](../../src/keeper/node/gateway.rs)

2. **把页处理与确认解耦应按正确性边界逐项验证。** 先分开计量 Keeper 的 WAL 校验、单跳差分页基页读取、Raft apply、redb 检查点和归档。可以后台重建的页面物化应具有可回放的日志位置和保留边界。在缩短 ACK 路径之前，必须能从已持久的日志恢复已确认序号、去重回执和写者隔离状态。只增加 Keeper 磁盘数量，固定四个提交组的短窗收益已经给出。[主报告的 Keeper 火焰图与故障核账](report.md)

3. **读写分开验收。** 在允许陈旧读的请求上，单独对照持有可读版本的本地快路径，记录每次热读的 RegionView 次数和冷库被动获取写权的次数。冷启动另测首个可用结果、每个有效读的对象 GET 数、预取命中率与后台读预算。

[本轮 Neon 指标与原始样本 SHA-256](neon-windows.json) · [本轮 Granatum 写入窗口](write-windows.json) · [完整热读、冷读与容量报告](report.md)
