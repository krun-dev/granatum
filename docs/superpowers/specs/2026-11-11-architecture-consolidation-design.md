# 架构收敛：保留能力，减少正式路径与状态所有者

状态：用户于 2026-11-11 确认开始实施；进度见[实施计划](../plans/2026-11-11-architecture-consolidation.md)。审视基线：main 83c36af。

独立 builder check 已完成，未发现影响实施的未决问题。当前事实以[架构文档](../../sqlite-remote-storage-production-design.md)为准；本文件描述拟实施的改变。

## 目标与已确认边界

用户要求从架构和完整流程出发简化代码，删除无用协议、历史补丁和重复实现，不继续围绕性能样本做零散修补。已明确不要求旧格式兼容，并确认保留多 Region 和时间点恢复（PITR）。

保留多数派持久提交、请求幂等、WriterSession fencing、持久 ReadView、S3-only 恢复、历史 GC、原生 SQLite checkpoint，以及节点/跨进程资源预算。不能通过删测试或关闭缓存实现简化。

成功标准是：生产读取只有一种凭证语义；状态推进规则有明确所有者；本地计算不伪装成尚不存在的分布式服务；诊断工具不改变产品协议；被删除入口的实际用途得到处理。

## Approaches

1. **保留能力、收敛路径（用户选择）**：基于 SQLite + Keeper Raft + S3，删除失去生产调用者的协议，合并重复读流程，收窄后台维护接口。保留持久化、隔离和故障边界。
2. **缩减产品范围**：去掉多 Region、PITR 等能力，进一步减掉路由、历史保留和恢复分支。用户明确不采用。
3. **先替换库或拆成更多服务**：rusqlite/Foyer 不会自动消除重复状态和协议；拆出远程 compactor/PageServer 还会增加协调。不是本轮主线。

## 当前判断

核心方向成立：SQLite 决定事务可见性，Keeper 决定提交历史，S3 保存已归档历史。尚无证据支持推倒这一分工。

复杂度主要来自分工之外的实现扩张：

- 生产读取用带 retention token 的 ReadPages，却仍发布不校验该 token 的 ReadPage RPC。仓内后者主要由测试调用，形成两套读取契约。
- Compute 重启已采用权威切点、新 WAL session 和懒加载 MAIN；FetchRegionRecords 日志拉取 API 已无仓内生产调用者。
- compaction 只有本地 worker，却保留为未来远程执行设计的 Executor/Finalizer/Installer；Finalizer、Installer 没有实现或调用。
- resolve_baseline/read_references 各自组织预读、取页、验证与填充；range_cache/prefetch 又分别管理范围请求和在途状态。
- benchmark feature 改变 RPC version、枚举布局和状态载荷；空 fast_cache、恒定 embedded_transport 字段仍保留。
- 正常 apply 与恢复已有共享的 ShardState 操作，但部分事件校验和 head 约束仍散落两处。两者分别处于已提交和已归档位置，不能机械合并可变状态。

这些结论来自仓内调用关系，不声称不存在仓外消费者。既然不保留兼容，本轮可以删除旧入口，迁移说明须明确变化。

## 目标职责

| 所有者 | 权威职责 | 边界 |
| --- | --- | --- |
| SQLite / Compute | SQL 可见性、WAL 帧与 MAIN 引用、连接及读视图生命周期 | 本地缓存不证明持久提交 |
| Region Raft | writer epoch、提交 head、回执、ReadView、归档/Base/恢复发布决定 | apply 不执行 S3 I/O |
| 页面解析器 | 固定 ReadView 下选择版本与对象引用，解析 live tail/Journal/Base | 不拥有第二套 head |
| 有界缓存 | 不可变字节、去重加载、淘汰与预算 | 不决定最新可见性与历史保留 |
| 后台维护 | 固定输入、生成输出、通过 Raft 安装/发布 | 队列满不能阻塞归档确认 |
| S3 历史 | 已发布归档与 PITR 依赖 | 不覆盖未归档 ACK 尾部 |
| Meta Raft | Region 注册与路由 | 不重复承载每库提交状态 |

## A. 读取协议收敛

只保留 ReadPages 作为生产页面读取入口，一个页面也使用该入口。

- 删除 ReadPage request/response 分支和不带 token 的客户端方法。
- 删除 FetchRegionRecords request/response、客户端配置、专用 DTO 和计数。区分 state.records_page 的测试用途与底层索引：不能删除仍被页面读取/回收使用的 REGION_RECORD_TABLE。
- 保留 RegionView 的线性化最新状态语义，以及 GetCommitStatus 的未知提交解析。
- 状态机算法测试可直接调用内部计划器；网络/GC/换主测试必须建立真实 writer/retention fixture，走正式批量接口。不能增加 test token 旁路，或偷偷接管 writer 使 epoch 测试失真。
- 持久 ReadView 必须覆盖整个异步读取生命周期。旧 token、外库 token、缺失 token、超过已应用 head、截断后扩容均有相应验证。

主要范围：keeper/rpc.rs、keeper/node/service.rs、keeper/state/reads.rs 和测试。

## B. 页面加载和缓存填充收敛

Compute 保留两种输入：已知 PageRef，以及固定基线下尚未解析的页号。在版本定位后进入同一套批量请求、返回校验与缓存填充。

- 已知引用验证 source_lsn/checksum；未知引用从保留切点获得版本。共享函数不能省掉任一种验证。
- 区分版本选择、对象范围规划和缓存取字节；复用已有批量合并，不新增一层缓存。
- 前台 range_cache 和 compaction prefetch 共用去重、覆盖判断、完成/失败处理；精确随机读、连续预读、后台大窗口作为明确策略。
- 保留前台需求读取名额、后台取消、容量上限、短响应不入缓存。先保持预算和窗口大小，区分结构变化与调参效果。
- 不替换整个 PageCache、不重写跨进程 owner credit、不修改 SQLite 内核、不引入缓存 daemon。

主要范围：runtime/engine/virtual_main.rs、storage/reader.rs、storage/range_cache.rs、storage/prefetch.rs。

## C. 后台维护去掉未来预留层

compaction 表达为：固定计划、执行本地计算、验证产物、Raft 安装。

- 删除未实现的 CompactionFinalizer/CompactionInstaller；单实现且没有独立调度职责的 Executor 收为具体函数或类型。
- PageSource 保留真正需要的有界、带版本批量读取，合并单页/批量默认实现；对象接口与真实测试依赖注入保留。
- 保留持久 CompactionPlan、GC 输入锚点、writer epoch、expected_base CAS 和上传验证后安装的顺序。这些并非远程执行预留。
- 保留任务分块承担的有界内存、确定性输出、崩溃重试职责。
- 精确错误字符串触发重试改为明确 stale-plan 结果。只重试确认未采用的计划，未知结果解析原操作。

归档和 RecoveryRoot 的 prepare/confirm 不删除。Raft 与 S3 不能原子提交，跨换主和响应丢失需要持久 pending 决定；不能折叠成一次 PUT 后推进水位。

## D. 正常应用与恢复共用规则

先列出 StreamCreated、CommitWal、WriterChanged、ReadViewChanged、WalSessionRotated、BaseInstalled、RequestCompleted、ReceiptExpiryAdvanced、GcAdvanced 的转移表，再收敛重复纯校验和 head 变更。

- RPC 是意图，RaftAppRequest 是共识命令，Journal event 是已确认事实；不能仅因字段相似就合并不同持久化边界。
- 复用已有 apply_validated_commit/change_writer/rotate_wal_session，不另造通用工作流框架。
- live state 与 recovery projection 的水位差异显式保留，恢复不得获得未归档尾部。
- 同一事件序列在相同归档切点，对照 head、页版本、回执和截断结果；不比较瞬时缓存或 leader 信息。
- ShardState 实际按 stream 保存，命名应避免把数据库状态等同于整个 Region。

这是高风险核心，不能靠删除 match 分支或复制整个内存状态到恢复侧完成。

## E. 诊断与外壳隔离

- benchmark 不再改变正常数据面线格式。诊断使用独立管理边界；正常构建拒绝诊断请求，两种构建的正常读取/提交协议一致。管理载荷组织由实施者决定，不增加服务进程。
- 删除 DefaultFastStats/fast_cache、恒定 embedded_transport，并更新报告脚本；保留实际使用的计时和故障注入。
- 单变体 RaftCommandV1 在核对线编码和全部调用者后可消除；不能误删多变体 RaftAppRequest。
- SQLite CLI 兼容模式用于测试适配，移到测试入口；生产 CLI 对未知命令明确报错，SQLTest 仍覆盖正式 VFS。
- 历史格式兼容 oracle 删除前，用当前格式编码、损坏输入、边界测试替代有效覆盖。

## 不能按 hack 删除的机制

1. commit_lsn、region_seq、Raft index 不同；writer epoch、Raft term、WAL generation 也不同，不合成一个 version。
2. WAL 回执和 SQL RequestToken 的幂等粒度不同，未知结果处理必须保留。
3. SQLite FULL 同步的重复/部分 WAL 帧、checkpoint 帧对应校验属于适配器正确性。
4. 当前 TOS/OpenDAL 的条件 PUT HTTP 412 映射属于正确性适配；只有固定依赖版本回归测试证明原生支持后才能删除。
5. 缓存缺失可回源，持久数据缺失/冲突必须失败；不能统一 fallback 为空库或其他版本。

## 实施顺序与验收

同一目标下分批交付：A/E 统一公开契约并迁移测试，B/C 合并读取和后台实现，最后 D 收敛状态规则。每批删除被替代路径，不长期并存新旧实现。

产品测试统一在 10.132.0.5/.6/.7，遵守 AGENT.MD。常规缓存开启，Keeper 每节点显式 1 GiB；故障/容量例外标记。三机测试与其他性能任务错开。

正确性门禁覆盖：默认/all-features 构建；正式 RPC 身份/ReadView/GC；SQL/VFS 旧读者跨 checkpoint 和 truncate；ACK 丢失和重试；多 Region 隔离；三机换主/重启；归档、compaction、RecoveryRoot 持久边界故障；S3-only 恢复与 PITR；缓存淘汰、损坏和重启复用。

性能以保留的 83c36af 二进制同机对照：65,536 行 × 1 KiB，四轮交替顺序，相同缓存预算。记录 p50/p99/墙钟吞吐、S3 请求/字节、归档和恢复后首次全读。新增预热持续写诊断，不替代原短负载或删除慢样本。

文档只设一份当前架构事实入口；历史记录明确标注；源码链接存在；现状和方案分离。主体与测试代码量分别统计，不承诺未经实施验证的删行数。
