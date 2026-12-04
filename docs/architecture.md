# 当前架构与数据模型

本文基于 main a61ec88d 的代码整理。写入和查询的逐步路径见[数据链路](data-flow.md)，部署和可调参数见[运行与配置](operations.md)。

```mermaid
flowchart LR
    Client[客户端] --> Compute[Compute: SQLite + VFS]
    Compute -->|WAL 事务| Gateway[Region 网关]
    Gateway --> Raft[Raft 日志与多数派]
    Raft --> Apply[状态机 apply]
    Apply -->|提交回执| Compute
    Apply --> Journal[Journal 运行态]
    Journal --> Archive[后台归档与 compaction]
    Archive --> S3[对象存储: Segment / Page Base / RecoveryRoot]
    Compute -->|固定视图取页| KeeperRead[Keeper 页面读取]
    KeeperRead --> Journal
    KeeperRead --> S3
    KeeperRead -->|页面| Compute
```

## 组件

Granatum 使用未经修改的 SQLite 执行 SQL。一个 Compute 进程的 RuntimeManager 可以托管多个数据库 Runtime，每个 Runtime 拥有自己的 SQLite 连接、WAL 会话和数据库身份。VFS 把 MAIN 文件读取转换为固定视图的页面访问，把 WAL 提交转换为 Keeper 的事务请求。Compute 使用有界本地缓存及临时 WAL，不持有整个数据库的权威副本。

Keeper 负责复制、提交和物化数据库状态。Meta Raft group 管理 Region 注册和节点发现，每个 Region 有独立的 Raft group、日志、状态机与 leader。一个 Region 可包含多个数据库 stream，不同 Region 可以分布在不同的 Keeper 节点上。实际副本与 leader 位置由成员配置决定。系统提供节点管理操作，自动放置和在线迁移控制面尚未实现。[节点与路由](../src/keeper/node/cluster/mod.rs) · [多节点部署](multi-node-raft.md)

对象存储保存归档 Segment、归档提交对象、Page Base 与恢复元数据。后台归档和 compaction 在 Region leader 上执行，提交前台不直接等待对象存储。归档积压达到 Region 准入上限时，前台会等待空间释放。

## 身份、位置与版本

数据库身份包括 tenant、db、timeline、Region、shard incarnation 和 placement epoch。数据库 stream 的 writer epoch 用于阻止旧写者继续提交。Region 的 Raft term/index 表示该 Raft group 的复制日志位置，Region sequence 是跨该 Region 事件的顺序号，数据库 commit LSN 是单条 stream 的提交位置。这些编号分别解决复制、归档事件顺序和单库版本定位问题。

Compute 维护有有效期的 WriterSession。当前实现按 Region 在后台合批续租，Keeper 检查 owner、writer epoch、leader 任期及线性化屏障。Compute 的 lease 时长为 4 秒，Keeper 对授权保留 5 秒，依赖代码所述的时钟漂移边界。续租失败不会把已经确认的事务改报失败，后续写入仍需有效会话。超时或回执丢失的提交要使用原请求身份查询或重试。[会话调度](../src/runtime/engine/session/scheduler.rs) · [Keeper 授权](../src/keeper/node/session.rs) · [时钟](../src/support/lease_clock.rs)

ReadView 固定读取位置并保留所需历史。SQLite 在一个读取视图中使用对应的页面版本和逻辑页数。页面缓存命中需要匹配身份、版本和可见性；缓存可以淘汰，丢失缓存后从 Keeper 或对象存储取回。需要最新状态或确认授权的操作执行 leader 的线性化检查。读取本身应以指定 ReadView 的位置解释，调用方不能把任意已有视图当成最新值。

## 写入持久性

单笔写入在 SQLite WAL 的同步入口捕获完整事务，经 Compute 编码后提交到对应 Region。Keeper 对独立 stream 请求做有限合批，Raft 日志在多数派持久化并提交后，leader 按序 apply 状态机并返回对应回执。apply 同时维护数据库 head、请求回执、页面相关索引与 Journal 事件。成功 ACK 表示该事务跨过这些步骤，换主或持久副本重启时依赖已提交 Raft 日志与状态恢复。

全体持久副本同时丢失时，S3 恢复只能覆盖已发布的完整归档前缀，已 ACK 但尚未归档的末尾不在该保障范围内。业务使用需要按故障模型选择副本和备份策略。

## Raft 日志、Journal 与对象存储

Raft 日志是 Region 副本的共识复制记录，文件由 Keeper 本地持久化。Journal 是状态机生成的有序 Region 事件及其归档进度。当前运行态的 redb 索引使用内存后端，事件载荷保存在引用计数的内存对象中；RegionState 的 JournalState 保存序号、摘要与积压等元数据。128 MiB 默认值约束的是已提交但未确认归档的逻辑事件字节，实际内存还包括索引、对象和其他状态。归档确认后推进归档水位并释放相应逻辑积压，具体内存回收由引用和 GC 生命周期决定。Keeper 另外将状态生成持久 checkpoint；重启恢复依赖已发布的 checkpoint 与 Raft 日志。[内存后端与载荷](../src/keeper/files.rs) · [状态表](../src/keeper/state/schema.rs) · [Journal 追加](../src/keeper/state/mod.rs) · [持久 checkpoint](../src/keeper/files/checkpoint.rs) · [归档读取](../src/keeper/state/archive.rs)

归档 Segment 默认目标大小为 64 MiB。单次构建从连续 Journal 事件生成 Segment，附带差分页恢复需要的完整基页，上传后经 Decide、归档提交对象发布及 Confirm 推进归档状态。触发阈值和批次大小是不同参数，当前默认归档触发目标为 32 MiB。Page Base 由 compaction 生成，用于按版本读取已合并的页面。恢复投影使用 RecoveryRoot 和 checkpoint 跟踪可恢复前缀。[归档执行](../src/keeper/node/archive.rs) · [格式](../src/formats/journal.rs) · [恢复](../src/storage/recovery.rs)

## 关键资源和边界

| 资源 | 当前实现 |
| --- | --- |
| Region 网关 | 每批最多 16 笔，最多 2 批在途，维护同一 stream 顺序 |
| 未确认归档积压 | 默认上限 128 MiB，可按配置调低 |
| 归档 Segment | 默认目标 64 MiB，触发目标默认 32 MiB |
| HTTP D1 | 每 Compute 32 个执行槽；多库路由由静态目录提供 |
| 对象缓存 | 显式配置容量并观察命中、淘汰和前台读取 |
| 差分编码 | 使用已确认的完整基页做 XOR 与 LZ4，按编码大小选择差分或整页 |

这些数字是代码默认值或单组上限，容量规划还需根据副本数、活跃库、负载倾斜、S3 和硬件测量。[网关](../src/keeper/node/gateway.rs) · [归档配置](../src/keeper/node/config.rs) · [HTTP 准入](../src/app/sql_http/mod.rs) · [页编码](../src/model/page_codec.rs)
