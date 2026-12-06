# Granatum 技术架构与总体设计

本文以 `perf/granatum-optimization` 的 `30c7a3f844c5552e5c51ee56042c3c4bbf5b04bf` 为基础，并在优化总结中补充 Round 3 的实现。Region 是 Granatum 的复制和管理分片，不等同于云厂商的地理 Region；跨地域容灾取决于副本实际部署和故障域配置。下面的扩展能力是架构分析，不是实测线性加速承诺。

## 整体架构与设计目标

Granatum 将 SQLite SQL 执行与可恢复的存储状态分开：Compute 使用 SQLite C 引擎及自定义 VFS，Keeper 为每个 Region 维护 OpenRaft 复制状态机，对象存储承载异步归档与恢复投影。目标是保留 SQLite 事务语义，以多库和多 Region 分摊资源，在多数派故障模型下确认写入，并通过缓存降低热读与冷启动成本。Compute 可重建，但运行时连接、临时文件、缓存和可选本地 WAL 仍占用本地资源；“无状态”指这些资源不是数据库权威持久副本。

```mermaid
flowchart TD
    Client["客户端：SQL HTTP / D1 / CLI"] --> Manager["Compute：RuntimeManager 和数据库 Runtime"]
    subgraph Compute["Compute 进程"]
        Manager --> SQLite["SQLite C 引擎与自定义 VFS"]
        SQLite --> MW["MemWal：可选内存 WAL"]
        SQLite --> PC["PageCachePool：16 个分片"]
    end
    Manager --> RPC["TCP RPC：Tokio 异步服务端与连接复用"]
    MW --> RPC
    PC -->|"缓存未命中：ReadPages"| RPC
    subgraph Keeper["Keeper 集群"]
        RPC --> Node["KeeperNode：路由与 Region 服务"]
        Node --> Gateway["CommitGateway：有界合批"]
        Gateway --> Raft["OpenRaft：Meta 和各 Region 独立组"]
        Raft --> SW["SharedWal：节点内跨 Region 合并刷盘"]
        Raft --> MS["MemStore：易失状态机索引"]
        MS --> Archiver["Journal 归档工作器"]
        MS --> Compactor["Page Base 压缩工作器"]
        Archiver --> RQ["RecoveryQueue 与恢复投影"]
        Node --> AR["ArchiveReader"]
        AR --> RC["RangeCache"]
        AR --> BR["BaseReader"]
        AR --> OC["ObjectCache"]
        RC --> OC
        BR --> OC
    end
    Archiver --> Store["对象存储：S3 / OSS"]
    Compactor --> Store
    RQ --> Store
    RC --> Store
    BR --> Store
    OC --> Store
    Store --> Journal["Journal segments 与归档提交对象"]
    Store --> Bases["Page Base bundles 与元数据"]
    Store --> Roots["RecoveryRoot 与恢复 checkpoint"]
```

`ArchiveReader`、`BaseReader`、`RangeCache` 和 `ObjectCache` 在当前远程部署中用于 Keeper 侧归档读取与 compaction，不能理解为 Compute 必然直接访问 S3。`SharedWal` 是单个 Keeper 节点内多个 Raft group 共享的物理日志；它不合并不同节点的磁盘，也不替代各 Region 的独立共识。Meta group 管理 Region 注册和发现，Region group 管理多条数据库 stream；成员与 leader 均按组独立配置。[集群实现](../src/keeper/node/cluster/mod.rs) · [存储读取](../src/storage/reader.rs)

### 代码分层与关键身份

| 层 | 主要实现 | 职责 |
| --- | --- | --- |
| 入口与管理 | `src/app/manager.rs`、`src/app/sql_http/`、`src/app/cli.rs` | Runtime 生命周期、多库目录、HTTP 协议和 CLI |
| 计算运行时 | `src/runtime/engine/` | writer session、WAL 事务、固定读视图、页面获取和预取 |
| SQLite | `src/sqlite/` | C amalgamation、连接和请求执行、VFS、statement 生命周期 |
| 协议模型 | `src/model/` | stream 身份、WAL 记录、页面编码、请求和读视图 |
| Keeper | `src/keeper/` | TCP RPC、Raft、写入准入、状态机、归档和恢复任务 |
| 对象与缓存 | `src/storage/`、`src/formats/` | 对象存储、Journal/Page Base 格式、页面与范围缓存、恢复投影 |

`StreamKeyV1` 使用 tenant、db、timeline 标识 stream；Region 的 shard incarnation 和 placement epoch 用于拒绝过期位置，writer epoch 和租约保护写者。Raft term/index、Region sequence 和单库 commit LSN 分别代表共识日志位置、Region 事件顺序和单 stream 版本，不能互换。`ReadView` 绑定读取位置、逻辑页数与历史保留条件；需要最新状态的操作仍须做 leader 线性化检查，固定历史视图本身不意味着最新。[协议](../src/model/protocol.rs) · [读视图](../src/model/read_view.rs) · [会话](../src/keeper/node/session.rs)

## 核心数据流

### 写路径

```mermaid
sequenceDiagram
    participant C as 客户端
    participant S as SQLite 与 VFS
    participant W as MemWal 与编码器
    participant R as TCP RPC
    participant G as CommitGateway
    participant F as OpenRaft 副本
    participant L as 各节点 SharedWal
    participant M as Region MemStore
    participant P as PageCachePool
    C->>S: 执行写事务和 COMMIT
    S->>W: WAL 写入与 xSync 捕获完整事务
    W->>W: u64 分块 XOR 与差分优先 LZ4
    W->>R: 带身份和请求 ID 的提交
    R->>G: 校验路由、会话与准入
    G->>F: 合批提交，最多 64 项和 4 批在途
    F->>L: 副本本地日志追加与持久化
    Note over L: 同节点跨 Region 合并写入与同步
    L-->>F: 本地持久化完成
    F->>M: 多数派提交后按序 apply
    M-->>G: 事务回执
    G-->>W: 返回提交回执
    W->>P: admit_committed_and_advance_view
    W-->>S: 完成 WAL 同步
    S-->>C: COMMIT 成功
```

VFS 捕获 SQLite WAL 可提交帧，包含前序 LSN、commit LSN、writer 身份和请求身份。`MemWal` 默认启用，可用 `GRANATUM_MEM_WAL=0` 关闭；它是临时捕获区，不是持久化凭据。[VFS](../src/sqlite/vfs.rs) · [运行时](../src/runtime/engine/mod.rs)

`page_codec` 以完整基页为参照按 8 字节分块 XOR，再 LZ4 压缩；差分不大于原页一半时直接选用，否则比较压缩整页、差分和原始页。差分只能依赖一张完整基页，编码及重建页面有校验；冷 writer 没有字典时生成完整页。[编码器](../src/model/page_codec.rs)

`CommitGateway` 每批最多 `MAX_BATCH=64`、最多 `MAX_IN_FLIGHT=4`；单笔立即启动，重叠批次需要至少 4 项且不与在途 stream 冲突，维护同一 stream 的顺序。[网关](../src/keeper/node/gateway.rs) 各节点 `SharedWal` 用 leader-follower 队列合并多个 Region 的物理写与同步；写入已分配空间时使用 `sync_data`，需要文件元数据持久化时使用更强的同步。默认启用预分配：首段达到 64 KiB 阈值时扩至 128 MiB，后续段创建时预分配；可通过 `GRANATUM_RAFT_PREALLOCATE_SEGMENTS` 控制，平台实现细节见[源码](../src/keeper/log/shared_wal.rs)。这是节点内 group commit，不改变 Raft 每组多数派条件。

只有多数派持久化、Raft 提交和状态机按序 apply 成功后才返回成功。`MemStore` 的 heads、receipts、journal、records、anchors、archive extents 和 page bases 是易失运行态；本地 checkpoint 与 Raft 日志承担重启恢复。ACK 后的页面和视图推进有明确顺序，不能在持久提交前把未确认数据当成已提交。超时可能是结果未知，应保留原请求身份查询或重试；不能以新 key 假定安全重做。[状态](../src/keeper/files.rs) · [请求回执](../src/keeper/state/requests.rs)

### 热读路径

```mermaid
flowchart LR
    Client["D1 请求"] --> Pool["每库最多 16 个空闲连接"]
    Pool --> Stmt["每连接最多 16 条缓存语句"]
    Stmt --> Pager["SQLite pager"]
    Pager --> Hit{"pager 命中"}
    Hit -->|"是"| Result["结果直接序列化 JSON"]
    Hit -->|"否"| VFS["VFS：read_into_visible"]
    VFS --> Ram{"PageCachePool RAM 命中"}
    Ram -->|"是"| Copy["分片锁外复制页面"]
    Copy --> Result
    Ram -->|"否"| Miss["进入缓存或远程取页路径"]
```

D1 的空闲连接上限是**每库** 16，同时受整个 manager 的 256 个空闲连接预算约束；语句缓存是**每连接** 16 条，仅干净完成的语句可复用。响应直接序列化结果结构，避免为成功响应构造完整 JSON DOM；请求解析和错误响应仍可能使用 `serde_json::Value`。[管理器](../src/app/manager.rs) · [语句缓存](../src/sqlite/connection/requests.rs) · [D1](../src/app/sql_http/d1.rs)

RAM 命中时 `read_into_visible` 先持有一个分片锁完成查找和可见性确认，然后在锁外复制；它不是全程无锁。该次页面读取不需要网络或磁盘 I/O，但整个 HTTP 请求可能因读视图、会话、缓存未命中或其他操作触发 I/O；磁盘缓存命中也不等于零磁盘 I/O。[页缓存](../src/storage/page_cache.rs)

### 冷读路径与对象存储 GET 最小化

```mermaid
flowchart TD
    Open["冷打开：已有 stream 避免多余 RegionView RPC"] --> View["建立并验证读取视图"]
    View --> Page1{"读取 Page 1 且小库满足预算"}
    Page1 -->|"是"| Fetch["合取最多 32 页"]
    Page1 -->|"否"| Narrow["按实际需求或预读范围取页"]
    Fetch --> Read["Keeper ReadPages 与读取计划"]
    Narrow --> Read
    Read --> Data{"数据所在位置"}
    Data -->|"运行态"| Local["MemStore 或本地索引"]
    Data -->|"归档 Journal"| Range["ArchiveReader 与 RangeCache"]
    Data -->|"Page Base"| Base["BaseReader：32 MiB RAM chunk 缓存"]
    Range --> Disk["可选 ObjectCache：同对象 singleflight"]
    Base --> Disk
    Disk -->|"未命中"| S3["S3Store：有界 GET 或范围 GET"]
    Range --> S3
    Base --> S3
```

小库条件是逻辑页数不超过 256 且缓存预算满足代码条件；Page 1 最多合取 32 页，实际数量受库大小、预算和已存在页约束。其他访问依访问模式使用窄范围或预读。[实现](../src/runtime/engine/virtual_main.rs)

`ObjectCache` 对不同对象最多并发 16 次下载，同一对象合并下载，缓存命中在状态锁外通过 `pread` 读取，仍可能访问本地磁盘。`RangeCache` 对符合磁盘缓存条件的对象，小于等于 2 MiB 时可提升为整对象；较大对象重复缺失达到阈值时也可提升，未满足条件仍走范围读取。`BaseReader` 的 chunk RAM 缓存上限为 32 MiB，可合并同一 bundle 中相邻缺失 chunk，合并受距离和大小限制。[对象缓存](../src/storage/object_cache.rs) · [范围缓存](../src/storage/range_cache.rs) · [BaseReader](../src/storage/base_reader.rs)

对于已知精确长度且长度大于零、未超上限的不可变对象，`S3Store` 用长度加一的有界 suffix GET 校验。Round 3 将直接 GET 扩展到未知长度、读取上限 ≤ 1 MiB 的对象，用上限加一探测超限。空对象返回 416 时回退到 HEAD，未知长度且读取上限更大时仍先查 HEAD。[S3 实现](../src/storage/s3.rs)

### 后台归档、压缩与故障恢复

```mermaid
flowchart LR
    Applied["已 apply 的 Journal"] --> Archive["Region leader 构建并上传连续 Segment"]
    Archive --> Decide["Raft Decide 与归档提交对象"]
    Decide --> Confirm["Raft Confirm 与归档水位推进"]
    Confirm --> Queue["RecoveryQueue：可丢弃的有界交接缓存"]
    Queue --> Root["恢复 checkpoint 与 RecoveryRoot"]
    Root --> CAS["不可变 root 对象后 CAS 更新指针"]
    Confirm --> Compact["Page Base compaction 与安装"]
    CAS --> Restore["按已确认归档链恢复"]
    Compact --> Restore
    Local["本地 checkpoint 与 Raft 日志"] --> Replay["重启加载并重放 Raft 后缀"]
```

归档从连续已提交 Journal 构建 segment，包含差分所需完整基页，经 Decide、归档提交对象发布和 Confirm 推进水位。积压达到准入上限时前台可能等待；S3 不在普通提交 ACK 的同步路径上。Compaction 构造并安装 Page Base，保留视图、恢复根和 GC 水位共同约束历史删除。[归档](../src/keeper/node/archive.rs) · [压缩](../src/keeper/node/compaction.rs)

`RecoveryQueue` 满时可以丢弃交接缓存，不能阻塞归档确认；恢复工作器可从已发布对象重建。RecoveryRoot 先写不可变对象，再用 CAS 更新指针；相同目标已发布可视为成功，不同发布者前进则报冲突。恢复校验对象摘要、大小、namespace 和 checkpoint cut，按已确认归档链推进，不依赖 LIST 或未确认 segment。[队列](../src/keeper/node/recovery.rs) · [恢复](../src/storage/recovery.rs)

`JOURNAL_PART_ROWS` **不是 Page Base compaction 参数**：它控制本地 Raft 状态机 checkpoint 的 Journal 分片，生产构建为 4096、测试构建为 256；目标分片大小为 4 MiB，允许相邻 checkpoint 共享不变的不可变部分。[checkpoint](../src/keeper/state/checkpoint.rs)

Writer fencing 检查租约、writer epoch、placement epoch 和 shard incarnation 等；不同条件分别保护写者和路由代际，不能把 lease 当成单独的全局共识。多数派仍可用时，选主和本地 checkpoint 加 Raft 后缀重放恢复已确认状态。若全部持久副本同时丢失，S3 恢复只能保证已发布的完整归档前缀，已 ACK 但尚未归档的尾部可能丢失；S3-only 恢复到新隔离目标不等同于自动将多节点集群原地恢复。[多节点边界](multi-node-raft.md)

## 三轮核心性能优化设计方案总结

前两轮按写入与持久化、读取与入口归纳，主要优化见 `6c0686d1`，`30c7a3f8` 补充了初始段惰性预分配及恢复测试。第三轮集中优化 ReadIndex、写者续租和对象存储请求。

| 范围 | 设计与优化 | 保留的安全性和边界 |
| --- | --- | --- |
| 第一轮：Compute 写入 | `MemWal`、WAL 捕获和基于完整基页的差分优先编码；8 字节 XOR、满足阈值时省去整页压缩 | WAL 临时内存不是持久副本；完整基页可恢复，编码和重建校验，提交确认仍等待 Keeper |
| 第一轮：RPC 与网关 | Tokio TCP 异步接收、持久连接复用；Region 网关 64 项合批、4 批在途 | 按 stream 排序，独立 stream 才能重叠；请求丢失回包按结果未知处理 |
| 第一轮：Raft 与磁盘 | `SharedWal` 跨 Region 合并同步、并行准备数据、按需预分配初始段 | 不改变独立 Raft 组和多数派，物理日志必须同步后确认；恢复识别不完整尾部 |
| 第一轮：Keeper apply 与恢复 | `MemStore` 内存状态、共享事件载荷与 checkpoint 分片；恢复投影队列异步化 | 内存不可作为持久性来源；本地 checkpoint 加 Raft 重放，队列丢弃不能改变已确认归档 |
| 第二轮：Compute 缓存 | 16 分片 `PageCachePool`、可见性查找与锁外 RAM 复制、提交后准入并推进视图 | 缓存是可淘汰副本；必须匹配身份、版本和视图，查找仍取分片锁 |
| 第二轮：冷读与 S3 | 小库 Page 1 合取、范围提升、并发下载与 singleflight、Base chunk 缓存及合并、已知长度对象 suffix GET | 有界缓存和长度/摘要检查；请求数依具体路径变化 |
| 第二轮：HTTP / SQLite | D1 空闲连接池、每连接语句 LRU、直接响应序列化；SQLite 与 VFS 热路径减少额外工作 | 连接和语句生命周期受控，事务、绑定和错误处理仍遵循 SQLite；并非所有 JSON 路径零 DOM |
| 第三轮：Region ReadIndex | 每个 Region 的 `ReadIndexBarrier` 按波次合并请求，每波共享一次多数派确认。[实现](../src/keeper/node/service.rs) | 确认开始后到达的请求进入下一波，保证每个请求的多数派检查都在其到达后开始，保留严格线性一致性 |
| 第三轮：写者续租 | `writer_leases` 使用 `std::sync::Mutex`，在 `.await` 前释放。每个续租批次只经过一次可合并的 ReadIndex，再由 `check_writer_renewals` 持一次状态读锁批量校验。Compute 设定 `RPC_TIMEOUT = 500ms`、`RENEW_WORKERS = 8`。[Keeper 会话](../src/keeper/node/session.rs) · [状态校验](../src/keeper/state/reads.rs) · [Compute 调度](../src/runtime/engine/session/scheduler.rs) | `in_flight_changes` 按 stream 串行化写者变更，`change_seq` 变化时重做批量校验，发放前复核任期并拒绝仍在变更的 stream |
| 第三轮：归档与 OSS QPS | 归档提交对象 `put_immutable` 成功后省去 `read_optional` 回读。未知长度、读取上限 ≤ 1 MiB 的常规路径只发一次有界 suffix GET，HEAD 为 0。`S3Store::compare_and_swap` 在 `expected=None` 时跳过 HEAD 直接条件创建，期望值命中缓存时用对应 ETag 发起 `If-Match` PUT。[归档](../src/keeper/node/archive.rs) · [S3](../src/storage/s3.rs) | 不可变写入遇到 412 时核对内容，CAS 缓存的 ETag 失效时重新校验当前值 |

这些优化减少同步次数、复制和远程请求，并不取消事务串行化、数据校验、租约 fencing、日志持久化或历史保留约束。资源容量、回收与可配置默认值参见[运行配置](operations.md)。

## 架构级对比：Granatum、原生 SQLite 与 NeonDB

Neon 一栏依据其公开架构资料，并非本仓库实现或对特定部署的性能保证。[Neon 存储架构](https://neon.com/storage) · [Safekeeper 与 Paxos](https://neon.com/blog/paxos) · [Pageserver 数据路径](https://neon.com/blog/recent-storage-performance-improvements-at-neon)

| 维度 | 原生 SQLite | Granatum，当前提交 | NeonDB |
| --- | --- | --- | --- |
| 引擎和持久性 | SQLite 文件；WAL 模式由本地 WAL、checkpoint 与同步配置决定 | SQLite 执行；Region OpenRaft 多数派与本地 SharedWal 后 ACK，Journal/Page Base 异步归档到 S3 | PostgreSQL compute；Safekeeper Paxos 多数派保存 WAL，Pageserver 生成和读取版本化 layers，异步存储到对象存储 |
| Compute 状态 | 通常与数据库文件及本地连接绑定 | Compute 可重建，连接、缓存及临时 WAL 是本地易失工作集 | PostgreSQL compute 与存储分离，可重建；缓存仍是本地工作集 |
| 热读 | SQLite pager 与操作系统页缓存，命中时本地访问 | pager 或视图兼容的 Compute RAM 页缓存命中可本地完成 | compute 缓存命中本地完成；未命中访问 Pageserver，其 SSD 和内存缓存可提供页 |
| 写路径和 group commit | 单库 SQLite 写者串行，WAL 同步行为受配置与事务边界影响 | SQLite 单库写者串行；Region 合批、Raft 多数派；节点内 SharedWal 可跨 Region 合并刷盘 | PostgreSQL WAL 发往 Safekeeper quorum；PostgreSQL 和存储层的批处理取决于实现与工作负载 |
| 冷读和 GET 放大 | 本地文件读，不涉及 S3；远程文件系统另论 | ReadPages 后按 Journal / Base 定位，缓存、合取与范围合并降低放大；GET 数与缓存和对象条件有关 | Pageserver 通过 layers 和缓存重建页面，所需对象与 GET 数随缓存和 layer 布局变化 |
| Branch / PITR | 可用备份、文件快照或外部工具；无内建云分支服务 | 存在 timeline、保留历史和基于归档的恢复到新目标；不能据此声称已有 Neon 式即时在线分支产品 | 版本化页面与写时复制支持数据库 branching 和 PITR，具体保留期受配置和产品限制 |
| 扩展 | 单实例；多库可由应用分片 | 多库、多 Region、多 Keeper 及 Compute 水平分摊；单库写者和共享资源仍有上限 | compute 与存储分离，可独立扩展；具体实例写入和存储能力仍有边界 |

## 线性扩展能力分析：现状与边界

当前实现具备**可水平分摊**的结构：多个数据库可分配到不同 Region；不同 Region 有独立 Raft group、leader 和状态机，可以放到多个 Keeper；Compute 可水平部署，按数据库和路由分摊 SQL 工作；不同对象 namespace 可隔离归档对象。节点内 SharedWal 则将同盘的多个 Region 合并刷盘。这里的“可分摊”不等于已经证明吞吐与节点数严格线性增长：它依赖负载均匀、独立的 CPU、磁盘、网络和对象存储容量，以及实际成员和 leader 放置。独立 S3 前缀本身不保证独立吞吐。

| 瓶颈或边界 | 当前影响 | 下一步 |
| --- | --- | --- |
| 单数据库单写者 | SQLite 写事务串行，增加 Compute 或 Keeper 不会线性提升同一数据库写并发 | 按业务键拆分数据库、缩短事务并批量提交；若要突破需改变数据模型或引擎语义 |
| 单节点共享 WAL 设备 | 多 Region 共享单 NVMe 可减少同步次数，但总带宽、IOPS 和同步尾延迟有上限；每个副本仍需本地持久化 | 测量各设备和每 Region 排队，将 Region 分布到独立节点或设备，评估多 WAL 设备分片 |
| Raft 多数派和网络 | 延迟受多数派路径、网络 RTT、慢副本和故障域配置影响；跨地域并非免费 | 配置故障域，测量 quorum 延迟、批次和复制带宽，分别演练失联和换主 |
| 网关及状态机 | 同 stream 顺序、每 Region 合批和 apply 的 CPU / 内存成为热点；归档积压可反压提交 | 监控批次、队列、apply、内存及积压；拆分热点 Region，调优归档容量 |
| 控制面与路由 | Meta 注册、静态目录、人工初始放置和成员管理限制自动扩缩；在线迁移和自动故障域放置尚未实现 | 建立自动放置、迁移和再平衡，完善路由更新和运维编排 |
| 冷数据及对象存储 | 共享网络、对象服务请求和 compaction 带宽可能成为瓶颈；缓存未命中导致远程读取 | 测量每条路径的 GET、命中率、网络和成本，调整缓存、预取和对象布局 |
| 多数派或全部副本故障 | 少数派不能安全 ACK；全体持久副本丢失时未归档尾部可能丢失 | 规划副本故障域、监控归档落后量并演练恢复；明确业务 RPO |

应针对不同数据库数、Region 数、Keeper 数与 Compute 数分别测量吞吐、p99、设备带宽、复制及归档积压，并核对已确认事务；单一吞吐图不能证明线性扩展和持久性。

## 实测性能与扩展性报告

完整 NVMe 基准矩阵完成后，结果与方法将记录在 [实测性能与扩展性报告](performance-and-scalability-report.md)。
