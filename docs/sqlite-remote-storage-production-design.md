# Granatum 当前架构与存储协议

核对日期：2026-11-11，重构基线 `main@83c36af`；本轮实现为 `0835925`，已完成六项架构收敛。本文是当前架构事实入口，描述节点共享缓存、分页 MAIN、WriterSession、持久 ReadView 与远端历史 GC。测试结论以对应报告的版本和覆盖范围为准；本轮设计决策见[架构收敛方案](superpowers/specs/2026-11-11-architecture-consolidation-design.md)。

Granatum 使用未修改的 upstream SQLite，通过 VFS 把完整 WAL 事务交给 Keeper；Keeper 用 Raft 日志提供提交持久性，异步把 Region Journal 归档到 S3 兼容对象存储。Compute 不保存完整本地 MAIN 数据库。当前入口是 Rust API 和 CLI，没有 HTTP SQL 服务。

部署配置见[运行与配置](operations.md)、[多节点 Keeper](multi-node-raft.md)；性能现状见[性能与剩余瓶颈](performance.md)。

### 阅读导航与职责

核心分工是：SQLite 决定 SQL 事务可见性，Region Raft 决定已提交历史，S3 保存已归档历史。缓存加速读取，不能决定 head 或授权回收历史。

| 组件 | 权威状态或职责 | 不应承担的职责 |
| --- | --- | --- |
| SQLite / Compute | pager、WAL end mark、MAIN 页引用与连接生命周期 | 以本地文件证明远端提交成功 |
| Region Raft | writer epoch、commit head、回执、ReadView、维护发布决定 | 在状态机 apply 中访问 S3 |
| Meta Raft | Region 注册与路由 | 保存另一份每库 commit head |
| 页面读取器与有界缓存 | 固定读视图的版本定位、取页与校验 | 独立推进可见性或 GC floor |
| 后台维护 | 归档、页面合并、恢复投影；通过 Raft 确认结果 | 把未安装/未确认产物当作当前状态 |
| S3 历史 | 已发布的归档、基线和恢复链 | 承诺恢复尚未归档的 ACK 尾部 |

提交与读取见第 4–5 节；WAL、归档、compaction 是三个独立流程，见第 6–8 节；重启、PITR 与故障语义见第 9–10 节；已收敛的接口与保留边界见第 12 节。

## 1. 组件与部署

```mermaid
flowchart TB
    Caller["Rust API / CLI"] --> Manager["RuntimeManager：数据库句柄与资源配额"]
    Manager --> SQLite["Compute：SQLite + remote VFS"]
    SQLite --> Scratch["本地 WAL / SHM / TEMP / 有界页缓存"]
    SQLite --> RPC["KeeperClient：路由、请求回执、TCP 连接复用"]
    RPC --> Meta["Meta Raft：Region 注册表与路由"]
    RPC --> Region["Region Raft：多个完整数据库 stream"]
    Region --> Log["每个副本：state.raft 持久日志"]
    Region --> State["内存状态机：head / receipt / Journal / 页目录"]
    State --> LocalSnapshot["state.checkpoint：完整本地恢复快照"]
    State --> Archiver["节点共享 Archiver"]
    State --> Compactor["独立 Compactor"]
    Archiver --> Queue["有界恢复交接队列：不阻塞归档"]
    Queue --> Recovery["独立恢复维护线程"]
    Recovery --> S3
    Archiver --> S3["S3：Segment / ArchiveCommit / Page Base / RecoveryRoot"]
    Compactor --> S3
    S3 --> Reader["固定 LSN 的页面读取器"]
    State --> Reader
    Reader --> RPC
```

- 一个 `KeeperHost` 复用一个 TCP 入口和 Tokio runtime，管理一个 Meta group 与多个 Region group；每个 group 有独立成员、leader、日志和状态机。
- 一个 Region 承载多个完整数据库，数据库不按 key range 拆分。当前每个 Host 最多 64 个 Region，已打开的 group 常驻。
- 嵌入式 `RuntimeManager::open` 启动本地 Keeper；`open_remote` 连接外部 Keeper seeds，不启动另一份 Keeper。单 voter 和多 voter 使用相同提交协议。
- `RuntimeManager` 按逻辑 stream 管理活跃 Runtime 和 LRU；有 live lease 的 Runtime 不被淘汰。默认活跃上限为 64，新增 Region 不增加节点预算。
- 单个数据库按单 writer 使用。WriterSession 持久化 owner/epoch、自动续租，接管提升 epoch 并从权威 head 开始。失效 Compute 即使命中 SQLite pager 也拒绝最新读；旧 epoch 的提交和会话控制操作被拒绝。自动放置/迁移控制面和独立远程 reader 调度仍未提供。

主要实现：[Manager](../src/app/manager.rs)、[KeeperHost](../src/keeper/node/mod.rs)、[多节点管理](../src/keeper/node/cluster/mod.rs)。

## 2. 哪些数据承担持久性

| 位置 | 数据 | 作用与丢失后行为 |
| --- | --- | --- |
| Compute 本地 | anchor、当前会话 WAL/SHM、分页 MAIN 目录、共享页缓存、TEMP | 可重建暂存；启动取得权威 head，开启新的本地 WAL session，页面按 ReadView 懒加载 |
| 每个 Keeper 副本磁盘 | `state.raft`、`state.checkpoint` | Raft 日志与完整状态快照；未归档 ACK 的持久性依赖这些副本 |
| Keeper 内存 | redb InMemoryBackend、共享 payload arena、索引/目录/回执、缓存 | 正常 apply 的原子多表状态；通过快照与已确认 Raft 日志恢复 |
| 对象存储 | 不可变 Segment、ArchiveCommit、Page Base、恢复 checkpoint/root；CAS 指针 | 已归档历史与跨集群恢复；不包含尚未归档的事务尾部 |

Keeper 不为每次提交再写一份磁盘 KV 或内容文件。Journal 与 WAL record 的内存索引可以引用同一份 payload 的切片。`Durability::Immediate` 出现在 redb 事务中，但其 backend 是内存，不应被解释为第二次磁盘 fsync。

`DurableLog` 顺序写入 entry/vote/truncate/purge，追加 batch 完成 `sync_all()` 后才通知 Raft 日志已落盘。内存 offset 索引可从文件重建。正常确认顺序是**多数派日志持久化 → Raft commit → 有序状态机 apply → 返回回执**。

本地完整快照通过 staging、同步文件、原子 rename、同步父目录发布；包含未归档 Journal、权威 head、回执和不可变归档目录，不保存进程内引用。未归档 WAL 只有 Journal 一份，页面记录索引由它派生，快照安装时重建。归档确认后，Journal 及其页面索引在同一个有界 GC 事务中回收；已归档页通过归档目录和有界对象缓存读取，不等待 Compute WAL 会话轮转。快照传输按块发送，但构建/安装尚未做到流式处理整个大型 Region。

实现：[日志](../src/keeper/log/durable.rs)、[内存存储](../src/keeper/files.rs)、[状态机应用](../src/keeper/state/apply.rs)、[本地快照](../src/keeper/state/snapshots.rs)。

## 3. 身份、顺序号和水位

`WalIdentityV1` 包含 tenant、db、timeline、Region ID、incarnation、placement epoch。`StreamKeyV1` 用于数据库索引；placement 与 writer epoch 等在相应协议边界校验。Meta 的 ClusterMap 提供 Region 成员及 leader 路由，客户端处理 NotLeader 和路由刷新。

| 位置 | 含义 |
| --- | --- |
| `commit_lsn` | 单 stream 已提交的 WAL 事务位置 |
| `archived_lsn` | 单 stream 已纳入确认归档的事务位置 |
| `base_lsn` | 已安装 Page Base 的覆盖位置 |
| `generation_start_lsn` | 当前 SQLite WAL 会话起点；用于会话边界和 MAIN 基线定位；当前启动流程不拉取旧会话 WAL 尾部 |
| `region_seq` / `archived_seq` | Region Journal 事件位置，跨 stream 排序，包含数据和控制事件 |
| Raft log index | Raft 命令顺序；还包含成员和归档等管理命令，不等于事务 LSN |

单 stream 满足 `base_lsn <= archived_lsn <= commit_lsn`。Page Base 可以推进到当前 WAL 会话起点之后；旧读视图仍须选择不晚于目标 LSN 的基线，不能直接切到最新 base。Journal、SQLite WAL 会话、Raft 日志、RecoveryRoot 各有自己的进度，不能共用一个“轮转”概念。

实现：[协议与状态约束](../src/model/protocol.rs)、[Journal 事件](../src/formats/journal.rs)。

## 4. SQLite 与前台提交

连接固定为 4096 字节页、WAL、`synchronous=FULL`、`wal_autocheckpoint=0`、`mmap_size=0`、`temp_store=FILE`。禁用关闭连接时的 SQLite checkpoint，保留 WAL；authorizer 拒绝修改存储关键 PRAGMA 和主动 `wal_checkpoint`，不支持 ATTACH。

```mermaid
sequenceDiagram
    participant SQL as SQLite
    participant VFS as VFS / Runtime
    participant K as Keeper leader
    participant R as Region Raft
    participant SM as 内存状态机
    SQL->>VFS: WAL xWrite 与 xSync
    VFS->>VFS: 识别完整 commit，校验 WAL，构造请求
    VFS->>K: AppendCommit
    K->>K: 检查信封、结构与路由
    opt 未归档容量不足
        K->>K: 保留原请求，等待后台归档释放容量
    end
    K->>R: 提交 Raft application command
    R->>R: 多数派日志持久化与 commit
    R->>SM: 有序 apply
    SM->>SM: 校验 WAL checksum、内容身份与状态约束
    SM->>SM: 原子更新 head、receipt、Journal
    SM-->>K: CommitReceipt
    K-->>VFS: 已确认的位置与请求身份
    VFS-->>SQL: xSync 成功
```

VFS 捕获 WAL header、salt、frame checksum 链、提交帧及完整事务边界，处理 FULL 模式下末尾提交帧重复/对齐。WAL 的 `xSync` 保留为远端提交屏障，**不再调用父 VFS 刷 Compute 本地 WAL**；TEMP 的同步仍委托父 VFS。`wal_syncs` 是提交回调次数，不是 Compute fsync 次数。

RPC 路由只读取 WAL 前缀 identity；编码及路由重试借用请求，避免整笔深拷贝。已编码的 WAL command 和 Raft peer payload 使用 Serde 整块字节接口；Raft 应用数据使用共享不可变的 `bytes::Bytes`，entry 克隆共享 payload，日志与 peer 编码也走整块字节路径。各层仍有外层编码及缓冲复制，不是端到端零复制。

Compute 的 `PreparedWalTxn` 从捕获缓冲借用页内容，检查结构并生成请求身份与编码；协议准备层不再重复扫描页面；更早的 VFS 捕获层仍会读回本地 WAL 新增尾部，校验 checksum、识别提交边界并处理 FULL 模式的重复帧/部分填充。该捕获成本不在 `compute_prepare` 打点内。Keeper 入口检查结构、路由、时效，完整的 WAL checksum 和请求内容指纹验证集中到每个副本的 Raft apply。公开可变记录的 `encode()` 仍完整验证；轻量 inspect 结果不能作为已验证数据使用。

`ValidatedWalTxn` 的页面直接引用原始编码，不为每页分配、复制缓冲；apply/Journal 复用已算出的提交指纹和偏移。请求内容指纹使用 XXH3-128；提交指纹由请求指纹、精确元数据和帧头生成，不再扫描全部页面。仅取 LSN 的路径不计算内容摘要。Journal 事件共享不可变缓冲给 arena，内存统计仍计入实际预留容量。

校验针对意外损坏与一致性错误，不以对抗性篡改为目标：

| 用途 | 算法与边界 |
| --- | --- |
| 原始 WAL 页与帧 | SQLite 原生累积 checksum，在 apply/恢复解码边界验证 |
| Raft 磁盘记录 | 独立 XXH3-128 校验，覆盖记录长度和 payload；重启恢复时检查 |
| 独立 Range GET 页、Base chunk、磁盘缓存页、快照 payload | 独立 XXH3-128 校验；独立读取没有原始 WAL 链上下文 |
| 请求幂等、提交链、归档/恢复对象、内容寻址 | XXH3-128 非密码学指纹，仍保留身份、epoch、LSN、顺序和冲突检查 |

持久格式中的内容指纹使用 32 字节：16 字节 XXH3-128 与 16 字节算法标识。独立块校验使用不同的输入域，保存 16 字节 XXH3-128。这些校验用于发现意外损坏。对象 PUT 冲突已经取得双方字节时直接比较。

旧 catalog 格式已移除。Journal/Segment 为 v6，Keeper 状态快照为 v21，Raft append log 为 v3；恢复对象和 RPC 也更换了版本标识。新部署使用新的本地目录和 S3 namespace。

Raft 状态机原子检查 identity、epoch、连续 LSN、请求冲突和容量，再发布 head、幂等回执及 `CommitWal` 事件。正常 apply 不访问 S3。已确认回执丢失时，客户端保留原请求身份查询结果；提交后超时不能当作“肯定没写入”来换 key 重做。

### 背压

未归档 Journal 的 Raft 安全上限仍为 128 MiB；前台准入预算通过 `GRANATUM_JOURNAL_BACKLOG_BYTES` 在此范围内配置，默认 128 MiB。该预算按 Region 计，不是每个 Segment 的大小。Keeper 提交 Raft 前预检容量，不足时以原 request ID/LSN 等待后台归档，等待期间不持有 apply/archive 锁；apply 仍进行精确容量检查，处理预检后的竞争。默认最长等待 20 秒、轮询间隔 25 ms。超时或未知结果按实际提交状态返回，不能盲目重放。

这会阻塞等待该事务的客户端，但不会在客户端线程中主动执行 S3 归档。128 MiB 只约束未归档 Journal，不是 Keeper RSS 或所有历史数据的上限。

实现：[SQLite 配置](../src/sqlite/connection.rs)、[VFS 提交边界](../src/sqlite/vfs.rs)、[Compute 提交](../src/runtime/engine/wal.rs)、[RPC](../src/keeper/rpc.rs)、[容量准入](../src/keeper/node/service.rs)。

## 5. 读取与缓存

SQLite 自己处理连接的 pager、WAL/SHM 和事务读视图；需要 MAIN 页面时进入 VFS。MAIN 是稳定的虚拟文件，由原生 checkpoint 逐页发布已确认 WAL 帧的版本引用。部分 checkpoint 后 MAIN 可包含不同 LSN 的页；事务一致性仍由 SQLite WAL end mark 和读锁保证。

```mermaid
flowchart TD
    A["SQLite 需要 MAIN 页面"] --> B{"Compute 逻辑页缓存命中？"}
    B -->|是| Z["返回精确版本的页面"]
    B -->|否| C["Keeper 捕获固定 LSN 读取计划"]
    C --> D["解析 Region live tail"]
    D --> E["对未解析页逆序查归档 extent"]
    E --> F["页摘要过滤，再读精确索引与 Segment Range"]
    F --> G["仍未覆盖的页读取选定 Page Base"]
    G --> H["校验版本、页面与 truncate fence"]
    H --> Z
```

Keeper 在状态锁/读事务中确定本地结果和精确的远端对象引用，释放状态锁后做 S3 I/O。先选不晚于目标 LSN 的已安装基线，再由之后的 live/归档覆盖；截断后重新扩展不能复活旧页。归档推进可以改变读计划，但不改变同一 LSN 的结果。

- Compute 页缓存按 history 身份隔离，键为页号与最后修改 LSN；未修改页可跨 checkpoint 与 Page Base compaction 复用。RAM 命中复制已验证字节；显式启用 xFetch 时可借用并 pin 不可变 RAM 页。L2 使用跨进程 sealed extent、pread 和 XXH3 校验，CLOCK 淘汰并优先回收无当前候选引用的文件。后台有界写入及小文件合并避免逐页同步落盘。
- 连续提交先使修改页失效，再推进未修改页的可见性证明；截断或提交缺口不能继承。drain/关闭持久化固定切点证明，重开后须与权威 ReadView 核对。共享池与跨进程 owner credit 分别约束 RAM、元数据、在途和物理 pin；缓存不是最新 head 的权威来源。
- Compute 使用的 `ReadPages` 在固定 LSN 取页时不逐批执行 quorum barrier，但必须有有效的持久 ReadView token，且接收端已应用 head 覆盖切点。最新 RegionView 执行线性化检查；Compute 最新读同时受 WriterSession 的有效期约束。单页同样使用此入口；旧 `ReadPage` 与 `FetchRegionRecords` RPC 已删除。
- MAIN 使用四层分页 radix 目录，脏节点写回后淘汰，RAM/磁盘分别限额；驻留节点和工作缓冲还计入节点元数据预算。配置与进程共享方式见[运行文档](operations.md)，详细生命周期见[实现说明](compute-read-path-implementation.md)。
- extent 目录分批逆序遍历，每批最多 128 项；页号范围/Bloom/truncate 摘要跳过无关段。历史较长不会仅因超过一个固定段数而拒读。
- 节点共享 Segment 索引由 Moka 管理，目标为 8 MiB/128 项；前台物理 Range 缓存另为 8 MiB/128 项，并计入在途预留。
- 前台随机 miss 读取精确 Range；连续读取可扩大为至少 256 KiB 窗口，单次 Range 至多 1 MiB，至多 4 个在途请求。邻近页读取合并；并发相同/被覆盖的 miss 合并。
- 预取使用节点级惰性线程，有界队列和在途数；预算不足时跳过推测，需求读取保留名额。失败和短响应不缓存。
- Page Base 解码索引由 Moka 管理，目标为 8 MiB/64 项；chunk 至多 16 页/64 KiB，按批次合并读取同一 chunk。对象磁盘缓存默认开启、预算 1 GiB，Page Base 对象可整文件驻留。

这些是各缓存预算，不是节点总内存上限；SQLite pager、持有中的响应、索引、快照和 SDK 缓冲还占内存。常规测试显式设置每个 Keeper 的对象磁盘缓存为 1 GiB；冷缓存指缓存开启但初始为空。容量、关闭与损坏测试另行标注，完整约定见 [AGENT.MD](../AGENT.MD)。

实现：[页读取计划](../src/keeper/state/reads.rs)、[读取执行](../src/storage/reader.rs)、[Range 缓存](../src/storage/range_cache.rs)、[Page Base 读取](../src/storage/base_reader.rs)。

## 6. 本地 SQLite WAL 轮转

当前实现保留原生 SQLite WAL，通过 PASSIVE checkpoint 回写稳定虚拟 MAIN，在 SQLite 允许时执行 TRUNCATE reset；连接保持打开。没有修改 vendored SQLite。

```mermaid
flowchart TD
    A["连接所有者调用 maintain_wal"] --> B{"达到阈值且有未回写的提交帧？"}
    B -->|否| N["继续使用当前连接"]
    B -->|是| C["SQLite PASSIVE checkpoint"]
    C --> D["校验 WAL 帧身份，逐页发布 MAIN 引用"]
    D --> E{"全部回写且 SQLite 允许 reset？"}
    E -->|否| N
    E -->|是| F["Keeper 确认会话边界后复用 WAL 帧号"]
    F --> N
```

默认强制阈值 64 MiB，空闲阈值 16 MiB 且空闲至少 1 秒。阈值按已提交 WAL 检查，不在事务中途截断；单命令 64 MiB、会话与本地 WAL 容量仍独立限制写入。

`RuntimeLease::maintain_wal` 由调用方在事务边界调用；当前没有 HTTP 调度器或每库常驻 checkpoint 定时器。原生读锁允许长读事务阻止部分页回写或 reset；BUSY 时保留 WAL，不关闭其他连接、不强行截断。长读持续阻塞 reset 时仍可能达到 WAL 容量上限。

WAL 帧目录只记录 Keeper 已确认事务中每页的最终帧。VFS 通过公开的 `SQLITE_FCNTL_CKPT_START/DONE` 标记 checkpoint，逐次核对 WAL xRead 与 MAIN xWrite 的帧号、salt、页号和内容校验值；成功的 MAIN 写入立即可见，后续写入失败不会撤销它。WAL reset 前同步 Keeper 的会话边界，崩溃后仍从 Keeper 与 S3 重建 Compute 状态。

实现：[连接所有者维护](../src/app/manager.rs)、[稳定虚拟 MAIN](../src/runtime/engine/virtual_main.rs)、[会话边界](../src/runtime/engine/wal.rs)、[恢复重建](../src/runtime/engine/recovery.rs)。验证与剩余工作见[实现报告](compute-read-path-implementation.md)。

## 7. 异步归档与恢复投影

Journal 事件包括建库、WAL 提交、WAL 会话轮转、基线安装、writer owner 变化、ReadView 保留/释放、GC floor、无 WAL 请求完成和回执过期切点。多个 stream 的事件聚合进 Region Segment，不逐事务创建对象。

```mermaid
sequenceDiagram
    participant W as Archiver
    participant R as Region Raft
    participant O as S3
    participant Q as 有界交接队列
    participant P as 独立恢复线程
    W->>R: 读取有界 Journal batch / pending 决定
    W->>O: PUT 不可变 Segment
    W->>R: DecideArchive，记录精确 commit bytes
    W->>O: 条件发布不可变 ArchiveCommit
    W->>R: ConfirmArchiveCommit
    R->>R: 登记 extent、推进 archived、释放积压额度
    W->>Q: 尝试移交已确认批次，队列满则跳过缓存
    Note over W: 可以继续下一批归档
    P->>Q: 获取后续批次
    P->>O: 缓存缺失时读取已确认归档
    P->>P: 有界更新恢复投影
    opt 到达恢复 checkpoint 发布条件
        P->>O: 上传恢复 checkpoint
        P->>R: 短暂持归档锁重查切点并 PrepareRecoveryRoot
        P->>O: 释放归档锁，发布 root + ETag CAS 指针
        P->>R: ConfirmRecoveryRoot
    end
```

默认积压达到 64 MiB 或等待 10 秒即触发归档；实际批次目标另由 `GRANATUM_ARCHIVE_BATCH_BYTES` 配置，默认 64 MiB，单个事件不拆分。每个节点由一个调度线程轮转选择就绪 Region，最多同时构建和发布两批 Segment，每个 Region 最多有一批在途。只有相应 Region leader 可以发布。手动与后台归档共用协议和发布锁。崩溃后优先接续已决定的 pending 内容，不另造不同决定覆盖它。

`ConfirmArchiveCommit` 已释放这批 Journal 的额度；**归档线程不再执行恢复下载、回放或快照上传**。确认后把现有事件缓冲移交到每 Region 有界队列，无需整批复制。队列默认 64 MiB，可设为 0；满时丢弃交接缓存，由恢复线程稍后从不可变归档读取，不能反向阻塞归档。队列预算不包含恢复线程正在处理的一批或状态投影，不能当作整个进程 RSS 上限。

节点另有一个恢复维护线程，默认每 Region 250 ms 检查一次；关闭自动归档时不启动它，显式 `recovery-checkpoint` 仍可执行。恢复与归档可以并行，但共享 CPU、内存带宽、S3 和 Raft，因此不能承诺对前台延迟完全无影响。

恢复投影仅包含已确认归档的 head、基线/extent 目录、回执和过期切点。投影缓存在内存，重启后从 checkpoint 加载，再追赶归档 suffix；每轮默认最多处理 2 个 batch，不发布未追平的 root，后续恢复轮次继续推进。强制恢复 checkpoint 使用本次捕获的完整切点。批次数有界不代表每轮耗时很小。

已验证 Journal 事件和 WAL 的记录、字节摘要在恢复应用及页索引生成中复用；避免重复深拷贝/编码不等于跳过归档链或 WAL 检查。默认按已归档提交时间每 60 秒推进恢复 checkpoint，间隔可配置；空闲时不会为相同切点不断发布新 root。

恢复发布有自己的串行锁。checkpoint 编码和上传均不持归档锁；仅重查精确归档切点及 Raft Prepare 时短暂与归档确认互斥。若上传期间归档已推进，本轮保留内存进度、稍后重新生成，不能放宽 Raft 切点校验或发布过时结果；显式强制操作返回可重试错误。Prepare 后的 S3 root/指针发布也不持归档锁。上传后未采用的对象由现有历史保留策略保留。

实现：[归档](../src/keeper/node/archive.rs)、[后台调度](../src/keeper/node/workers.rs)、[恢复投影](../src/keeper/node/recovery.rs)、[恢复格式](../src/formats/recovery.rs)。

## 8. Page Base 与 compaction

Compaction 只合并已经归档的前缀，不要求前台事务等它完成，也不为合并强制归档当前事务。节点有独立 compactor 线程，默认每 Region 每 60 秒处理一个候选库；与归档使用不同锁。

```mermaid
flowchart LR
    A["Raft Plan：固定 archived LSN、旧 base、输入引用"] --> B["本地 worker 按页读取与合并"]
    B --> C["上传 Bundle / Index / Manifest 并验证"]
    C --> D["Raft InstallBase：校验 plan 与 base CAS"]
    D --> E["原子安装新基线，追加 BaseInstalled 事件"]
```

Page Base 按 stream/timeline 隔离，使用规范二进制 Manifest、Page Index、Bundle。未变化且未被截断影响的 chunk 可复用旧引用；按有界任务生成，不物化整个数据库。当前 chunk 至多 64 KiB，codec 为不压缩。

Raft apply 不读写 S3，只校验已登记 plan 和安装数据；上传后未安装的对象不能进入正常读路径，同一 writer epoch 重启可复用持久 plan。writer 接管原子清除旧 owner 的 plan，新 owner 重新规划，旧安装请求仍被 epoch 拒绝。

远端历史 GC 通过 Raft 推进单调 floor，受 ReadView token、已安装 Base 和 PITR 锚点约束。floor 归档且可恢复的 RecoveryRoot 发布后，才允许物理删除；S3 条件更新保存删除计划和批次游标，每批最多 16 个精确引用对象，响应丢失可幂等重试。恢复构建预约、已发布分支和复用 bundle 均参与存活引用判断，不用 LIST 推断可删对象。独立历史 token/分支必须显式释放，超出控制记录/引用图限额时停止 GC。安装新 Base 本身不授权删除旧对象；维护 plan/deferred 文件也不计为用户历史回收量。

实现：[计划/安装状态机](../src/keeper/state/compaction.rs)、[worker](../src/keeper/node/compaction.rs)、[合并执行器](../src/storage/compaction.rs)、[对象格式](../src/formats/page_base.rs)。

## 9. 重启与灾备

### 保留 Keeper 磁盘的重启

恢复本地完整 checkpoint，扫描 Raft 日志重建索引；由 Raft 重新确认提交边界并有序 apply。没有单独持久化的 committed 指针，磁盘存在的尾部不自动等于已提交。外部数据读取和恢复根发布经过线性化屏障；孤立 follower 不能返回旧状态冒充最新结果。

Compute 取得权威 head 与保留凭证后，以该切点开启新本地 WAL session，丢弃旧 WAL/SHM；不下载和重放活跃 WAL。MAIN 由固定 ReadView 懒加载，随后原生 checkpoint 发布新的页引用。已确认数据仍由 Keeper/S3 提供，未知提交沿原 request receipt 解析，不能因新 session 而重新执行事务。

### 整个 Region 的持久副本丢失

```mermaid
flowchart LR
    A["源 namespace 的 RECOVERY_ROOT"] --> B["恢复 checkpoint"]
    B --> C["按 revision 追赶已发布 ArchiveCommit"]
    C --> D["选定完整事务切点与一致的 head / pages / receipts"]
    D --> E["发布到新的目标 cluster namespace"]
    E --> F["导入隔离 Keeper，启动新 WAL 会话继续写入"]
```

恢复不依赖原 Compute、Keeper 本地文件或正常路径 S3 LIST。首次 root 尚未发布时，显式离线恢复可以从现存 g0 归档链开始；依赖对象缺失/读取失败不能回退为空库。普通新建也拒绝覆盖已使用的远端命名空间。

时间点恢复按 Region 单调提交时间，选择不晚于目标时间的已归档完整事务；位于 Segment 内部时，为选中的前缀建立一致的目标 Segment。默认允许 30 天内的恢复请求，这不是已实现的物理 30 天淘汰策略。

单 voter 部署的磁盘永久丢失、或多 voter 部署的整个 Region 持久副本全部丢失时，未归档 ACK 尾部可能丢失；只丢 Compute 不应丢失 Keeper 已确认数据。恢复目标必须使用新集群命名空间。当前没有原地在线 cutover、源 writer 自动 fencing、自动 Region roster 发现或恢复后直接 bootstrap 多节点的完整流程。

实现：[恢复存储流程](../src/storage/recovery.rs)、[Runtime 恢复打开](../src/runtime/engine/mod.rs)、[Keeper 初始化与导入](../src/keeper/node/mod.rs)、[CLI](../src/app/cli.rs)。

### 四种容易混淆的动作

| 动作 | 当前用途 |
| --- | --- |
| SQLite checkpoint | 内部维护执行 PASSIVE/TRUNCATE，将 WAL 回写 MAIN；业务 SQL 禁止自行执行 `wal_checkpoint` |
| 存储 compaction | 已归档页面合并成 Page Base |
| Raft 本地 snapshot/checkpoint | 完整状态转移与本地日志回收依据 |
| S3 recovery checkpoint | 已归档恢复投影，缩短灾备追赶路径 |

手动 `checkpoint` 捕获一个 Region 切点并归档到该处，安装 Page Base 后归档安装事件，最后发布 RecoveryRoot。空库在 Raft 中登记，并以确定性的 SQLite 空页启动。

## 10. 请求幂等与故障结果

内部 WAL 请求 ID/摘要用于同一提交的重试与结果确认；SQL API 的 `RequestToken` 则覆盖整批 SQL 和类型化参数，两者用途不同。

`Database::execute_request` 持有每库请求锁，先查重，再由服务代码执行 `BEGIN IMMEDIATE`、语句和 COMMIT。禁止请求自己管理事务、SAVEPOINT、ATTACH，以及修改连接级或平台管理的 PRAGMA；允许清单内的只读 PRAGMA 和主库 `user_version` / `application_id` 事务性设置。详见 [PRAGMA 支持矩阵](sqlite-pragma-support.md)。提交前验证结果容量。WAL 请求原子携带 token；无 WAL 的完成结果通过 `RequestCompleted` 记录。重试返回原完成状态和位置，不重放原结果行。

重试窗口为 key 创建后 1 小时，允许 5 秒时钟偏差；每 Region 最多 65,536 条/16 MiB 回执。未过期回执不为腾空间而驱逐，过期 key 不重新执行。回执和过期切点纳入 Raft 快照与 S3 恢复。

| 故障 | 当前语义 |
| --- | --- |
| Keeper ACK 丢失、提交后超时 | 可能结果未知；沿用原身份查询/重试 |
| S3 暂时失败 | 未满积压时可继续写；满后等待，超时返回错误 |
| leader 失去多数派 | 不能确认新写入；需要线性化的读取也不能返回陈旧成功 |
| checkpoint/reset 时其他连接仍活跃 | SQLite 读锁决定可回写边界；reset BUSY 时保留 WAL 和连接 |
| 重启发现缺失/冲突的持久身份或格式 | 明确失败，不自动创建空状态替代 |

实现：[请求协议](../src/model/request.rs)、[SQL 请求执行](../src/sqlite/connection/requests.rs)、[客户端未知结果处理](../src/keeper/client.rs)。

## 11. 当前边界

- 单库逻辑大小上限 100 GiB；单 WAL record 上限 64 MiB；独立的会话、Journal、快照和缓存限制见[配置说明](operations.md)。这些限制不构成已完成最大规模压力验证的承诺。
- RPC 用于受信任内网，尚无 TLS/RPC 鉴权；对象存储凭证由运行环境提供。
- 没有 HTTP 服务、自动放置/扩缩容、跨 Compute reader/书签服务、在线迁移或 branch API。
- 没有 archive generation rollover 或分片 ArchiveIndex。历史 GC 已实现，但遗弃的显式 ReadView/分支不会自动超时回收；当前保留范围和控制记录上限见[实现说明](compute-read-path-implementation.md)。
- Compaction 是本机 worker，尚无远程 compactor 服务；大 Region 流式快照/恢复 checkpoint 尚未实现。
- 仅接受当前 schema/version，不支持旧持久格式自动迁移或混合版本滚动升级。对象长期格式使用显式 codec，RPC/Raft 内部结构使用 bincode；具体版本常量以代码为准。

代码依赖方向为 `app → sqlite → runtime → keeper → storage → formats → model`，`support` 为底层辅助。`make check-structure` 检查向上层依赖；SQL、恢复和多节点验证入口见[运行说明](operations.md)。

## 12. 本轮收敛结果与保留边界

正式页面读取统一为带持久 ReadView 的 `ReadPages`。旧 `ReadPage` / `FetchRegionRecords`、专属 DTO、日志分页、fetch 配置与计数已删除；内部日志索引继续服务读取与 GC。多 Region 与 PITR 保留。

| 范围 | 当前所有者 / 共享实现 | 已删除的重复层 |
| --- | --- | --- |
| 页面读取 | ReadPages + 固定 ReadView | 单页 RPC、客户端日志拉取协议 |
| Compute 页面加载 | 整批验证、版本解析与缓存填充 | 三条路径各自解析同一回复 |
| 对象范围缓存 | RangeCache 的前台 / compaction 策略 | 独立 PrefetchCache 生命周期 |
| Compaction | LocalExecutor + 持久 plan + 安装 CAS | 未实现的 Finalizer/Installer、Executor trait、单页包装 |
| 状态推进 | ShardStateV1 纯规则，live/recovery 各自持久化 | 单变体 RaftCommandV1、重复 head/GC/base/ReadView 校验 |
| 运维 / 测试入口 | Diagnostic 管理请求、独立 sqlite-shell example | feature 改变正常协议、空统计、未知 CLI 的隐式分支 |

入口与调用关系可从 [RPC](../src/keeper/rpc.rs)、[服务分派](../src/keeper/node/service.rs)、[Compute 取页](../src/runtime/engine/virtual_main.rs)、[compaction 协议](../src/model/compaction.rs)追踪。本轮设计与远程验收要求见[架构收敛方案](superpowers/specs/2026-11-11-architecture-consolidation-design.md)。

不会把两阶段归档/恢复发布、SQL 与 WAL 两类回执、SQLite FULL 帧处理或条件 PUT 错误适配按“重复代码”直接删除。这些机制跨越不同提交或故障边界，需要先证明等价替代。

诊断已使用独立的 `Diagnostic` 请求/JSON 响应。协议版本恒定，不受 `benchmarks` feature 影响；普通构建拒绝执行诊断，RaftStatus 不携带诊断字段。SQLTest 使用独立 `sqlite-shell` example，生产 CLI 对未知命令报错。空 fast-cache 统计和恒定 embedded-transport 标记已删除。

Compute 的已知引用读取、基线解析和异步预读共用整批页面解码与缓存填充。已知引用额外验证版本/校验值；全部页通过校验后才填充，短页或无效批次不会留下部分缓存。基线目录仍用当前 base 身份与截断边界校验，晚到响应不覆盖 checkpoint。

前台和 compaction 的物理范围读取共用 `RangeCache` 生命周期：相同对象身份/覆盖范围去重、在途预算、LRU 淘汰、完成/取消唤醒。前台维持 8 MiB/128 项、4 在途、256 KiB 连续窗口；compaction 维持 16 个 2 MiB 对齐窗口。推测读取保留一个需求 I/O 名额，worker 按需启动，短响应失败不缓存。

Compaction 由具体 `LocalExecutor` 执行，仅保留带版本批量 PageSource 和受限 OutputStore 接口。未实现的 Finalizer/Installer 及单实现 Executor trait 已删除。持久 plan、GC 输入锚点和安装 CAS 保留；仅 `StaleCompactionPlan` 明确拒绝可触发重新规划，传输/提交结果未知不重做。

### 状态转移的共同规则与不同持久边界

`ShardStateV1` 按数据库 stream 保存状态。在线 apply 与恢复只共享纯校验和状态变更；在线路径负责 Raft 原子应用，恢复路径负责归档链校验与 projection，不把两者改成同一个可变状态所有者。

| Journal 事件 | 共用规则 | 在线路径保留的职责 | 恢复路径保留的职责 |
| --- | --- | --- | --- |
| StreamCreated | identity/EmptyBase、initialize_base | 注册 stream，初始化本地表 | 拒绝重复创建，初始化恢复目录 |
| CommitWal | apply_validated_commit、WAL 校验和截断 | 请求去重、持久多数派 ACK、页索引/回执 | 校验归档链，只推进已归档事务和回执 |
| WriterChanged | require_head、change_writer、WAL session reset | 校验 expected epoch，废弃旧 compaction plan | 校验事件 head，恢复相同 owner/epoch/pins |
| ReadViewChanged | change_read_view、retention pin/release | RPC fencing 错误类型、Raft 持久凭证 | 校验事件 head 与当前 writer，不能复活旧 owner |
| WalSessionRotated | require_head、rotate_wal_session | writer fencing，记录回收标记 | 恢复相同 session 起点，不提前释放归档数据 |
| BaseInstalled | install_base 的位置/epoch/水位约束 | 验证上传产物、持久 plan、expected_base CAS | 校验事件 head 与不可变 manifest，重建 base 目录 |
| GcAdvanced | advance_gc、materialized base 和保留视图边界 | 提交 GC 决定，异步删本地记录 | 重建相同 floor，裁剪恢复目录 |
| RequestCompleted | RequestReceipt codec / receipt_for | 业务请求冲突、容量与过期准入 | 验证回执 head/epoch，禁止重复回执 |
| ReceiptExpiryAdvanced | RequestToken 期限规则 | 单调 cutoff 决定、表记录删除 | 按相同 cutoff 删除恢复回执 |

`commit_lsn` 与 `archived_lsn` 仍分别表示已提交与已归档水位：在线 ACK 可以领先归档，恢复不能获得这段尾部。转移对照测试逐个归档切点核对完整 head、writer、回执、页版本及 truncate/regrow；崩溃门禁另外覆盖 base 安装和 GC/PITR 保留。
