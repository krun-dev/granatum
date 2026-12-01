# 从 SQL 提交到 Raft、归档和恢复

本文按 `codex/local-snapshot-log` 的实现整理，产品代码基线为 `fc65eb9`。适用于独立 Compute + Keeper，也适用于嵌入式单 voter。前台成功返回的持久边界是 Region Raft 多数派落盘且 leader 有序 apply。对象归档、Raft 快照和灾备恢复点各有自己的进度。

## 组件和数据归属

```mermaid
flowchart LR
    A["调用方<br/>Rust API / CLI / SQL HTTP"] --> B["Compute<br/>SQLite + VFS"]
    B -. "连接和路由发现" .-> M["Meta Raft<br/>Region 注册和路由"]
    B -->|"AppendCommit"| G["Region leader<br/>准入和 group commit"]
    G --> L["Region Raft<br/>每个副本持久化日志"]
    L --> S["每个副本的 apply<br/>内存 head / 回执 / Journal"]
    S -->|"已确认回执"| B
    S -->|"固定已应用切点"| C["本地 checkpoint<br/>manifest + Journal 分块"]
    C -->|"覆盖已应用日志"| L
    S -->|"未归档连续前缀"| W["Leader Archiver"]
    W --> O["TOS / S3<br/>Segment + ArchiveCommit"]
    W -->|"顺序确认"| G
    O --> P["恢复投影与 Page Base"]
    P -->|"发布恢复点 / 安装 Base"| G
```

| 位置 | 保存的数据 | 用途 |
| --- | --- | --- |
| Compute 本地 | SQLite WAL/SHM、MAIN 页引用目录、缓存、TEMP | SQL 执行和会话可见性。已提交数据可以从 Keeper 和对象存储重建 |
| Keeper 每个 Raft group 的磁盘 | `state.raft`、`state.raft.d/`、`state.checkpoint`、`state.checkpoint.d/` | 持久日志和本地恢复基线。未归档 ACK 尾部依赖这些持久副本 |
| Keeper 内存 | redb 内存事务表、payload arena、页索引、读取缓存 | 保存已 apply 的当前状态，提供固定切点和读写并发。Journal 与 WAL 记录索引共享 payload 切片 |
| TOS/S3 | 不可变 Segment、ArchiveCommit、Page Base、恢复 checkpoint / root | 保存可验证的已归档历史，支持取页、灾备和时间点恢复 |

一个 Keeper Host 可承载多个 Region，每个 Region 有自己的成员、leader、日志、状态机、准入预算和归档游标。一个 Region 可包含多个完整数据库 stream。独立 Compute 读取 Meta 的路由，日常提交直接走目标 Region。单库由一个有效 WriterSession 持有写权限，owner 变化通过 Region Raft 推进 writer epoch，普通续租在当前 leader 的线性化屏障后刷新 grant。跨 leader 的重试沿用原请求身份。 [Keeper Host](../src/keeper/node/mod.rs) · [路由与客户端](../src/keeper/client.rs) · [WriterSession](../src/keeper/node/session.rs)

## 1. 前台提交

```mermaid
sequenceDiagram
    participant Q as SQLite
    participant C as Compute VFS
    participant G as Region gateway
    participant R as Leader Raft 与本地日志
    participant F as Follower 副本
    participant S as Leader 状态机
    Q->>C: 修改页，WAL xWrite
    Q->>C: FULL 模式提交 xSync
    C->>C: 识别完整事务，校验 WAL，编码独立页面
    C->>G: AppendCommit，携带 epoch / LSN / 请求身份
    G->>G: 合批，预检未归档容量
    opt Region 积压超预算
        G->>G: 用原请求等待已确认归档释放容量
    end
    G->>R: 一条 CommitBatch 命令
    par Leader 本地持久化
        R->>R: 追加日志并 sync_all
    and 多 voter 复制
        R->>F: AppendEntries
        F->>F: 追加日志并持久化
        F-->>R: 本地日志已持久化
    end
    R->>R: 多数派持久化后 commit
    R->>S: 按 Raft log index apply
    S->>S: 验证页和提交位置，原子更新 head / Journal / 回执
    S-->>G: 每笔提交的结果
    G-->>C: CommitReceipt
    C->>C: 校验回执并发布本地已确认帧
    C-->>Q: SQLITE_OK
```

UPDATE 等语句需要的旧页由 SQLite pager 和当前会话 WAL 提供。MAIN 缺页时，Compute 按固定 ReadView 读缓存或向 Keeper 批量取页。Keeper 从未归档记录、已归档 Segment 和已安装 Page Base 解析同一切点的页。 [读取与缓存](sqlite-remote-storage-production-design.md#5-读取与缓存)

1. SQLite 使用 4 KiB 页、WAL 和 `synchronous=FULL`。本地 WAL 的 `xWrite` 保留 SQLite 的普通文件行为。持有 WAL 写锁的提交 `xSync` 捕获新增尾部，检查 salt、帧校验链和提交边界，并处理 FULL 的对齐填充。该回调以 Keeper 的持久确认为同步屏障，本地 WAL 作为可重建暂存。 [VFS](../src/sqlite/vfs.rs)
2. Compute 用当前 writer epoch、WAL generation、`previous_lsn` 和下一条 `commit_lsn` 构造请求。每个改动页编码成可独立解码的完整页块。LZ4 更小时保留压缩字节，否则保留原始页，附带编码和还原页的校验。Raft 和 Journal 携带这一编码，Page Base 复用同一页 codec。更新几字节也可能产生一个或多个完整页镜像。 [Compute WAL 提交](../src/runtime/engine/wal.rs) · [WAL 协议](../src/model/protocol.rs) · [页 codec](../src/model/page_codec.rs)
3. Region gateway 按入队顺序取请求，每批最多 16 笔。空闲时立即发送第一批。在第一批执行期间，如果队首已经凑满 16 笔，且其中所有数据库流都与在途批次独立，可以同时提交第二批。同一个流跨批等待前批返回。每批共享一条 Raft 命令，每笔按请求 ID 获得自己的提交结果。
   提交前检查 `unarchived_bytes + 所需字节`，apply 时再次检查。容量不足时默认每 25 ms 检查一次，最多等 20 秒，等待期间释放 apply、log 和 archive 锁。收到重试时，leader 从一致的提交状态中逐笔辨认已提交的请求。若一批中只有部分请求遭到归档背压，网关保留已知结果，只重试明确被拒的请求。两个批次都在等待时，新的写会积在该 Region 的队列。[Gateway](../src/keeper/node/gateway.rs) · [准入与回执](../src/keeper/node/service.rs)
4. 副本向 active segment 追加有校验的记录，`sync_all()` 成功后报告日志已落盘。默认通过 blocking worker 执行 sync，Raft 可以重叠部分复制工作。多数派满足持久化后推进 commit，本地 apply 仍要等本地日志持久化。 [Raft log store](../src/keeper/log.rs) · [追加格式](../src/keeper/log/durable.rs)
5. apply 查验请求、epoch、连续 LSN、WAL 校验及回执冲突，在内存 redb 的事务内发布每库 head、Region Journal、WAL 记录索引及回执。Journal 事件与记录引用同一 arena 缓冲。已持久化的 Raft 日志支持重放，所以普通 apply 的 redb 提交只修改内存。Compute 收到匹配的回执后推进本地 LSN、帧索引和缓存可见性，使本次事务通过 SQLite 的提交屏障。 [状态机 apply](../src/keeper/state/apply.rs) · [内存存储](../src/keeper/files.rs)

多 voter 失去多数派时，新事务无法得到成功回执。超时和断连接可能发生在 Raft 已提交之后。客户端用原 WAL request ID、LSN 和摘要查询 `GetCommitStatus`，获得匹配回执时返回原结果，权威 leader 确认缺失时才重发原命令。类型化 SQL API 的 `RequestToken` 另行标识整批 SQL 和参数，写入回执随事务 apply，无 WAL 的完成记录走 `RequestCompleted`。 [客户端重试](../src/keeper/client.rs) · [SQL 请求](../src/sqlite/connection/requests.rs)

## 2. 异步归档、容量释放与内存回收

```mermaid
sequenceDiagram
    participant A as Region leader Archiver
    participant R as Region Raft
    participant O as TOS / S3
    participant P as 恢复维护
    A->>R: 读取archived_seq 之后的连续待归档事件
    A->>A: 构建 Segment N 和 ArchiveCommit
    par 当前段发布
        A->>O: PUT 不可变 Segment N
        A->>R: DecideArchive 保存精确 commit 内容
        A->>O: PUT ArchiveCommit N 并读回核对
        A->>R: ConfirmArchiveCommit N
        R->>R: 登记 extent，推进 archived，释放容量
    and 后继段预备
        A->>A: 以前一段预计游标构建 Segment N+1
        A->>O: 后继输入足够时提前 PUT Segment N+1
    end
    A-->>P: 尝试移交已确认事件
    Note over A,R: N 确认后才能 Decide 并确认 N+1
    P->>O: 推进已确认历史的恢复投影与 RecoveryRoot
```

- **触发和流水线。** 节点调度器在 Region leader 上运行。默认积压达到 32 MiB 或等待 10 秒触发，实际批次目标仍为 64 MiB。提前触发为上传和发布预留时间，减少耗尽 Journal 准入预算后的等待；实际 Segment 大小取决于当时可用的完整事件，可能增加上传请求频率。节点同时处理最多两个活跃 Region。单 Region 可预备一个后继 Segment，其构建和上传可以重叠当前段的上传与发布。后继数据不足半批且已读尽时等待条件或结束本轮。手动单批归档沿用同样的发布协议。 [调度](../src/keeper/node/workers.rs) · [归档实现](../src/keeper/node/archive.rs)
- **发布协议。** `DecideArchive` 把精确的 ArchiveCommit 和待确认投影写入 Region 状态。确认匹配摘要后，`ConfirmArchiveCommit` 原子推进全 Region 的 `archived_seq`、各库 `archived_lsn`、extent 目录和待回收位置，同时扣减未归档字节。等待写入由下一次准入检查观察到新容量。换主时优先继续 pending 决定，沿用原 Segment 与 commit 内容。 [归档 apply](../src/keeper/state/archive.rs)
- **本地内存 GC。** 确认时先发布可清理水位。现有 GC worker 将已归档 Journal 行与对应记录索引分批移除，一轮最多八个有界逻辑批次，再完整标记并回收无引用 payload。活动 MVCC reader 保留旧值，回收大 buffer 的释放在 arena 写锁外执行。**逻辑容量释放早于实际内存释放**，128 MiB 未归档预算不能作为 RSS 预算。 [GC worker](../src/keeper/state/gc.rs) · [arena](../src/keeper/files.rs)
- **远端恢复与 Base。** 已确认事件尝试进入有界交接缓存。缓存满时恢复线程可从已发布归档补读。恢复 checkpoint 加载并追赶归档链，再按已确认切点发布 root 及 CAS 指针。独立 compactor 按已归档 LSN 计划 Base，上传 Page Base 对象后通过 Raft 安装。安装 Base 与删除旧对象分别受读视图、恢复锚点和历史保留约束。 [恢复维护](../src/keeper/node/recovery.rs) · [Compaction](../src/keeper/node/compaction.rs) · [历史回收](../src/keeper/node/history_gc.rs)

归档预算按 Region 默认 128 MiB，包含跨 stream 的完整 WAL 事务和控制事件。对象上传成功至 Confirm apply 之间仍占用预算。持续写下的排队时间因此取决于整个构建、上传、发布和确认链。 [配置](operations.md#wal归档与背压配置)

## 3. 本地快照与 Raft 回收

```mermaid
flowchart TD
    A["默认每 1024 条 Raft 日志触发快照"] --> B["捕获 last_applied、成员与 redb MVCC 读视图"]
    B --> C["分块编码未归档 Journal，复用内容相同的块"]
    C --> D["同步新 part 及目录"]
    D --> E["原子发布 checkpoint manifest 并同步父目录"]
    E --> F["回收未引用 part"]
    E --> G["生成完整的 Raft 传输快照"]
    G --> H["OpenRaft 按已发布快照确定 purge 水位"]
    H --> I["持久化 purge 记录"]
    I --> J["发布保留段列表并同步父目录"]
    J --> K["删除已无存活日志的旧段前缀"]
```

- `state.checkpoint` 保存带校验的元数据及 Journal part 列表。元数据包括已应用位置、成员、head、回执、归档目录等恢复状态。Journal 以固定序号组分块，每组 256 个序号，约 4 MiB 为进一步切分目标。文件名和内容摘要对应，跨切点复用相同分块。每个 manifest 直接引用完整恢复集。构建时仍扫描一致状态并生成自包含的传输快照。 [快照构建](../src/keeper/state/snapshots.rs) · [本地分块布局](../src/keeper/state/checkpoint.rs) · [原子发布](../src/keeper/files/checkpoint.rs)
- `state.raft` 是带校验的 manifest，保存段 ID 列表及恢复用的 vote/purge 基线。`state.raft.d/` 最后一个段接收追加，达到 16 MiB 目标后在写下一条前封段。单条记录可让段超过目标。旧段和新段文件及目录同步后，才发布新的段列表。独立 `state.raft.lock` 持有稳定的独占锁。 [Raft 分段](../src/keeper/log/durable/segments.rs)
- purge 先同步水位记录，只移除不再承载任何存活记录的旧段前缀。段列表先发布，物理文件后删除。部分被覆盖的段保留到整个旧前缀满足回收条件。日志索引从保留段的 entry/vote/truncate/purge 记录重建；冲突后缀由 truncate 记录处理。 [日志追加与回收](../src/keeper/log/durable.rs)

Peer 安装快照时先验证完整传输数据及其成员、已应用位置，持久发布本地 checkpoint 后安装内存状态。旧版单文件日志和 checkpoint 的本地格式与本分支不同，部署测试用新目录。 [安装快照](../src/keeper/state/snapshots.rs)

## 4. 轮转和水位

| 水位或操作 | 所属层 | 推进条件 |
| --- | --- | --- |
| `commit_lsn` | 每库 | WAL 事务在 Region Raft 有序 apply |
| `archived_lsn` / `archived_seq` | 每库 / Region | 对象和 ArchiveCommit 已发布且 Confirm apply |
| `base_lsn` | 每库 | Raft 安装覆盖已归档前缀的 Page Base |
| Raft log index / 快照的 last_log_id | 每个 Raft group | 每条 Raft entry 的顺序及本地已快照切点，包含 SQL 批次和维护命令 |
| SQLite WAL frame / session | 每个 Compute 会话 | 原生 checkpoint 和 WAL reset，reset 前验证并提交 Keeper 会话边界 |
| RecoveryRoot | Region 对象存储 | 恢复投影覆盖已确认切点，checkpoint 和 root 已持久发布 |

同一库满足 `base_lsn <= archived_lsn <= commit_lsn`。Region Journal 的 `region_seq` 给所有 stream 的数据与控制事件排序。它与 Raft log index、每库 LSN 各自计数。

Compute WAL 默认在已提交跨度 64 MiB 或 16 MiB 且空闲至少一秒时，在事务边界尝试维护。SQLite 的原生 checkpoint 将已确认 WAL 帧对应的页版本写入虚拟 MAIN 目录；有活跃读者时遵守 SQLite 的回写与 reset 限制。reset 前 Keeper 记录新的会话边界，再复用本地帧号。SQL HTTP 和调用方可以从 `RuntimeLease::maintain_wal` 进入这条路径。它与 Keeper 的 1024 日志快照和 TOS 归档各自推进。 [Compute 维护](../src/app/manager.rs) · [虚拟 MAIN](../src/runtime/engine/virtual_main.rs) · [WAL reset](../src/runtime/engine/wal.rs)

## 5. 故障后从哪里继续

| 故障位置 | 恢复依据和顺序 |
| --- | --- |
| Compute 崩溃 | 获取权威 head 与读视图，以固定切点开启本地新 WAL 会话，按需取 MAIN 页。未确认结果沿用原请求身份 |
| Keeper 保留磁盘重启 | 校验本地 manifest 和它引用的文件，重建内存表及派生索引。磁盘可包含未确认的记录，扫描 Raft 段后由 Raft 确认已提交后缀再 apply |
| 快照、段轮转或回收中断 | 按已发布 manifest 选择文件集。未发布的块或段为孤儿，启动时清理。缺少已引用文件或封闭段损坏时打开失败。active 段仅按日志尾部恢复规则截断 |
| 上传已完成，归档确认前崩溃 | Raft 有 pending 决定时补发布或核对相同的 ArchiveCommit，再执行 Confirm。从确认的连续前缀推进本地读取和准入 |
| 整个 Region 的持久盘丢失 | 读取 RecoveryRoot 和恢复 checkpoint，按 revision 追赶对象存储上的完整归档链，导入新 namespace。成功 ACK 但尚未归档的末尾可能丢失 |

[Keeper 启动](../src/keeper/state/open.rs) · [Compute 恢复](../src/runtime/engine/recovery.rs) · [TOS 恢复](../src/storage/recovery.rs) · [崩溃恢复验证](../benchmarks/2026-11-15-snapshot-log/validation/final/results.json)

三台同机 SQLite 对照与逐笔时序见[实测报告](../benchmarks/2026-11-15-snapshot-log/RESULTS.md)。单库小事务减少了快照和日志回收的重复 I/O。32 库最慢一组的主要时间落在 gateway 排队和归档准入。报告给出了同机配对数据、P99 回退、P99.9 变化与距离 SQLite 一半吞吐的差距。
