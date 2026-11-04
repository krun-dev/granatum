# Granatum 多租户远程 SQLite 产品设计

Granatum 面向约 100,000 个长期保留的独立 SQLite 数据库。每个数据库同一时刻只有一个 writer，可以有多个 reader；客户端通过 HTTP 执行 SQL；一个服务节点承载多个活跃数据库。Compute 本地只保存有界、可重建的数据；Keeper 的未归档 Raft 数据参与持久性，不能当缓存删除。OSS/S3 保存长期恢复所需的日志与页面基线。

本文是产品、存储协议、对象格式、状态机、运行时和上线门禁的统一设计准则。实现与本文不一致时，以本文定义的状态不变量和持久化协议为目标。当前不承诺旧版本兼容：直接修改协议、持久格式、字段和接口，不维护旧格式解码、字段别名、自动迁移、双写或混合版本运行分支。开发测试使用当前版本重建数据；遇到非当前格式明确拒绝打开，不静默转换或自动清空已有持久数据。

当前实现状态核对日期为 2026-11-04，完整设计统一维护在本文件。第 3 节记录当前代码能力及限制，第 4–23 节保留目标架构、协议约束和验收要求；目标字段、命令和流程不代表全部已经实现。实现进度以第 3 节和第 23.1 节为准。branch、在线迁移、独立 reader 和远程 compactor 在各自协议与故障测试完成前不对外开放。

## 1. 产品边界

核心约束：

- 使用未修改的 upstream SQLite，固定 page size 为 4096，固定 WAL 模式和 `synchronous=FULL`；
- 每个数据库只有一个有效 writer，不做多 writer page-MVCC；
- 一个 HTTP 请求是一个完整事务，不支持跨 HTTP 请求保留事务；
- 本地不创建、下载、恢复或长期物化完整 `main.db`；
- SQLite WAL 提交先由 Region/Raft 确认，OSS/S3 归档异步进行；
- SQLite checkpoint 永久关闭；页面基线由存储层 compaction 生成；
- OSS/S3 是长期恢复权威，本地 page cache、WAL staging 和上传缓存均可丢弃；
- 单节点允许在主机永久丢失时丢失尚未归档的完整事务尾部，但绝不能产生半事务或损坏数据；
- 多节点对已经 ACK 的事务提供多数派持久性；整个 Region group 永久丢失时仍恢复到 S3 已归档位置；
- 单节点和多节点使用相同的命令、状态机、对象格式和恢复协议，差别只有 Raft voter 数量和故障域；
- 一个 Region/Raft group 承载多个完整数据库；一个数据库不按 key range 拆到多个 Region；
- 单库逻辑大小上限为 100 GiB，按 `page_size * logical_page_count` 计算；
- 正常提交、读取和恢复不依赖 S3 `LIST`；
- 不为每页、每事务或每数据库创建独立进程、Raft group、常驻连接、定时器或完整本地副本。

跨数据库聚合只用于 Region WAL/Event Segment。页面基线仍按数据库和 timeline 隔离；不做跨数据库 page bundle，也不在外部数据库维护逐对象引用计数。

### 1.1 存储信任边界与简化原则

信任 OSS/S3 正确保存成功写入的对象，并按其一致性契约原样返回；不考虑外部篡改、存储介质静默损坏或对象自行丢失。需要处理的是我们自己的编码、索引、发布、并发和 GC 错误，以及进程崩溃、网络失败、请求结果未知和旧节点迟到操作。

digest/checksum 用于内容标识、重复发布比较、协议一致性检查和排错，不构建对象签名、Merkle proof 或分块认证信任链，也不引入对象认证专用 KMS。检测自身错误以输入校验、状态机不变量、发布顺序、编码回读和 SQLite 差分/故障测试为主；给错误输出计算正确 checksum 不能证明输出内容正确。客户端 bookmark 的认证仍保留，用于防止客户端伪造位置。

优先复用现有 Region 状态、Journal 和 State Checkpoint。目标外的能力不预先增加独立索引、指针或服务；不为检测任意程序错误维护另一套权威状态。信任 OSS 不替代 writer fencing、条件写、不可变对象发布和 GC 屏障，这些机制用于约束我们自己的并发操作。

对象和 RPC 各自只接受当前 schema/version；格式版本只用于识别错误输入，不提供 major/minor 兼容规则、feature-bit 协商或旧版本适配。历史 timeline、archive/recovery generation、幂等重试及同版本节点的崩溃恢复属于数据生命周期，仍按本文协议保留。SQLite SQL 语义与 S3 后端接口支持范围也不属于旧版本兼容分支。

本地 WAL 业务记录和 ShardState envelope 当前使用 v3、24 字节头（magic、version、header length、total length），不携带自定义 CRC32；Raft command 直接承载 WAL record，不再增加一层嵌套 envelope。Raft 日志承担持久性，状态机使用 redb 内存 backend 和共享内存 payload；每条命令原子更新内存索引和小状态，传输和内容身份继续使用已有开源库 RustCrypto `sha2` 计算 SHA-256，SQLite WAL header/frame/salt/checksum/commit 边界验证也保留。同一次处理只解码一次并复用结果；身份、epoch、LSN、幂等及状态机约束仍在其职责边界检查。幂等摘要直接生成规范化字节，不复制整份 WAL 后递归编码和校验。旧 envelope 和嵌套 command 格式直接拒绝，不提供兼容读取；旧开发状态应重新创建。

Keeper 使用全内存状态机：redb 的 `InMemoryBackend` 保存多表事务、receipt、head、目录及清理水位；WAL/Journal payload 保存在共享内存 arena，record 引用 Journal 内的同一段内容。每个 Meta/Region 只有 `state.raft` 顺序日志和 `state.checkpoint` 完整恢复快照参与本地持久性，不再写第二份内容文件或磁盘 KV。Raft entry、vote、truncate 和 purge 写入日志；offset 索引在重启时扫描重建，每个 append batch 只同步日志文件一次。

成功提交必须经过多数派日志落盘和有序内存 apply。一个 Raft entry 对应一个内存事务，SQL 事务、head、receipt 和 Journal 序号原子可见；同批后续 entry 看到前面的全部表更新，恢复重放与正常执行使用同一语义。后台清理只修改可重建内存状态。

不持久化单独的 committed 指针。启动先恢复完整 checkpoint，之后由 Raft 重新确认提交边界并应用后续日志；数据读取和恢复根发布必须经过 `ensure_linearizable()`。单节点启动同样等待这个屏障；多节点的孤立副本不允许返回快照中的旧结果。日志中未提交的尾部不能直接作为已提交状态重放。首次初始化或 S3 导入先原子发布 bootstrap checkpoint，再允许 Raft 接收写入。

OpenRaft 快照在状态读锁内捕获 redb MVCC 读取事务和状态副本，然后释放锁，在阻塞任务中编码并写文件。读取事务 pin 住旧内存 payload，允许新的 apply 同时提交。快照包含完整的剩余 WAL/Journal 内容和元数据，不只保存内存引用。发布顺序为 staging 写入、文件同步、原子 rename、父目录同步；完成后才能向 Raft 返回快照并允许其 purge。快照内存像不长期常驻，需要传输时再读取文件。新本地格式直接拒绝旧磁盘 KV；流式快照构建和分批安装仍属于后续工作。

内存成本按 Region 统计，包含 metadata image、live payload、页位置缓存以及快照/恢复临时空间。128 MiB Journal admission 只约束未归档积压，不是进程 RSS 上限；当前 WAL 会话、内部 receipt 窗口和完整历史目录也会占内存。

内存内容清理复用 Region 后台 GC worker：先事务删除索引引用，再按 Journal/WAL/projection 引用集合删除无引用 payload，每批最多 1,024 个。任一共享切片仍存活时保留其底层内容。读取事务及尚未发布的写入持有 payload pin，防止旧视图或待发布引用被误清理；只保留归档目录的 cursor 不持有 payload pin。完整快照文件已自包含，不依赖 arena 引用；Raft 日志的磁盘回收由其独立 purge/rewrite 完成。

明确不采用：

- FUSE 作为数据库正确性边界；
- 直接把 SQLite DB/WAL 文件当作普通对象存储文件随机读写；
- `sqlite3_wal_hook()` 作为提交屏障；
- mvSQLite/FoundationDB 式多 writer page-MVCC；
- LiteFS、rqlite、dqlite 式每副本保存完整数据库；
- 在 SQL 层猜测语句是否写文件来决定持久性；
- 把 Rust struct、`bincode` 或内存布局直接作为长期对象格式。

## 2. 标准术语

本文统一使用以下名称：

| 名称 | 含义 |
| --- | --- |
| Compute | 运行 upstream SQLite、HTTP 请求和 remote VFS 的 SQL 执行节点 |
| Region | 承载多条数据库 stream 的一个 Raft group，也是写入、归档和故障隔离单元 |
| Region Journal | Region 状态机中按 `region_seq` 排序、等待归档的事件流 |
| Region Archiver | 把多个数据库的 RegionEvent 聚合成不可变 S3 Segment 的 leader 后台任务 |
| ArchiveCommit | 由 Raft 预先决定内容、再按 revision create-if-absent 写入 S3 的不可变归档确认记录 |
| Page Reader | 按固定 LSN 从页面基线、S3 Journal 与 Region live tail 解析页面的模块 |
| Storage Compactor | 在后台把日志物化为新的远程页面基线的协调器、worker 和 finalizer |
| Region State Checkpoint | 只包含已归档 RegionEvent 前缀的 S3 恢复加速对象，与 SQLite checkpoint 无关 |
| Controller | 保存数据库身份、Region placement、策略和后台任务的控制面 |
| Page Base | 某条 stream 在 `base_lsn` 的完整远程页面读取图，由 BaseManifest 指向 |
| DatabaseRootManifest | 在线迁移时描述整个数据库全部 timelines、pins、floors 和 lineage 的有界 canonical 根 |
| Bookmark | 客户端可传递的已提交位置，用于 read-your-writes 和顺序一致读取 |

必须严格区分以下概念：

- **SQLite checkpoint**：把 WAL 合入本地 Main DB。本系统永久关闭。
- **Region archive**：把已提交 RegionEvent 批量上传 S3，推进 `archived_lsn`。
- **Storage compaction**：把已归档日志物化为 Page Base，推进 `base_lsn`。
- **OpenRaft snapshot**：Raft 状态迁移与日志压缩机制，不是数据库 checkpoint 或 Page Base。
- **Region State Checkpoint**：可由 ArchiveCommit 链验证的 Region 恢复索引，不修改 SQLite 文件或三水位。

代码中的 `Keeper` 大体对应 Region 日志服务，`PageServer` 对应 Page Reader。它们是现有实现名称，不应继续产生新的产品概念。

## 3. 当前实现与目标边界

Rust 工程位于[仓库根目录](../)。当前日常存储路径已接通 SQLite/VFS、本地 WAL 轮转、独立 Journal 归档、三层页面读取、本机 Page Base compaction、请求幂等和新集群 S3-only/PITR 恢复。旧 frozen-checkpoint 工具仍保留；长期空间收敛、产品服务面和在线切换仍未完成。

### 3.1 当前已实现能力

- upstream SQLite 3.54.0 amalgamation 和自定义 `sqlite3_vfs`；
- MAIN、WAL、SHM、TEMP 的文件角色分流；
- WAL header、frame、salt、checksum、commit frame 和 FULL-sync padding 校验；
- 一个完整 SQLite WAL 事务作为 `CommitWal` 原子提交单位；
- Region 级连续 `region_seq`、事件摘要链和独立 Journal 索引表；`StreamCreated/CommitWal/WalSessionRotated` 与对应状态变化在同一次 Raft entry 的内存事务更新，并由日志和后台快照恢复，重复提交不重复分配序号；
- g0 Region Segment/ArchiveCommit 的显式二进制编码、跨库聚合、`DecideArchive/ConfirmArchiveCommit` 和 pending 的重启/OpenRaft snapshot 恢复；归档确认只推进 archived 水位，不安装 Page Base；
- VFS `xSync -> TCP RPC -> OpenRaft 多数派日志同步 -> 内存状态机 apply -> ACK` 链路（Compute 本地 WAL 的同步仍保留）；
- 多节点 TCP AppendEntries/Vote/分块 InstallSnapshot、Meta/Region 独立成员管理、learner 追赶和 joint consensus；Compute 远程路由、停机选主与归档决定接续，部署及验证见[多节点 Keeper](multi-node-raft.md)；
- `RotateWalSession` 通过同一 Region Raft 状态机做 head/digest CAS，本地 WAL 达到阈值后可在空闲连接边界切换固定 MAIN 视图，不推进 S3/Base 水位；
- request idempotency、commit digest、identity 和 epoch/fencing 框架；
- 本地不物化完整 `main.db`，MAIN 按页远程读取；固定目标 LSN 的页面已可从 Page Base、S3 Journal 和 Region live tail 三层解析，保留旧 EmptyBase/page-pack 基线回退；
- 本机 compaction 执行器、finalizer、后台调度和 `InstallBase` Raft 安装；基线使用 Page Bundle/Page Index/BaseManifest，按历史 LSN 选择并复用未修改 chunk；
- 请求参数绑定、受控事务、有界结果和回执幂等；Region State Checkpoint/RecoveryRoot、新集群 S3-only 恢复和默认 30 天窗口的 PITR 请求，具体限制见第 3.8 节；
- 固定槽位、checksum、硬配额和重启清空索引的 page cache；
- OpenDAL S3 接入、有界 HEAD/Range GET、对象长度与 digest 校验、操作/流 I/O 超时；冷页使用指定 stream 的页索引与页 Range，不下载整个 Segment；
- RuntimeManager、多数据库隔离、跨 Region 共享的节点预算/LRU/lease pin 和路径安全；单个 KeeperHost 可承载多个独立 Region，复用 Meta、Tokio runtime 和 RPC 入口，注册表在 Meta Raft 中持久化；
- 100 GiB 逻辑库上限、WAL/TEMP/cache/VM/deadline 配额；
- MinIO、故障注入、随机恢复、SQLTest 和 SQLite 官方 core 测试基础。

### 3.2 遗留工具与当前协议边界

旧工具仍有可执行入口，但日常 Journal 与 Page Base 已使用独立的归档、读取和合并协议：

| 项目 | 当前实现与边界 |
| --- | --- |
| frozen checkpoint | `checkpoint ROOT` 仍使用 `FrozenGenerationV1`、`FreezeGeneration` 和页面基线发布。旧 `archive/restore/set-current` 命令操作同一套 catalog；不继续扩展这些格式。 |
| 本地 WAL 会话 | `generation_start_lsn` 仍是复制 head 中的当前 WAL 会话起点，重启仅重建其后的本地 WAL。轮转独立于 S3 归档和 compaction，在空闲连接边界执行。 |
| 字节上限 | 强制轮转阈值默认 64 MiB、空闲阈值默认 16 MiB、空闲等待默认 1 秒；Compute WAL 容量默认 128 MiB，显式容量至少为强制阈值两倍。阈值按已提交 WAL 计算，当前事务可越过阈值提交。旧 frozen checkpoint 的累计输入及单个 WAL 会话仍受 128 MiB 校验限制；Journal admission 另按未归档积压计费，默认 128 MiB，确认后释放，不限制累计归档历史。 |
| 水位 | 旧 `install_frozen_checkpoint` 同时推进 `base_lsn/archived_lsn`。新 `ConfirmArchiveCommit` 只推进归档水位；`InstallBase` 单独推进基线。 |
| 归档链 | 日常 WAL 使用 Region 级 g0 `archive-commits/r….commit` 与 Segment；每 stream 的 `r….json` catalog 仍用于旧工具及规范 EmptyBase 初始化，不承担日常 Journal 归档链。 |
| 页面对象 | 旧 page pack 仍为 `PACK_PAGES=64`，在 4 KiB 页下最多 256 KiB。新 compaction 把最多 16 页的 chunk 聚合进目标约 64 MiB 的 Bundle，chunk 不各自创建 S3 对象。 |
| 长期对象编码 | Journal v4、Page Base v2、RecoveryRoot/State Checkpoint v1 使用显式 magic、版本和字段编码；旧 checkpoint 仍使用 JSON。Serde/bincode 仍用于部分本地持久状态和 RPC，不作为新长期对象的编码约定。 |
| 读取与灾备 | 日常页面读取已使用 Page Base + S3 archived Journal + Region live tail。`restore-region` 支持新集群隔离恢复；原地在线切换、旧 writer fencing 和自动路由切换仍待实现。 |

旧 checkpoint 实现见 `runtime/engine/checkpoint.rs`、`storage/checkpoint.rs` 和 `app/restore.rs`；当前 Journal、读取、compaction 和恢复分别见 `keeper/node/archive.rs`、`storage/reader.rs`、`storage/compaction.rs` 和 `storage/recovery.rs`。已使用 frozen checkpoint 的 Region 与已进入 Journal 归档的 Region 互斥，不提供两套协议间的迁移或混用。

### 3.3 上线前仍需完成

1. 生产磁盘 reserve、节点总积压策略和长期容量收敛验证；
2. Archive Index 分片、archive generation 轮转、流式 State Checkpoint 与旧归档链回收；
3. 远程 GC、删除协议，以及与 retention、PITR、分支和迁移配套的控制事件与授权屏障；
4. HTTP、鉴权和服务接入；Controller、writer lease、自动放置、在线迁移与原地灾备切换；
5. 用户 snapshot、branch、独立 reader、bookmark 与可见水位；
6. 大 Region 的流式 Raft snapshot 构建/安装，以及长时间网络分区、丢包和跨机容量验证；
7. 100,000 注册库、多库并发、S3 限流和长时间容量测试。

压缩 codec、更细的读放大优化，以及远程 compaction worker/分布式调度可后置；本机执行器和现有任务接口已可用。

### 3.4 独立 Journal 与 compaction 接口的当前能力

`formats/journal.rs` 提供当前唯一版本的 RegionEvent、Segment/Footer、ArchiveCommit 编码，`storage/replay.rs` 提供 g0 顺序重放。`journal-archive ROOT` 通过该 Runtime 所属 Keeper 归档整个 Region 的一个有界批次，最多 32,768 个事件、目标 64 MiB、总大小不超过 128 MiB；单事务不跨 Segment。该命令可手动触发；S3Required 节点同时默认运行第 3.6 节的共享后台 Archiver。`journal-inspect` 不依赖本地 Raft/scratch，只从 OSS 连续重放归档链并报告各 stream 的提交位置，不执行生产写入恢复。

pending ArchiveCommit 的精确 bytes 在 Raft 元数据中，staged stream watermarks 单独存储，只在 Decide 时写入、Confirm 时安装；普通 SQL 提交不重复序列化整个 staged projection。每 Region 的字节 admission 只计算尚未确认归档的 `unarchived_bytes`，默认积压预算为 128 MiB，不再限制累计历史写入量。Decide 固定该批事件的精确字节数；Confirm 在同一 Raft entry 的内存事务中推进归档 cursor、扣减积压字节并记录清理边界。达到积压预算时原子拒绝新提交，不推进 head/region_seq；确认归档后即释放额度，不等待 compaction 或清理 worker。

本地 worker 只删除 Journal 表中不晚于已确认 cursor 的副本，每批最多 256 行、目标 4 MiB（单个完整事件可大于批次目标）。删除行、实际本地字节计数与清理标记在同一 redb transaction 更新；崩溃/重启从快照和已提交日志重建清理意图后继续，重复空归档调用也可重新唤醒清理。未被 ArchiveCommit 采用的 Segment、未确认批次及其 pending 输入不得因此删除。Journal 清理不访问 OSS DELETE，不修改三水位，不删除 request receipts。Region WAL 表采用独立清理边界：最多删除到 `min(archived_lsn, generation_start_lsn)`，既释放已归档历史，又保留当前 SQLite WAL 会话重启重建所需的完整命令。Confirm 与后续空闲 WAL 轮转均可推进该边界，删除和标记更新复用已有分批 worker。删除前在同一个写事务中重读清理意图，避免套用 snapshot 安装之前捕获的旧标记。

OpenRaft snapshot 只包含 `archived_seq` 之后的 Journal 尾部，并以 `archived_event_digest` 为链起点；同时保存 head、归档 cursor、pending 和 staged projection。已确认的 Journal 副本不需要等待每批额外生成 snapshot 后才删除：Raft 已原子持久化确认位置，原始 Raft log 仍由 OpenRaft 的 snapshot/purge 协议保护。旧 snapshot 包含其 cut 之后的尾部，重放后续 Raft 命令可再次生成确认和清理意图；安装新 snapshot 时替换本地尾部并重算本地字节计数。后台归档和供页面读取的历史 WAL 向 S3 的切换已接通；生产磁盘 reserve、流式 Raft snapshot、目录/checkpoint 轮转和远程 GC 尚未完成，仍不能据此承诺整体长期空间有界。

已使用 frozen checkpoint 的 Region 拒绝新 Journal 导出；进入新归档协议后拒绝再冻结 generation，避免两套水位协议混用。这是过渡实现的能力限制，不提供旧格式迁移或兼容 reader。

当前 Journal 唯一版本为 v4：Segment 的 WAL 事件只存一份，另附每个 stream 独立的规范二进制页索引。索引记录事务 LSN、提交后页数、各页最后 frame 的精确字节 offset 和 digest，保留 truncate fence；Footer 仍能完整校验事件范围与页索引是否一致。正常冷读直接取目录引用的 stream 索引和页 Range，不读取其他库索引、不下载整个 Segment。已有测试覆盖多库同 Segment、PUT 成功但响应丢失、pending 期间继续提交、进程重启后继续相同决定、OpenRaft snapshot 转移，以及源本地状态全部删除后的隔离 Raft 重放与 SQL 结果比较。S3 集成门禁通过 `make test-journal-s3` 在独立测试 bucket/prefix 上执行；发布及本地清理的六个崩溃点通过 `make test-journal-failpoints` 验证；累计写入超过原 128 MiB 上限的 workload 通过 `make test-journal-cumulative` 单独执行。隔离重放测试不替代 Controller fencing 和在线 incarnation 切换；RecoveryRoot 与新集群灾备验证另见第 3.8 节。

`model/compaction.rs` 定义 Plan/Task/PageSource/OutputStore/Executor/Finalizer/Installer 接口；`formats/page_base.rs` 定义当前唯一版本的二进制 BaseManifest/Page Index/Bundle，`storage/base_reader.rs` 实现缓存读取，`storage/compaction.rs` 实现增量 chunk 复用、执行和输出验证。Keeper 将 authoritative plan 与基线历史保存在内存 redb 表中，由 Raft 日志恢复并纳入 OpenRaft snapshot；Raft apply 不访问 S3，原子校验并安装完整基线、追加 `BaseInstalled` Journal 事件。同一 Region 的归档和 compaction 使用不同锁及线程，页面读取/S3 上传不持有 Region 状态锁；仅 Plan/Install 经正常 Raft apply。远程 worker 服务后置。

### 3.5 本机多 Region 管理的当前能力

一个 KeeperHost 复用一个 Meta Raft、一个 Tokio runtime 和一个 TCP RPC 入口；每个 Region 仍有自己的 Raft group、`keeper/regions/<id>/state.checkpoint`、Journal 序号、归档 cursor、pending decision 和本地 GC。RPC 按请求的 Region 路由后释放目录锁，再访问对应 Raft/存储；不同 Region 不共用 redb 写锁。Meta 位于 `keeper/meta/state.checkpoint`。当前每个 Host 最多承载 64 个 Region，所有 group 常驻，暂不增加 Region 淘汰/自动放置机制。

`RuntimeManager::open(root, config, bootstrap_identity)` 初始化第一个 Region 或恢复已有节点；`register_region(bootstrap_identity)` 显式增加 Region，重复注册同一 Region/incarnation 幂等；`hosted_regions()` 返回可服务的 Region；`acquire(identity)` 只接受已注册 Region，并按 Region 绑定共享 Keeper 连接；`archive_journal(region_id)` 独立归档指定 Region。增加 Region 不增加节点 Runtime/cache/WAL/TEMP 的总预算，LRU 与 live lease 保护跨 Region 生效。同一逻辑 stream 不能靠改变 Region/incarnation/placement 绕过已有 identity marker。

注册先初始化本地 Region 存储，再通过一个 Meta Raft 命令原子登记 seed identity 并发布完整路由。命令必须保留既有 Region、校验 cluster/revision/identity；注册响应未知或失败时，已创建 group 保留为不可路由状态，重试复用同一组句柄。进程重启先完成 Meta 恢复，再打开所有已注册 Region、刷新共享 RPC 地址。注册前中断只允许重用相同 seed 的空存储；已注册 Region 的文件缺失或身份冲突明确报错，不自动创建空库替代。Meta/OpenRaft snapshot 保存注册表；未初始化的 seed 不生成 SQL 数据或 Journal 事件。

已覆盖并发重复注册、跨 Region SQL/重启、Region A 持有写事务时 Region B 继续提交、跨 Region 配额/淘汰、归档 pending 相互隔离、注册边界恢复、Meta snapshot 转移，以及缺失持久文件拒绝启动。`make test-journal-s3` 同时覆盖单 Region 多库和双 Region 经真实 S3 接口隔离归档、清理，以及删除源本地状态后在隔离新节点上的 SQL 重放恢复。本机注册不等于 Controller、自动数据库放置、在线迁移或多节点 Raft 已完成；这些能力仍按后续阶段实现。当前本地持久 schema 和 RPC 直接使用 v14，Journal 对象使用 v4；不提供旧版本迁移。

### 3.6 三层页面读取和共享后台归档的当前能力

`ConfirmArchiveCommit` 在同一次 Raft/redb transaction 中登记按 `(stream, first_lsn)` 排序的 extent 目录、推进 archived cursor 并写入本地清理意图。目录由同一批 Journal 事件的确定性编码推导，绑定精确 Segment ref 和 stream 页索引的 offset/length/digest。pending projection 与 OpenRaft snapshot 一起保存这些元数据；snapshot 校验每条 stream 的连续归档覆盖，安装时替换本地目录，不能只恢复 cursor 而丢掉读路径。

每条 extent 同时保存固定 268 字节的页面摘要：实际 frame 的最小/最大页号、2048-bit Bloom filter（4 个固定 hash）和本段所有事务的最小 `db_size_after_commit`。摘要完全从原有精确 stream 页索引推导，不增加 S3 对象或后台服务；与目录一起原子发布、进入 snapshot，并可从归档事件重建。冷读先在本地查询摘要，只有未解析页面可能在该段出现或受该段截断影响时，才读取远程索引。Bloom 误判只会多读，不能漏读；历史目标位置之后的 frame/截断最多导致保守多读，实际结果仍由精确索引和目标 LSN 决定。索引下载后复核派生摘要一致，状态 `archive_reads.summary_skips` 记录完全跳过远程索引的 extent 数量。

该优化减少的是无关 Segment 的 OSS 请求，不消除本地目录遍历；当一个 Segment 涉及大量不同页面时 Bloom 可能饱和，仍正常读取精确索引。最新读视图已可利用 Page Base/compaction 缩短历史扫描；摘要本身不等于页面版本索引。为旧读视图保留的 extent/基线历史仍持续增长，最终由 PITR/retention/远程 GC 协议收敛。独立 compactor 服务可以后置。

页面 RPC 在同一状态锁/read transaction 下捕获目标 LSN、本地未归档尾部结果和确切 S3 extent 引用；先解析最新 Region tail，再逆序解析不晚于目标 LSN 的 S3 事务与 truncate fence，没有 overlay 才回落旧页面基线。S3 I/O 在释放状态锁后执行，慢读不持有 Region 写锁。Compute 的 MAIN 视图固定目标 LSN；后续请求可采用新的归档 cut 构造同一 LSN 的等价完整计划，不因归档推进改变读结果。当前没有远程 GC，因此输入对象始终保留；启用远程 GC 前仍须补齐跨读计划的远程 pin/保留协议。

不按历史 Segment 总数、累计 Range 请求数或累计读取字节拒绝合法页面读取。extent 目录使用固定 redb 读快照游标，每批最多取 128 个引用并逆序遍历，找到所需页面立即停止；历史更长时继续取下一批，不一次性物化整个目录。游标不持有 Region 状态锁或写锁，但长读会在结束前保留旧 redb 版本，可能延迟旧内存页面复用。compaction 用于降低延迟和 S3 成本，不作为数据可读性的门槛；原有网络/客户端请求超时仍生效。节点共享的索引 LRU 按解码后的内存计费，预算 8 MiB、最多 128 项；页数据复用现有有界 page cache。精确 Range 通过受长度限制的响应流读取，短读/后端忽略 Range、索引不匹配或页面 digest 不符均失败，不回落到旧页面掩盖缺口。`archive_reads` 状态报告节点 Range 请求、字节和索引 cache 命中。

Compute 保留 `synchronous=FULL` 和 WAL `xSync` 事务捕获边界，但不再调用父 VFS 的 WAL `xSync` 刷本地盘。完整事务仍须经过 Keeper 法定人数 Raft 日志持久化、commit 和 apply 才返回成功；TEMP 的同步回调仍委托父 VFS。重启无条件从 Region 确认前缀重建 WAL，不信任本地尾部；本次只去掉提交热路径的重复刷盘，重建和本地状态文件替换仍保留原有同步操作。`wal_syncs` 统计的是 WAL 提交回调次数，不代表 Compute fsync 次数。崩溃门禁分别覆盖提交 Keeper 前、确认后但返回 SQLite 前，且对保留或删除 Compute 状态两种情况均验证恢复结果。

MAIN 页面缓存的键包含固定 LSN，Runtime 的数据库身份在生命周期内不变。WAL 会话同步、freeze 和基线安装保留旧版本缓存，继续受原有页数/字节配额与 LRU 约束；新的 LSN 不会命中旧页面。相同版本跨连接/会话重用；不同版本共享不可变物理对象的缓存，不直接复用未经验证的逻辑页面。进程重启仍丢弃匿名页面槽位索引。

前台 Segment 读取增加节点共享物理 Range LRU：以完整 `ObjectRef`（key/size/digest）和区间索引，至多 8 MiB、128 项，包含在途预留。随机 miss 保持精确 Range；请求中至少 16 个连续逻辑页、且所选物理合并组至少 16 页时才扩大到至少 256 KiB。邻近 frame 仍以最多 4 KiB 间隙合并，单次 GET 至多 1 MiB、在对象末尾截断。先确定版本和 truncate fence，再按最多 4 个独立 Range 一批并行读取；所有前台 Segment GET 共用节点 4 个在途限额。相同或被覆盖的并发 miss 合并，短响应/下载失败释放预留供后续重试；页/索引校验仍在解析器中执行，错误不降级为旧版本。

扫描接近物理窗口末尾时，惰性创建一个节点级预取线程（不按库创建），最多一个推测请求在途、一个待执行描述符；预算紧张时跳过推测，并保留至少一个需求读取名额。缓存按实际访问淘汰，不为闲库预留物理范围内存；退出关闭队列并 join 线程。8 MiB 是新增 Segment 缓存预算，不包含现有解码索引/Base chunk 缓存、每个读取计划最多 4 MiB 的 Range 响应、并发读者暂持的 Arc 或 SDK 拷贝，不能当作节点总内存上限。`archive_reads.range_requests/range_bytes` 包含实际执行的前台预取 GET；命中不增加 GET 计数。Page Base 继续使用下节已有的 chunk 合并与扫描窗口。

Runtime 重启只重建 `generation_start_lsn` 之后的当前 SQLite WAL 会话，不再下载/回放所有历史 WAL；会话起点的逻辑页数随 Region head 一起复制。有效轮转阈值不超过配置值与 Compute WAL 配额一半中的较小值，在空闲连接边界切换固定 MAIN。未关闭的 SQLite 会话仍由原 WAL/SHM 保持读事务，不能在活跃连接中截断它。

S3Required 节点复用一个可 join 的后台线程，轮询就绪 Region，每轮每 Region 至多发布一个有界批次。默认积压达到 64 MiB 或从发现积压开始等待 10 秒即归档；没有新事件时不生成空 Segment。一次发布追上已观察到的尾部后，为期间新到的数据重置等待计时；对尚未归档完的旧积压继续排空，达到大小阈值时仍立即归档。pending decision 在重启后优先恢复，失败按 Region 退避。手动与后台归档共用每 Region 发布锁和同一协议，SQL ACK 不等待 S3。节点关闭先取消/唤醒并 join 归档线程，再关闭 RPC/Raft；OpenDAL 的操作和流 I/O 超时使网络调用有界。`archive_background` 状态报告启用状态、尝试/成功批次、失败次数和最近错误。

Rust 调用通过 `RuntimeManagerConfig.archive` 配置 interval/target_bytes，默认自动开启；CLI/direct Runtime 可用 `GRANATUM_ARCHIVE_INTERVAL_MS` 和 `GRANATUM_ARCHIVE_TARGET_BYTES` 配置，分别默认为 10000 和 67108864。interval=0 是显式手动模式，仍保留 S3 页面读取；发布边界故障门禁使用该模式，自动归档由独立测试覆盖。UnsafeLocal 不启动 S3 后台任务。

已有测试覆盖 stream 索引隔离、按页 Range、短读拒绝、跨层 truncate/re-grow、旧目标 LSN、清理后 snapshot/重启、S3 慢读与并发提交、时间/大小触发、pending 重启与重试，以及多 Region S3 SQL 读写/旧读事务/清空 Compute 后恢复。RecoveryRoot、新集群 PITR 和请求回执事件已实现，见第 3.8 节；Archive Index 分片、归档代际切换和远程 GC 仍待完成。

当前普通 SQL 页缓存未命中已接入 `ReadPages`：每个固定 MAIN 视图独立判断连续访问，首次或随机跳转只读一个页面，连续未命中时窗口由 16 页增至最多 64 页，并限制在 Compute 页缓存容量的四分之一内；预取页面按同一固定版本写入缓存，不改变读事务 LSN。Region 本地尾部使用可丢弃的位置缓存（每 Region 最多 8 MiB、4,096 条记录），首次解析 WAL 后缓存页号、文件偏移及 truncate 大小，后续仅范围读取命中的页；它仍会遍历候选记录的元数据，不是完整的跨记录页版本索引。

RPC 传输使用阻塞监听和显式关闭唤醒，移除 5 ms accept 轮询；一条 TCP 连接可顺序处理多个请求。客户端共享最多 32 条空闲连接，15 秒过期；服务端最多保留 128 条活动连接，关闭时中断空闲 socket 并 join worker。只读请求遇到失效复用连接可重新连接重试一次；写请求不做透明重试，仍按 OutcomeUnknown 和请求回执协议处理。该传输适用于远端 Keeper，不依赖进程内调用。

归档元信息读取不再为获取 identity/LSN 复制并验证整份 WAL；事件读取边界仍完整验证 WAL frame。Segment 构建同一轮解析同时生成事件摘要、stream 水位及页索引，发送端复用构建产物，不再完整解码自己刚生成的 Segment；已有对象读取、Raft DecideArchive 和恢复仍各自校验。Raft apply 复用同一份 Segment layout 验证摘要并安装 extent，不增加持久格式或兼容分支。

仅在 `benchmarks` feature 下启用 RPC、Raft 排队/追加、元数据提交、payload sync、归档构建/上传/Decide/Confirm、compaction Source/上传和 S3 Range 的累计计时、次数与字节计数。计时包括嵌套与并行跨度，不能相加当成互斥墙钟分解；普通构建没有时钟采集或原子计数开销。

归档积压的准入控制现在位于 Keeper 提交入口。普通 WAL 提交先检查 128 MiB 未归档预算；不足时保留原始事务字节、LSN 和 request ID，异步等待后台归档确认释放容量，不持有 Raft apply、归档或状态写锁，也不触发前台归档。并发请求可能在检查后消耗容量，因此状态机仍执行精确字节预算检查；只有明确的 `ArchiveBackpressure` 原子拒绝结果才允许重试同一个 Raft 命令，不能对 OutcomeUnknown 或其他错误透明重试。已经提交的重复请求即使遇到满积压也返回原回执。若此前提交结果未知，后续准入超时不能被解释成此前事务已失败。

等待有界：`GRANATUM_ARCHIVE_ADMISSION_WAIT_MS` 默认 20000，范围 1–25000；`GRANATUM_ARCHIVE_ADMISSION_POLL_MS` 默认 25，范围 1–1000 且不超过等待期限。超时明确失败，不无限排队、不扩大 128 MiB 硬上限。服务端等待发生在提交确认之前，尚未获确认的客户端不能把事务当作成功。新增结构化错误使用 RPC 生产版本 17 / benchmark 版本 18，旧版本在协议入口拒绝，不混用。

重启后的恢复投影按归档 Segment 分批追赶，`GRANATUM_RECOVERY_CATCHUP_BATCHES` 默认每轮 2 批，范围 1–16；保留已追赶的内存状态，归档线程在批次之间继续释放积压容量。空闲时后台也会继续追赶，不依赖新事务推进 60 秒的恢复根发布阈值。未到达确认归档切点的投影不会发布为 RecoveryRoot。显式 `recovery_checkpoint` 仍追到完整切点才返回；没有把 SQLite checkpoint 引入提交路径。

benchmark 新增 `compute_prepare`、`keeper_validate`、`apply_command`、`admission_wait`、`recovery_load`、`recovery_replay`、`recovery_publish` 计时，用于区分每事务 WAL 处理、准入等待和恢复工作；它们仍是嵌套累计时间，不能直接相加。

### 3.7 Page Base 与本机 compaction 的当前能力

`Runtime::compact()`、`RuntimeManager::compact(identity)` 和 CLI `compact ROOT` 对已经归档的 WAL 前缀做合并；不会为了合并额外等待或强制归档前台事务。没有新归档 WAL 时返回空结果。任务目标固定为创建 plan 时的 archived LSN/digest，输入绑定当前 base CAS 和确切 ArchiveCommit anchor（该 anchor 递归绑定完整不可变归档前缀），不是可变 latest。首版每个 Region 同时执行一个本机任务，完整 plan 在 Raft 中登记；跨库候选按 stream 轮转，失败库不长期饿死后面的库。一个 plan 可有多个不重叠 task；每 task 最多 4,096 个 chunk，即 256 MiB 逻辑页面，依次处理，不物化整个库。

Page Base Manifest/Index/Bundle 使用 v2，不兼容旧 v1 对象。每个 chunk 最多 16 个 4 KiB 页面；PageSource 内部以最多 4 个并行的 64 页固定视图读取组成一个最多 256 页的输入批次；先确定每页在固定 LSN 的最终版本和 truncate fence，再跨事务合并相邻 WAL frame 为至多 1 MiB 的 Range（最多跨过 4 KiB 间隙），逐页验证后拆分，避免每 4 KiB 一个请求；compaction 专用读取器再将 Segment Range 对齐到 2 MiB 物理窗口，以 16 个窗口（32 MiB）LRU 跨逻辑批次复用；相同不可变对象 key/size/offset 的并发 miss 合并为一次 GET，接近窗口末尾时用独立线程预取下一窗口，最多一个预取在途和一个排队描述符。窗口预留包含在预算内，失败/短响应不缓存，EOF 截断；取消或退出会关闭队列并 join 线程。普通查询采用第 3.6 节的精确随机 Range 与有界扫描缓存。执行器最多持有两个约 64 MiB Bundle（一个上传、一个构建）和约 1 MiB 输入批次，另有上述 32 MiB 物理缓存；并发消费者暂时持有的已淘汰窗口最多另占约 8 MiB，SDK 自身拷贝和分配器容量不计在该缓冲说明内。未被 WAL 修改、未受 truncate fence 影响且几何一致的旧 chunk 直接复用精确引用。Bundle/Index key 包含唯一 output-id 和内容摘要；Bundle header、Index 内容绑定 tenant/db，基线 Manifest 绑定 timeline、安装 epoch、目标 LSN/digest 和完整有序 Index 图。当前 codec=0，不压缩；冷单页读取最多拉取一个 64 KiB chunk（另计冷索引读取）。Page Base 批量读将所需 chunk 合并为至多 1 MiB 的 Range（可跨过一个已缓存的 64 KiB 块，避免缓存命中把请求打碎），再逐块校验；检测到至少 16 个连续页时，预取其对齐的 1 MiB 窗口供后续批次复用，随机单页只取一个 64 KiB 块；节点共享 BaseReader 的 Index 和 chunk LRU 分别限制为 8 MiB，不能按库无限复制缓存；`archive_reads` 包括基线 Range 请求和 `base_range_requests/base_cache_hits`。

worker 上传并复核 Manifest、所有 Page Index 和新 Bundle header；复用 chunk 必须精确来自 pinned 旧 base。安装请求携带有界规范 Manifest bytes 和 task outputs。Raft apply 根据已登记 plan 校验 identity/epoch、三水位、base CAS、目标、任务范围及输出引用，完整安装后追加规范二进制 `BaseInstalled` 事件；不先推进 base 再补对象。上传成功但未安装的输出只是 orphan，不能被普通读路径采用；失败重启复用同一持久 plan/output-id。新基线安装后继续正常归档，只有已归档控制事件才可作为未来 GC 的授权前提。

页面计划在同一 redb 读快照中选择不晚于目标 LSN 的已安装基线，然后只读其后的 Journal；较老的活跃连接继续选择旧基线或原 EmptyBase，不因新 base 推进报 HistoryCompacted。`base_lsn` 可以超过当前 Compute WAL 会话的起点，但不能据此删除该会话重建所需的 record；WAL session bytes/geometry 在 snapshot 中仍严格校验。旧 frozen-checkpoint 的累计字节字段不作为新基线会话的正确性依据。新集群 PITR 已接通，当前没有远程 GC，全部旧基线、索引、Bundle 和归档输入保留，物理 retention 回收仍待实现。诊断 SQL 重放仍可从完整 WAL 链重建数据；可继续写入的新集群恢复使用第 3.8 节的 RecoveryRoot/checkpoint 导入入口。

S3Required 节点默认独立运行一个可取消、可 join 的 compactor 线程，默认每 Region 每 60 秒处理一个候选库；`GRANATUM_COMPACTION_INTERVAL_MS` 可在 0–3600000 配置，0 为手动模式。归档 interval=0 与 compaction interval=0 分别控制两个 worker；故障门禁显式关闭两者。关闭时先取消/join compactor，再关闭归档/RPC/Raft；取消保留 pending plan 供重启继续。`compaction_background` 报告启用状态、尝试/成功/失败次数及最后错误。

验证包含原始页面差分、未修改 chunk 精确复用、双 Region 后台合并、丢失上传响应后的相同 plan 重试、Page Base 的 Raft snapshot 转移、truncate/re-grow、旧读事务、连续两次 SQL 合并、清空 Compute 后 SQL/完整性检查和四个发布崩溃边界。`make test-journal-s3` 包含 SQL 集成门禁，`make test-compaction-failpoints` 覆盖 Plan/Output/Install 边界。

### 3.8 请求幂等与 S3-only 恢复的当前能力

本节记录当前可运行范围；后文 archive generation rollover、远程 GC 和在线 cutover 仍是后续目标，不能据此宣称已经具备。

- `model/request.rs` 定义类型化请求、规范参数摘要、时间型 key 和回执。`Database::execute_request` 在每库请求锁内先查重，再用服务控制的 `BEGIN IMMEDIATE/COMMIT` 执行完整 batch；禁止用户事务命令、SAVEPOINT、ATTACH 和 PRAGMA。SQL 错误回滚后也记录完成状态。结果在提交前检查行数、字节和可编码性，重试仅返回原状态/位置，不重放原结果行。
- `WalTxnRecordV1.client_request` 把请求与 WAL 原子绑定；`RequestCompleted` 覆盖没有 WAL 的请求；`ReceiptExpiryAdvanced` 复制过期切点。固定重试窗口为 key 创建后的 1 小时，允许 5 秒时钟偏差，每 Region 上限为 65,536 条/16 MiB；执行前与 apply 都检查容量，未过期回执不被驱逐。过期 key 不会因删除记录而重新执行。Raft snapshot 和 S3 checkpoint 都覆盖相同切点的回执与 expiry cutoff。
- `formats/recovery.rs` 提供独立规范编码，包含恢复游标、所有 stream head、Page Base 历史、完整 extent directory、回执和过期切点；不保存 redb 文件或 bincode。投影只重放已发布 ArchiveCommit，绝不混入尚未归档的 live head。
- 归档线程在 SQL 状态机锁之外构造检查点，执行 `上传 checkpoint → PrepareRecoveryRoot(Raft) → 不可变 root → RECOVERY_ROOT 的 ETag CAS → ConfirmRecoveryRoot(Raft)`。pending 保存精确 root bytes，崩溃后重试同一决定；旧发布者不能覆盖已推进的指针。后台约一分钟发布一次状态检查点，已归档 suffix 仍按 revision 连续探测恢复。
- 状态检查点当前是单个有界对象（256 MiB），Raft snapshot 仍有既有的内存上限；大 Region 的 ArchiveIndex 分片与流式状态检查点尚未完成，因此本轮验证不代表已经达到 100,000 库的目标规模。
- 当前不做远程删除，因而先保留 g0 ArchiveCommit 链，RecoveryRoot 的 generation 仅标识根的发布序列；尚未实施第 9.2 节的 archive generation 切换、CheckpointAnchor/ArchiveIndex 分片和旧链回收。这些是远程 GC 的前置工作，不影响当前从检查点与完整 suffix 恢复。
- `storage/recovery.rs::prepare_restore` 仅接纳新目标集群命名空间，通过 root/checkpoint 与连续 ArchiveCommit 恢复全部数据库，不依赖本地缓存、Raft 文件或正常路径 LIST。首次恢复根尚未发布时，显式离线恢复可从已采用的 g0 ArchiveCommit 链开始；该入口以当前不删除 g0 为前提，根或其依赖读取失败不能降级成空库。普通启动在发现远程根或首个归档后拒绝新建同名空 Region。目标时间使用 Region 单调提交时间，选择不晚于目标的已归档完整事务；位于 Segment 内部时，仅为选中的事件前缀生成一个目标 Segment，页面目录、head 与回执共用同一切点。
- 恢复后的 Region 导入全部 head、bases、extents 和 receipts，并启动新 WAL session，可继续写入；新集群与原集群使用不同 Journal/RecoveryRoot 命名空间。跨 Region 通过 `RuntimeManager::open_recovered/register_recovered_region` 导入，Region roster 由调用方提供。原地在线切换、源 writer fencing、自动路由 cutover 不包含在该接口内。
- 默认接受 30 天内的时间点，测试配置可缩短至 60 秒，并支持注入 `now` 做分钟边界验证；未归档尾部按既定 RPO 丢失。当前保留全部远程历史，PITR 窗口约束恢复请求，物理 30 天淘汰要等待 GC。历史检查点目前沿 root lineage 选择，长窗口的查找开销仍可优化。

后续冷读优化按请求量与延迟分开测量：已有 extent Bloom/range 摘要、8 MiB 索引缓存、Page Base 的 64 KiB 校验块与多页预取、WAL 相邻页面 Range 合并，以及前台 Segment/compaction 物理窗口的并发 miss 合并和预取。Page Base 索引/chunk 的并发 miss 合并、热点预热和更细的请求数/读放大/p95 延迟优化仍可继续评估。保留不受 Segment 总数预算限制的读取语义，避免重新引入“历史太多就拒读”。

## 4. 总体架构

~~~mermaid
flowchart LR
    C[HTTP Client] --> API[HTTP API / Auth / Quota]
    API --> RM[RuntimeManager]
    RM --> SQ[upstream SQLite + remote VFS]
    SQ -->|WAL xSync| RG[Region / Raft]
    SQ -->|MAIN page read| PR[Page Reader + bounded cache]
    RG --> RA[Region Archiver]
    RA --> S3[(OSS / S3)]
    S3 --> PR
    RG --> PR
    CO[Compaction Coordinator] --> CW[Compaction Workers]
    CW --> S3
    CO -->|InstallBase CAS| RG
    CTL[Controller] --> API
    CTL --> RM
    CTL --> CO
~~~

| 组件 | 职责 | 权威范围 |
| --- | --- | --- |
| HTTP API | 鉴权、路由、每请求事务、参数、结果和配额 | 无数据权威 |
| RuntimeManager | 多库 Runtime 生命周期和节点资源预算 | 无数据权威 |
| SQLite + VFS | SQL、B-tree、Pager、WAL；MAIN 远程读，TEMP 本地 spill | 无远程持久权威 |
| Region/Raft | 决定最新提交、writer/placement epoch、三水位和 manifest 安装 | 最新提交与状态流转权威 |
| Region Archiver | 聚合并上传不可变 Region Segment，提交归档确认 | 不自行推进水位 |
| Page Reader | 在固定 LSN 解析页面 | 无数据权威 |
| Storage Compactor | 生成不可变 Page Base 候选 | 不自行安装结果 |
| S3 | 已确认 Journal、Page Base 和保留历史 | 长期恢复权威 |
| Controller | 身份、placement、策略、操作任务与可验证 anchor 缓存 | 路由权威，不是 SQL 数据权威 |

### 4.1 单节点与多节点共用一套实现

| 部署 | COMMIT 成功条件 | 故障语义 |
| --- | --- | --- |
| 单节点 | 1 voter 的 Raft log 已 fsync、commit 且状态机已 apply | 主机永久丢失时可丢失 `archived_lsn` 后的完整事务尾部 |
| 多节点 | 3 voters 中多数派持久、commit 且状态机已 apply | 单节点故障不丢已 ACK 事务；整个 group 丢失时恢复到 S3 已归档前缀 |

单节点仍必须走：

~~~text
CommitWal
  -> RegionEvent
  -> Region Archiver
  -> S3 Segment
  -> Storage Compaction
  -> InstallBase
~~~

禁止增加另一套“单机直接写本地数据库”的协议。多节点只增加复制、成员管理和故障域，不改变 WAL record、RegionEvent、三水位、S3 布局或 compaction 协议。

## 5. SQLite 接管边界

### 5.1 VFS 是正确的切口

~~~text
SQL -> SQLite Pager/WAL
          |
          +-- MAIN xRead --------> Page Reader -> page cache
          +-- MAIN xWrite -------> 普通运行拒绝
          +-- WAL xWrite --------> 有界本地 staging
          +-- WAL xSync ---------> CommitWal -> Region/Raft
          +-- SHM ---------------> Compute-local WAL-index
          +-- TEMP --------------> 有配额的本地临时文件
~~~

VFS 依据 `xOpen` flags 区分 MAIN、WAL 和 TEMP，不解析 SQL，也不根据文件后缀猜测。SHM 没有独立的 `SQLITE_OPEN_SHM` 类型，必须通过 MAIN handle 的 `xShmMap/xShmLock/xShmBarrier/xShmUnmap` 接管。普通 `ORDER BY`、`GROUP BY`、`DISTINCT`、`UNION`、窗口函数、join、子查询、`CREATE INDEX` 和表重建都可能写 TEMP；这些数据可丢弃，不进入数据库历史。只有 WAL handle 在 `xSync` 时形成持久提交。[SQLite VFS](https://www.sqlite.org/c3ref/vfs.html)、[文件方法](https://www.sqlite.org/c3ref/io_methods.html)

FUSE 位于过低层级，难以可靠绑定 SQLite connection、文件角色、事务边界和租户配额，可以做部署适配，但不能成为提交正确性边界。

`sqlite3_wal_hook()` 在事务已经提交并释放写锁后调用。即使 hook 返回错误，SQLite 的提交也已经发生，因此它只能用于指标，不能用于持久性。

### 5.2 固定 SQLite 配置

服务端创建连接后强制并回读验证：

- `page_size=4096`；
- `journal_mode=WAL`；
- `synchronous=FULL`；
- `wal_autocheckpoint=0`；
- `mmap_size=0`；
- `temp_store=FILE`；
- `SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE=1`。

用户不能修改这些配置，不能执行 `PRAGMA wal_checkpoint`。系统自身也不调用 SQLite checkpoint。

`ATTACH`/`DETACH` 会破坏一个 Runtime 对一条 stream 的身份边界；`VACUUM`/`VACUUM INTO` 要求重写完整 Main DB，因此拒绝。DDL、DML、索引、触发器、外键、savepoint、CTE、窗口函数、FTS5 和 RTree 仍使用标准 SQLite。

### 5.3 不做 checkpoint 时的本地 WAL 生命周期

关闭 checkpoint 不会自动限制 SQLite WAL 大小，不能一直追加同一个本地 WAL，也不能在 SQLite 连接存活时直接截断它。[SQLite WAL](https://www.sqlite.org/wal.html) 本系统采用事务之间关闭、重新打开连接的方式，切换 VFS 提供的固定远程主文件视图：

1. writer Runtime 打开时，从 Region 取得并 pin `{timeline, writer_epoch, head_lsn, head_digest, logical_page_count}`，令本次连接的 `main_view_lsn = head_lsn`；它是运行时读视图，不是新的持久水位。
2. MAIN `xRead/xFileSize` 始终返回这个 LSN 的页面与逻辑大小，底层通过 Page Reader 的三层解析得到。即使 Region 后续提交或 compaction 完成，也不能改变已打开 MAIN handle 的视图。SQLite 自己在这个视图上叠加本会话 WAL。
3. 本会话开始时使用空 WAL/SHM。新事务进入 Region 后，逻辑 `commit_lsn` 连续增加；原始 WAL frame number、salt 和 checksum 只在本地会话内连续。新会话不需要重新下载自旧 base 起的全部 WAL。
4. 轮转按已提交 WAL 大小触发，默认空闲阈值 16 MiB、空闲等待 1 秒、强制阈值 64 MiB。空闲维护提前执行；达到强制阈值则在下一笔写请求前维护。当前事务可以从 50 MiB 写到 100 MiB 并正常提交，不能在阈值处截断或拒绝该事务。维护前 resolve 全部未知提交结果，finalize statement 并关闭本 Runtime 的所有 SQLite handle。`sqlite3_close` 未成功或仍有读事务时不得删除 WAL/SHM。
5. 确认 Region 已持久接受本会话全部成功提交；取得并 pin 新 head 的远程主文件视图。关闭旧 handle 后丢弃旧 WAL/SHM，再以该固定视图重新打开 SQLite；成功后释放旧 view pin。全程不写 MAIN、不调用 SQLite checkpoint、不要求 S3 归档或 compaction 赶上 head。
6. 任一步崩溃后以 Region 的线性一致 head 重新打开，不信任 scratch 的重开标记。普通 failover 必须先更新 writer fence；S3 灾难恢复则按第 9.3 节创建新 incarnation。

首发 writer Runtime 内不并发挂载独立长期 reader，重开只在 HTTP 事务之间发生；后续独立 reader 使用自己的固定只读视图与 SQLite connection，不共享 writer WAL/SHM。首发也不实现活跃连接内的 WAL 虚拟截断或 WAL-index 重写。

`CommitWal` 携带本地 `wal_session_id/main_view_lsn` 和源 WAL 校验信息；Region 仍以 `previous_lsn/digest + writer_epoch` 判定逻辑顺序。新会话第一笔事务的主视图必须等于其逻辑前驱；不能要求跨会话 frame number/salt 连续。首次空库使用规范的 4 KiB WAL-mode EmptyBase，不把普通 MAIN 写权限开放给用户。

现有测试包含独立小库连续 12 次强制轮转、Region 冷恢复、DDL/大事务、truncate/re-grow、故障注入和 MinIO 恢复，并检查轮转不推进 `archived_lsn/base_lsn`。`make test-journal-cumulative` 另覆盖累计归档 WAL 超过原 128 MiB 积压预算后的继续提交与本地清理；第 3.8 节的恢复入口已支持 S3-only/PITR。累计写入超过本地 WAL 配额 100 倍、轮转各阶段逐点崩溃及整体长期空间趋稳仍是进一步验收项。

## 6. 身份、路由与 fencing

| 字段 | 含义 |
| --- | --- |
| `tenant_id` | 租户隔离域 |
| `db_id` | 永不复用的稳定数据库身份 |
| `timeline_id` | 一条逻辑历史；主线、branch 各有独立 timeline |
| `timeline_epoch` | timeline 创建时分配且之后不变的 incarnation，绑定其 manifest/bookmark |
| `active_generation` | 数据库级 active timeline 代际；restore/active switch 时递增并 fence 旧 active owner |
| `region_id` | 当前所属 Region/Raft group |
| `region_incarnation` | fence 被整体替换的旧 Region group |
| `placement_epoch` | fence 数据库的旧放置 |
| `writer_epoch` | fence 旧 writer |
| `commit_lsn` | timeline 内单调递增的事务位置 |

数据库身份是 `{tenant_id, db_id}`；timeline/stream 身份是 `{tenant_id, db_id, timeline_id}`。`stream_id` 是后者的稳定规范编码或摘要，不包含当前 Region placement。后文凡称 stream 都指一条 timeline，不再把 `stream_id` 与 `timeline_id` 当作两个独立层级。在线迁移不能改变 stream 或 S3 page object 的身份。

Controller 缓存 `db_id -> region_id, placement_epoch, active_timeline, active_generation` 和 Region 成员/leader hint；这些路由字段由 Region 已归档事件驱动发布。Region 状态机校验 identity、incarnation、placement、timeline、active generation 和 writer epoch。leader 变化不是数据库迁移，数据库迁移也不应刷新整个 Region 的 placement epoch。

writer owner 的授予/转移使用 Region Raft CAS 递增 `writer_epoch`。Compute lease 用于发现失联并停止接收请求；最终互斥由 Region 对 epoch 的校验保证。到期撤销也是显式 Raft 命令，apply 不读取墙上时钟。不能把一个尚未复制的“本机判断 lease 已过期”作为新旧 writer 不会并发提交的证明。数据库迁移还必须在源 Region 持久 fence 后才能激活目标。

## 7. Region 状态模型

### 7.1 两级顺序号

每个 Region 保存：

- `region_seq`：所有需要归档的 RegionEvent 的全局单调序号；
- `region_event_chain_digest`：最后一个 RegionEvent 的链摘要；
- `archived_region_seq`：已由不可变 S3 ArchiveCommit 覆盖且经 Raft 确认的最大连续序号；
- `archive_generation + archive_revision + archive_commit_digest`：当前归档代际内最后一个已确认 S3 ArchiveCommit 的位置与链摘要；
- `recovery_root_generation + recovery_root_digest`：当前外部可发现恢复根；
- `segment_chain_digest`：该 ArchiveCommit 引用的最后一个 Segment 摘要；
- `archived_state_root`：只重放到 `archived_region_seq` 后的 canonical Region 恢复状态根；
- Region 级 `journal_gc_epoch + journal_root_digest`；
- `region_id + region_incarnation`；
- 每个数据库的 `active_timeline_id + active_generation`；
- 每个数据库的 `page_gc_epoch + page_root_digest`；
- 各 stream 的 head、epoch、三水位、tombstone、branch 和 compaction plan；
- 当前 RecoveryRoot/CheckpointAnchor 及其 Archive Index/Region State Checkpoint 引用；
- 有界的 request receipt 表及单调 `receipt_expiry_cutoff`，随现有 snapshot/checkpoint 保存，不另建 S3 request 索引。

另外保存至多一个 `pending_archive`（精确 ArchiveCommit bytes、Segment ref、范围和 staged projection root），以及 `archive_mode = running | rollover_prepared`。它们属于 Raft 运维状态，进入 OpenRaft snapshot，但不递归生成 Journal 事件。禁止只在 Archiver 内存里记录归档暂停或待发布意图。

每条 stream 保存：

- `commit_lsn + commit_digest`；
- `archived_lsn + archived_commit_digest`；
- `base_lsn + base_manifest_ref`；
- `page_size + logical_page_count`；
- writer、placement 和 timeline epoch；
- 有序 placement lineage：每次迁移前后的 Region、epoch、LSN 范围与已确认 archive anchor；
- tombstone、retention、snapshot/branch pin；
- `min_recoverable_lsn + timeline_pin_epoch`；
- 至多一个 authoritative compaction plan。

`region_seq` 在 Raft 状态机 apply 时确定性分配；`commit_lsn` 在每条 stream 内独立单调。首发一个 Region 只有一个 archive lane，只支持平台管理的加密域和少量、预先定义的 retention policy bucket；Controller 可以按这些有限 bucket 分配 Region，但不能为每租户/每数据库创建 Region。

对象格式从一开始保留 `lane_id/encryption_domain`。如果以后提供高基数 BYOK，必须先实现一个 Region 内的多 lane：每个 lane 有独立 `lane_seq/archived_lane_seq/archive_revision`，事件在 apply 时确定归属 lane；不能继续使用全局 `region_seq` 强行确认带空洞的单 lane，也不能退化成每 key 一个 Raft group。高基数 BYOK 在该扩展完成前明确不支持。

### 7.2 三水位

每条 stream 始终满足：

~~~text
base_lsn <= archived_lsn <= commit_lsn
~~~

- `commit_lsn`：Region/Raft 已决定并允许 ACK 的完整事务头；
- `archived_lsn`：已包含在 S3 ArchiveCommit 所选 Segment 中且由 Region 确认的连续位置；
- `base_lsn`：已通过 `InstallBase` 安装的 Page Base 位置。

三个水位独立推进：

| 命令 | 允许推进 |
| --- | --- |
| `CommitWal` | 仅 `commit_lsn` |
| `ConfirmArchiveCommit` | `archived_region_seq` 以及 Segment 覆盖的各 stream `archived_lsn` |
| `InstallBase` | 仅目标 stream 的 `base_lsn + base_manifest_ref` |

日常 Journal 归档不得顺便令 `base_lsn = archived_lsn`。当前 `generation_start_lsn` 用于复制本地 WAL 会话的起点，不是第四个归档水位；frozen generation 仅属于第 3.2 节的旧 checkpoint 工具。`received_lsn`、`applied_lsn`、page cache 进度和上传进度不构成新的权威水位。

### 7.3 RegionEvent

需要长期归档的状态变化使用显式、可版本化的事件：

~~~text
StreamCreated
CommitWal
BaseInstalled
BranchCreated
SnapshotPinned
SnapshotReleased
RetentionPolicyChanged
GcFloorAdvanced
GcBatchAuthorized
GcBatchCompleted
JobPinned
JobReleased
RequestCompleted
ReceiptExpiryAdvanced
RestoreCutover
TimelineDeleteRequested
TimelineDeletionFinalized
DatabaseDeleteRequested
DatabaseDeleteCancelled
DatabaseDeletionFinalized
PlacementCutover
DatabaseImported
PlacementHistoryReleased
~~~

公共字段至少包括：

~~~text
event_type
event_schema_version
subject_scope  # region | database | timeline
subject_id     # canonical region_id, {tenant_id,db_id}, or stream_id
payload_digest
event_digest
event_payload
~~~

`CommitWal/BaseInstalled/BranchCreated/Snapshot*` 使用 timeline scope；`RequestCompleted/DatabaseDelete*/RestoreCutover/PlacementCutover/DatabaseImported` 使用 database scope；`ReceiptExpiryAdvanced` 使用 region scope。Region recovery-root 等纯归档元数据命令不递归产生 RegionEvent。

`CommitWal` 还包括：

~~~text
previous_lsn / commit_lsn
previous_commit_digest / commit_digest
writer_epoch / placement_epoch / timeline_epoch / active_generation
page_size / db_size_after_commit
完整事务 WAL frames
request_id / request_digest
~~~

一个完整 SQLite 事务是一个 Raft command、一个 RegionEvent 和一个可见性单位。record 内可有许多 page frame，但不存在逐页 ACK 或逐页推进 head 的路径。Snapshot、retention、restore 和 GC floor 的变化也必须进入 RegionEvent；Controller 中的 job 或 policy 副本不能替代这些事件。

`StreamCreated` 创建规范 EmptyBase，初始 `base_lsn = archived_lsn = commit_lsn = 0`。数据库创建、snapshot/branch、retention 缩短、restore、迁移和删除等低频控制面操作会改变恢复或 GC 语义；它们在 Region apply 后先处于 pending，只有对应 RegionEvent 进入已确认 ArchiveCommit 后才向管理 API 返回 durable success。普通 SQL COMMIT 仍只等待 Region/Raft，不等待 S3。

command 在提议前携带 canonical payload、`payload_digest`、准确时间和所有外部 ID。状态机 apply 确定性分配 `region_seq`，并计算：

~~~text
event_digest =
  H(previous_region_event_digest
    || region_seq
    || event_type
    || subject_scope
    || subject_id
    || payload_digest)
~~~

因此 proposer 不需要预知 `region_seq`。状态机 apply 不读取本地时钟、不生成随机数、不访问 S3。非当前 schema/version、长度越界、digest 不一致或状态冲突一律 fail closed。

## 8. 前台提交协议

~~~mermaid
sequenceDiagram
    participant Q as HTTP request
    participant S as SQLite
    participant V as remote VFS
    participant R as Region/Raft

    Q->>S: BEGIN / statements / COMMIT
    S->>V: WAL xWrite(offset, bytes)...
    S->>V: WAL xSync
    V->>V: 固定字节并校验完整 WAL transaction
    V->>R: CommitWal(identity, epochs, previous_lsn, bytes, request_id, digest)
    R->>R: quorum fsync + commit + deterministic apply
    R-->>V: commit_lsn + commit_digest
    V-->>S: SQLITE_OK
    S-->>Q: success + bookmark
~~~

关键规则：

- `xWrite` 可以拆分、覆盖或从任意 offset 写，不能把一次调用当作一帧或一次事务；
- 一次 `xSync` 只接受一个新的完整逻辑提交；FULL-sync 重复 padding 必须识别为同一提交；
- ACK 前校验 stream identity、所有 epoch、前驱 LSN/digest、WAL frame chain、事务大小、数据库几何和 request digest；
- 请求已提交但响应丢失时用相同 `request_id` 查询 receipt；无法确认则停止该 Runtime，禁止盲目重放；
- 单个事务设置明确的编码字节上限；超过限制在进入 Raft 前拒绝；
- 数据库逻辑大小在 VFS、RPC、Region apply、Page Base 构建与读取各层重复校验，不能只依赖 HTTP。

写请求不等待 S3，也不等待 storage compaction。S3 故障时先积累 Region durable backlog，达到未归档时间、字节或磁盘 reserve 阈值后统一背压。

### 8.1 Raft apply 的实际工作量

Raft log 先通过独立顺序日志持久化 entry；状态机每笔提交以一个有界 Journal event 保存 WAL bytes，record 与 event 共享内容，一次内存 redb write transaction 原子更新引用、stream head、receipt 和 last-applied；不按 page 分别 fsync，也不在 apply 重放 SQLite 或生成页面副本。页位置索引只保存 `(page_no, lsn, frame_offset)`，可以异步、可重建；它有自己的内部 indexed cursor。Page Reader 查询必须覆盖索引 cursor 后的已提交尾部，或等待追平，不能把索引尚未包含当成页面不存在。

归档投影按 stream/数据库分别保存，仅重编码本批改变的条目；根摘要使用版本固定的有序摘要树。不要每个事务序列化整个 Region，也不要每次归档重扫全部保留历史。OpenRaft snapshot 包含原子 cut 的元数据、必要 records 和 receipts，使用文件流传输、分批安装，不能沿用把整个 Region 编码成一个 `Vec<u8>` 的实现。[OpenRaft StateMachine API](https://docs.rs/openraft/latest/openraft/storage/trait.RaftStateMachine.html)

64 MiB 只是协议最大单事务，不是吞吐目标。每 Region 的事务 admission 设字节预算和有界排队；测量最大事务对同 Region 小事务的队头阻塞，超出延迟预算时降低租户事务上限或把热点库迁出。不能在未测量时承诺 64 MiB 事务与高 QPS 小事务拥有相同延迟。

## 9. Region Journal 归档

### 9.1 状态流转

~~~text
RegionEvent committed
  -> leader 从 archived_region_seq + 1 读取连续事件
  -> 聚合多个数据库的事件
  -> 构建 immutable Segment
  -> PUT S3 Segment
  -> DecideArchive CAS（Raft 固定下一 revision 的精确内容）
  -> create-if-absent 下一条 immutable ArchiveCommit
  -> ConfirmArchiveCommit CAS
  -> 推进 archived_region_seq / archived_lsn
~~~

Region Archiver 是 leader 后台任务。首发使用一个 Region 一个 lane，采用大小与时间双阈值，任一先到即 flush：

- 目标 Segment 大小初始取 64 MiB，可在 64–128 MiB 范围压测调整；
- 最大等待时间初始取 10 秒，可在 10–30 秒范围压测调整；
- 单个合法事务不跨 Segment 拆开；若事务本身超过目标大小，Segment 可以略大于目标；
- 100,000 个数据库不各自创建 timer 或 worker，只有活跃 Region 的共享 Archiver。

Segment key 由 `region_id/incarnation/lane/first_seq/last_seq/content_digest` 确定。Segment 上传后，Archiver 为下一 `archive_revision` 写一个小型、不可变的 ArchiveCommit：

~~~text
archive_generation / archive_revision
previous_archive_commit_or_recovery_root_digest
region_id / incarnation / lane
first_region_seq / last_region_seq
segment ObjectRef
segment_chain_digest
event_range_digest
stream_summary_root
previous_archived_state_root
archived_state_root_after
format_version
~~~

ArchiveCommit 使用当前 archive generation 内确定的 revision key 和 create-if-absent，但内容唯一性先由 `DecideArchive` 的 Raft CAS 决定。命令验证连续事件范围和所有摘要后持久保存精确的待发布 bytes；同一 Region 至多一个 pending revision。只有这一决定成功后才允许写 ArchiveCommit。换主后必须继续发布同一 bytes，不能另选 Segment 或取消一个可能已经发布的决定；没有决定的 Segment 只是 orphan。

因此旧、新 leader 对同一 key 的迟到 PUT 只能写相同内容。若回读发现 bytes 不同，视为自身发布协议错误并停止归档，不能采用“谁先 PUT 谁赢”。ArchiveCommit 已发布而 Confirm 未完成时仍可用于灾难恢复，因为其事件已经 Raft 提交。对象读取遵循第 1.1 节的 OSS 信任边界，不增加对象签名或认证密钥。

ArchiveCommit 大小首发硬限制为 1 MiB，只保存 Segment/ObjectRef 与摘要 roots，不内嵌每个 stream 的完整索引；详细 stream summary 位于 Segment footer，Region apply 从本地事件重算。Footer 按第 10 节在发布前验证生成结果，不为 Range GET 另建认证路径。

Segment 可以成为 orphan；ArchiveCommit revision 不能被静默跳过或覆盖。新 leader 从 Raft 的 pending decision 恢复；发布和确认它之后才能决定下一 revision。已有 `DecideCheckpoint/ConfirmPublished` 的实现结构可以复用，但归档不再冻结写入或生成 Page Base。

### 9.2 归档确认

`DecideArchive` 是 Region/Raft 元数据命令，不再递归产生待归档事件。它携带有界的 canonical ArchiveCommit bytes/ref，并必须 CAS 校验 `archive_mode == running`、没有其他 pending decision，以及：

~~~text
expected_archived_region_seq
expected_archive_generation / expected_archive_revision
previous_archive_commit_or_recovery_root_digest
commit.first_region_seq == expected_archived_region_seq + 1
commit.last_region_seq <= current_region_seq
ArchiveCommit key / size / digest / format
Segment key / size / digest / format
Segment previous_segment_or_recovery_root_digest
event_range_digest / stream_summary_root
~~~

Segment 必须覆盖状态机中完全相同的连续 RegionEvent 范围。leader 在提议前验证 Segment 生成结果、上传成功状态以及候选 ArchiveCommit bytes/ref 的一致性。Raft apply 不访问 S3，而是从本地事件摘要重算范围摘要、各 stream 的最后 LSN/digest 与 geometry，并将相同事件重放到 staged archived-state projection；与候选 roots 一致后只保存 pending decision，不推进三水位。WAL bytes 已在 CommitWal 校验并保存，不在 Decide 时重新解析全部页面或生成新 Page Base。

发布者按 pending bytes 写 ArchiveCommit，回读验证后提交 `ConfirmArchiveCommit(decision_digest)`。apply 校验它与 pending 完全相同，原子安装 staged projection、更新归档 cursor/各 stream archived_lsn 并清除 pending。Confirm 本身不重复扫描事件。上传失败时 pending 保留并重试；正常 SQL 提交可继续，受 backlog 配额限制。

archived-state projection 使用 canonical 排序编码，包含数据库/timeline 身份、active generation、placement lineage、三水位、BaseManifest、durable pins、retention/GC floors、deletion 状态，以及按第 15.1 节维护的 request receipt 表和 `receipt_expiry_cutoff`；不包含 leader/term、本地时钟、worker lease、短期长读 pin 或尚未归档的 compaction plan。相同 RegionEvent 前缀必须在任意节点得到相同 state root；receipt 过期只由已重放的 `ReceiptExpiryAdvanced` 推进，不能在构建投影或 checkpoint 时按本机时间过滤。

只有 Confirm apply 成功后，在线 Region 才推进 `archive_revision`、`archived_region_seq` 和各 stream `archived_lsn`。S3 ArchiveCommit 链是 Region 全毁后的恢复权威；Region 水位不得早于该链。Raft confirm 失败但 ArchiveCommit 已存在时，新 leader 必须完成相同 decision/revision。

当前 archive generation 的 orphan Segment 不物理删除；至少等 generation 已封闭且确认没有 pending decision 后才扫描回收，避免 Segment PUT 与 DecideArchive 之间被 GC。RecoveryRoot 构建使用 BeginRecoveryRollover 登记的输出 namespace pin，覆盖 Index/Checkpoint/Anchor 从上传到安装的整个时间段。

Archive Index 和 Region State Checkpoint 只是从权威 ArchiveCommit 链派生的恢复加速对象，使用完整发布协议：

1. 完成已有 pending archive 后提交 `BeginRecoveryRollover` Raft CAS：要求 pending 为空，固定已确认的 `gG/rN`，持久设置 `archive_mode = rollover_prepared`，拒绝后续 DecideArchive；前台仍可提交。并发 Decide/Begin 由 Raft 顺序决定胜负。暂停不能只靠进程内锁，否则换主或迟到 Archiver 可越过 cut；
2. Archive Index 只描述不晚于 `rN` 的 commit/segment 链；
3. Region State Checkpoint 只重放到 `rN.last_region_seq`，包含该 cut 的完整 receipt 表与 expiry cutoff，不得混入尚未归档的 live state，其 canonical state root 必须等于 `rN.archived_state_root_after`；
4. PUT 两个不可变对象；
5. 在固定 key `checkpoint-anchors/gG-rN.anchor` create-if-absent 写 `CheckpointAnchor(gG, rN, archive_commit_digest, archived_state_root, index_ref, state_checkpoint_ref)`；
6. Region 用 `PrepareRecoveryRoot` CAS 将精确 root bytes/ref 绑定到此前固定的 cut；只有这个决定允许后续外部 root 发布，并保持旧 generation quiesced；
7. create-if-absent 写不可变 `recovery-roots/g<G+1>.root`，内容引用 CheckpointAnchor、previous recovery-root digest 和新的 generation ID；
8. 以对象存储条件写 CAS 更新固定 discovery pointer `refs/RECOVERY_ROOT.json`，要求旧 generation/ETag 精确匹配；回读验证后同步缓存到 Controller；
9. Region 提交 `ActivateRecoveryRoot` CAS，设置 `archive_generation = G+1, archive_revision = 0`，保留 `archived_region_seq`，并让新 generation 的 `r1` 从 recovery-root digest 接续；清除 pending root，设置 mode=running 后恢复 Archiver；
10. 只有 Activate 成功后，旧 generation 才进入 GC 候选，且仍受 PITR、branch/snapshot 和 Segment roots 约束。

`RECOVERY_ROOT` 是带单调 generation 和 previous-root digest 的发现指针；其指向的 immutable RecoveryRoot/CheckpointAnchor 固定恢复 cut 和状态引用。`CURRENT` 仍可作为最新 anchor 的性能提示，但不参与 root CAS 或删除授权。

RecoveryRoot wrapper 明确把恢复后的 active archive generation 设为 `G+1/r0`；State Checkpoint 中记录的 `gG/rN` 只用于验证 cut。这样即使进程在 pointer CAS 后、Region Activate 前全部丢失，恢复也不会回到旧 generation 继续写。

正常恢复必须 GET `RECOVERY_ROOT`，Controller 缓存只作提示；旧缓存不能证明自己是最新根。校验 root/anchor 的 identity、generation、引用和 state root 后读取当前 generation 的连续 ArchiveCommit；不要求下载已合法 GC 的整条前驱链。初始 generation 尚无 CheckpointAnchor 时从确定的 `g0/r1, r2, ...` 顺序 GET。仅在顺序探测下一 revision 时，确定的 NotFound 才表示链尾；超时/403/5xx 不得当作结束。已经被采用的 ObjectRef 指向缺失对象时是自身发布或 GC 错误，必须停止恢复，不能回退。pointer 缺失/格式错误时进入离线恢复，LIST immutable roots 并验证选择；不能因为缓存较旧而恢复一个旧前缀后直接开放写入。

这一链尾规则依赖两个程序不变量：当前 generation 的 ArchiveCommit 一律不 GC，且只有前一 revision 发布并确认后才能发布下一 revision。旧 generation 只能在 RecoveryRoot 完成条件发布和 Activate 后按历史 roots 回收。不增加 archive-tip 指针或第二套 revision 权威；用归档/GC 候选校验和故障测试防止我们自己的跳号或误删。

Region 的本地 Journal 副本、页面读取所用 WAL records、request receipts 和 Raft log 分别控制清理。仅供归档的 Journal rows 在 ArchiveCommit 已发布、Confirm 已原子持久化 cursor 和清理边界后即可分批删除；不要求每批强制生成 snapshot。snapshot 保存归档 anchor 和其后的 Journal 尾部，Raft log 则继续由 OpenRaft 的 snapshot/purge 协议保留到安全替代。对于页面读取所用的 WAL records，仍必须确保没有固定 ReadView 依赖待删 rows；切换到 S3 前，先为同一 snapshot LSN 建立新的完整读计划，再释放旧 pin，不能用“已经归档”掩盖读取空洞。idle Runtime 应关闭并释放 view，避免冷库永久 pin 本地 tail。有效期内的 receipt 保留在独立本地表中，按第 15.1 节的复制 cutoff 清理；snapshot 必须保留必要 receipts 和尚未归档的事件。任何本地归档源数据清理都不能早于对应 ArchiveCommit 的确认。

### 9.3 整个 Region 丢失后的写入恢复

普通换主使用原 Raft group；只有明确宣布 group 永久丢失时才执行 S3 灾难恢复。Controller 必须先 fence 旧 group 的路由/凭据与 writer，分配全新的 `region_incarnation`。离线固定旧 incarnation 的恢复 cut，校验连续链后，将恢复状态、旧历史 roots 和选定 cut 固定到新 incarnation 的初始恢复根；该根持久发布后才开放写入。新提交写新 incarnation prefix，旧主机复活也不能竞争新 revision 或改变已选定恢复 cut。旧 incarnation 在 cut 后迟到的完整事务不自动合入新历史。

Controller 的 Region registry/incarnation 分配必须有线性一致 CAS（首发可复用现有 Meta Raft group）；不能用进程缓存分配。仅有签名或 epoch 字段不会自动隔离仍持有有效写入凭据的旧集群。

Meta group 自身也需要流式 snapshot、独立备份和恢复演练。首发 Region roster 是有版本的集群部署配置，新增 Region 必须先持久登记到可恢复的配置/备份，再允许创建数据库。Meta 丢失时，从这个 roster 获取各 Region 的恢复根并重建数据库路由；从所有已知来源的最大 incarnation/placement 加一分配新 fence，不能把 Meta 当空集群重新 bootstrap。若 roster 也丢失则进入离线发现流程，不承诺无 LIST 自动恢复整个未知集群。

## 10. Region Segment 格式

跨数据库物理聚合只发生在 Journal Segment。一个 Segment 的逻辑结构为：

~~~text
Header
  magic / object type / format_version
  region_id / incarnation / lane
  first_region_seq / last_region_seq
  previous_segment_or_recovery_root_digest
  body/footer offsets

Body
  independently compressed and checksummed blocks
  each block groups one stream's contiguous events or event ranges
  transaction boundary remains atomic

Footer
  region_seq -> event/block location
  stream -> min/max commit_lsn + byte extents
  (stream, page_no, commit_lsn) -> block/frame location
  transaction boundaries
  db_size_after_commit / truncate fences
  block codec / offset / stored length / plain length / checksum
  footer digest
~~~

整个 Segment 不能压成一个不可随机读取的压缩流。每个 block 都必须能独立 Range GET、解压和校验，避免读取一个冷页面就下载 64–128 MiB。

Footer 既服务恢复顺序扫描，也服务固定 LSN 的页面查找。实现可以增加 Bloom filter 或分层 index，但它们只能优化 miss，不能改变事务边界或校验规则。

发布前由 builder 使用解码器检查 Segment Header/Footer/blocks 与本批已接受的 RegionEvent 一致：identity 和序号范围正确，每个 extent/index 的 offset 与长度合法且指向对应 stream/page/LSN，事务边界、geometry 和 truncate fence 完整。摘要只用于一致性比较，不能替代这些结构与输入对应关系的验证。Range 读取直接使用该不可变 Footer 的 block descriptor，不增加 Footer 签名、Merkle proof 或独立认证对象。

Header、Footer、block count、event count、stream count 和所有 offset 都有格式硬上限。首发 Footer 上限 8 MiB；预测下一个 event 会使 Footer 或任一计数超限时提前 flush，单个事务本身仍保持原子。Reader 先读取固定 trailer 得到 footer offset/length，再做有界 Range GET。

## 11. Page Base 与存储层 Compaction

### 11.1 页面对象

当前 64 页一个 256 KiB 对象会让 100 GiB 数据库产生约 409,600 个 page object，不作为最终布局。

目标布局分为两层：

- **logical page chunk**：当前固定 64 KiB，即 16 个 4 KiB 页面；尾 chunk 可以更小；
- **physical page bundle**：目标约 64 MiB，可在 64–128 MiB 范围调整；
- 一个 bundle 可以装同一数据库/timeline 的多个、不连续 dirty chunks；
- 每个 chunk 独立 checksum，可用 Range GET 读取；当前首版只支持 codec=0 的原始页面，压缩 codec 后置；
- 未修改 chunk 复用旧对象引用；
- dirty chunk 写入带 task output-id 和内容摘要的新 bundle。

Page Index 映射：

~~~text
first_page / page_count
bundle ObjectRef
offset
stored_length / plain_length
codec
checksum
~~~

100 GiB 全量物化约需要 1,600 个 64 MiB bundle，而不是约 409,600 个 256 KiB 对象。实际增量 compaction 只重写 dirty chunks。

BaseManifest 是一条 timeline 在 `base_lsn` 的完整、自包含页面读取图，至少包含：

- stream/timeline identity 和 timeline epoch；
- `base_lsn + commit_digest`；
- page size、logical page count；
- Page Index/ObjectRef 列表；
- 当前 format_version、codec 与 encryption domain；
- canonical manifest digest。

首发 BaseManifest 硬上限 1 MiB，单个 Page Index 硬上限 8 MiB；逻辑页范围通过多个有序 Page Index 分层描述。manifest 和 index 都必须在解析前先检查长度、entry count、range 单调性和算术溢出。

Page bundle、index 和 manifest 均不可变，带内容 digest。Bundle/Index key 同时包含永不复用的 `output_id`（对应创建它的 compaction/fork task）和 digest；Bundle/Index 内容绑定稳定 `db_id` 与 encryption domain，但不编码 Region placement、timeline epoch 或 LSN。BaseManifest 负责将对象绑定到具体 timeline/base。同一数据库的 branch 可复用精确 ObjectRef；不按内容 digest 自动找回曾经 GC 的旧 key。不同数据库之间不共享 Page Base。

### 11.2 分布式 Compaction 协议

~~~text
PlanCompaction
  -> one or more disjoint page-range tasks
  -> workers upload immutable bundle/index objects
  -> finalizer builds immutable BaseManifest
  -> Region/Raft CAS InstallBase
  -> delayed GC
~~~

Compaction Plan 固定：

~~~text
stream / timeline / timeline_epoch
expected_base_lsn / expected_base_manifest_digest
target_lsn <= archived_lsn
target_commit_digest
archive index/root + exact input refs
placement epoch
page ranges
output format / codec / encryption domain
plan fence
~~~

并发规则：

- 不同数据库、timeline 和 branch 可以完全并行；
- 同一个大数据库可由一个 authoritative plan 切成多个互不重叠 page-range task，分发到不同机器；
- 同一 timeline 首发只允许一个 authoritative plan；
- 不允许 range 级部分安装；所有 task 完成后一次安装完整 manifest；
- worker lease 只减少重复计算，不参与正确性；
- worker 只读输入、按有界 page range 流式处理并上传不可变输出，不落完整数据库或完整 `main.db`，永不修改 head、水位或 manifest pointer，也不删除输入；
- 过期或重复 worker 最多产生待延迟清理的 orphan；
- finalizer 生成 canonical、大小有硬上限的 BaseManifest；Page Index 负责承载大规模 page-range 条目，不能让 manifest 随页面数无界增长；
- `InstallBase` command 携带 manifest ObjectRef、有界 canonical manifest bytes，以及已登记 task 的有序输出描述；不能仅凭一个 root hash 声称证明所有 page range 完整；
- Region leader 在提议前以有界 HEAD/Range 读取完整 manifest，验证所有顶层 Page Index；新 task 输出必须存在且 digest 匹配，复用引用必须来自当前已安装 base；
- Raft apply 不访问 S3，根据 plan、canonical manifest 和每个 task 的 `{range, input_root, output_index_ref, output_digest}` 验证：`target_lsn > current_base_lsn`、`target_lsn <= archived_lsn`、commit boundary/digest、identity/epoch、geometry，以及所有 task 的范围恰好覆盖 `[1, logical_page_count]` 且无重叠/空洞。task 数量受 command 上限约束，首发不细分到每页一个 task；
- 上述校验全部通过后，`InstallBase` 才以 CAS 原子替换 `base_lsn + base_manifest_ref`；
- `InstallBase` 产生带新 `region_seq` 的 `BaseInstalled` 事件。

旧输入只有在 `BaseInstalled` 事件本身也进入已确认 ArchiveCommit，且所有 retention、branch、snapshot、restore 和 job pin 都解除后，才允许 GC。

这些验证保证结果来源、范围和安装顺序，并不通过摘要证明 worker 算出的每个页面都正确。Compactor 属于可信实现；页面内容正确性由确定性重放、SQLite 差分测试和抽样 scrub 验证。首发由同一 Rust 代码路径在本机执行一个 task；远程执行器复用它，不另写一套页面算法。

首发可以把 compactor 内嵌在 Region 节点，但必须走同一 Plan/Task/Finalize/Install 协议。接口先于完整执行器落地：PageSource 持有固定输入 pin，OutputStore 只能创建 task namespace 的对象，Executor/Finalizer 不得修改水位，Installer 由 Region/Raft 实现。未来改成远程 worker 时只替换 task executor，不改变对象格式或安装状态机。

### 11.3 调度策略

Compaction 不在写 ACK 路径，也不是写入继续的强制 generation 门槛。调度器按恢复成本和资源预算排队，至少观测：

~~~text
archived_wal_bytes_since_base >= estimated_live_database_bytes
~~~

同时考虑：

- S3 Journal 层数与 Range GET 数；
- 最老未物化日志年龄；
- 预计恢复字节和恢复时间；
- 热点读取放大；
- Region、S3 和 worker 的 I/O/CPU 预算；
- 管理面显式发起的高优先级 compaction。

还必须周期性扫描长期不再写入的冷库：如果它的一小段日志仍依赖旧 base，就会把整个共享 Segment 留住。按可释放 Segment 字节优先为冷库补基线；不能只让活跃库触发 compaction。冷库任务使用独立限额，避免 10 万库同时生成小 bundle。首发不做跨库 Page Bundle，因此小库基线仍有至少一份对象/索引开销，容量模型必须保留这一项。

## 12. S3 物理布局与格式契约

~~~text
granatum/v1/<cluster-id>/
  regions/<region-id>/<incarnation>/
    journal/<lane-id>/g<archive-generation>/
      segments/
        <first-region-seq>-<last-region-seq>-<sha256>.segment
      archive-commits/
        r<archive-revision>.commit
    archive-indexes/
      <end-archive-revision>-<sha256>.index
    state-checkpoints/
      <end-archive-revision>-<sha256>.snapshot
    checkpoint-anchors/
      g<archive-generation>-r<archive-revision>.anchor
    recovery-roots/
      g<recovery-root-generation>.root
    refs/
      RECOVERY_ROOT.json
      CURRENT.json

  databases/<stable-db-id>/
    control-roots/
      <sha256>.database-root
    objects/
      page-bundles/<output-id>/<sha256>.bundle
      page-indexes/<output-id>/<sha256>.index
    timelines/<timeline-id>/
      manifests/
        <base-lsn>-<output-id>-<sha256>.manifest
~~~

原则：

- Region Journal 跨数据库；Page Bundle/Index/Manifest 只属于一个数据库；
- 数据库对象路径不包含当前 Region placement，迁移后旧对象仍可引用；
- 路径只用于组织，manifest/segment 内的精确 ObjectRef 才是引用；
- 所有不可变对象使用 create-if-absent；key 冲突必须回读并验证 bytes/digest；
- ArchiveCommit revision key 在 archive generation 内使用 create-if-absent，形成不可分叉的恢复链；Segment 的 content-addressed key 本身不代表已被采用；
- `RECOVERY_ROOT.json` 只通过 expected generation/ETag 条件写推进，指向 immutable RecoveryRoot；旧 generation 的迟到 writer 不能把 pointer 回退；
- `CURRENT.json` 可以覆盖，但只用于加速，必须验证其指向的 CheckpointAnchor/ArchiveCommit，绝不作为权威；
- 正常读取和恢复通过 `RECOVERY_ROOT`、CheckpointAnchor、ArchiveCommit、Archive Index 和 manifest 定位，不使用 `LIST`；
- `RECOVERY_ROOT` 缺失或格式错误时才在离线灾难恢复中 LIST immutable RecoveryRoot，LIST 结果仍必须校验 identity、generation chain、对象引用与 state root；Controller 缓存只作候选提示；
- Page 对象不能按当前 Region 目录组织，否则在线迁移会改变对象身份。

公共 `ObjectRef` 至少包含：

~~~text
object_type
format_version
key
size
digest_algorithm / digest
codec
encryption_domain
~~~

Segment、Footer、ArchiveCommit、Archive Index、CheckpointAnchor、RecoveryRoot、DatabaseRootManifest、Page Bundle、Page Index、BaseManifest 和 Region State Checkpoint 各自有一个当前 format_version，只实现该版本的编码与解码。长期格式统一采用明确字段顺序、固定字节序整数、长度前缀和排序列表的规范二进制编码，沿用现有 WAL record 手工编码方式；实现前逐字段固定 schema 和 golden vectors，不再保留“TLV 或 Protobuf”未定选项。格式变更直接替换当前 schema 并更新版本；非当前版本、未知字段或非 canonical 编码一律拒绝，不增加旧版本 reader、转换器或 feature-bit 协商。

DatabaseRootManifest 与对应 ImportDatabase event payload 首发硬上限为 8 MiB；平台必须限制单数据库 timeline/snapshot/pin 数量，不能让控制面 metadata 绕过 RPC/Raft 上限。需要提升规模时先增加有根摘要的分层格式，不能临时改成只传不可验证外部引用。

ArchiveCommit/CheckpointAnchor/RecoveryRoot 不包含对象认证 algorithm/key ID/tag，不需要对象认证专用 KMS。保留 canonical digest、identity、generation 和条件发布检查，约束我们自己的编码与并发发布；digest 不承担防篡改证明。

S3 后端必须提供 HEAD/Stat、字节 Range GET、PUT 后强 read-after-write、稳定 NotFound、create-if-absent、按 ETag/version 的 conditional replace，以及可分类的 timeout/限流错误。若后端不能可靠执行 `RECOVERY_ROOT` 的条件替换，就不满足生产存储契约，不能用 OpenDAL 抽象掩盖差异。上线每一种 S3/OSS 兼容后端前都运行 capability probe。

完整小对象读取按父 ObjectRef 的 size 限制响应流，复核实际长度和整体 digest；HEAD 只用于未知长度对象或诊断，不要求每个 page GET 前再做一次 HEAD。大对象 Range GET 检查对象身份/格式、Footer 中 descriptor 的 offset/length、Content-Range 和实际响应长度；已有 block checksum 可保留用于排错，但不要求从 ArchiveCommit 到 Footer/blocks 的认证信任链。单个 Range 的 bytes 不能校验整个对象的 SHA-256，不为此下载整个 Segment/Bundle。整体 digest 在生成/上传时计算，完整读取时可比较。后端忽略 Range 时在响应流达到上限立即终止，不能先无界接收再判断。

## 13. 页面读取与本地缓存

一次读事务固定：

~~~text
{stream_id, timeline_epoch, snapshot_lsn, commit_digest}
~~~

页面解析由三层组成：

~~~text
retained BaseManifest at base_lsn
  + ArchiveCommit-selected S3 Region Segments in (base_lsn, min(snapshot_lsn, archived_lsn)]
  + Region live tail in (archived_lsn, snapshot_lsn]
~~~

Page Reader 对每个 page number 查找不晚于 `snapshot_lsn` 的最新 frame，并应用 `db_size_after_commit` 和 truncate fence；不存在 overlay 时回落到 BaseManifest 指向的 chunk。一次 SQLite 读事务内 snapshot 不得漂移。

读取历史 LSN 时选择不晚于目标位置的 retained base，而不是强行使用可能晚于目标的当前 base。30 天窗口边界之前至少保留一个可作为恢复起点的 base。

### 13.1 页定位索引与读取上限

Segment footer 只解决“在一个对象内查找”，不能让每个冷页遍历 30 天所有 Segment。首发增加以下派生索引，全部可从权威链重建：

- Region 本地有按 `(stream_id, first_lsn)` 排序的 Segment extent 目录，记录 LSN 范围、精确 Segment ref 和 footer ref；ConfirmArchiveCommit 原子登记本批目录，不能遍历其他数据库的对象寻找一页。
- extent 带固定大小的页号范围/Bloom/最小 db_size 摘要；本地确认既无 frame 也无相关 truncate fence 后可跳过远程 footer。摘要不能用来推导页面内容或直接断言页面不存在，Bloom 饱和时必须退回精确读取。
- Archive Index 把该目录分成有界有序索引块，RecoveryRoot 引用其根；恢复加载索引后只补根之后的 ArchiveCommit。root rollover 至少按尾部对象数和恢复字节触发，不能等到数月后才生成一次。
- 一个 ReadView 固定 base、目标 LSN、archive cut 和 extent 目录版本。Region 返回有界分页的只读描述，Page Reader 逆序查询相关 footer，找到最新 page frame 后停止；truncate fences 必须一起查询。GC pin 保护精确 view/输入，不能分别读取会漂移的三水位。
- 先用这种简单目录和 footer cache；历史目录分批遍历、命中页面即停止，单次 Range、缓存和并发保持有界，不因历史 Segment 数或累计读取量达到固定值而拒绝读取。冷读放大和旧日志年龄用于提高 compaction 优先级，不能把未完成 compaction 作为数据不可读的理由。
- 保留窗口边界和窗口内 base 的生成频率应控制回放成本；历史查询可使用较低优先级的异步恢复，并支持请求超时/取消，不能用固定历史扫描量代替正常的数据读取。

这使首发无需实现完整远程页版本 B-tree。若压力测试仍无法满足冷读延迟，再增加层级页索引；对象格式允许扩展索引，不改变 WAL 数据。64 KiB chunk 对单页读取存在最高约 16 倍未压缩读取放大，64 MiB bundle 只减少对象数量，不自动减少 Range GET QPS；必须测冷随机读并评估更小的独立压缩 block。

本地只允许：

- 固定容量 page/chunk cache；
- WAL staging 与 SHM；
- 有配额 TEMP；
- 小型、可校验的 index/footer cache；
- 可删除的上传/下载 scratch。

缓存 key 必须包含 stream、timeline、epoch、page/chunk、LSN 或 object digest，避免迁移、restore 和 branch 后读到旧页。缓存 checksum 错误按 miss 处理并重新取远端；发现权威对象不符合格式、引用或索引不变量时，按自身写入错误停止使用并排查，不能跳过错误对象后继续写入。

## 14. 本地物理布局

~~~text
<node-root>/
  node.lock
  keeper/
    host.lock
    node.json                 # 显式多节点配置的本机身份
    meta/state.raft
    meta/state.checkpoint
    regions/<region-id>/state.raft
    regions/<region-id>/state.checkpoint
  scratch/
    streams/<stream-hash[0:2]>/<stream-hash>/
      identity.json
      compute/
        main.anchor
        main.anchor-wal
        main.anchor-shm
      cache/
        pages.data
        blocks.data
      temp/
      upload/
~~~

- `keeper/**/state.raft` 和 `state.checkpoint` 是本节点的持久日志和恢复基线，不能当缓存驱逐；
- 未归档 RegionEvent 只保留到 S3 确认和安全清理所需的有界期限；
- `main.anchor` 只是 VFS handle 的锚点，不是数据库镜像，MAIN write/truncate 被拒绝；
- WAL/SHM/cache/temp/upload scratch 可删除并从 Region/S3 重建；
- identity marker 精确绑定 stream 和 placement，目录冲突或 symlink 直接拒绝；
- idle eviction 只删除已知 scratch 子目录，不递归删除未知路径；
- 任何门禁发现 `<stream-root>/page-server/main.db` 或其他完整数据库物化都必须失败。

Region Archiver 的连续 cursor、ArchiveCommit 确认和 compaction plan 权威状态在 Raft，不在 scratch 创建第二套意图文件。

## 15. HTTP、事务与读扩展

核心 SQL 端点：

~~~http
POST /v1/databases/{db_id}/sql
Authorization: Bearer ...
Idempotency-Key: optional-for-read-required-for-retryable-write
Content-Type: application/json

{
  "statements": [
    {"sql": "UPDATE account SET balance = balance - ? WHERE id = ?", "params": [10, 7]},
    {"sql": "SELECT balance FROM account WHERE id = ?", "params": [7]}
  ],
  "mode": "write",
  "min_bookmark": null
}
~~~

一次请求在服务端开启事务，全部语句成功后 COMMIT；提交前任一语句失败则 ROLLBACK。提交结果未知时返回明确的 outcome-unknown，不能承诺已经回滚；请求结束后不保留事务句柄。用户 SQL 不能提交/回滚服务端外层事务，BEGIN/COMMIT/END/ROLLBACK 由 authorizer 拒绝；受控的嵌套 SAVEPOINT/ROLLBACK TO/RELEASE 可以支持，不能引用平台保留的名字。所有结果在 COMMIT 成功前有界缓冲，禁止提前把 RETURNING 或成功响应流给客户端。

`mode` 用于路由和权限检查；read connection 设置 query_only 并使用 authorizer 限制可写操作/扩展，不能只信任字符串或 `sqlite3_stmt_readonly()`。存储持久性仍由 WAL 决定。[SQLite stmt_readonly 的边界](https://www.sqlite.org/c3ref/stmt_readonly.html)

### 15.1 有界幂等 receipt

HTTP 幂等键必须在执行 SQL **之前**按 `{tenant_id, db_id, request_id}` 查重，并将 SQL/参数的规范请求 digest 绑定到 WAL 提交 receipt；同 key 不同 digest 拒绝。同 key 并发请求按库串行，已提交只返回原 bookmark/已提交状态，不重新执行 SQL，也不重新求值原 RETURNING。首发不承诺重发原结果集。

首发重试窗口固定为请求创建起 1 小时。键包含不可在重试时改写的创建时间，请求首次进入时检查允许的时钟偏差，拒绝用超前时间绕过窗口；同一键的重试不能续期。过期键返回 `IdempotencyExpired`，不能当作新写执行。请求键、digest 和有效期在 Region 也必须校验，不能只依赖 Compute；leader 在提议前检查服务端时间，apply 仅使用命令中固定的请求时间与有效期，以及已复制的 expiry cutoff。

receipt 是 Region 状态机中的有界小记录，字段为 `{tenant_id, db_id, request_id, request_digest, completed_region_seq, completed_status, bookmark, expires_at}`。有 WAL 的请求在 `CommitWal` 的同一次 apply/redb transaction 中原子写入事务和 receipt。没有产生 WAL 的可重试请求（例如 UPDATE 匹配零行）通过 `RequestCompleted` 原子记录完成状态；该事件只增加 region_seq，不增加 timeline commit_lsn。两种 receipt 都随 RegionEvent 归档，普通请求完成只等待 Raft，不额外等待 S3。

每 Region 配置 receipt 条目数和 canonical 编码字节数双硬上限，计入节点预算及 256 MiB State Checkpoint 上限，并为其他元数据预留空间。执行 SQL 前做容量 admission；Raft apply 在接受新事务或 `RequestCompleted` 前再次原子校验预算，不足则拒绝整个命令，不能先提交事务再丢 receipt。重试命中已有记录不占新额度。不得通过淘汰仍有效的 receipt 腾空间；跨库并发导致 admission 后预算不足时，当前事务失败并回滚。

过期清理通过 `ReceiptExpiryAdvanced(cutoff)` Region 命令推进单调 `receipt_expiry_cutoff`。leader 提议前检查 cutoff 不超过当前允许的服务端时间，apply 只使用命令中的值，确定性删除 `expires_at <= cutoff` 的记录；archived-state projection 只在重放到同一事件时执行同一清理。复用 Region 共享维护调度，不增加每库 timer；不得在副本、checkpoint builder 或恢复过程中按本机时钟单独裁剪 receipt。请求是否仍可重试还要检查请求时间和有效期，不能因为清理尚未推进就接受过期键；`expires_at <= receipt_expiry_cutoff` 的键始终过期，不能因新 leader 时钟回拨重新执行。

OpenRaft snapshot 和 S3 Region State Checkpoint 都保存各自 cut 的完整 receipt 表与 expiry cutoff。S3-only 恢复先加载 checkpoint 中的表，再按顺序重放之后的 `CommitWal/RequestCompleted/ReceiptExpiryAdvanced`；恢复完成后直接查询 Region 本地表。不建立独立 S3 request 索引，不在每次重试时查询 S3，也不为 receipt 创建独立对象或服务。

Journal Segment 删除前，仍有效的 receipt 必须已被当前 RecoveryRoot 引用的 State Checkpoint 覆盖；或者其过期清理事件已经归档，并被所保留的 checkpoint/replay 路径覆盖。receipt 的保留独立于页面 PITR floor，Page Base 不包含 receipt。单节点永久丢失未归档尾部时，receipt 与事务一起丢失，不能承诺跨该数据丢失窗口的 exactly-once。

### 15.2 Bookmark 与读扩展

写响应返回：

~~~text
bookmark = {
  db_id,
  timeline_id,
  timeline_epoch,
  commit_lsn,
  commit_digest,
  authentication_tag
}
~~~

bookmark 使用服务端密钥认证，客户端不能伪造 identity、LSN 或 digest。读请求可携带 `min_bookmark`。Reader 先验证认证、数据库/timeline/epoch，再验证“该 timeline 在 bookmark 指定 LSN 的真实 digest 等于 `commit_digest`”；当 Reader 已经前进到更高 LSN 时，不能拿当前 head digest 与旧 bookmark digest 直接比较。只有在：

~~~text
visible_lsn >= min_bookmark.commit_lsn
and bookmark position is a verified ancestor of visible_lsn
~~~

时才能执行，否则等待、转发 writer/primary，或返回明确的副本滞后错误。当前 active timeline 与 bookmark 不同则返回 timeline mismatch；只有显式历史/branch 端点可以读取旧 timeline。未来允许 Reader 预取未确认 WAL 时，要分别维护 `received_lsn` 和 `visible_lsn`；未获 quorum 的数据即使已经收到，也不能被 SQLite 看见。

HTTP 层限制 SQL bytes、参数/值大小、语句数、VM steps、执行时间、WAL、TEMP、结果行/bytes 和断连取消。写请求按库串行；读请求固定 snapshot。Reader 全部使用可淘汰缓存，因此可以横向增加；热点单库最终仍受 S3、Region tail、网络和 cache 命中率限制，不能宣称无限扩展。

bookmark 的验证索引有保留期，不能为永久有效的任意旧 LSN 验证暗中永久保存全部事务。低于历史/receipt 可验证下界的 bookmark 返回 `BookmarkExpired`；current timeline 身份仍有效不代表旧 digest 仍可查证。普通新请求可以不带旧 bookmark 读取当前状态。

管理面可以提供显式 compaction：

~~~http
POST /v1/admin/databases/{db_id}/compactions
Idempotency-Key: required
~~~

它只提高任务优先级，不改变写入持久协议。

## 16. 100,000 库、Region 与控制面

### 16.1 Region 规模

- 创建数据库时 Controller 分配 `region_id`；
- 一个 Region 承载数百到数千个注册库，具体由 WAL MB/s、Raft apply、state size、恢复时间和压测决定；
- 100,000 是注册规模，不是同时活跃规模；
- idle 库只占 Controller 路由、Region 紧凑 stream head 和 S3 metadata，不占 Runtime、FD、连接、timer 或 page cache；
- 热点数据库可以在线迁到独立 Region；
- 一个节点可承载多个 Region，但所有 Region 共享节点总内存、磁盘、FD、S3 QPS 和后台 worker 预算。

RuntimeManager 共享 Tokio runtime、TCP endpoint 和 Region connection registry。同一 stream 并发 acquire 只创建一个 Runtime；live lease pin 住 Runtime；超预算只淘汰无 lease 的 LRU。

### 16.2 S3 QPS 与对象数量

Region 跨库 Segment 将 PUT 数从“每事务/每库”变成“聚合字节/Segment 大小 + 活跃 Region 的超时 flush”：

~~~text
steady_state_segment_put_qps
  ≈ aggregate_archived_bytes_per_second / target_segment_bytes

low_traffic_timer_put_qps
  <= 2 * active_regions / flush_interval_seconds
~~~

系数 2 表示每批至少有一个 Segment PUT 和一个 ArchiveCommit PUT。例如 100 个活跃 Region、10 秒最大等待时间，低流量约为 10 个 Segment PUT/s 加 10 个 ArchiveCommit PUT/s，而不是 100,000 个数据库各自定时 PUT。这个数字**不是总 S3 QPS**；Archive Index/CheckpointAnchor/RecoveryRoot、pointer CAS、compaction bundle/index/manifest、冷读 GET、GC DELETE 和高流量 size-trigger flush 必须分别预算和限流。

对象数量主要由以下因素决定：

- Region Journal 总字节 / Segment 大小；
- ArchiveCommit 数量与被采用的 Segment 数量一一对应；
- compaction 次数与 dirty page chunks；
- retained BaseManifest、Archive Index/CheckpointAnchor/RecoveryRoot 和历史窗口；
- orphan/grace period。

不按页、事务或数据库 timer 一比一创建对象。100 GiB 全量 Page Base 约 1,600 个 64 MiB bundle。正常路径不调用 `LIST`；主要 QPS 风险是冷读 Range GET、Segment PUT、compaction PUT 和 GC DELETE。

最低预上线容量门禁采用一套明确的工程测试 profile，而不是用“目标负载”代替数字：

- 100,000 个注册数据库，分布到约 100 个 Region；注册库从 10,000 增长到 100,000、活跃负载不变时，提交/读取 P99 回退不得超过 20%；
- 集群同时 2,000 个 active Runtime、500 个持续 writer、5,000 个并发 read request；
- 分别进行聚合 100 MiB/s WAL 和 5,000 commits/s 的测试，再按真实业务混合负载连续 soak 72 小时；
- 注入 S3 429、超时和 30 分钟不可用，必须在 durable reserve 耗尽前稳定背压，恢复后 archive cursor 无空洞；
- 单 Region State Checkpoint 硬限制 256 MiB（含 receipt 表）、使用流式生成/安装；receipt admission 的条目/字节预算必须在本 profile 下固定并验证，不能靠丢弃有效 receipt 达标；从 RecoveryRoot/CheckpointAnchor 恢复一个含 1,000 个注册 stream 的 Region 在 15 分钟内完成；
- 分别记录 Segment、ArchiveCommit、index/anchor、compaction、GET 和 DELETE QPS，不用 Segment timer 公式冒充总 QPS；
- 实际对象数、存储字节和请求账单必须与按 Segment/Bundle/retention 计算的模型在可解释范围内。

这些是最低工程门禁，不是公开 SLA；真实业务画像更高时提高测试值，不能降低正确性门槛。

上述绝对吞吐值是待压测目标，不是已经测出的容量。报告必须同时固定节点数、CPU/内存/磁盘、网络、事务大小分布、活跃库分布、缓存冷热和 S3 延迟；分别跑 100 MiB/s 字节压力和 5,000 commits/s 小事务压力，不能用其中一个替代另一个。100 MiB/s 持续 30 分钟会产生约 176 GiB 的逻辑未归档 WAL；3 副本至少约 527 GiB，另计 Raft log、内存 payload、索引、snapshot 和磁盘 reserve。当前实现的 128 MiB 未归档积压预算会提前背压，不能宣称能在内存中撑满 30 分钟。

100 个持续活跃 Region 每 10 秒归档一批，30 天仍约有 2,592 万个 Segment 加 2,592 万个 ArchiveCommit；跨库打包降低 QPS，但不能称对象数量很小。空 Region 不发空批。归档小对象、GC 枚举、DELETE 批处理及恢复索引轮转都要计入成本。首发允许限速后台 LIST/Inventory 发现 orphan；禁止 LIST 的范围是正常提交、查询和常规恢复，不是所有维护作业。

### 16.3 外部数据库使用边界

首发复用当前 Meta Raft group 做 Region registry、数据库路由、incarnation/placement 分配及低频控制任务；Controller 是其 API 和缓存。不要在同一版本再加入 PostgreSQL 作为第二个路由权威。选择 Meta group 是复用现有工程，不意味着每个 SQL 请求访问 Meta。

以后若运维查询/任务规模确有需要，外部 PostgreSQL 可以用于以下投影和任务记录：

- `db_id -> region_id, placement_epoch, active_timeline/active_generation` 的路由副本；
- Region 成员、leader hint、incarnation 和 route revision；
- 租户、配额、保留/加密策略和生命周期；
- 创建、删除、迁移、compaction 和 GC job；
- worker lease、重试与操作审计；
- Region 已确认且可验证的恢复 anchor 缓存。

它不得保存或自行推进：

- stream head 和三水位；
- commit/manifest 安装权威；
- WAL 事务真相；
- 逐页状态或逐对象引用计数。

查询热路径不依赖中心 PostgreSQL。10 万库不做每库固定频率 heartbeat，改为 Region 聚合上报，只对活跃库记录必要变化。

### 16.4 手动在线迁移

数据库可以通过有界 cutover 暂停手动迁移 Region，不复制完整数据库，也不要求先 compact 到迁移点。为避免引入跨 Region ephemeral read-pin 协议，首发在 cutover 前排空旧读：

1. Controller 创建 migration job，并为目标 Region 预留新的 `placement_epoch`；
2. 源 Region 生成预迁移 root 摘要供目标预取页面/索引；它只用于预热，不是最终 cutover 状态；
3. 进入短暂 cutover 屏障：停止接收该数据库的新读写，撤销并 fence 所有 writer，等待已有读事务在 deadline 内结束，超时则取消；确认源 Region 已无 ephemeral read/scrub pin 后，固定每条可写 timeline 的 cutover LSN，并把此前相关 RegionEvent 归档到 S3；
4. 源 Region 根据 cutover 后固定状态构建并上传 immutable `DatabaseRootManifest`。它描述目标将安装的状态：`active_timeline_id/active_generation`、全部 retained timelines 的三水位/base、追加本次迁移后的 placement lineage、新 placement epoch、snapshot/branch pins、retention/GC floors、数据库 page root generation、该数据库仍保留的 receipts/expiry cutoff 和源 ArchiveCommit anchors。receipt 与目标 Region 的预算以及既有 8 MiB root/command 上限不兼容时，延迟或拒绝迁移，不能丢记录或临时引入外部 request 索引。随后提交数据库级 `PlacementCutover`；事件携带有界 canonical root bytes、ObjectRef、`{migration_id, database_root_digest, source/target_region, old/new placement_epoch, archive_anchors}`，并立即 flush/确认 ArchiveCommit；
5. 目标 Region leader 有界读取并验证 object，`ImportDatabase` command 携带同一 canonical root bytes（硬上限 8 MiB）并以 CAS 安装完整 root set 和有序 placement lineage，只接受新的 placement/writer epoch；apply 不访问 S3。它产生同一 `migration_id/database_root_digest` 的 `DatabaseImported` 事件，因此目标在下一次 State Checkpoint 前全毁也能从事件重放完整导入；
6. 目标 Region 对 `DatabaseImported` 触发立即 flush；保持源写入 fenced，直到该事件进入目标 Region 的已确认 ArchiveCommit。Controller 随后原子发布数据库级新路由并恢复读写；
7. 旧 Region 为迁移前的共享 Journal extents 保留 remote-retention pin。目标 Region 以后推进历史 floor 时产生 `PlacementHistoryReleased` 事件，Controller 将其提交到源 Region；源 Region 只有在该 release 被两侧状态验证并归档后，才能从 Region 级 Journal GC roots 移除对应 extent。

Page Base 路径只含稳定 `db_id/timeline_id`，迁移不复制或改名页面对象。迁移后的 timeline 日志可能跨越多个 Region prefix，Page Reader 根据有序 placement lineage 和每段 archive anchor 查找。新的 Page Base 安装到 cutover 之后且保留窗口过期，只是释放旧 extent 的前提之一，不能绕过双边 release 协议。

DatabaseRootManifest 从源 `PlacementCutover` 提议前起就是 source/target migration pin；至少保留到目标 `DatabaseImported` 已归档且后续 RecoveryRoot 覆盖导入状态。失败或重复迁移只能产生经 grace period 清理的 immutable orphan root。

源 `PlacementCutover` 前可以取消；其归档后只允许继续向目标完成或通过新的、更高 epoch 迁回，不能超时解冻旧 writer。目标收到重复 Import 时必须按 migration ID/root digest 幂等。源数据库生命周期状态和迁移 fence 必须在 S3 重放后仍然成立。整个迁移期间冻结 branch/restore/retention/compaction install 和 Page GC，精确移交 GC 所有权；不接受边迁移边变化 root set。

此功能在基础存储上线后单独开放；cutover 时长包含源/目标 S3 发布，不能预先承诺数秒。管理 API 返回可恢复 job，并暴露停写时长。它不需要双写或跨 Region 分布式事务，但需要以上持久单向状态机及故障测试。

## 17. 时间回溯、Snapshot、Branch 与恢复

数据库当前状态只要用户不删除就永久保留；历史窗口默认 30 天，可按租户配置。

### 17.1 时间回溯

时间只是选择 LSN 的索引，`region_seq/commit_lsn/digest` 才是顺序与完整性依据。不能使用 S3 object mtime 推断历史。RegionEvent 携带提议者时间，apply 确定性取 `max(previous_commit_time, proposed_time)` 形成非递减服务端提交时间；同时间取不晚于目标的最后 LSN。leader 对明显超前时间拒绝服务并告警，保留期计算留时钟误差余量。时间回溯按该服务端时间定义，不承诺真实物理时钟的绝对精度。

历史操作先解析得到 `{timeline_id, target_lsn, target_digest}`，并在 Region 中创建 retention pin。目标低于 `min_recoverable_lsn` 时稳定失败，不能先开始读取、后补 pin。Page Reader 选择 `base_lsn <= target_lsn` 的 retained base，再从 S3 Journal 重放到目标。

### 17.2 Snapshot 与 Branch

命名 snapshot 是 `SnapshotPinned` RegionEvent 创建的 `{timeline_id, lsn, digest}` retention pin，不复制完整数据库。命令必须验证目标不低于 GC floor 且 digest 是该 timeline 在该 LSN 的真实值；Region apply 后操作只进入 pending，包含 `SnapshotPinned` 的 ArchiveCommit 确认后才向用户返回 durable success。释放 snapshot 产生 `SnapshotReleased`，同样在归档后才完成；两者都会改变 GC root generation。

为保持读路径和 GC 简单，branch 不在读取时跨 timeline 追逐 parent journal。创建 branch 是一个异步操作：

1. 在源 timeline 上 pin `fork_lsn/fork_digest`，且 `fork_lsn >= min_recoverable_lsn`；
2. 等待源日志至少归档到 fork LSN；
3. 如果 fork LSN 没有精确 Page Base，执行非安装型 `MaterializeForkBase`：从任一 `retained_base_lsn <= fork_lsn` 加保留 Journal 重放到 fork LSN，使用与 compaction 相同的 page-range worker 和完整 manifest 验证器，但不修改源 timeline 的 `base_lsn`；
4. 生成 child BaseManifest：页面内容可以复用同一 `db_id` 下源 manifest 的 Page Index/Bundle，但 manifest identity 改为新 timeline，并记录 `fork_origin = {source_timeline, fork_lsn, fork_digest}`；
5. `BranchCreated` Raft command 原子创建 child stream：

~~~text
base_lsn = archived_lsn = commit_lsn = 0
base_manifest_ref = child manifest at LSN 0
commit_digest = H("fork" || fork_origin || child_timeline_id)
min_recoverable_lsn = 0
~~~

6. child 的第一个写事务使用 LSN 1；`BranchCreated` 事件进入已确认 ArchiveCommit 后，才释放创建过程的临时 source pin。

这样 child 的 Page Reader 始终只读取 child Base + child Journal，不需要跨 timeline replay。共享不可变 Page Bundle 仍由两个 manifest 显式作为 GC roots。

`MaterializeForkBase` 可以处理 fork 点早于源 timeline 当前 base 的情况，只要该点仍高于 GC floor 且存在保留的边界 base/Journal。它的输出只能由 `BranchCreated` 或 `RestoreCutover` CAS 采用，不能通过 `InstallBase` 回退源 timeline 水位。

### 17.3 Restore

Restore 永远不让已有 timeline 的 `commit_lsn` 回退。它先按 branch 流程准备一个目标状态的全新 timeline，然后执行单个 `RestoreCutover` Raft CAS：

1. HTTP 层停止接收新写并排空或取消在途请求，Region 持久设置 cutover fence，固定旧 active head；
2. 将这个固定 head 归档，并创建带过期时间的 undo pin/bookmark；不能先归档一个仍在增长的 head，再假设它就是恢复前最后一次写入；
3. `RestoreCutover` 校验 expected active timeline、head digest、`active_generation`、writer epoch、目标 timeline/manifest 和 target pin；
4. 同一次 apply 原子递增数据库 `active_generation` 与 writer epoch、fence 旧 owner、把 `active_timeline_id` 指向新 timeline，并记录恢复前 bookmark；新 timeline 自己的 `timeline_epoch` 和 BaseManifest identity 不变；
5. 保持写入暂停并触发 Archiver 立即 flush `RestoreCutover`；只有包含它的 ArchiveCommit 已确认后，Controller 才发布 active-generation 更新并恢复写入。

即使旧 HTTP 请求没有及时取消，它携带的旧 epoch 也会被 Region 拒绝。返回给管理员的恢复前 bookmark 已被 undo pin 保护，可以在保留期内用相同流程撤销恢复。

### 17.4 能否按目录删除

- **不能**因为删除一个 branch 就直接删除 `databases/<db-id>/objects`：其他 timeline 可能引用相同 bundle。
- 删除 branch/timeline 使用 `TimelineDeleteRequested/TimelineDeletionFinalized`；无 pin 且 final event 已归档后，可以删除该 timeline 的 manifest prefix，共享 Page Bundle 仍由数据库级 mark-and-sweep 判断。
- 删除整个数据库使用数据库级 `DatabaseDeleteRequested`。同一次 apply tombstone 数据库、fence writer、禁止创建新 timeline/branch/snapshot，并为全部 timelines 建立 deletion grace pin。grace 内的受控 undelete 必须提交 `DatabaseDeleteCancelled`，恢复 roots/epoch，并等待该事件进入 ArchiveCommit 后才能重新开放写入。
- grace 到期且所有 timeline、snapshot、restore、migration 和 job pin 解除后，Region 才能提交 `DatabaseDeletionFinalized`。该事件覆盖数据库的全部 timeline，进入已确认 ArchiveCommit 后系统明确不再承诺该数据库 PITR，可以删除整个 page namespace，并把该数据库的旧 Journal extents 视为 dead；不要求为了删除再生成 final Page Base。
- Region Journal Segment 跨数据库共享，永远不能按某个数据库目录直接删除；它按 Segment GC 规则处理。

## 18. GC

### 18.1 Roots

GC roots 至少包括：

- 各 timeline 当前 BaseManifest；
- 30 天 PITR 窗口内需要的 Region Segments；
- 窗口起点之前最近一个可恢复 base；
- 命名 snapshot 和 branch pin；
- active compaction plan 的输入；
- 已完成但未安全安装或未过 grace period 的输出；
- restore、migration、scrub 和长读 pin；
- 未过 tombstone/grace period 的数据库；
- 当前 Archive Index、Region State Checkpoint（含仍需保留的 receipts）和必要前驱；
- 尚未由已确认 ArchiveCommit 覆盖的 RegionEvent。

grace period 本身不能解决“GC 扫描后新建历史 pin”的竞态。GC generation 必须匹配共享对象的作用域：

~~~text
timeline:
  min_recoverable_lsn
  timeline_pin_epoch

database:
  page_gc_epoch
  page_root_digest

Region:
  journal_gc_epoch
  journal_root_digest
~~~

数据库级 root 聚合该数据库全部 timelines、manifests 和 pins；Region 级 root 聚合所有数据库的 Journal extents、pins 与恢复根。任何 durable snapshot/branch/restore/migration/compaction pin 的创建或释放都会产生 RegionEvent，并在同一次 apply 中更新 timeline pin epoch、相关数据库 page root generation 和 Region journal root generation。创建新 pin 时目标必须满足 `target_lsn >= min_recoverable_lsn`。

长读、scrub 等短期 pin 必须先获得 Region 授权再访问，但不为每条 SELECT 做一次 Raft 写。Runtime/reader 按固定 ReadView 共享 pin 和本地引用计数，Region 批量授予/续租，只有实际变更保护范围时更新 roots；lease 延期也必须被复制。达到安全到期时间前停止新读并取消不能及时续租的请求。leader 换主使用保守过期策略；不能仅凭新 leader 的墙上时钟提前删输入。首发 writer 的 view 可使用不自动到期的 owner pin，由显式 close/fence 后释放，换取简单正确。

短期 read pin 不必长期归档，因为 Region 全毁后它所属的运行时必须被 fence 并终止。需要灾难恢复后继续的 compaction/restore job 输入则使用 `JobPinned/JobReleased` 事件；worker 开始读取前等待 pin 生效，取消 job 先 fence executor 再释放。不能一处声明 job 会跨恢复继续，另一处又从恢复 roots 中省略其输入。

GC planner 先固定 proposed floor、完整 roots 和所有 expected generations，再提交 `GcFloorAdvanced` CAS。apply 必须重新检查保留策略和所有 durable/ephemeral pin，单调推进 `min_recoverable_lsn`，并重算数据库与 Region root generations。包含该事件的 ArchiveCommit 确认之前，禁止删除任何因此变为不可达的数据。

仅在删除前读取一次 epoch 不够：检查与 S3 DELETE 之间仍可能安装新引用。首发使用小批量、持久化的删除屏障：

1. planner 固定 roots、候选 ObjectRefs、grace 和 expected epochs；用 namespace Inventory 或限速分页 LIST 枚举对象，不在查询路径 LIST。仅候选 root 不变时才进入下一步。
2. `AuthorizeGcBatch` Raft CAS 重新检查 roots/floors/pins，将精确候选集合和批次 ID 记录为 `GcBatchAuthorized`，并持有对应数据库 Page GC 或 Region Journal GC 屏障。每批最多 256 个 key 且编码不超过 1 MiB，不保存全库逐对象引用计数。
3. 屏障期间，阻止可能引用旧对象的 base 安装、branch/pin 创建、retention 改动、迁移和 root 切换；已持有 pin 的读、普通 WAL 提交、新对象归档可继续。新读可以复用已保护的 view，否则短暂等待。相互涉及的 Page/Journal 屏障按固定顺序获取，不互相等待持锁。
4. 授权事件归档确认后 worker 才能 DELETE。对象必须不属于任何标记 root、active job 输出 namespace 或 pending archive/root decision。删除成功/确定 NotFound 后逐项记录结果；不确定错误保持待重试，不能当成功。
5. 所有候选处理完成，提交并归档 `GcBatchCompleted` 后释放屏障。崩溃/换主后恢复同一批，屏障不依赖易失 lease，不能超时自动放开。失败可只取消尚未发出 DELETE 的候选；已经发出的候选永久不再作为可复用输入。

对象引用只能来自仍保留且已 pin 的 manifest/日志，或当前有效 task 创建的新 `output_id`，不能由用户提供任意 key，也不能重新采用过期 worker 的输出。后续相同内容写到新 output-id 的 key，使迟到的旧 DELETE 不可能删掉新安装的数据。页对象因此使用 `output_id + digest`，不做全局按 hash 复活。跨 Region 迁移期间禁用该数据库 Page GC，待目标接管 GC 所有权后恢复；源端只处理自己的 Journal GC。

屏障只覆盖已计算好的小批删除，不覆盖整个 mark 扫描。对首发这是有意接受的控制面短暂等待；S3 故障可阻塞该批和相关管理操作，但不使普通 SQL 等待 compaction。该协议在故障测试通过前只运行 dry-run。

### 18.2 Journal Segment GC

一个跨库 Segment 只有在其中所有 stream extent 都满足以下条件时才能整段删除：

- 对 live stream，extent 的最大 LSN 低于 `min_recoverable_lsn`，且已被安全安装、仍可访问的 Page Base 覆盖；
- 对应 `BaseInstalled` 事件自身已经进入 ArchiveCommit；
- 对 finalized-deleted timeline，`TimelineDeletionFinalized` 已进入 ArchiveCommit；对 finalized-deleted database，`DatabaseDeletionFinalized` 已进入 ArchiveCommit，此时不再要求 final Page Base；
- 不再被 branch、snapshot、restore、migration 或 job pin；
- 当前 RecoveryRoot 已引用位置不早于该 Segment 的 Region State Checkpoint/CheckpointAnchor，确保删除旧状态事件后仍能重建 Region；
- Segment 中仍有效的 receipts 已由该 checkpoint 覆盖，或已按第 15.1 节安全过期，不能仅凭页面 PITR floor 删除幂等完成状态；
- 删除计划绑定的 GC floor/root generation 已进入 ArchiveCommit；
- 已经过 GC grace period。

其中“被 base 覆盖”必须针对保留窗口的恢复起点验证：若 floor=100、边界 base=80，则 `(80,100]` 的日志仍是恢复 LSN 100 必需，不能因为当前 base=200 就删除。Journal live set 是所有 retained recovery path 的并集（起点 base 到各目标范围的日志）；仅比较 `extent.max_lsn < floor` 和当前 base_lsn 不足以授权删除。

首发遇到少量 live extent 时直接保留整个 Segment，换取简单正确。后续如果空间浪费被证明显著，再由 Cleaner 把 live extent 重写到新 Segment，通过 Archive Index/CAS 发布替代关系。统一 retention/encryption 的 Region 可以减少碎片。

只有新 RecoveryRoot 已通过 `RECOVERY_ROOT` 条件发布、回读验证并由 Region `ActivateRecoveryRoot` 后，旧 archive generation 才可进入回收；具体 ArchiveCommit、Index、Checkpoint 和 Segment 仍需等所有历史/PITR roots 解除。旧 generation 被删除后即使迟到节点重建同名 revision，也不属于当前 recovery-root generation，恢复与 GC 都必须忽略。不能先删旧链，再指望 `CURRENT` 证明新根。

### 18.3 Page Object GC

GC 从固定数据库 page root generation 的 retained BaseManifest 遍历 Page Index 和 Page Bundle，构建可重建 live set，通过第 18.1 节的授权屏障删除不可达对象。worker 永不删除 compaction 输入；active task 的整个输出 namespace 受保护，task 过期后 orphan 输出才进入 grace。未完成的 root/归档发布引用也属于 roots，不能把“尚未安装”一概当作垃圾。

外部 PostgreSQL 可以保存 GC job、扫描进度、lease、重试时间和估算字节，不保存逐对象权威引用计数。默认先 dry-run、审计和 failpoint 验证，再开启物理删除。

## 19. 故障语义

| 故障 | 行为 |
| --- | --- |
| Compute 崩溃 | 从固定 Page Base、S3 Journal 和 Region live tail 重建；不信任 scratch |
| page cache 丢失/checksum 错 | 当作 miss 重新读取；远程对象违反格式/引用/索引不变量时停止使用并排查自身写入错误 |
| `CommitWal` 明确拒绝 | 当前事务失败，不推进 LSN |
| `CommitWal` 结果未知 | 用 request id 查询；确认前 poison Runtime，禁止盲重放 |
| 单节点主机永久丢失 | 恢复最高连续且通过 identity/序号/摘要一致性校验的 S3 ArchiveCommit；尚未写入 ArchiveCommit 的完整事务及 receipt 尾部允许丢失 |
| 3-voter 中一个节点故障 | quorum 继续；旧节点追赶并校验后才能重新参与 |
| S3 暂时不可用 | Region 在 durable reserve 内继续 ACK；超过时间/字节/磁盘阈值后背压 |
| Segment 上传后、ArchiveCommit 写入前崩溃 | Segment 是 orphan；新 leader 可按相同 range/digest 复用或延迟清理 |
| DecideArchive 已提交、ArchiveCommit 未写 | 新 leader 继续 pending 精确 bytes；不能取消并决定另一份同 revision 内容 |
| ArchiveCommit 已写、Raft confirm 前崩溃 | 新 leader 回读验证 Raft 已决定的同一 commit 并确认，不能另建分叉 |
| Confirm 响应丢失 | 查询 Region archive revision/cursor；已推进则成功，未推进则重试同一 ArchiveCommit |
| Archiver leader 切换 | 新 leader 从连续 archive revision 与 `archived_region_seq` 继续；不能跳过 revision 或事件空洞 |
| Compaction worker 超时/重复 | 最多生成 task namespace 内的不可变输出；过期 task 不得安装，不改变 head |
| finalizer 在 manifest 上传后崩溃 | manifest 未安装、不可见；重试或延迟清理 |
| `InstallBase` CAS 冲突 | 候选不安装；重新规划，旧 base 与读路径不变 |
| `InstallBase` 已提交但事件未归档 | 新 base 可用于在线读；旧输入暂不 GC，直到 `BaseInstalled` 归档 |
| State Checkpoint/Index 已上传、CheckpointAnchor 未写 | 派生对象不可作为恢复根，可重建或延迟清理 |
| CheckpointAnchor/RecoveryRoot 已写、RECOVERY_ROOT pointer 未发布 | 新 root 可验证但尚未可发现；旧 generation 必须保留，Archiver 保持 quiesced |
| RECOVERY_ROOT pointer 已发布、`ActivateRecoveryRoot` 未提交 | 从新 root 恢复是安全的；在线 Region 重试 Activate，旧 generation 仍保留 |
| 旧 generation 节点迟到上传 | 新 recovery generation 忽略其对象；条件 pointer CAS 禁止回退，迟到对象按 orphan 清理 |
| RestoreCutover 已 apply、事件未归档 | 保持写入暂停和旧外部路由；归档后再恢复写入 |
| 目标 Region 已 ImportDatabase、事件未归档 | 源 writer 继续保持 fenced，Controller 不切路由；重试目标归档 |
| Region group 整体永久丢失 | 从 RECOVERY_ROOT 指向的 CheckpointAnchor 恢复状态与 receipts，再重放当前 generation 连续 ArchiveCommit；若 RECOVERY_ROOT 也缺失/格式错误，进入离线 LIST + identity/generation-chain 校验恢复 |
| 已采用 ObjectRef 指向缺失对象，或对象格式/索引不一致 | 视为自身发布、编码或 GC 错误，停止恢复/使用，不退回旧数据后继续写；不承诺覆盖 OSS 自行丢失、静默损坏或外部篡改 |
| 本地 durable Raft store 部分缺失 | 拒绝启动，执行明确恢复流程，不自动建空 group |
| `CURRENT` 丢失/损坏 | 不影响正确性；从 RECOVERY_ROOT 恢复 |
| `RECOVERY_ROOT` 丢失/损坏 | 停止自动开放写入，进入离线 RecoveryRoot 发现流程；缓存只作候选提示 |
| GC DELETE 请求发出后 worker 失联 | 保留持久删除屏障，换主后重试同一批；不允许复活候选 key |

## 20. SQLite 兼容性、安全与资源边界

目标是 SQLite SQL 语义兼容，不是普通本地 `.db` 文件的全部文件系统能力。

支持并重点测试：

- 常用 DDL/DML、事务/savepoint、索引、表达式索引、partial index、WITHOUT ROWID；
- 外键、trigger、view、CTE、recursive CTE、compound query 和 window function；
- JSON、FTS5、RTree、数学函数；
- 大事务、BLOB、TEMP sort/spill、truncate/re-grow 和进程重启恢复。

明确限制：

- page size 固定 4096；
- 单库逻辑大小最多 100 GiB，即最多 26,214,400 页；
- 单事务 WAL/RPC envelope 硬上限为 64 MiB，实际租户可设置更低上限；Compute staging 是独立资源容量，配置时应容纳已保留尾部、允许的最大事务及 WAL header/FULL-sync padding；第 5.3 节的维护按已提交大小触发，不按下一笔事务的未知大小预先截断。默认 128 MiB staging 与默认 64 MiB 强制轮转阈值分开配置，阈值不是单事务上限；
- WAL/FULL 固定，不能切 rollback journal 或降低同步级别；
- 不支持 ATTACH/DETACH、VACUUM/VACUUM INTO、`PRAGMA wal_checkpoint`；
- 不支持 mmap、原始数据库路径、直接复制/替换 DB/WAL/SHM；
- 不承诺任意大查询成功；达到 WAL/TEMP/cache/VM/deadline/结果配额时返回稳定资源错误；
- zipfile 等依赖额外文件系统/VFS 的扩展不属于默认能力面。

SQL 文本、对象内容、manifest、footer、Controller 数据和错误消息都视为不可信输入。所有长度、计数、offset、算术、路径和压缩后大小必须有界并 checked。对象 key 不能由用户输入直接拼接。

## 21. 测试、门禁与可观测性

### 21.1 每次 push/PR 门禁

1. `cargo test --locked`、`cargo fmt --check`、全 target/feature `clippy -D warnings`；
2. SQLite DDL/DML、TEMP、limit、禁止能力和远程页面集成测试；
3. CommitWal/Raft/receipt/epoch/leader/fencing 单元和故障测试；
4. 固定种子的随机 mutation/restart workload，注入自身编码、发布和缓存错误；不把 OSS 静默损坏或外部篡改作为上线故障模型；
5. 选定 SQLTest corpus 与匹配 vendored source id 的 SQLite 官方 core baseline；
6. 真实 MinIO 完整链路：

~~~text
CommitWal
  -> Raft
  -> multi-stream Segment
  -> DecideArchive
  -> immutable ArchiveCommit
  -> ConfirmArchiveCommit
  -> Plan/Tasks/Finalize
  -> InstallBase
  -> wipe all scratch
  -> restore/read
~~~

新增格式门禁：

- 各对象类型 golden vectors；
- deterministic Segment/Footer/ArchiveCommit/Index/CheckpointAnchor/RecoveryRoot/DatabaseRootManifest/BaseManifest bytes；
- Segment 生成后解码对照输入事件，覆盖错误 Footer offset/length、stream/page/LSN 索引、事务边界和 truncate fence；
- footer Range GET、生成器错误输出/截断、超限和后端忽略 Range；不要求对象认证信任链；
- 当前格式 golden vectors，以及非当前版本、未知字段和非 canonical 编码的拒绝检查；不要求混合版本读写或滚动升级兼容；
- 多 stream 同 Segment 的数据隔离；
- Archiver leader crash、DecideArchive CAS 竞争、pending 重启/换主、重复 PUT、确认丢包和 cursor/revision 空洞；
- RecoveryRoot generation rollover 在 quiesce、pointer CAS、Activate 各阶段的崩溃，以及旧 generation 迟到写；
- GC 候选不得包含当前 generation 的 ArchiveCommit；旧 generation 回收后仅从新 RecoveryRoot 恢复，连续探测下一 revision 的 NotFound 与已采用 ObjectRef 的 NotFound 分别处理；
- receipt 在 OpenRaft snapshot、S3 State Checkpoint 与后续 Journal 重放后保持一致，GC 原事件后同 key 重试不重复执行；零行 UPDATE 完成后新增匹配行，再恢复/重试仍返回原完成状态；
- receipt 预算耗尽与跨库并发 admission、过期 key 不复活、复制 cutoff 在换主/重放时一致，以及过期事件尚未归档时的 S3 恢复；
- Journal 归档确认前不清理、部分批次删除后重启继续、旧 snapshot 加后续 Raft log 重放、pending 归档输入保留、只删除已归档前缀，以及累计归档写入超过积压预算仍可继续；
- stale/duplicate compaction worker、task 重排和 `InstallBase` CAS 竞争；
- branch genesis、snapshot pin、atomic restore、GC floor/root-generation race 和 30 天 retention；
- snapshot 在 ArchiveCommit 前不返回 durable success、delete-cancel 的灾难恢复；
- 迁移 cutover 排空旧读、DatabaseRootManifest/DatabaseImported 重放、双边旧 extent release；
- 100,000 注册库下的 PUT QPS、对象增长、小流量聚合和 Region 恢复时间。

基础协议还必须覆盖：关闭全部 SQLite handle 后重开并切换 MAIN 视图；累计 WAL 写入超过 staging 配额至少 100 倍且 compaction 暂停；GC 检查之后新增 pin/安装 base；DELETE 超时后旧 worker 迟到；floor=100/base=80/current-base=200 的 PITR 恢复；Range 只校验 block 而非误验整个对象；HTTP 包含 COMMIT/ROLLBACK、响应丢失与同 key 重试。每一项都比较持久事务前缀和 SQLite 查询结果，不能只断言进程没崩溃。

SQLite 官方 core 测试验证 SQLite 本体，不自动验证自定义 VFS。VFS、Region、S3 和恢复正确性必须由集成、MinIO、故障注入和差分测试覆盖。

### 21.2 指标

至少暴露：

- 每 stream `base_lsn`、`archived_lsn`、`commit_lsn`、digest 和各 epoch；
- Region term、leader、last-log/committed/applied、apply latency 和 snapshot 大小；
- `region_seq`、`archived_region_seq`、`archive_generation/archive_revision`、`recovery_root_generation`、outbox bytes/age 和 durable reserve；
- Segment/ArchiveCommit size、event/stream 数、flush reason、PUT latency/QPS/retry/orphan；
- `commit_lsn - archived_lsn` 的事务、字节和最长年龄；
- `archived_lsn - base_lsn`、预计恢复字节/时间和 compaction priority；
- compaction plan/task/worker latency、CAS conflict、orphan 和 GC bytes；
- 每 timeline `min_recoverable_lsn/timeline_pin_epoch`、每数据库 `page_gc_epoch`、每 Region `journal_gc_epoch`、root changes、aborted stale GC plan 和 deletion grace；
- Page Bundle/Range GET bytes、cache hit/miss/eviction/checksum failure；
- HTTP/WAL/TEMP/结果/VM/deadline 拒绝；
- Region receipt 条目/编码字节数、预算拒绝、expiry cutoff 和 checkpoint 中的 receipt 字节；
- Region `journal_unarchived_bytes`（admission 积压）与 `journal_local_bytes`（实际保留行字节），分别反映归档进度和后台清理进度；
- RuntimeManager active/opening/idle、LRU、lease 和 ResourceExhausted；
- 每 Region 注册/活跃数据库、WAL MB/s、S3 GET/PUT/DELETE 和限流。

## 22. 参考项目与复用边界

### 22.1 Cloudflare D1 / Storage Relay Service

Cloudflare D1 是最接近 Granatum 目标的公开生产案例之一，但它验证的是总体状态流转，不是可直接复制的存储实现。

Cloudflare 公开说明其 Storage Relay Service 在 SQLite VFS 层拦截 WAL。每个提交被发给 5 个 durability follower，至少 3 个确认后才允许向应用返回；对象存储不在同步提交链路，日志按“最多 10 秒或累计 16 MB，先到者触发”批量上传。[SQLite-backed Durable Objects / SRS](https://blog.cloudflare.com/sqlite-in-durable-objects/)

SRS 周期性生成完整数据库 snapshot；当上次 snapshot 之后的日志量超过数据库大小时优先生成新 snapshot，以限制当前恢复链。[SQLite-backed Durable Objects / SRS](https://blog.cloudflare.com/sqlite-in-durable-objects/) D1 保留旧 snapshot 和日志提供 Time Travel，官方当前按计划提供不同窗口，付费计划最长 30 天。[D1 Time Travel](https://developers.cloudflare.com/d1/reference/time-travel/)

D1 bookmark 是单调位置。写响应返回 bookmark；读副本只有在至少可见该位置后才执行。副本可以提前接收尚未获得 durability quorum 的 WAL，但通过 WAL-index 隐藏，确认后才推进可见位置。[D1 read replication internals](https://blog.cloudflare.com/d1-read-replication-beta/)、[D1 Sessions API](https://developers.cloudflare.com/d1/worker-api/d1-database/)、[D1 read replication docs](https://developers.cloudflare.com/d1/best-practices/read-replication/)

D1 控制面使用中心 PostgreSQL 保存数据库元数据和 UUID 映射，Workers KV 缓存数据面路由；正常查询不访问中心 PostgreSQL。创建流程先初始化数据对象，再发布映射，异步队列聚合用量更新。[D1 control plane](https://blog.cloudflare.com/d1-control-plane)

Granatum 借鉴：

- SQLite VFS/WAL 是提交切口；
- quorum ACK 与对象存储归档解耦；
- Segment 使用大小/时间双阈值；
- 日志量接近数据库 live bytes 时提高 compaction 优先级；
- bookmark、received/visible 水位和 read-your-writes；
- 外部数据库只做路由、生命周期和后台 job；
- restore 必须 fence 旧 writer，并返回恢复前 bookmark。

不能照搬：

- D1 执行节点持有完整 SQLite DB/WAL，并依赖标准 SQLite checkpoint 和全库 snapshot；
- D1 read replica 是完整数据库副本；
- D1 公开描述按数据库自身形成日志 batch，10 万低频库仍可能产生许多小对象；
- Cloudflare 没有把 follower 协议公开定义为 Raft，Granatum 不能声称二者协议相同；
- SRS follower 在超时未收到持久化通知时可以自行上传日志；Granatum 首发只允许当前 Raft leader 创建下一 ArchiveCommit，其他节点通过换主接管，避免多 writer 归档协议；
- Cloudflare 没有公开生产 SRS 的 R2 key、二进制 batch/footer/index、GC、leader archive cursor 或分布式 compaction 协议；
- 开源 [workerd configuration](https://github.com/cloudflare/workerd/blob/main/src/workerd/server/workerd.capnp) 的本地 `.sqlite/.sqlite-wal/.sqlite-shm` 行为不是生产 SRS 的完整开源实现。

因此 D1 支持以下外层路线：

~~~text
SQLite WAL xSync
  -> Region/Raft durability
  -> HTTP bookmark
  -> async object-store archive
  -> background base generation
  -> bookmark-aware readers
~~~

Granatum 自行实现 remote VFS、Region 跨库 Segment 和 Page Base 读取/合并，当前已接通无完整本地 DB 的日常存储路径；远程 compaction worker 与分布式调度仍待实现。

### 22.2 其他项目

| 项目 | 借鉴 | 不直接采用 |
| --- | --- | --- |
| [SQLite](https://www.sqlite.org/) | SQL/Pager/WAL、VFS ABI、WAL 格式、官方测试 | 没有远程日志与对象协议 |
| [OpenRaft](https://github.com/databendlabs/openraft) | Rust Raft 算法与 storage API | 仍需多租户状态机、snapshot/purge 和运维 |
| [Apache OpenDAL](https://opendal.apache.org/) | S3/OSS 适配和条件写 | 每个后端仍需 capability probe |
| [Neon pageserver](https://github.com/neondatabase/neon) | WAL durability、远程页面、LSN 固定读取与后台 compaction 分层 | PostgreSQL redo/layer 不能直接套到 SQLite |
| [Egres replication design](https://github.com/manishrjain/egres/blob/main/docs/design/replication.md) | immutable upload、leader 安装 manifest、前后台隔离 | 自研 SQL/LSM，不复用 SST/事务层 |
| [RocksDB Remote Compaction](https://github.com/facebook/rocksdb/wiki/Remote-Compaction) | worker 只读输入，primary 拥有 MANIFEST 和清理权 | LSM 文件格式不同 |
| [SlateDB distributed compaction](https://github.com/slatedb/slatedb/blob/main/rfcs/0025-distributed-compaction.md) / [subcompactions](https://github.com/slatedb/slatedb/blob/main/rfcs/0028-subcompactions.md) | coordinator/worker、range subtasks、单点 manifest install | LSM 层级不同 |
| TiDB X | Raft ACK 后异步对象归档、Region 故障域 | 分布式 KV/2PC/LSM 复杂度过高 |
| Litestream / LTX | WAL 归档、恢复、checksum 和故障测试 | 以完整本地 DB 为中心 |
| LiteFS | 单主 lease、位置语义 | FUSE、完整本地 DB、异步复制 |
| Turso/libSQL | HTTP/SQL server、SQLTest 和 WAL 测试 | SQLite fork 与兼容差异 |
| mvSQLite | VFS 页映射与历史读测试 | FoundationDB + 多 writer page-MVCC |
| rqlite / dqlite | HTTP、Raft 运维与 WAL 边界经验 | 每副本完整 SQLite 数据库 |

复用原则：SQLite、OpenRaft、OpenDAL 和测试 corpus 直接作为依赖；D1、Neon、Egres、RocksDB 和 SlateDB 复用状态分层、发布和测试思想。自研范围收敛到 remote VFS、SQLite WAL record、Region 状态机、Segment/Page 对象格式、Page Reader 和 manifest 安装。

## 23. 实现顺序与验收

### 23.1 基础存储实现状态与后续工作

当前代码已接通主要存储链路，后续在同一套协议和状态机上补齐长期容量管理与产品服务面：

| 能力 | 当前状态 | 代码入口 | 后续验收重点 |
| --- | --- | --- | --- |
| 固定读视图与本地 WAL 轮转 | 已实现 PinnedBase、远程 MAIN、独立 WAL 会话和空闲连接边界轮转 | `runtime/engine/{base,wal,recovery,config}.rs`、`sqlite/vfs.rs` | 超过 staging 配额的长期写入、关闭/崩溃/重开和轮转边界故障 |
| 独立 Region 归档 | 已实现 RegionEvent、三水位、跨库 Segment、Decide/Confirm、后台调度和本地清理 | `formats/journal.rs`、`keeper/node/{archive,workers}.rs`、`keeper/state/{archive,gc}.rs` | 多库/多 Region、pending 换主接续、积压背压和累计归档容量 |
| 三层页面读取 | 已实现 stream extent 目录、页索引 Range、Region tail 与历史 Page Base 选择 | `keeper/state/reads.rs`、`storage/{reader,base_reader,page_cache}.rs` | 冷页隔离、truncate/re-grow、跨归档 cut、历史 LSN、短读与尾延迟 |
| 本机存储 compaction | 已实现 Plan/Task/Finalize/InstallBase、增量 chunk 复用和后台执行 | `model/compaction.rs`、`formats/page_base.rs`、`storage/compaction.rs`、`keeper/node/compaction.rs` | 不物化完整本地库、发布崩溃恢复、并发 COMMIT 和 SQLite 差分 |
| S3-only/PITR 与长期运行 | 已实现 RecoveryRoot/State Checkpoint、新集群恢复和默认 30 天 PITR 请求；归档代际切换、远程 GC、流式 checkpoint/snapshot 尚未实现 | `formats/recovery.rs`、`storage/recovery.rs`、`keeper/node/recovery.rs` | 大 Region 恢复、长期空间趋稳、retention/GC 竞争和旧节点 fencing |
| 多节点 Raft | 已实现 TCP 复制、leader 切换、成员变更、Meta/Region 路由和分块 snapshot 传输 | `keeper/node/{network,service}.rs`、`keeper/node/cluster/`、`keeper/rpc/transport.rs` | 长时间网络分区/丢包、跨故障域容量与流式 snapshot；见多节点部署文档 |
| 产品服务面 | 已实现事务/幂等、资源配额、多 Region registry 和路由；HTTP/鉴权、Controller、writer lease、自动放置及在线迁移尚未实现 | `sqlite/connection/requests.rs`、`app/manager.rs`、`keeper/node/cluster/` | HTTP 请求生命周期、owner fencing、在线切换和 100,000 注册库规模 |

每项能力都要交付代码和自动测试，不以新格式类型或文档替代完整链路。现有多节点测试包含换主时 pending archive 接续；单节点是同一实现的一个 voter 配置。

本地 WAL 强制轮转阈值默认 64 MiB，Compute WAL 容量默认 128 MiB；显式配置要求容量至少为强制阈值的两倍，不静默修改用户指定值。空闲阈值默认 16 MiB、等待 1 秒。配置项为 `GRANATUM_WAL_SESSION_ROTATION_BYTES`、`GRANATUM_WAL_IDLE_ROTATION_BYTES`、`GRANATUM_WAL_IDLE_ROTATION_MS`、`GRANATUM_MAX_COMPUTE_WAL_BYTES`。Manager 嵌入接口通过同名含义的配置字段和 node WAL 总预算设置。`RuntimeLease::maintain_wal` 由连接所有者在请求边界或空闲调度 tick 调用；`idle_for` 必须是实际无请求时长。显式事务不维护，有其他 handle 时空闲维护跳过、强制维护返回 Busy 供入口背压，不强关其他连接。此仓库尚无常驻 HTTP 请求调度器，因此没有隐式后台计时线程；调用方必须接入此入口。压测的连续写入在每笔事务前调用，维护时间计入 SQL 延迟；独立空闲入口由事务与快照测试验证。后续优先补容量管理、archive generation 切换、远程 GC、服务接入和在线切换；远程 compaction worker 可后置。旧 frozen-generation checkpoint 不再承担这些能力的扩展。

### 23.2 按能力开放

基础产品必须有 HTTP CRUD/DDL、单 writer、有界本地缓存、跨库 Journal 聚合、异步 S3、后台 compaction、删除/GC 和约定窗口 PITR。初期单节点交付不自动获得多节点可用性承诺；3-voter 故障矩阵通过后才开放对应部署能力。

以下扩展有格式预留，但不进入基础链路的依赖：

- 命名 snapshot、可写 branch、在线 restore 切换：完成 durable pin/fork base/cutover 测试后开放；基础 PITR 先通过管理面停写恢复验证。
- 手动在线跨 Region 迁移：完成源/目标双边状态、GC 所有权和不可逆 cutover 测试后开放；基础版本允许配置多个 Region 并在创建时放置数据库。
- 独立 reader、远程多 worker compaction：先复用同一 Page Reader/task executor 接口，不提前引入服务发现、任务租约和远程部署复杂度。
- Segment cleaner、多 archive lane、高基数 BYOK、外部 PostgreSQL：有明确容量或运维收益再引入。

尚未通过实现测试的关键假设包括：固定 MAIN 视图加连接重开在承诺的 SQLite corpus 下完整正确；最大事务不会使同 Region apply 长时间停顿；简单双层目录能满足冷读预算；GC 屏障的管理面等待可接受。它们是验收阻断项，文档审查不能替代验证。不以“无设计问题”作为上线结论。

### 23.3 上线门禁

基础存储 GA 必须满足下列通用项；涉及 branch、迁移、多节点和独立 reader 的门禁，在相应能力开放前满足，不能以未开放为由放宽已开放能力的正确性：

- 已 ACK 事务要么完整可见，要么只在明确承诺的单节点故障窗口内完整丢失，绝不半提交；
- 本地不存在完整 `main.db`，删除全部 scratch 后可从 S3/Region 恢复；
- 三水位只由各自唯一命令推进，并始终满足不变量；
- ArchiveCommit 归档和 Page Base 安装彼此独立，写路径不等待 compaction；
- Region 全毁后仅凭 S3 RecoveryRoot/CheckpointAnchor/ArchiveCommit 即可识别唯一连续恢复链，Segment orphan 不会形成权威分叉；
- 正常恢复不依赖 `LIST`，`CURRENT` 损坏不影响正确性，`RECOVERY_ROOT` 丢失有明确离线恢复流程；
- 多 stream 同 Segment 不串数据，旧 leader/worker 不能推进新状态；
- 3 节点模式通过分区、换主、旧 writer 和旧 placement 测试；
- branch 从独立 LSN-0 fork base 开始，restore 原子 fence 旧 writer 且不回退现有 timeline LSN；
- 30 天 retention 与 GC floor/root-generation 不会删除 current base、边界 base、journal、snapshot、branch 或 active job 输入；
- 第 16.2 节容量 profile 下的 P99 回退、S3 分类 QPS、对象增长、Region 恢复与 durable backlog 全部满足门禁；
- HTTP 所有资源维度有硬上限和稳定错误；
- 有效 receipt 在 snapshot/checkpoint 和 Journal GC 后可恢复，过期键不重新执行；无独立 S3 request 索引；
- 每种长期对象格式有 golden vector、错误输出校验、range-read 和非当前格式拒绝门禁；不要求旧版本兼容或 OSS 篡改/静默损坏防护。
