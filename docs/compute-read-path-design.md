# Granatum Compute 读取与缓存长期设计

> 历史设计，基线为 2026-11-05；文中的“当前”和预期接口均属于当时语境。当前事实以[架构文档](sqlite-remote-storage-production-design.md)为准，最新实测见[性能分析](performance.md)，本轮删减见[架构收敛方案](superpowers/specs/2026-11-11-architecture-consolidation-design.md)。

状态：长期目标设计；2026-11-06 已落地分页 MAIN、节点缓存池、WriterSession、ReadView 保留及远端 GC 等协议。实际接口、能力边界和性能门禁见[实现与验证报告](compute-read-path-implementation.md)及[最终验收](../benchmarks/2026-11-06-final-architecture/README.md)，不把设计中的所有目标自动视为实测通过。设计日期：2026-11-05。

推荐将 Compute 改为稳定的虚拟 MAIN 文件、SQLite 原生 WAL checkpoint，以及按不可变页版本寻址的节点缓存。Keeper 多数派持久提交继续承担事务持久性，S3 继续保存归档和页面历史。Compute 的 RAM、磁盘缓存、MAIN 目录和 WAL 均可重建。

最终目标是让驻留工作集的读取留在本机：SQLite pager 命中直接返回；VFS 命中只做版本定位与本地读，查询不调用 Keeper、不访问 S3、不扫描缓存、不为每页创建临时 Vec。WAL 维护不再通过关闭连接、替换全库 MAIN 版本和重建 SQLite 会话完成。

这里保留 SQLite 的事务与 WAL 语义，不把 PostgreSQL 的行级 MVCC 搬进 SQLite。后文给出最终目标协议；实际已落地的接口、测量结果和未完成项以实现报告为准。

## 1 设计依据与性能目标

代码基线是 Granatum main 提交 `943413027f698f143285a4fa889daf61100b2064`。Neon 源码对照为 `fa504217c61bbcaf5c512d75830564541f917f8f`，重点核对 `file_cache.c`、`pagestore_smgr.c` 和 `neon_lwlsncache.c`。

2026-11-05 fast8 的第二遍点查为 SQLite 141480 QPS、Granatum 7361 QPS；范围查询为 2252 与 126 QPS。原始计数中的 RPC 包络约占 Granatum 点查墙钟 85%、范围查询 68%；该包络包含编解码、传输和 Keeper 工作。四个读阶段的 MAIN 起点均为 LSN 2624，计时期间没有跨 MAIN 版本，不能把这一轮差距归因于跨版本复用。

当前热路径同时存在：4 MiB Compute 文件页缓存、同步 ReadPages、缓存逐页写入与读回、满缓存时线性寻找淘汰对象，以及 Keeper 窗口命中的文件打开和元数据操作。只解决其中一处，不能作为接近 SQLite 的架构验收。

以下是发布目标，不是已测得的结果。比较要求同一 SQLite sourceid、同一 SQL、相同 pager 和 mmap 配置、相同主机资源上限，并计入元数据及 OS page cache 的实际占用。

| 场景 | 目标 |
| --- | --- |
| 完整工作集和必要目录驻留 RAM | 点查总耗时不超过 SQLite 的 1.25 倍，范围查询不超过 1.35 倍，p99 不超过 1.5 倍 |
| Compute 重启后工作集和目录命中本地 L2，OS cache 已热 | 点查与范围总耗时均不超过 SQLite 对应逐文件缓存条件的 1.5 倍 |
| 纯本地热查询 | 查询期 Keeper RPC、S3 GET、缓存写回字节均为 0 |
| checkpoint 仅修改少量页 | 未修改热页保留相同页版本与缓存位置，无全缓存换键或扫描 |
| 已在 Compute 的已提交 WAL 中出现的页 | checkpoint 将版本引用传入 MAIN，不为取得相同页再次访问 Keeper |
| 复制持久提交 | 保留多数派持久化；缓存功能增加的前台提交 CPU 和数据复制成本，相对相同拓扑的无缓存功能版本增加不超过 10% |

RAM 或本地磁盘不能容纳工作集时，单条串行查询可能必须等待远程 RTT；该场景独立报告吞吐、放大率与尾延迟，不承诺上述本地命中比值。三副本提交也不与单盘 SQLite fsync 宣称相同延迟。

## 2 最终组件与职责

```mermaid
flowchart TB
    SQL[SQLite pager 与事务快照] --> WAL[本地 WAL 与原生 wal index]
    SQL --> MAIN[稳定虚拟 MAIN]
    MAIN --> DIR[MainDirectory 逻辑页到不可变页版本]
    DIR --> RAM[节点 RAM 页缓存]
    RAM --> DISK[节点磁盘版本缓存]
    DISK --> FETCH[固定读视图下的批量取页]
    FETCH --> K[Keeper 版本目录与提交历史]
    K --> OBJ[S3 Page Base 与归档]
    WAL --> ACK[Keeper 多数派持久提交]
    WAL --> CKPT[SQLite 原生 checkpoint]
    CKPT --> MAIN
```

| 组件 | 职责 |
| --- | --- |
| SQLite | 事务可见性、WAL end mark、读写锁、可 checkpoint 的帧和 WAL reset 时机 |
| CommitAdapter | 将 SQLite 完整 WAL 提交映射为单调 stream LSN，确认 Keeper ACK 后允许 SQLite 发布提交 |
| WalFrameDirectory | 映射 WAL generation、salt、帧号到已确认事务、页号和页版本 |
| VirtualMain | 实现 SQLite MAIN 文件的读取、checkpoint 写入、截断及文件长度；保留稳定文件身份 |
| MainDirectory | MAIN 当前实际内容的页版本目录；允许原生 checkpoint 过程中存在不同写入 LSN 的页 |
| NodePageCache | 跨连接、Runtime 和进程重启可复用的版本字节缓存；RAM 和磁盘分别受节点预算约束 |
| Keeper VersionDirectory | 在授权读视图下定位页版本；提供精确版本、截断信息及历史保留保证 |
| Keeper 与 S3 | 提交与恢复权威；缓存目录丢失不影响数据库持久性 |

NodePageCache 是节点内可共享的库与磁盘格式，热命中直接在 Compute 地址空间完成。不得为了跨 Runtime 共享而给每次命中增加本地 daemon RPC。

## 3 页身份与读视图

```text
HistoryId = (cluster, database_uuid, timeline_uuid, history_incarnation)
PageVersionId = (HistoryId, page_no, source_commit_lsn)
PageRef = (PageVersionId, page_size, checksum, resolver_context)
ReadView = (HistoryId, read_lsn, logical_page_count, directory_root, retention_token)
```

同一事务中同一页出现多次，以最终可见帧生成该事务的页版本。未提交和中间帧不能发布为共享 PageVersionId。首次导入且没有原始页 LSN 的基线，以一次权威导入切点分配页版本，此身份在后续 compaction 中保留。

页内容不变时，PageVersionId 不随 checkpoint、S3 Base 安装、文件移动、Raft 换主或 placement epoch 改变。writer epoch 用于写入 fencing，不进入已有不可变页的内容身份。删除重建或独立恢复产生新的 history incarnation，不能仅凭相同页号和 LSN 命中旧库内容。

页版本身份与下载位置分离。一个在 LSN 90 最后修改的页，可以由 LSN 120 的 Page Base 提供；不能要求向 Keeper 发起已被 GC 的 `GetPage@90`。请求使用仍有效的读视图或保留引用，并校验返回的 PageVersionId。

ReadView 是一致性和历史保留凭证。PageVersionId 是字节身份。SHA 或 CRC 命中均不能自行证明该字节属于当前请求的数据库状态。

## 4 MainDirectory 的表示与发布

MainDirectory 由一个有版本索引的 BaseRoot、checkpoint 已写页的 copy on write 覆盖目录、截断范围记录和当前 MAIN 文件长度组成。选择256分支、按32位页号寻址的持久 radix tree，最多四级定位叶条目；节点按需加载并结构共享。热叶节点在内存中，完整目录可以位于受预算约束的本地元数据文件及远程不可变索引中，不为全库每页永久分配 heap 对象。范围 tombstone 使用独立的有序区间索引。

每次 MAIN 页写入发布一个新的不可变 PageRef。目录读者在一次 VFS 调用内固定目录节点和页内容；更新通过短期分片锁或 RCU 发布，不在全局互斥锁内做文件 I/O、网络请求和 checksum。旧内容在最后一个 pin 释放后才可回收。

例如第7页的 PageVersionId 是 `(db, 7, 90)`。数据库从100推进到120，而第7页未修改，MAIN 仍引用 `(db, 7, 90)`，不会创建 `(120, 7)` 这样的全库版本缓存键。第8页在110修改后，checkpoint 将其 MAIN 引用从 `(db, 8, 80)` 改为 `(db, 8, 110)`。未修改页不需要遍历或重新打标。

当前 MAIN 在部分 checkpoint 之后可能同时引用90、110等不同 LSN 的页，这是 SQLite 原生 MAIN 的正常物理状态。它不能被当成一个全库一致的远程 ReadView 发布；SQL 可见性仍由 SQLite WAL 与读锁确定。所有页版本变动必须来自 SQLite 实际回写的帧。

当 checkpoint 完整覆盖一个已提交切点 T，可将目录重整为权威 BaseRoot(T)。保持页版本身份，结构共享未改变的节点，保留目录重整期间的新覆盖项。远程 BaseRoot 的准备和预取在后台完成；不对业务请求进行全库目录重建。

## 5 本地读取路径

1. SQLite pager 命中时，遵循原生路径，不进入 Granatum 缓存。
2. SQLite 根据 wal index 查找当前事务可见的 WAL 帧。存在则读本地 WAL；不能绕过 SQLite 直接返回所谓最新页。
3. MAIN `xRead` 从当前 MainDirectory 取得精确 PageRef，再查 RAM 与磁盘版本缓存。
4. 两级缓存均 miss，才在 PageRef 的 resolver context 下批量读取 Keeper；返回的字节必须匹配预期身份、页号和校验值。

RAM 命中的预算是目录与缓存索引的常数次访问，以及最多一次向 SQLite buffer 的复制。实现必须消除 BaseImage 深克隆、每页 Vec 分配、文件 metadata、全局统计锁、缓存文件 pwrite 和重复全页 checksum。计数使用线程本地累积后批量合并，避免每页争用一个全局计数器。已验证且只读持有的 RAM 页无需每次命中重新验证；磁盘或远程字节进入可信 RAM 页时校验。

磁盘命中使用已打开的固定槽位文件和 pread 或 preadv。只持有槽位的 pin，不跨 I/O 持有目录锁。槽位带版本、长度、checksum 和 slot generation；缓存淘汰及异步 I/O 通过 slot generation 防止 ABA。cache 文件中的逻辑地址不需要对应数据库页号，不分配完整本地数据库镜像。

`xFetch` 和 `xUnfetch` 提供只读版本页的 pin 与释放，页引用存在期间不得重用内存或槽位。逻辑 MAIN 可变，不能将整个文件标成 immutable。启用 mmap 的收益单独评估；核心性能验收仍包含 mmap=0，以证明普通读取路径本身达到目标。

## 6 提交与缓存可见性

```text
捕获完整事务 WAL
  -> 构造 WAL 帧到事务的映射
  -> Keeper 多数派持久提交并返回确定回执
  -> 发布已确认 WalFrameDirectory 与不可变页引用
  -> xSync 成功返回
  -> SQLite 发布本地提交
```

捕获层应复用页缓冲和帧偏移，将最终提交页的 buffer 引用传入缓存。不能为了维护目录再次复制整笔 payload 或读取完整 Keeper 记录。新的页字节可以直接为后续 checkpoint 服务；未修改页没有缓存维护工作。

WAL 尚未提交的 spill 页允许供该 SQLite 写事务使用，但必须留在私有 WAL generation 中。提交失败、回滚和 Savepoint 回滚不能污染共享 PageVersionCache 或 MAIN。OutcomeUnknown 必须先通过原请求回执确定结果，不能按猜测的提交 LSN 发布新页。

缓存安装是可丢弃工作，不增加事务持久性屏障。写入 ACK 不能依赖缓存 fsync；目录发布失败也不能把一个已确认事务改报为确定未提交。Runtime 必须保持可从权威 WAL 重建，必要时将当前 session 标记为不可继续使用并按既有 OutcomeUnknown 规则处理。

## 7 原生 checkpoint 与 WAL reset

### 7.1 使用 SQLite 的回写规则

恢复服务内部的 `sqlite3_wal_checkpoint_v2` 能力；业务 SQL 仍不能任意更改关键存储 PRAGMA。正常维护使用专用连接执行 PASSIVE checkpoint，由 SQLite 决定受读者保护的安全帧边界。RESTART 或 TRUNCATE 仅用于原生锁条件允许的 reset，不再关闭全部业务连接以人为制造空闲会话。

VirtualMain 接受 checkpoint 的 MAIN `xWrite`，其含义是更新可重建的逻辑 MAIN 页引用。该写入必须对应一个已被 Keeper 确认、页号一致的 WAL 帧。它不产生第二笔业务事务，不上传 S3，也不触发第二次多数派提交。

### 7.2 精确识别回写的帧

适配器利用 `SQLITE_FCNTL_CKPT_START` 和 `CKPT_DONE` 建立 checkpoint 上下文，在该上下文内将 WAL `xRead` 的精确 generation、salt、offset 和长度映射为帧令牌。随后 MAIN `xWrite` 必须与令牌的页号、字节和已确认事务一致，再发布相应 PageRef。批量读取必须拆出可验证的每帧来源，不能仅依据 MAIN 页号猜测最新 LSN。

当前 vendored SQLite 的 checkpoint 是 WAL 页读取后紧接 MAIN 页写入，已有明确的适配位置。此调用约定必须成为 SQLite 升级门禁；实现不能读取未经版本适配的私有 SHM 偏移，也不能依靠后台线程猜测 SQLite 已推进到哪个 LSN。

`CKPT_DONE` 是复制阶段结束通知，并不承诺 checkpoint 成功、MAIN 已同步或 SHM 已记录完成。当前源码在出错后也可能发送该通知，部分 checkpoint 还可能不调用 MAIN `xSync`。因此每个成功 MAIN `xWrite` 都必须独立发布可正确重读的目录引用；不能把全部正确性寄托在 DONE 或最终 xSync 上。

### 7.3 发布与崩溃顺序

每个 MAIN `xWrite` 返回成功前，其 PageRef 必须已可见且可从 Keeper 保留历史重建，即使字节缓存因容量不足而没有落地。MAIN `xTruncate` 原子发布长度及范围删除；`xSync` 验证已有回写引用均属于已确认 WAL，并完成必要的内存发布，不把本地 cache fsync 作为数据持久性依据。

发生中途错误时，保留已经成功回写的页引用，由 SQLite 保留 WAL 和实际 backfill 进度。不能回滚这些目录更新后仍让 SQLite 认为页已回写。恢复时整套本地 MAIN 目录、WAL、SHM 均被视为暂存，由 Keeper 的一致切点重新建立后才打开 SQLite。

### 7.4 WAL generation 协议

将 stream 的提交 LSN、SQLite WAL generation 和 S3 compaction 水位彻底分离。原生 SQLite 准备重置 WAL 并写入新 header 时，CommitAdapter 在接受新 generation 前，使用幂等控制命令向 Keeper 申请新 generation。条件包含 owner epoch、旧 generation、已确认末端提交及 header 身份。

Keeper 必须确认旧 generation 的提交已全部可由其日志或已发布归档重建。新 generation 的起点与旧提交末端绑定，stream LSN 不归零。本地 FrameDirectory 和捕获游标按新 header 重置，不能让复用的帧号匹配旧 generation。控制命令失败或结果未知时不接受新的业务提交，先查明控制命令结果。

该控制命令只发生在 WAL generation 变化，不发生在每次查询或部分 checkpoint。空 generation 也必须有可重试的明确身份。当前 `RotateWalSession` 的关闭连接前提与恢复入口需要相应替换，旧协议不能与新行为混用。

## 8 历史保留与长事务

Runtime 从权威 ReadView(B) 初始化 MAIN，在 Keeper 登记历史保留 token。部分 checkpoint 的新页引用来自已确认 WAL，旧页仍由 B 的基线或保留历史解析。Keeper 和对象 GC 必须保留这些引用的可重建路径，不能因为本地某次缓存命中而释放远端历史。

完整 checkpoint 到 T 后，先取得并固定可重建的 ReadView(T)，再原子更新目录的基线及保留 token，最后释放不再被任何读者、未完成 I/O 或 MAIN 引用需要的旧保留。对于仍被引用的旧页版本，compaction 可改变物理来源但不能改变身份或中断解析。

长读事务的 end mark 由 SQLite 维护。checkpoint 在安全帧停止；后台缓存可以继续为不同 PageVersionId 保存字节，不覆盖旧读者持有的页。未使用的缓存页按 CLOCK 淘汰，pin 页计入实际预算。

未修改 SQLite 内核、有限本地 WAL 和无限时长旧事务不能同时保证持续写入永不受阻。最终服务应有跨语句的事务时限、snapshot pin 配额和 WAL 软硬水位；现有单条 SQL 60 秒限制不能代替事务生命周期限制。长期快照导出使用独立历史 ReadView，不占主写 Compute 的原生 WAL read mark。不得静默截断旧读者需要的 WAL。

## 9 Keeper 读取协议与批量数据路径

拟议接口：

```text
OpenReadView(history, consistency, minimum_commit_receipt?) -> ReadView
ReadPages(view_token, page_ranges, expected_versions?, max_response_bytes)
  -> [page_no, PageVersionId, checksum, payload_or_absent]
RenewReadView(retention_token)
ReleaseReadView(retention_token)
BeginWalGeneration(owner_epoch, previous_generation, committed_tip, request_id)
```

OpenReadView 使用 Raft 的权威读屏障建立切点。对该固定、仍被保留的视图，后续页读取验证 token 并读取不可变历史，不为每个 page batch 再做一次线性一致读。token 的有效性和本地缓存命中不同：即使 token 需要续期，已有不可变字节也无需重新下载。

RPC payload 使用整块 bytes 编解码，避免 Vec<u8> 逐元素处理。批量响应直接进入 cache-owned extent，页引用共享接收缓冲；不逐页分配后再写一遍临时 cache 文件。传输使用长连接和有界并发，重试保持相同读视图和页版本。

预读根据实际连续访问扩展，按顺序流维护状态，不依赖全库单个连续计数器。随机点查保持窄读；连续范围在受预算限制的 extent 中合并 metadata、网络与磁盘 I/O。前台需求优先，后台预取队列与字节预留有硬上限。

Keeper 的 Page Base 和窗口缓存保持已打开文件句柄、有界 verified block cache，并合并 preadv。命中时不逐块执行 open、stat、seek、mtime 更新；LRU 持久提示由后台批处理。驻留 verified block 不重复读盘并计算相同 block checksum。

## 10 持久页版本索引与 compaction

Keeper 在已验证 apply 中维护页版本目录，复用现有 frame offset，按页号和提交位置索引，不在每次 ReadPages 中重新解码整笔 WAL。最新状态的目录更新和提交状态原子发布；历史版本由有序变更、截断事件和不可变 Base 索引共同表示。内存目录仅保留有界的提交增量，完整 Base 版本索引分页读取，不在每个 Keeper 的 heap 中常驻全库全部页的历史。

Page Base 的索引增加每页来源版本的压缩表。同一验证块可以包含不同来源 LSN 的页，不能用整个 Base 的安装 LSN 作为块内所有页的新身份。按页号分组、LSN 差分和共享 HistoryId 压缩 metadata；索引节点和页面 payload 分离。

归档、恢复 checkpoint 和 S3-only 恢复保存相同版本来源及截断事件。compaction 先发布完整新索引和数据，再切换解析目录；历史保留 token 决定旧物理路径何时可释放。计算内容摘要仅作为字节校验和物理去重，不能代替页版本归属证明。

页版本目录构建不能成为新的前台全库复制。每笔提交的更新量与实际最终修改页数相关，持久索引在后台批量生成；当前连续提交范围由有界内存增量和既有权威 Journal 支撑。ReadView 的目录描述符绑定 BaseRoot、连续 delta 索引和精确末端提交；不要求每次提交都生成一棵完整的持久树。Raft 快照和恢复 root 保存确认的索引引用及有界增量，不把全库目录打成一个必须装入 RAM 的巨型快照。达到 metadata 或归档预算时显式背压，不能跳过版本更新后继续发布提交目录。

## 11 截断与异步竞争

数据库截断生成带提交位置的范围 tombstone，重新扩展生成对应的页出生信息。目录查找同时检查 ReadView 的页数、最新相关 tombstone 和页版本来源，不能让旧槽位中的高页号内容重新出现。截断再扩展、VACUUM 和页号复用均按实际 WAL 和 MAIN 操作处理。

异步读取的结果只能插入其自身 PageVersionId。把结果安装进 MAIN 或逻辑热页目录时，还须比较目录 sequence、history identity 和预期版本；不匹配时可保留为旧版本缓存，不能覆盖当前引用。slot generation 则防止结果写入已分配给其他页的槽位，两种检查不能互相替代。

一笔事务多次修改同页、同页内容改回原值、回滚以及 generation 帧号复用均不能通过 checksum 相等绕过来源检查。并发 checkpoint 和预取固定各自来源，不共享一个可变的 latest-page 缓冲。

## 12 缓存预算与节点共享

缓存采用节点共享池及租户配额，分别统计 SQLite pager、RAM data、元数据、磁盘 data、磁盘索引、WAL、pin 和在途 I/O。Runtime 数量增加不按最大活跃数静态平分全部资源，也不为每个数据库重复预留完整上限。热点库可借用空闲预算，借用可回收，tenant 上限和节点总上限始终有效。

RAM 页和磁盘页以相同 PageVersionId 命中。淘汰采用分片 CLOCK 与扫描隔离，常规命中只设置引用位；不得每插入一页扫描所有缓存条目。相邻预取页按 extent 安装，磁盘回写批量进行，磁盘层失败或队列满时可以只保留 RAM 页及正确版本引用。

统计 OS page cache 与显式 RAM 缓存的叠加成本，使用进程或容器内存上限约束实际占用。不能把 explicit cache 配额称为进程 RSS 上限。元数据增长、指针 pin 和接收缓冲均纳入预算，不能因共享 Arc 而少计物理保留字节。

L2 缓存使用版本化文件格式与自校验记录，可在 Compute 重启后恢复候选索引。候选条目只有在新的权威 ReadView 或 MAIN 引用选中相同 PageVersionId 后才能命中；启动不盲信旧目录。使用完整记录或 segment footer 发布和延迟 checkpoint，缓存数据不要求逐页 fsync，损坏或未完成记录作 miss。缓存重建不扫描整个逻辑数据库。

同一 Manager 进程内共享 RAM。多个 Compute 进程共享已封存的不可变 L2 extent，各自只写拥有独占权的活动文件；不让两个进程原地覆盖同一槽位。节点共享控制区负责容量授予、封存目录发布和 pin 计数，查询读取进程本地索引和已打开 extent，无逐页 IPC。回收必须保留仍被其他进程打开或 pin 的物理空间额度，不能把 unlink 当成立即释放磁盘。

## 13 会话所有权与新鲜度

同一数据库的所有可写 SQLite 连接共享一个有效 WriterSession、WAL 和 MainDirectory。多台 Compute 不能各自持有可写缓存后仅依靠最终提交冲突维持 SQLite 会话正确性。

WriterSession 需要 Keeper 管理的 owner UUID、单调 fencing epoch 和可续期的有界租约。新 owner 的授予必须与旧 owner 的读写服务期限交接；旧 Compute 不能在失去有效 session 后继续接收声称读取当前主库状态的新事务。每个请求只需检查本地安全截止时间，续期在后台批量完成。

默认授予期限5秒、每秒续期，作为新协议的初始运行参数。授予与续期经 Region Raft 确认，续期可以按 Region 批量提交。Compute 的截止时间从请求发出时计算，扣除有界时钟速率误差与安全裕量，不能从响应到达时重新获得完整5秒。新 leader 无法证明旧授予已经失效时，等待一个保守的完整授予期限再允许交接；旧 leader 无法通过多数派续期后会失去有效服务期限。

若使用无每请求 Raft 往返的时间租约，协议必须明确时钟速率误差、暂停检测、安全裕量和 leader 变更规则，旧 owner 的最晚停止时刻必须早于新 owner 可服务时刻。无法满足该时间模型时，严格新鲜读使用读屏障；不能把 writer epoch 仅防写冲突包装为无条件的读取线性一致性。

Linux 使用包含系统休眠时间的单调时钟；进程暂停后恢复须重新检查期限。VM 时间回滚、快照恢复和超出时钟误差契约的环境必须使 session 失效并重新获取权威状态。租约参数属于可验证的协议条件，不是缓存 TTL；最终实现须有独立的交接状态机和对抗暂停、丢包及换主的测试。

单一有效 session 内的读写遵循 SQLite 事务隔离。跨 Compute 的只读服务用独立 ReadView 表达所需切点、最小提交回执及可接受陈旧度，不把一个副本缓存命中解释成全局最新。写者切换可以复用不可变页缓存，但必须重新取得权威 MAIN 目录及会话 token。

正常重启或接管的顺序是：取得排他的 WriterSession，解析所有旧未定提交，固定 Keeper 已确认末端 H 的 ReadView，幂等开始以 H 为起点的新 WAL generation，再用该目录初始化虚拟 MAIN。旧 WAL 和 SHM 在打开 SQLite 前移除，不必下载全部旧 WAL 才能启动；旧 L2 仅提供按新目录验证的页候选。ReadView 可以由 Base 加完整 delta 描述，不要求在启动前生成新的全量 S3 Base。

## 14 需要替换的现有实现

| 当前位置 | 最终职责变化 |
| --- | --- |
| `runtime/engine/base.rs` | 从固定 BaseImage 和全库 version key 改为稳定 VirtualMain 与精确 PageRef 解析 |
| `storage/page_cache.rs` | 改为节点共享的两级不可变版本缓存、CLOCK、pin 和 slot generation |
| `sqlite/vfs.rs` | 接受受控 checkpoint 的 MAIN 写入、截断和同步；关联 WAL 帧令牌；实现只读 fetch pin |
| `sqlite/connection.rs` | 保留业务存储保护，增加内部原生 checkpoint 管理；避免维护时关闭重开业务连接 |
| `runtime/engine/wal.rs` | 发布已确认帧目录；原生 WAL reset 与 Keeper generation 绑定；移除以重开连接为前提的常规轮转 |
| `runtime/engine/recovery.rs` | 权威 ReadView 初始化和 WAL 重建；验证 L2 候选版本，不信任旧 MAIN、SHM 和未确认尾部 |
| `app/manager.rs` | 节点共享预算、checkpoint 调度、事务生命周期和 session 租约管理 |
| `keeper/rpc.rs` | 批量 bytes、ReadView token 与精确页版本返回；固定视图读移出逐次 quorum 路径 |
| `keeper/state` | apply 时复用页索引，保留版本来源、截断范围及历史保留 token |
| `storage/base_reader.rs` 和 `window_cache.rs` | 保留块与文件句柄，批量读取，移除命中时重复元数据操作 |
| `formats`、compaction、recovery | 页版本来源持久化和跨物理布局稳定，升级格式与恢复协议 |

不保留全库 MAIN 换键作为正常维护分支。异常恢复使用重建路径；性能验收不能靠特殊基准参数绕开正式数据路径。

## 15 实现依赖与完成标准

以下是同一个最终方案的依赖顺序，每一项均保留到长期架构中：

1. 定义页版本、读视图、保留 token、generation 和 session 协议，升级 apply、Base 与恢复格式。
2. 建立节点缓存及 MainDirectory，完成批量读取、缓冲所有权、CLOCK 和持久候选索引。
3. 接入原生 checkpoint 的帧关联、MAIN 回写和 reset 握手，替换关闭重开流程。
4. 贯通 session 交接、历史 GC、重启复用和多节点故障边界。
5. 在相同正式路径上通过正确性和性能门禁，删除被替代的正常读取与轮转路径。

在第5项完成前不把若干局部性能提升称为最终方案交付。无需为了节约改动量保留一套永远触发全缓存失效的兼容架构。

## 16 正确性验收

现有 SQL、事务、幂等、Raft、恢复与 SQLite upstream 测试继续运行。新增验证围绕协议不变量和真实 SQLite 调用序列，不以模拟缓存类自证正确。

| 场景 | 必须观察到的结果 |
| --- | --- |
| 预热1000页，仅修改5页后 checkpoint 和 reset | 未修改页身份与字节位置保持，5页按实际提交更新；查询与 SQLite 一致 |
| 旧事务持续读取，多连接写入与部分 checkpoint | 旧事务不见新值；checkpoint 不越过安全帧；新事务看到对应提交 |
| SQLite `CKPT_DONE` 后失败、部分 checkpoint 没有 MAIN xSync | MAIN 与剩余 WAL 仍可正确读取，不把通知当成完成提交 |
| WAL header 重写、空 generation、重试与 OutcomeUnknown | generation 单调且唯一，旧帧号不匹配新会话，控制回执可重试 |
| 预取返回与提交、checkpoint、淘汰、截断并发 | 旧结果不能替换新引用，重用槽位不被旧 I/O 写坏 |
| 截断后扩展、页号复用、同页多次更新和回滚 | 没有旧内容复活，没有未提交字节进入共享缓存 |
| cache 数据或索引损坏、磁盘满、RAM pin 满 | 作 miss、受控背压或明确资源错误；不错误返回数据、不丢已 ACK 提交 |
| Commit ACK、目录发布、MAIN write、WAL reset 各边界崩溃 | 丢弃本地暂存后，从 Keeper 或允许的 S3 恢复切点得到正确状态 |
| compaction、Raft 换主、WriterSession 交接与 PITR | 不变页身份稳定；跨 history 不串库；保留 token 阻止引用路径提前回收 |
| 长事务耗尽 WAL 或 pin 预算 | 遵守显式事务和容量策略，不截断活跃快照、不无限增长 |

对 checkpoint 使用可记录的真实 VFS trace，检查 WAL 读取与 MAIN 写入对应关系、锁持有区间、页长度和部分失败顺序。升级 vendored SQLite 必须重新通过这些门禁。

### 16.1 已验证的 checkpoint 适配条件

使用本仓库 vendored SQLite 编译并运行了[真实 VFS 探针](experiments/checkpoint-vfs-probe.c)，[原始输出](experiments/checkpoint-vfs-probe-output.txt)的 SQLite sourceid 与 fast8 基准一致。探针将实际 WAL 读取 offset 和页面字节关联到后续 MAIN 写入，并委托原生 VFS 保存数据。

- 旧读事务存在时，4个 WAL 帧仅 backfill 2个，MAIN 页与来源帧一一对应；旧事务仍读取旧值，新查询读取新值。
- 该部分 checkpoint 出现 START、MAIN 写入和 DONE，MAIN xSync 次数为0。
- 完整 checkpoint 的 DONE 发生在 MAIN xSync 之前。
- 首个 MAIN 写入注入 IOERR 后仍出现 DONE；去掉故障后重试成功，SQLite integrity_check 通过。

这些结果验证原生回调的适配条件和错误顺序，不验证尚未实现的页版本目录、租约、远端持久性或性能目标。探针编译命令位于源码头部；生产 SQLite 内核没有修改。

## 17 性能验收与可观测性

数据集至少覆盖256 MiB、4 GiB和32 GiB，分别测试 pager 命中、RAM 命中、L2 加热 OS 命中、真实本地冷盘以及远程冷读。CPU、内存和磁盘预算独立固定；明确工作集和目录是否驻留。运行相同 trace 及不同随机种子 trace，避免将重复请求序列当作普遍工作集命中率。

每组至少5轮，在独占或固定配额的机器上交替引擎顺序，报告各轮值、中位数和分位数。保留同机单 Keeper 对照，再单独报告跨主机三 Keeper；前者隔离读取软件成本，后者覆盖实际复制拓扑。热读门禁不在查询间重启进程；另设 Compute 重启与整机重启阶段，完整报告启动、索引验证、预热及首条 SQL 成本。另用100 GiB逻辑库验证稀疏读取、目录分页和配额，不能用常驻全库元数据换取小库成绩。

读写混合至少覆盖每轮改动1%、10%、100%热页及大量重复修改同页；强制经过多次原生 checkpoint、部分 checkpoint 和 WAL reset。比较事件前后的未修改页命中、额外 RPC、p99 和连接寿命，不能只测静态纯读。

新增直接可归因的指标：

- pager、RAM、L2、远程分层命中数；目录 metadata miss 与真正 data miss 分开。
- MainDirectory 查找、pin、复制、磁盘读取、checksum、编码、网络等待、Keeper 解析各段耗时；包络不得相加。
- 每 SQL 的 RPC 数、系统调用数、分配数、复制字节、cache pwrite 字节；纯热读写回应为0。
- 页版本复用、截断失效、异步旧响应丢弃、slot generation 冲突、token 续期和目录缺口。
- checkpoint safe/backfill 帧、未回写 WAL 字节、最长读事务、pin 字节、reset 次数及停顿。
- 节点 RAM、元数据、OS page cache、L2、WAL和在途预留的实际峰值与配额。

若热命中仍有查询期 RPC，或相同版本页面仍被反复 pwrite、校验和分配，优先修正数据路径，不通过扩大 S3 GET 配额掩盖。

## 18 格式升级与发布

升级覆盖 RPC、Page Base 版本索引、归档记录、恢复 root 和本地 L2 cache 格式。既有格式没有完整逐页来源身份时，不能从 checksum 或当前 Base LSN 猜测来源。使用维护窗口停写，解决所有未定提交，在权威切点 T 验证现有数据并建立新版本目录和恢复 root，再通过 Raft 记录新协议能力及切点，之后授予新 WriterSession。

本地旧缓存可以直接丢弃，数据库持久数据不能作为缓存处理。离线迁移旧 Base 时可以在 T 为每页分配一次确定的导入版本；之后版本身份必须贯穿所有 compaction 和恢复。发布门禁包含从迁移后 S3 root 恢复到新集群的端到端校验。

所有参与节点支持新协议后才接受新格式写入。旧二进制明确拒绝新格式，不能混合运行。回退必须使用经过验证的格式迁移或恢复流程，不能直接切回旧二进制，也不能丢弃升级后已经 ACK 的事务。发布前的性能门禁覆盖正式协议与租约续期，不能关闭这些功能取得对照成绩。

## 19 源码与协议参考

- [Granatum 当前架构](sqlite-remote-storage-production-design.md)、[当前性能证据](performance.md)。
- [fast8 基准结果](https://github.com/krun-dev/database-benchmarks/tree/e8adb5cf72b6572fc39a5a65a60697358e083147/reference/2026-11-05-fast8)。
- [Granatum 页缓存](../src/storage/page_cache.rs)、[固定 MAIN](../src/runtime/engine/base.rs)、[WAL 提交与轮转](../src/runtime/engine/wal.rs)、[VFS](../src/sqlite/vfs.rs)。
- [vendored SQLite](../vendor/sqlite/sqlite3.c)：`walCheckpoint`、`sqlite3WalCheckpoint`、`SQLITE_FCNTL_CKPT_START` 与 `CKPT_DONE`。
- [SQLite WAL 工作方式](https://www.sqlite.org/wal.html)、[checkpoint API](https://www.sqlite.org/c3ref/wal_checkpoint_v2.html)、[WAL 和 SHM 格式](https://www.sqlite.org/walformat.html)、[VFS 文件控制](https://www.sqlite.org/c3ref/c_fcntl_begin_atomic_write.html)。
- [Neon file cache](https://github.com/neondatabase/neon/blob/fa504217c61bbcaf5c512d75830564541f917f8f/pgxn/neon/file_cache.c)：稳定页标识、分块读写、缓存 pin 和预取并发保护。
- [Neon pagestore smgr](https://github.com/neondatabase/neon/blob/fa504217c61bbcaf5c512d75830564541f917f8f/pgxn/neon/pagestore_smgr.c)：本地缓存写入、按页 LSN 和副本重放配合。
- [Neon last written LSN cache](https://github.com/neondatabase/neon/blob/fa504217c61bbcaf5c512d75830564541f917f8f/pgxn/neon/neon_lwlsncache.c)：逐页写入水位和保守缺失处理。
