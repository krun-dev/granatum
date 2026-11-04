# Keeper 写入路径：现状与文件存储改造方向

按用户要求停止继续做性能对照。本文依据已完成的阶段计时和代码核对提出后续方向，不把中止的矩阵描述为完整跑分。

## 后续实现

本文以下计时和判断对应本轮全内存改造之前的版本。后续已采用 redb 内存 backend、共享内存 payload、持久 Raft 日志和原子完整快照，移除了状态机的逐事务磁盘同步。没有自研通用 KV 或冷索引。当前实现、恢复边界与 500 库内存测量见[内存状态机报告](2026-11-04-memory-state-machine.md)。

## 当时的判断

可以不用 redb。当前昂贵的是每个事务在 Raft 日志持久化之后，继续等待另一份 Journal 内容和 redb 状态机事务立即持久化。redb 的立即提交确实贡献了显著延迟；需要改变的是这些数据在提交协议中的职责。

这轮已经将 Raft 日志改成直接追加文件，并省略符合 OpenRaft 契约的独立 committed 元数据事务，Journal 与 Region record 也已共享 payload。但是状态机仍同步持久化，因此改造尚未消除主要的后半段等待。

在替换测试机之前完成的优化版 64 MiB 单节点阶段，1,000 笔事务累计记录：Raft append 约 1.33 秒，状态机 apply 约 4.81 秒，其中 redb metadata commit 约 3.45 秒。它们是包含嵌套关系的累计计时，不能相加或直接解释为 p50 的分解。该阶段单行事务 p50 约 9.33 ms。来源为已完成的私有原始样本，测量 ELF SHA256 为 `b3637b5583e7be3a8b34bb9f9ac4559101a1499e08f01e85b83e1cca50a14150`；后续两处启动恢复修正的最终 ELF 为 `e10e56d0686c6b3dbe457c964061e88f2a78d2bc2973417a6cb5bfda2978de93`，未将两版样本混算。

同一阶段还有 1,008 次 Compute WAL xSync，73 次 S3 GET、没有 S3 PUT。请求数包含循环内维护；不能称写入阶段完全没有 S3 访问，但不存在每笔事务等待一次 S3 PUT 的路径。

## 推荐的目标

```text
事务 → 多数派文件日志持久化 → 有序内存 apply 完成 → 返回结果
                               ↓
                       后台生成索引和持久 checkpoint
```

这里仍等待确定的内存 apply 结果，保留 writer fencing、幂等判定和提交后的读可见性；不把任何已写日志的请求直接视为业务成功。

这里的 checkpoint 指本地状态恢复切点，复用 Raft 状态快照的切点与发布边界，不启用 SQLite checkpoint，也不额外引入一套独立恢复根。

| 数据 | 建议职责 |
| --- | --- |
| Raft entry、vote、成员变更 | 本地分段顺序日志，承担持久性与重放依据 |
| Journal 与 WAL payload | 直接引用这份日志中的稳定文件号和偏移，减少第二份内容落盘 |
| head、receipt、LSN、页位置 | 根据已提交日志有序更新的内存状态与索引；可从 checkpoint 和后续日志重建 |
| checkpoint | 后台写不可变状态及索引块，文件同步、原子发布、目录同步后推进恢复位置 |
| 冷元数据 | 按块读取的 checkpoint 索引及全局有界缓存，避免全部常驻内存 |

按 Region 聚合日志和 checkpoint，不为每个数据库创建日志、元数据文件或后台线程。这样才适合大量独立数据库的目标。

可以先让 redb 只承担后台可重建索引，验证提交路径，再完整替换其索引实现；这不需要保留旧持久格式或混合版本支持。若直接完整移除 redb，也必须覆盖下述职责，不能只删除 `Immediate` 或把各个状态改写成独立 JSON 文件。

## 必须同时解决的三个边界

1. **重启后的提交边界。** 当前省略 committed 指针依赖 apply 已持久化。若改成内存 apply，必须从持久 checkpoint 重放，并在 Raft 确认提交前缀、完成对应内存 apply 后开放读取与请求查重。不能把日志中未确认的尾部直接当成已提交，也不能用一个滞后的持久索引对外服务。
2. **日志回收。** 本地文件偏移必须稳定，采用分段追加和整段回收。Raft purge、checkpoint 覆盖范围、未归档 Journal、live-tail 读取及文件 pin 要共同决定可回收位置。当前单文件日志的重写压缩会改变偏移，不能直接给共享内容引用使用。
3. **有界内存和一致视图。** redb 当前提供多表原子事务、范围读取与 MVCC。新实现需用完整事务记录和单调 apply 位置维护 head/receipt/索引的一致性；checkpoint 捕获明确的状态切点。百万个库的全部 head、receipt、页映射不能一起装入内存，冷状态需留在可按块查询的索引中。

这些是删除 redb 后需要接替的具体职责，不需要重做一个支持任意事务、通用查询和旧格式兼容的 KV 产品。

## 后续顺序

1. **先去掉 Compute 可重建 WAL 的重复同步刷盘。** [VFS xSync](../src/sqlite/vfs.rs) 当前先同步本地文件，再捕获 WAL 并等待 Keeper。恢复入口已从 Region 重建 WAL；可改为远端持久确认满足 xSync 的持久性，保留本地 xWrite、WAL 校验、错误状态隔离以及重启重建。
2. **将 Keeper 投影持久化移出每笔事务确认路径。** 以分段日志为唯一内容依据，内存 apply 完成后返回，索引和 checkpoint 后台发布。它是预计影响最大的结构变化；收益须验证，不能预先承诺延迟倍数。
3. **专用日志 writer 与 group commit。** 当前 async append 内仍执行阻塞文件同步。使用有界队列的写入线程，合并同一 Region 的多库追加，落盘后按位置通知完成；队列排空及时 flush，不固定等满批次。它改善并发吞吐，单连接串行写不能获得同等摊销收益。
4. **压低 snapshot 和后台 I/O 干扰。** 本轮已移出 apply 锁，但完整 snapshot 仍会编码、复制和写入大量数据。后续以日志字节和回放预算控制触发，复用不可变文件或分块状态，并限制后台 I/O 对提交延迟的影响。
5. **单列冷读优化。** 冷随机读仍需要 TOS 往返，继续评估共享本地缓存、相邻页合并和扫描预取，同时看请求数与下载字节。它与当前小事务同步持久化的改造分别验收。

后续提交路径改动先用固定数据和短事务循环验证各个等待点，再运行相应崩溃恢复、幂等、切主和回收测试。完整冷读/compaction 矩阵用于阶段验收。

## 与 Neon 的关联

Neon Safekeeper 将顺序 WAL 写入和 flush 分开，接收端可以合并待处理追加；队列为空时可以立即 flush。其一秒定时器不表示每笔事务固定等待一秒。可参考固定版本的 [WAL storage](https://github.com/neondatabase/neon/blob/fa504217c61bbcaf5c512d75830564541f917f8f/safekeeper/src/wal_storage.rs) 和 [WAL receiver](https://github.com/neondatabase/neon/blob/fa504217c61bbcaf5c512d75830564541f917f8f/safekeeper/src/receive_wal.rs)。

Neon 公开的约 705 MiB/s 是 128 KiB WAL chunk、`fsync=true/commit=false` 的微基准，与单连接逐事务同步的 SQL QPS 不同，不能直接推算本项目应达到的延迟。[官方说明](https://neon.com/blog/recent-storage-performance-improvements-at-neon)
