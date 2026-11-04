# SQLite VFS 与轻量日志轮转：源码调查

调查日期：2026-11-04。本文记录外部实现、代码证据和待验证的设计判断，不代表 Granatum 已经实现这些能力；现行产品约束仍见 `sqlite-remote-storage-production-design.md`。

## 结论

应当把三个动作分开：停止向旧段追加、让新事务使用新段、回收旧段。旧读事务需要的是旧版本继续可读，不必因此阻止新段接收写入。归档、索引整理、页面合并和删除旧段应有自己的进度与资源预算。

“不修改 SQLite”并不意味着只能使用原生 WAL：Graft、mvSQLite 用 VFS 接管页事务，根本不启用 SQLite WAL。但如果保留原生 WAL 的全部语义，仅在 VFS 层换一个物理文件，SQLite 内部的 frame 编号、wal-index、read mark 和读视图并不会一起变成多代日志。

因此不能同时把“未修改 upstream SQLite、固定原生 WAL、关闭 checkpoint、有界本地 WAL、长读持续存在时仍能无限写入”当作现成可满足的条件。即使使用多段方案，长读和归档停滞仍然需要存储预算；预算耗尽时必须有明确的背压或事务期限。

## 1. Graft：VFS 接管事务，不使用 SQLite WAL

- [兼容性文档](https://graft.rs/docs/sqlite/compatibility/)明确不支持 WAL，推荐 `journal_mode=MEMORY`；持久性由 Graft 的事务存储提供，不能把这一设置直接用在普通 SQLite 文件上。
- 核对版本：`b07d9312dfdccc0c2de3c49fab890381d3436e0e`。
- [VolFile 源码](https://github.com/orbitinghail/graft/blob/b07d9312dfdccc0c2de3c49fab890381d3436e0e/crates/graft-sqlite/src/file/vol_file.rs)：`lock(Shared)` 获取 `VolumeReader` 快照；升级 `Reserved` 时尝试获取写锁并校验快照是否仍为最新；`write()` 写入 `VolumeWriter`；降锁到 `Shared` 时执行 `writer.commit()`。
- 读操作使用连接当前的 reader/writer，数据库 change counter 根据快照生成，让 SQLite 识别视图变化。
- 借鉴点：事务级快照、事务私有页写集、提交后发布新版本。无需为了 SQLite WAL 的复用制造断连窗口。
- 边界：[复制到对象存储是异步的](https://graft.rs/docs/sqlite/)。这不能直接代替 Granatum 的 Keeper ACK 持久性要求，也不能据此推断两者提交性能相同。

## 2. mvSQLite：页版本与提交交给外部事务存储

- 核对版本：`ce008f14b35d55155091124c601756c6d1d85a91`。
- [SQLite VFS](https://github.com/losfair/mvsqlite/blob/ce008f14b35d55155091124c601756c6d1d85a91/mvsqlite/src/vfs.rs)使用 `WalDisabled`；非 MAIN 文件走临时文件；`sync()` 不承担远端事务提交。
- [VFS 回调](https://github.com/losfair/mvsqlite/blob/ce008f14b35d55155091124c601756c6d1d85a91/mvsqlite/src/sqlite_vfs/mod.rs)将 `COMMIT_PHASETWO` 转为提交确认标志。
- [页事务实现](https://github.com/losfair/mvsqlite/blob/ce008f14b35d55155091124c601756c6d1d85a91/mvfs/src/vfs.rs)在降锁越过 Reserved 边界时调用 `finalize_transaction()`，根据确认标志提交或丢弃写集；读操作使用事务版本。
- 借鉴点：SQLite 的页事务可以映射到另一套事务存储；无需维持 SQLite WAL 生命周期。
- 边界：它的 FoundationDB 事务与冲突处理不能原样替代 Keeper 单 writer、epoch fencing 和幂等收据。Granatum 不需要引入多 writer 才能使用事务级读快照。

## 3. dqlite：仍然 checkpoint，不符合本次低停顿目标

- 核对版本：`905508857cd1b4565e4722749ea18160878a5d84`。
- [src/vfs.c](https://github.com/canonical/dqlite/blob/905508857cd1b4565e4722749ea18160878a5d84/src/vfs.c)：提交应用后根据 `checkpoint_threshold` 判断是否尝试 checkpoint。
- `vfsCheckpoint()` 尝试获取全部 SHM 锁；失败返回 BUSY，成功则调用 `sqlite3_wal_checkpoint_v2(..., SQLITE_CHECKPOINT_TRUNCATE, ...)`，完成整个 WAL 的 checkpoint 后释放锁。
- 可借鉴“不等待忙读者”的策略，但成功路径仍有整段处理，不能用它证明轮转是固定成本。

## 4. libSQL：WAL 接口值得借鉴，历史分段实现不能照搬

- [WAL 扩展文档](https://github.com/tursodatabase/libsql/blob/main/libsql-sqlite3/doc/libsql_extensions.md)描述了替换 WAL routines 的接口；这属于 libSQL 对 SQLite 的扩展，不是 upstream VFS 已经提供的能力。
- [Wal trait](https://github.com/tursodatabase/libsql/blob/d6c75af6353bb1c34985399608e37cd272a35aa1/libsql-sys/src/wal/mod.rs)覆盖读写事务、frame 查找/读取、提交页写入、savepoint/undo 和 checkpoint。它比文件偏移层更适合表达多版本日志。
- 历史 native WAL 调查固定在删除前版本 `3d93148b7c7b89c853bdfd156deee9694644f06a`：
  - [shared_wal.rs](https://github.com/tursodatabase/libsql/blob/3d93148b7c7b89c853bdfd156deee9694644f06a/libsql-wal/src/shared_wal.rs)：`begin_read()` 记录读上界并持有当前段引用；`swap_current()` 创建新段、封旧段、发布新 current。
  - [transaction.rs](https://github.com/tursodatabase/libsql/blob/3d93148b7c7b89c853bdfd156deee9694644f06a/libsql-wal/src/transaction.rs)：读事务持有旧段 `Arc`，结束后减少 reader count。
  - [segment/list.rs](https://github.com/tursodatabase/libsql/blob/3d93148b7c7b89c853bdfd156deee9694644f06a/libsql-wal/src/segment/list.rs)：checkpoint 根据持久化水位和 reader 引用筛选可处理的段。
  - **关键反例**：[segment/current.rs](https://github.com/tursodatabase/libsql/blob/3d93148b7c7b89c853bdfd156deee9694644f06a/libsql-wal/src/segment/current.rs)的 `seal()` 会合并整个段的索引、写索引并执行两次 `sync_all()`。它在切段路径内执行，不能称为只有指针切换的轻量轮转。
- [删除提交](https://github.com/tursodatabase/libsql/commit/8d6ba10505a11339efe74b4f53634c87f89872a5)明确说明 native WAL 未达到生产要求且无人维护。只参考状态分离思路，不把这份历史代码当作生产验证。
- 另一个 [Bottomless wrapper](https://github.com/tursodatabase/libsql/blob/d6c75af6353bb1c34985399608e37cd272a35aa1/bottomless/src/bottomless_wal.rs)仍会调用底层 checkpoint，再开始新 generation；同样不是“无需 checkpoint 的轻量轮转”证据。

## 5. LiteVFS 与 SQLite WAL2

- [LiteVFS](https://github.com/superfly/litevfs)的已列限制包括 WAL 数据库只能读取、不能修改。不能将它作为原生 WAL 连续写入轮转的参考实现。
- [SQLite WAL2 分支](https://sqlite.org/src/doc/wal2/doc/wal2.md)使用两个 WAL：写入切到第二个文件后，第一个才可 checkpoint；再次复用第一个之前仍要完成相应 checkpoint。它把追加和旧文件处理分开，但没有消除回写或回收约束，而且要求该分支的 SQLite。

## 对 Granatum 的判断

现有代码已经具备按 LSN 读取页的基础：`BaseImage::RegionOverlay`、Keeper 的 `at_lsn` 页读取接口。当前限制来自另外两处：MAIN 基线按文件句柄固定，`prepare_database_session()` 只在没有活跃句柄时切会话；持久化命令 `WalTxnRecordV1` 又携带原生 WAL header、salt、frame 编号和 checksum。

优先验证 Graft/mvSQLite 的事务 VFS 方向：保留 upstream SQLite 和单 writer，把页写集映射到 Keeper 事务，按事务固定读 LSN，底层日志分段独立推进。它有机会同时去掉原生 SQLite WAL 轮转和内核补丁，但需要调整现行“固定 WAL 模式”约束以及提交/恢复协议，不是改一个 PRAGMA。

如果必须保留 SQLite WAL 事务路径，则应评估有明确事务接口的 WAL 扩展，支持旧读视图保留旧段。仅增加一次“无读者时快速 reset”可以减少短事务场景的停顿，却仍依赖读者空隙，不能解决持续读者下的有界轮转。

两条路线均不能把网络等待、索引全量整理、归档、compaction 或物理删除塞进切段临界区。正常事务等待 Keeper 持久化 ACK 仍然必须存在；目标是消除轮转额外引入的整段工作，而不是取消提交的持久化成本。

## 实现前需要验证的具体边界

1. **提交确认与失败传播**：VFS 什么时候可以 ACK、远端结果不确定时如何幂等查询、回滚后如何丢弃页缓存。不能只照搬 unlock 回调。SQLite 还提供 [batch atomic write 文件控制](https://sqlite.org/c3ref/c_fcntl_begin_atomic_write.html)，但必须检查启用条件、cache spill、大事务及失败后的普通 journal 回退，不能假定所有事务都经过该路径。
2. **旧读视图**：长读跨多次切段仍返回同一快照；新读看到新提交。快照引用要覆盖 MAIN 基线、日志段和 GC，而不仅是保存一个 LSN 数值。
3. **回滚与缓存**：显式事务、savepoint、语句失败、读后升级写失败、缓存溢出均不发布未提交页；SQLite pager 和 Compute 页缓存不能读取旧版本或未提交版本。
4. **有界性**：切段元数据开销不随 WAL 长度增长；事务暂存、旧读引用、待归档段都有预算。正常切换异步回收；预算耗尽单独处理背压。
5. **崩溃恢复**：至少覆盖切段前后、Keeper ACK 前后、ACK 丢失、归档前后、旧段回收前后；只以已提交日志恢复。
6. **性能验收**：保留连接，记录每次轮转时间、写入 p99/max、包括维护的总体 TPS，以及长读并发时的积压。仅重跑 Granatum 单 Keeper；SQLite 和其他后端复用已有数据并注明来源。实现和正确性验证完成前不宣称性能改善。

本轮撤销了尚未完成的 checkpoint 入口 reset 补丁及配套隐式会话切换改动；没有修改现有提交语义，也没有运行新的性能测试。
