# 正确性复核：最终缓存热路径

复核生产提交 `e2b90fb5e4c6aa1ee882e0b007a27df1bd9354ab`。此后冻结核心实现，只有发现正确性问题才修改；性能是否达到目标按实测记录。静态复核帮助检查不变量，不能替代动态测试；最终通过情况及原始日志见 [正确性验收](correctness.md)。

| 不变量 | 实现依据 | 对应验证 |
|---|---|---|
| 同一历史/页号只有一个候选，旧版本不能命中新版本 | `Candidates` 按历史/页号定位；get/get_mut/remove 都核对版本。历史身份仍包含在键中。CLOCK 和后台队列保留完整版本键。 | 迟到历史读取、旧版本移除、跨库隔离、同页连续替换 |
| 旧读者持有的字节不会被改写 | 只有 `Arc::get_mut` 确认 RAM 页独占后才尝试复用；底层 Bytes 仍被 L2 任务引用时，`try_into_mut` 失败，分配新字节。 | 原分配复用、共享字节保持不变、旧 RAM pin 与真实 SQLite xFetch 指针跨 checkpoint/淘汰 |
| 缓存准入失败不会让旧页冒充最新页 | ACK 后为最终 WAL 帧登记权威出处；advance_view 收到完整修改页集合，包含没有进入缓存的页，先失效再推进未修改页证明。 | 缓存关闭对照、rollback/savepoint、帧号复用、截断/扩容、提交缺口 |
| RAM 与 pin 按物理生命周期计费 | 同页替换只复用独占页的 charge；有 pin 时保留旧页和旧 charge，新页需要独立额度。池退出后仍存活的 pin 逐个释放时归还额度。 | pin 在淘汰后计费、关闭池后的逐 pin 额度回收、跨进程共享与进程崩溃回收 |
| 共享额度不会因优化而超发 | 活跃池保留的是已登记的 grant；其他 owner 发出压力后才归还空闲部分。单实例用量超过节点总限额时直接拒绝，不尝试借超额 credit。 | 本地额度耗尽不等待 CONTROL、空闲池响应其他 owner、崩溃 owner 回收与活跃 owner 保护 |
| 后台 L2 不能在合并时丢掉仍有效的候选 | 有界缓冲先计费，读取 pin 持共享锁；合并输入需排他锁，在同一个 DISK 锁内写出替换并更新位置；后台发布与合并互斥。 | 小文件合并、大 extent 碎片回收、保留未修改页、最终重开逐页核对 |
| 缓存失效不突破读视图与 GC 保留边界 | 缓存之外仍通过权威 ReadView/retention token 重建。完整 checkpoint 才推进 floor，最后一个 I/O 引用释放后注销旧 token。 | 长事务跨 checkpoint、Keeper 重启后 token 生效/释放后拒绝、物理删除及丢失全部本地状态后的恢复 |
| WriterSession 失效不能继续提供最新读 | 会话、epoch 和 Keeper 权威 head 的检查保持原路径，缓存优化不绕过检查。 | 失效 Compute 热 pager 拒绝、writer handoff、Raft leader 更换、lazy head 启动 |

复核入口：[候选索引](../../src/storage/page_cache/index.rs)、[缓存与可见性](../../src/storage/page_cache.rs)、[额度与退休 pin](../../src/storage/node_budget.rs)、[ACK/原生 checkpoint](../../src/runtime/engine/virtual_main.rs)。

性能门禁与正确性门禁分开：吞吐或 CPU 超过参考线会在报告中标出，不能靠放松隔离、耐久性、缓存额度或测试超时来换取达标。压力测试同时逐次校验查询、更新总和和旧快照；OOM、校验错误和错误的视图读取均导致运行失败。
