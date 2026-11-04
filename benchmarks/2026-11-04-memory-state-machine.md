# 全内存 Keeper 状态机与 500 库容量测量

日期：2026-11-04。代码基于 `8cacaca` 之后的当前工作区，尚未提交。本报告记录实现、正确性验证和隔离内存测量；没有重新运行真实 TOS 的完整 SQL 性能矩阵，也不据此声称吞吐提升倍数。

## 实现结果

Keeper 的普通提交路径变为：

```text
Compute WAL → Raft 多数派顺序日志同步 → 内存状态机 apply → ACK
                                            ↓ 后台
                                 完整 checkpoint → Raft purge
```

- Raft entry、vote、truncate、purge 写入独立顺序文件；每个 append batch 同步日志一次，内存 offset 索引可从日志重建。
- redb 保留为内存事务容器，使用 `InMemoryBackend`，不打开磁盘 KV。元数据仍有 B-tree、编解码和内存复制成本；本轮没有移除 redb 依赖。
- WAL/Journal 放在共享内存 arena。record 引用同一 Journal 内容的切片，不再同步写第二份内容文件。应用一条 Raft entry 对应一个内存事务。
- 磁盘只保留 `state.raft` 日志和 `state.checkpoint` 完整恢复基线。后台快照通过写临时文件、同步文件、rename、同步父目录发布；完成后才允许 Raft 回收对应日志。初始化与 S3 导入也先发布 bootstrap checkpoint。
- 快照捕获状态和 MVCC 视图后释放状态锁，后台编码及写盘；旧读视图 pin 住内容，新的 apply 可以继续。快照字节不长期缓存在状态机中，需要发送时从 checkpoint 读取。
- 当前格式直接拒绝旧磁盘 KV，不提供旧格式兼容。

“只写日志”指 Keeper 的常规提交热路径。**Compute 自己的 SQLite WAL 同步仍保留；后台快照也需要写盘。** 本轮未证明整个 SQL 请求只发生一次 fsync，也未消除复制网络、Raft 调度、redb 内存事务或日志同步延迟。

关键实现：[内存容器](../src/keeper/files.rs)、[checkpoint 发布](../src/keeper/files/checkpoint.rs)、[Raft 日志](../src/keeper/log/durable.rs)、[恢复入口](../src/keeper/state/open.rs)、[apply 与快照](../src/keeper/state/snapshots.rs)。

## 崩溃恢复与一致性

重启恢复 checkpoint 后，由 Raft 重新确认提交边界并重放后缀，不把文件里所有尾部 entry 当成已提交。没有单独持久化 committed 指针。单节点启动、外部数据读取和 RecoveryRoot 发布均使用一致性屏障；丢失多数派的孤立副本不能返回旧快照数据。

同时修复了批量 apply 中后续 entry 读取旧表值的问题：每条 entry 原子更新内存表，下一条观察前一条结果。一个 SQL 事务仍原子应用；单批的后续存储错误不会回滚已经成功应用的早先 entry。该调整没有增加磁盘同步。

本地 GC 只回收可重建状态：先删索引引用，再分批释放无引用内存内容。快照包含完整剩余内容，所以 Raft 日志 purge 不依赖内存指针或旧日志物理 offset。

## 500 个数据库的实测

环境为 macOS、Apple M3 Pro、arm64、18 GiB 内存，release 构建。每个场景独立启动进程：同一 Region 中恰好 500 个已初始化数据库，每库写入 0/1/10/50 次，每次一个 4 KiB WAL frame，携带独立请求标识并生成完整 receipt。采用生产 retention 常量，不使用单元测试的缩小窗口。

全部场景保持相同 WAL 会话，不执行 S3 归档、compaction 或会话轮转；测量的是保留尾部不断增加时的占用，不是归档稳定运行后的长期均值。页面是确定性伪随机字节，经过 WAL 校验，但没有执行 SQLite SQL。它们代表写入次数和日志尾部，**不是数据库总大小**；同一页反复修改也会保留多条日志。

单位均为 MiB（1 MiB = 1,048,576 字节）。堆计数覆盖测量进程的 Rust 存活分配，包含容器容量、缓存、测量程序的小量辅助数据和快照临时空间，不含分配器内部开销、线程栈与系统映射。

| 每库写入次数 | 全 Region 原始页字节 | 存活 payload | 写完后的堆内存 | 构建快照前后累计堆峰值 | 含恢复的累计堆峰值 | 快照 data 大小 |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | 0.00 | 0.08 | 2.93 | 4.73 | 4.73 | 0.63 |
| 1 | 1.95 | 2.23 | 5.43 | 15.78 | 23.54 | 5.12 |
| 10 | 19.53 | 21.61 | 34.52 | 126.90 | 182.35 | 45.54 |
| 50 | 97.66 | 107.72 | 146.17 | 601.15 | 833.64 | 225.20 |

500 个初始化空库的堆占用约 **2.93 MiB**，该轮写完后的进程 RSS 约 **7.23 MiB**。每库保留 50 条 4 KiB 写入时，总原始页数据只有约 **97.66 MiB**，但带上 WAL/Journal 包装、receipt、索引和容器空间后，写完堆占用约 **146.17 MiB**；完整快照与恢复累计堆峰值约 **833.64 MiB**。因此不能用“每库只有几 KiB 元数据”估计活跃库容量。

测量程序使用计数分配器同时记录 live/peak heap，并另记 RSS。macOS 内存压缩可能导致 RSS 小于存活堆申请量，因此表格优先采用堆计数，不将本机 RSS 直接外推为 Linux 配额。`metadata_image_bytes` 只是 redb 后端逻辑镜像长度，`payload_memory_bytes` 是存活 payload 的 Vec capacity；两者相加不等于进程内存。页位置缓存为零，因为该测量没有执行页面读取。

恢复阶段在同一进程中销毁旧状态后重新打开 checkpoint。堆峰值覆盖整个构建/恢复周期，RSS 还会受分配器保留空间影响；这不是全新进程冷启动 RSS 测量。完整原始计数见 [JSON](2026-11-04-memory-state-machine.json)。

### 容量边界

- 以上是一个副本中的隔离状态机测量。未计入 Raft offset 索引、RPC 缓冲、其他 Region、Meta group、S3 缓存和 Compute SQLite 实例/页面缓存。三副本分别持有状态，集群总成本通常接近三份，还需留复制及快照空间。
- 128 MiB admission 仅限制未归档 Journal 积压，**不是 Region 总内存上限**。已经归档的记录仍可能为当前 WAL 会话恢复而保留；长期目录及 receipt 也占空间。
- 默认 Compute WAL 轮转有效目标为 16 MiB。如果 500 个库同时保留接近这个量的尾部，仅原始内容就接近 **7.8 GiB/副本**，尚未计入上述放大。这只是容量算术，不代表当前实现可以在这个状态下正常生成快照。
- 仍使用完整内存快照，格式有 **512 MiB** 上限。快照中 record 和 Journal 可能重复携带同一 payload；构建、解码、校验、安装也有临时副本。写完约 146 MiB、恢复峰值约 834 MiB 的差距主要来自这里。该限制和放大意味着目前不能承诺 500 个持续高写入库的生产容量。
- 已经去掉构建时的一份完整编码复制和状态机常驻快照副本。下一步容量优化应处理快照内容去重、流式构建/安装，以及按 Region 总保留字节的内存预算；不能通过关闭日志同步换取性能。

## 验证

本轮通过的检查：

- 全 features 单元测试：193 passed、0 failed、7 ignored，包含 OpenRaft 存储契约、内存应用后无磁盘 KV 写入、快照恢复/后缀重放、payload 共享、GC pin、checkpoint 发布崩溃边界。
- `make test`：默认单元测试 188 passed；SQL/VFS、Compute 丢失恢复、WAL 会话轮转、本地 failpoint、三进程 Raft，以及确定性 chaos（30 批、137 行、70 blobs）通过。
- 三进程测试覆盖 SIGKILL 换主、整个集群全部杀死后重启、孤立单副本拒绝一致性读取；额外将 snapshot threshold 调到 1,000,000，验证没有常规快照时的日志恢复。
- MinIO：Raft-to-S3 完整链路、frozen-generation 恢复与发布故障注入；5 项多库/多 Region/S3-only/PITR/receipt/compaction 集成测试；6 个 Journal、4 个 Page Base、5 个 RecoveryRoot 边界，以及首个恢复根永久丢失和 4 个请求/apply 边界；S3 模式三进程换主和全停重启。
- MinIO 顶层脚本前半通过后因 shell 找不到 `cargo` 退出；补齐工具链环境后，在新 MinIO 实例单独执行并通过剩余全部门禁。没有将前一次环境错误计为产品测试通过。
- `cargo fmt --check`、`cargo clippy --all-targets --all-features -- -D warnings`、结构边界检查和 `git diff --check` 通过。

本轮没有重新跑上游 SQLite 全部 conformance corpus；也没有新的 Linux 多机 SQL 吞吐对照结果。

## 复现

```sh
cargo build --locked --release --example region-memory
GRANATUM_MEMORY_WRITES=0 target/release/examples/region-memory
GRANATUM_MEMORY_WRITES=1 target/release/examples/region-memory
GRANATUM_MEMORY_WRITES=10 target/release/examples/region-memory
GRANATUM_MEMORY_WRITES=50 target/release/examples/region-memory
```

实现见 [region-memory.rs](../examples/region-memory.rs)。程序逐库检查恢复后的 commit LSN，并断言 apply 期间 checkpoint 文件未变化；无 S3 凭证或对象写入。macOS 可用 `/usr/bin/time -l` 同时获取进程 RSS 峰值。
