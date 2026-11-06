# 正确性验收记录

> 核心正确性门禁已全部通过。冻结版本的持续混合读写、长事务、后台压实及最终性能矩阵仍在运行；当前性能文件尚待刷新，不能作为这一版本的最终验收结论。

最终架构新增分页 MAIN、节点共享缓存额度、writer lease/handoff、ReadView 保留与物理 GC、lazy head、预取和 xFetch。SQLite 内核及数据库文件格式没有修改；不提供旧 Keeper 状态/协议格式兼容。

## 六项实现对应关系

| 项目 | 实现与验证入口 |
|---|---|
| MAIN 目录与元数据额度 | `src/storage/page_directory.rs` 分页 radix、脏页落盘、目录容量/稀疏页号及共享元数据压力测试 |
| 节点共享缓存与 pin | `node_budget.rs` owner credits、跨进程崩溃回收；`page_cache/tests.rs` 独立进程 extent 复用、共享锁禁止回收、物理 pin 保持计费 |
| WriterSession 与新鲜读 | `runtime/engine/session.rs` + `keeper/node/session.rs`；失效 Compute 即使热 pager 命中也拒绝读取，接管由新 epoch 和权威 head 开始 |
| ReadView 与真实 GC | `keeper/node/tests.rs` 持久 token 重启/释放；实际删除、保留分支、删除回包丢失及销毁全部本地状态后的恢复 |
| 启动与热路径 | lazy head 测试；真实 SQL xFetch 指针测试；2 个有界预取 worker、后台 L2 有界批次/小文件合并、Keeper FD/window 测试 |
| 性能与持续压力 | 五轮单机/三机/SQLite、服务器数据库对照及延长压力尚待最终汇总；不由单元测试推断吞吐 |

## 测试记录

| 验证 | 结果 | 原始记录 |
|---|---|---|
| macOS all-features | 293 通过，0 失败，11 ignored | correctness/rust-macos.log |
| SQLTest（冻结最终生产实现后） | 2030 通过，21 个既有跳过，0 错误 | correctness/sqltest.json |
| Linux release / benchmarks | 288 通过，0 失败，10 ignored | correctness/rust-linux.log |
| 后台磁盘阻塞与内存额度隔离 | 3 项通过，含进程崩溃额度回收 | correctness/disk-credit-isolation.log |
| 最终源码 GitHub CI | Storage core、MinIO、SQLTest、SQLite 上游 veryquick 全部通过 | [运行记录](https://github.com/krun-dev/granatum/actions/runs/42180598411) |
| 前次生产源码 GitHub CI | Storage core、MinIO、SQLTest、SQLite 上游 veryquick 全部通过 | [运行记录](https://github.com/krun-dev/granatum/actions/runs/42159554046) |
| 测试入口更新后 GitHub CI | 四组再次全部通过，包含三进程重启后的应用就绪检查 | [运行记录](https://github.com/krun-dev/granatum/actions/runs/42160678184) |
| 重启 CAS 就绪门禁更新后 CI | 四组全部通过；仅对获取新会话的明确 CAS 拒绝有界等待 | [运行记录](https://github.com/krun-dev/granatum/actions/runs/42163810393) |
| 最终源码 MinIO 完整故障注入 | CI 中发布、journal、compaction、RecoveryRoot、请求落盘、三进程 SIGKILL/整组重启均通过 | [运行记录](https://github.com/krun-dev/granatum/actions/runs/42180598411)，correctness/minio-final-ci.log |
| 真实 TOS 六组集成 | 多库、多 Region、后台三层归档、compaction、PITR、实际物理删除后恢复均通过 | correctness/tos-summary.json |
| 100 MiB 事务 | 通过 | correctness/100mib.log |
| 累计超过 128 MiB journal | 通过 | correctness/cumulative-journal.log |
| 确定性 chaos（删除 Compute 和 sealed extent 缓存后重开） | 30 批通过，逐行/逐 blob 校验 | correctness/chaos.log |
| 提交/恢复崩溃边界 | 11 个边界通过 | correctness/commit-crashes.log |
| 原生 checkpoint/reset 崩溃 | 4 个边界 × 保留/删除 Compute = 8 个场景通过 | correctness/native-checkpoint-crashes.log |
| xFetch（显式重置 WAL 后验证 SQLite 使用驻留 MAIN 指针） | 8 项通过 | correctness/xfetch.log |
| 缓存写入开/关正确性 | 正常与关闭组各 8 项通过（最新关闭组见 correctness/cache-admission-off.log） | correctness/cache-admission-ablation.log |

ignored 包含需专门环境/规模的测试和被父测试调用的辅助入口；已按上表单独执行对应门禁，不把 ignored 数量视为失败或声称所有测试都由默认命令覆盖。100 GiB 稀疏页编号测试验证目录容量与配额，不是 100 GiB SQL 性能测试。

物理 GC 验证实际删除对象、注入删除响应丢失、销毁全部 Keeper 本地状态后恢复当前库和仍被保留的分支；已经越过 floor 的历史读取明确拒绝。独立历史 ReadView 与已发布分支为显式保留，必须显式释放；不声称自动清理遗弃分支。维护 plan/deferred 文件未计入用户数据回收量。

数据、元数据、在途和 pin 配额均有界；进程总 RSS 还包含 SQLite、Raft、网络和运行时，性能验收另外使用聚合 4 GiB cgroup 限额。性能门禁尚待完整实测汇总，本次仅发布已完成的核心正确性记录。

最终生产源码为 `e2b90fb5e4c6aa1ee882e0b007a27df1bd9354ab`。293 项 macOS、288 项 Linux、SQLTest、六组真实 TOS、大事务、累计 journal 和 MinIO CI 均验证这一实现；TOS 记录包含测试二进制哈希与逐前缀清理确认。其他专项日志保留各自真实运行信息，不把多次运行合称一次测试命令。

最后一次本机 MinIO 首先因空闲磁盘不足返回 `XMinioStorageFull`，清理本任务可重建的构建缓存后，重试又因选错未启用 `test-failpoints` 的基准构建而未触发预期崩溃；这两次本地运行都不计为通过。最终故障注入结果采用同一提交已通过的 CI 完整链，两个本地失败日志保留作环境/调用诊断。

大文件碎片回收新增回归在旧实现上丢失未修改页，修复后通过；该次修复的历史日志见 correctness/fragmentation-before.log 与 correctness/fragmentation-after.log。最终源码的 28 项页缓存测试包含跨进程复用和 pin，随本次全量及重复测试再次通过。历史压力失败与大 extent 回收修复证据保留在上述日志中；冻结版本延长压力另行验收。

最终版本另完成 20 轮缓存并发重复测试，每轮 28 项，均通过；日志见 correctness/cache-concurrency-repeat.log。最后的热路径变更按 [正确性复核](correctness-review.md) 检查版本守卫、物理 pin、共享字节与额度退休边界。静态复核与重复测试均不替代故障注入、真实 TOS 和持续混合负载验收。
