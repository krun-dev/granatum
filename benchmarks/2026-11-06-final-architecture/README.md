# 最终架构实现与当前验收状态

代码已通过 [PR #2](https://github.com/krun-dev/granatum/pull/2) 合并到 `main`，合并提交 `e5f28ad7d2732b94b788dc737022c6e9dc44b64d`。本次测试的生产源码为 `e2b90fb5e4c6aa1ee882e0b007a27df1bd9354ab`，合并未修改该实现。SQLite 内核和数据库文件格式没有修改；旧 Keeper 协议/元数据不提供兼容路径。

[正确性验收与原始记录](correctness.md) · [关键不变量复核](correctness-review.md) · [实现说明](../../docs/compute-read-path-implementation.md)

## 已完成的正确性门禁

- macOS all-features：293 通过，0 失败；Linux release：288 通过，0 失败。
- SQLTest：2030 通过、21 项既有跳过、0 错误。
- 六组真实 TOS 集成通过，包含物理历史删除和丢失全部本地状态后的恢复；测试前缀均确认清空。
- 100 MiB 事务、累计超过 128 MiB journal、缓存准入关闭对照通过。
- 28 项缓存并发测试连续重复 20 轮，全部通过。
- [最终源码 CI](https://github.com/krun-dev/granatum/actions/runs/42180598411) 的 Storage core、完整 MinIO 故障注入、SQLTest 和 SQLite 上游 veryquick 全部通过。

ignored 辅助入口、外部环境测试和历史专项的具体归属见正确性记录，不把跳过项算成通过。

## 尚待完成的验收

持续混合读写、长事务、后台 compaction 及最终性能对比尚未全部完成，不作为本次代码合并的前置条件。已启动的运行继续使用冻结二进制，后续报告按实际结果补齐；目前不宣称全部稳定性或性能目标通过。

最终对照范围为 Granatum 单机/真实三机、SQLite、PostgreSQL、MySQL 和 Neon 单机，冷热独立、五轮、聚合 4 GiB。报告将公开资源配置、原始样本、误差范围与未达标项目，并区分前台线程 CPU 和端到端耗时。已有的前台 CPU 专项中，100 行事务约 +12.3% 的中位数仍高于 10% 参考线，该结果会保留，核心代码不再因追逐这一数字继续修改。
