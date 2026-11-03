# 2026-11-03 本地 WAL 编解码简化

后续真实 TOS 全场景复测及 Raft 快照写放大诊断见 [复测报告](2026-11-03-tos-codec-rerun.md)。

此前真实 TOS 压测的写入循环采样中，约 90.41% 的用户态 CPU 样本位于 envelope 编解码。沿调用链检查后，主要问题是逐位 CRC32、内外两层 envelope，以及计算规范化摘要时复制整份 WAL、递归编码并再次校验。

本次直接修改当前格式，不实现旧数据迁移或兼容读取。以下局部实验与此前 TOS SQL 压测使用不同机器和测量范围，不能据此推算 SQL 吞吐提升。

## 删除与保留

| 操作 | 处理 | 原因 |
| --- | --- | --- |
| 自定义 envelope CRC32 | 删除 | 在信任存储、redb 事务持久化、已有内容摘要和 SQLite WAL 验证的边界下，没有必要再增加一次全量扫描 |
| Raft command 外层 envelope | 删除 | 当前只有 CommitWal 一种业务命令，直接携带 WAL record；无需嵌套包装 |
| 规范化摘要时完整 clone + 递归 encode/validate | 删除 | 直接生成规范化 body，分段提交 header/body 给 SHA-256，避免额外的全量副本和重复帧校验 |
| 同一处理函数内先校验解码、再重新解码 | 合并 | 返回并复用已验证的记录；RPC 接入和 Raft apply 仍各自承担边界验证 |
| SQLite WAL header/frame/salt/rolling checksum/提交边界 | 保留 | 检查捕获和组装 WAL 是否正确，包括帧顺序和事务完整性 |
| SHA-256、请求幂等、身份、epoch、LSN、状态机约束 | 保留 | 用于内容身份、请求和命令对应关系、去重及提交一致性 |
| magic、当前版本、长度与大小上限 | 保留 | 拒绝错误类型、非当前格式、截断及越界记录 |

新 envelope 为 **v3、24 字节头**：magic 8 字节、version 4 字节、header length 4 字节、total length 8 字节。WAL record 与 Raft command 的编码结果相同；ShardState envelope 同步使用新头。旧 v2 和旧嵌套 command 明确拒绝，已有开发数据需要用新版本重新创建。

没有引入新校验库。曾评估 [crc32fast](https://docs.rs/crc32fast/latest/crc32fast/)，但删除这层 CRC 后无需替换实现。保留的 SHA-256 继续使用已有的开源库 [RustCrypto sha2 0.10.9](https://docs.rs/sha2/0.10.9/sha2/)。

## 局部性能验证

测试在 Apple M3 Pro / arm64、Rust 1.99.1、release 构建上运行。使用同一个手动测试函数，对优化前后实现分别执行完整 command encode/decode，包含现有语义校验、内存分配和释放。每次测量前先生成合法记录并赋予请求身份；构造记录不计时。1 页为 4 KiB payload、每组 10,000 次；16 页为 64 KiB payload、每组 1,000 次。

优化前后的 release 测试二进制分别保留，交替顺序运行三组，报告每次操作耗时的中位数。该测试没有 HTTP、Raft 落盘、S3 和历史记录扫描；它测量编解码本身。

| WAL payload | 操作 | 优化前 μs/次 | 优化后 μs/次 | 吞吐提升倍数 |
| --- | --- | ---: | ---: | ---: |
| 4 KiB / 1 页 | 编码 | 119.59 | 12.73 | 9.40× |
| 4 KiB / 1 页 | 解码 | 118.60 | 12.89 | 9.20× |
| 64 KiB / 16 页 | 编码 | 1796.01 | 173.03 | 10.38× |
| 64 KiB / 16 页 | 解码 | 1748.44 | 173.24 | 10.09× |

1 页 command 的实际编码长度从 4,422 降为 4,374 字节，16 页从 66,282 降为 66,234 字节。耗时下降约 89%–90%，主要收益来自省掉重复计算，并非这 48 字节的空间节省。三组原始耗时、范围和二进制 SHA-256 见 [测量数据](2026-11-03-codec-review.json)。这些是每组平均操作耗时的三组中位数，不是单次请求延迟分位数；没有隔离操作系统调度干扰。

复现当前实现：

```sh
cargo test --locked --release --lib --all-features \
  model::protocol::tests::local_wal_codec_throughput -- --exact --ignored --nocapture
```

## 验证与剩余问题

格式测试覆盖新编码回读、固定摘要、旧格式拒绝、页面偏移、规范化摘要与完整编码一致，以及路由字段、命令摘要和 WAL 内容不一致的拒绝。该次恢复验证使用本机 MinIO；真实 TOS 的 64/256 MiB SQL 全场景结果见后续复测报告。

已通过：

- 全 feature 单元测试：153 通过、7 忽略；7 个忽略项已全部单独运行通过，包括 5 项 MinIO S3 roundtrip、手动编解码测试，以及累计归档 138,999,168 字节、超过 128 MiB 的 Journal 清理测试。
- 本地集成：sparse VFS、Region 重启恢复、WAL 会话轮转与容量约束；3 个 EmptyBase 和 2 个可丢弃本地状态崩溃边界。
- MinIO：完整 Raft→S3 归档链、frozen generation 恢复、恢复入口与发布故障检查；5 项 Region journal S3 roundtrip。
- 崩溃注入：6 个 Journal 发布/清理边界、4 个 Page Base compaction 边界、5 个 RecoveryRoot 边界、首次根发布前永久丢失、2 个请求 ACK 丢失边界。
- `cargo clippy --locked --all-targets --all-features -- -D warnings`、格式、模块依赖边界及 diff 空白检查。

本次没有修改本地读页扫描历史 WAL 的算法，也没有优化逐页 Keeper RPC、冷读预取或 Page Base chunk 大小。这些仍需分别优化和验证。
