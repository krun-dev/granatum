# 归档背压与有界恢复追赶：修复验证和写入开销

2026-11-04。Linux 测试机 10.132.0.5，TOS 北京内网端点；仅重测 Granatum 单 Keeper。SQLite 继续使用同日历史样本，没有新增 SQLite 性能测试。SQL 为进程内 C API，Keeper 为同机 TCP，无 HTTP。WAL 轮转和后台归档参数保持上一轮设置。

## 修复内容

- Keeper 在未归档预算不足时等待后台归档确认释放容量，保留原 WAL、LSN 和 request ID，不重跑 SQL，不由前台执行归档。128 MiB 未归档硬上限不变。
- 状态机保留精确字节预算和原子拒绝；并发竞争时，只对结构化 ArchiveBackpressure 拒绝重试同一个命令。已有回执直接返回；先前结果未知不能因后续准入超时被判为失败。
- 重启后恢复投影每轮最多回放 2 个历史 Segment，保留进度并让出下一批归档；空闲时继续追赶。未追到确认切点的状态不会发布 RecoveryRoot，显式恢复快照仍追到完整切点。
- 新增错误使用生产 RPC v17 / benchmark v18，旧版本在入口拒绝。SQLite 内核及持久化确认语义未变。

| 配置 | 默认 | 范围 |
| --- | ---: | --- |
| GRANATUM_ARCHIVE_ADMISSION_WAIT_MS | 20000 | 1–25000 ms |
| GRANATUM_ARCHIVE_ADMISSION_POLL_MS | 25 | 1–1000 ms，且不超过等待期限 |
| GRANATUM_RECOVERY_CATCHUP_BATCHES | 2 | 1–16 个 Segment |

这些环境变量由 Keeper 启动时读取。存储长期不可用时仍会超时失败，等待不是无限写入容量。现有 benchmark 会清理外部 GRANATUM 环境覆盖，本轮使用上述默认值。

## 原失败场景复测

64 MiB 数据集，冷读阶段后重启 Keeper，再连续执行 10,000 笔百行事务（累计 100 万次热点行更新）。旧版本在这条路径触及积压上限并返回 I/O 错误；本轮全部完成，SQL 校验通过。不是插入 100 万条新记录。

| 指标 | 本轮结果 |
| --- | ---: |
| 总时间 | 78.765 秒 |
| 吞吐 | 126.960 TPS / 12,696 行更新每秒 |
| p50 / p99 / max | 5.854 / 29.279 / 1800.806 ms |
| Keeper 容量等待累计 | 1794.87 ms |
| 2 秒采样最大未归档积压 | 127.93 MiB |
| 后台归档完成批次 | 22 |
| 后台归档失败 | 0 |
| 前台主动归档等待 | 0 ms |
| WAL 主动轮转 | 21 次，共 3003.24 ms，最大 285.32 ms |

该轮确实触发了真实容量等待，最大事务延迟约 1.8 秒；不应解释成没有背压或无尾延迟尖峰。2 秒采样的最大积压不是精确峰值。单轮长测用于复现和验证修复，不当作多轮稳态吞吐结论。

[原始样本](64mib-restart/samples.jsonl.gz) · [积压采样](64mib-restart/diagnostics/one-0/rotation_stress.backlog.json) · [SQL 校验](64mib-restart/validation.json) · [清理](64mib-restart/cleanup.json)

## 256 MiB 普通写入对照

每格为三轮各自统计值的中位数。单行和十行事务每轮各 1,000 笔，百行事务每轮 100 笔；分别为 1,000 / 10,000 / 10,000 次行更新。未新增数据行。

| 事务批量 | 单 Keeper TPS | SQLite 历史 TPS | 单 Keeper / SQLite | 单 Keeper p50 / p99 ms |
| --- | ---: | ---: | ---: | ---: |
| 1 行 | 607.56 | 1210.16 | 50.2% | 1.26333 / 6.05226 |
| 10 行 | 514.62 | 718.44 | 71.6% | 1.73391 / 3.44817 |
| 100 行 | 138.78 | 694.79 | 20.0% | 5.68151 / 10.24968 |

普通写入阶段没有容量等待。此次修复针对恢复期间的正确背压，不是批量编码优化；吞吐与前一轮正常后台归档结果接近，不能把小幅变化直接归因于本补丁。

## 为什么批量写相对 SQLite 的差距会扩大

批量写提高了行吞吐，但原生 SQLite 摊薄每次提交的固定成本后收益更大。Granatum 每事务 WAL 写入量由约 8.06 KiB 增至 143.11 KiB；下列准备、校验、应用成本随 payload 增长，尚未因事务内批量化而消失。

新增计时，单位 ms/事务（三轮各自均值的中位数）：

| 阶段 | 单行事务 | 十行事务 | 百行事务 |
| --- | ---: | ---: | ---: |
| Compute 提交准备 | 0.038 | 0.089 | 0.600 |
| Keeper 入口校验 | 0.018 | 0.040 | 0.248 |
| 状态机提交逻辑 | 0.094 | 0.197 | 1.153 |
| Keeper payload 持久化同步 | 0.891 | 0.993 | 1.335 |
| 整个写循环平均每事务耗时 | 1.646 | 1.943 | 7.206 |

百行事务的前三段约 2.00 ms，SQLite 历史同档平均整笔事务约 1.44 ms。前三段包含正常必要工作，不能全部称为重复开销；其中重复处理需要后续优化与复测才能确定可节省比例。整笔 Granatum 平均约 7.21 ms，还包含 SQLite/VFS 操作、其他编解码、RPC/Raft 调度、少量取页和 WAL 轮转。未把这些子项当成完整的互斥分解。

代码已确认同一批 WAL 存在重复处理：Compute 的 record.clone 深复制页数据；规范请求摘要重建字节缓冲；record.digest 调用 encode/validate；Keeper apply 已解码后又为 Journal 重新 encode，Journal 事件编码内部又 decode 校验。这些是整批内容反复处理，并非每行单发 RPC，也不是这里所说的 Raft 副本复制。合理的后续方向是复用已编码字节和已验证记录、流式摘要，保留网络与持久化信任边界的验证。

`compute_prepare` 不覆盖 SQLite 执行和后续客户端 envelope 校验；`apply_command` 不等于完整 Raft apply 持久化时间。RPC 包含 Keeper 工作，RaftWait 包含落盘和 apply，RecoveryLoad 包含对象读取与 Segment 解码，RecoveryReplay 包含恢复状态应用；嵌套和后台并行计时不能重复相加。

[三轮样本](256mib/samples.jsonl.gz) · [完整汇总与轮间范围](256mib/summary.csv) · [历史 SQLite](native-baseline.jsonl.gz)

## 验证与来源

- 完整测试 204 通过、0 失败、8 忽略；新增覆盖满积压等待与重复请求、超时/取消不提交、未知结果保护、有界恢复与空闲追赶、强制快照完整切点。
- cargo clippy --locked --features benchmarks --all-targets -- -D warnings 通过。
- 内网小规模验证、重启长写和三轮 256 MiB 对照全部完成，SQL 校验和冷读来源断言通过。
- SQLite 使用历史数据，非同时 A/B；SQLite 冷读未清 OS page cache，与 Granatum 重启后对象存储读条件不同。
- 三个正式/验证对象前缀及两个未纳入结果的试跑前缀均已清理并验证为空。

[源码指纹和补丁](source-provenance.json) · [二进制指纹](binary.json) · [检查记录](checks.json) · [试跑清理](discarded-cleanup.json)
