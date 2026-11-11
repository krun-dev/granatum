# Architecture Consolidation Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [x]`) syntax for tracking.

**Goal:** 保留多 Region/PITR，删掉无生产用途的协议与预留层，统一读取和状态推进规则。

**Architecture:** SQLite 保持 SQL 可见性权威，Region Raft 保持提交与维护决定权威，S3 保持已归档历史。公共读取只走带 ReadView 的 ReadPages；共享实现不合并不同持久化边界。诊断留在独立管理入口，不改变普通协议编码。

**Tech Stack:** Rust、SQLite VFS、OpenRaft、redb、OpenDAL、Moka；不引入新依赖。

**Spec:** [已批准设计](../specs/2026-11-11-architecture-consolidation-design.md)，用户于 2026-11-11 授权开始实施。

## Global Constraints

- 不要求旧格式兼容；保留多 Region、PITR、WriterSession、持久 ReadView、GC、请求幂等和多数派持久 ACK。
- 保留归档/恢复 prepare-confirm、持久 CompactionPlan、输入保留与安装 CAS；apply 不做 S3 I/O。
- 不改变缓存预算、预读窗口和容量语义，不修改 SQLite 内核。
- 所有产品测试在 `10.132.0.5/.6/.7`；常规 `GRANATUM_BASE_DISK_CACHE_BYTES=1073741824`，Compute 缓存开启。专项例外明确记录。
- 重构前后同主机同负载，保留 `83c36af` 二进制作新基线。当前 checkout 为 `codex/architecture-consolidation`，复用此分支，不新建工作树。
- 用户已授权实施；按本会话原生执行，最终一次独立代码审阅，不重复请求执行方式确认。

## Review Focus

- ReadView 在异步 I/O 期间被释放或 writer 换主：保留读任务持有的凭证，不让测试 fixture 隐式接管 writer（Task 1）。
- 部分、错序、错版本的批量页响应：失败而不是填入缓存或复活截断页（Task 3）。
- 预取关闭时有需求读取等待，或 Range 短响应：唤醒等待者、失败不缓存、仍有前台名额（Task 4）。
- Compaction 上传成功但 CAS 失败、或结果未知：不把未知提交当 stale 重做，GC 不提前释放输入（Task 5）。
- live 与恢复处于不同水位：相同已归档事件切点一致，恢复不包含未归档 ACK（Task 6）。

---

### Task 1: 唯一正式取页协议

**Files:** Modify `src/keeper/rpc.rs`, `src/keeper/node/service.rs`, `src/keeper/node/mod.rs`, `src/keeper/state/reads.rs`, `src/app/cli.rs`; Test `src/keeper/rpc/tests.rs`, `src/keeper/node/tests.rs`, `src/keeper/node/tests/multi.rs`, `src/keeper/state/tests.rs`.

**Interfaces:** 保留 `RpcClient::read_pages(endpoint, identity, Vec<u32>, base_lsn, at_lsn, retention_token) -> Result<Vec<ReadPageEntry>, RpcError>`。删除 FetchRegionRecords/RegionRecordsPage/CommittedRegionRecord、ReadPage/Page、专属 fetch 预算与计数。内部日志表继续服务页面索引与 GC。

- [x] 建立真实 ReadView 测试 fixture；先固定现有批量读取的正常、释放后拒绝、外库 token、未来 cut、截断扩容与换主行为。删除单页 RPC 后迁移所有网络读取测试，不提供免凭证测试入口。
- [x] 在 `.5` 运行原版 `cargo test --locked --all-features` 基线；现有能力测试应通过。对新协议/错误行为先运行新增断言，记录预期失败，不为纯删除制造文本断言。
- [x] 删除旧 RPC 及仅为其服务的 records_page 和指标，保留底层日志索引；协议统一升级，移除旧格式兼容 oracle，保留当前 codec 的损坏/截断/边界覆盖。
- [x] 远程运行 `cargo test --locked --all-features`，预期零失败；提交 `refactor: unify retained page reads and remove log-fetch RPC`。

### Task 2: 诊断协议与测试 CLI 隔离

**Files:** Modify `src/keeper/rpc.rs`, `src/keeper/node/service.rs`, `src/keeper/node/benchmark.rs`, `src/keeper/node/cluster/{types,admin}.rs`, `src/app/benchmark/remote.rs`, `src/app/cli.rs`, `src/storage/reader.rs`, `scripts/benchmark-final-architecture.py`, `scripts/test-sqltests.sh`, `Makefile`, `Cargo.toml`; Create `examples/sqlite-shell.rs`; Test RPC/node tests and CLI process gate.

**Interfaces:** 新增始终可编码的 `RpcRequest::Diagnostic { cluster_id: String, group: RaftGroup, operation: String }` 与 `RpcResponse::Diagnostic(String)`（JSON 管理载荷）。正常构建拒绝调用，benchmarks 构建执行；RaftGroupStatus 不携带 benchmark 字段。测试 shell 作为独立 example 使用正式 Runtime/VFS，生产 CLI 未知命令报错。

- [x] 新增跨默认/benchmarks 构建的正常 RPC 字节与实际通信检验，及普通构建拒绝诊断检验；新增未知 CLI 命令不创建数据库目录的进程验证，先观察旧版失败。
- [x] 使用恒定 RPC 版本，去掉 cfg 导致的 RaftAdminAction/Status 线结构变化；诊断的未知操作按保守变更语义处理，保留结果未知分类。
- [x] 删除空 DefaultFastStats/fast_cache、恒定 embedded_transport 与脚本依赖。将 stdin SQLite 适配迁移为 example，SQLTest 指向独立 shell；不更改 SQL 覆盖清单。
- [x] 远程运行默认与 all-features Rust 套件、CLI gate、SQLTest，预期通过；提交 `refactor: isolate diagnostics and SQLite test shell`。

### Task 3: Compute 批量加载共享

**Files:** Modify `src/runtime/engine/virtual_main.rs` and baseline prefetch caller; Test `src/runtime/engine/virtual_main/tests.rs`, runtime and SQLite tests.

**Interfaces:** 在现有 `read_keeper_pages` 后共享批量解码，输出 `Vec<(PageRef, Vec<u8>)>`；输入页请求携带可选已知 PageRef、相同 cut 和保留 ReadView。已知引用必须核对 source_lsn/checksum；未知基线页确定版本后才填充。

- [x] 为错误页版本、错误校验、缺页和乱序批量回复固定失败断言；旧读者跨 checkpoint、truncate-grow 与相邻页复用沿用真实 VFS 测试。
- [x] 合并响应验证、页构造与缓存填充。保留目录晚到响应不覆盖 checkpoint、ReadView 生命周期、已知页缓存 single-flight 的写入归属，避免加载回调递归填充自身。
- [x] 远程运行 all-features 套件与 `scripts/test-native-checkpoint-failpoints.sh`，预期通过；提交 `refactor: share Compute page loading and validation`。

### Task 4: 范围读取共享去重和在途生命周期

**Files:** Modify `src/storage/range_cache.rs`, `src/storage/prefetch.rs`, `src/storage/reader.rs`; Test respective inline/module tests.

**Interfaces:** 共享范围键（不可变对象身份、offset、length）、覆盖判断、容量预留和完成通知。前台仍为 8 MiB/128 项、最多 4 在途、256 KiB 连续窗口、单次至多 1 MiB；compaction 仍为 2 MiB 窗口、16 个缓存窗口。

- [x] 保留并补齐并发相同/覆盖 miss、短响应失败重试、取消唤醒、预算满时前台名额的行为测试；新共享核心先运行边界测试。
- [x] 提取共同加载生命周期，策略参数表示预算与窗口；取消和推测读取不改变需求读取结果，不新增一层缓存或常驻线程。
- [x] 远程运行 all-features 套件和缓存并发专项，预期通过；提交 `refactor: share bounded range loading lifecycle`。

### Task 5: 本地 compaction 接口与 typed stale-plan

**Files:** Modify `src/model/compaction.rs`, `src/storage/compaction.rs`, `src/keeper/node/compaction.rs`, `src/keeper/state/compaction.rs`, `src/keeper/client.rs`; Test `src/formats/page_base/tests.rs`, state and node compaction tests.

**Interfaces:** `LocalExecutor::execute(&self, &CompactionPlan, &CompactionTask, &dyn CompactionPageSource, &dyn CompactionOutputStore) -> Result<TaskOutput, String>` 为具体方法。PageSource 仅有 versioned batch 与 dirty；新增 `RpcError::StaleCompactionPlan` 替代错误字符串分支。

- [x] 用实际状态机覆盖 stale input/base/epoch 拒绝以及 unknown outcome 不重做；保留未安装输出不可见、plan pin、chunk 复用和崩溃恢复覆盖。
- [x] 删除 Executor/Finalizer/Installer trait 和 PageSource 单页包装；保持持久 plan、输出验证、expected_base CAS 和有界执行不变。
- [x] 远程运行 all-features 套件及 `scripts/test-compaction-failpoints.sh`，预期通过；提交 `refactor: narrow local compaction contracts`。

### Task 6: 共用状态规则、完整验收与文档

**Files:** Modify `src/model/protocol.rs`, `src/keeper/state/{apply,control,compaction}.rs`, `src/formats/recovery.rs` and command callers; Test protocol/recovery/state tests. Update current architecture/operations and create this revision's benchmark report.

**Interfaces:** WalTxnRecordV1 直接 encode/decode，移除单变体 RaftCommandV1；现有 apply_validated_commit/change_writer/rotate_wal_session 继续为共享规则。为事件转移列清单后只合并重复的纯验证及状态更新，不将 RPC/共识命令/归档事件强行合一。

- [x] 对同一事件序列在相同归档切点比对 live/recovery 的 head、writer、页面版本、回执与截断；测试投影不得出现未归档尾部。记录事件转移表。
- [x] 收敛重复校验，删除单变体命令包装；仅在确实有助于职责清晰时更名 stream 状态，不进行无价值全仓命名洗牌。
- [x] 远程运行默认/all-features、fmt/clippy、结构检查、SQL 集成、SQLite 上游/SQLTest、GC/PITR/S3-only、多 Region、ACK 丢失、归档/恢复/compaction failpoints、真实三机换主重启。记录环境专项及未覆盖项，预期全部适用门禁通过。
- [x] 用保留的 `83c36af` 二进制同机四轮 A/B：65,536 × 1 KiB、相同缓存、读写与归档恢复；另测持续预热写。记录 p50/p99、吞吐、S3 GET/字节、恢复首次完整读，不剔除启动慢样本。
- [x] 独立整分支代码审阅，修复重要问题并验证；文档现状与代码一致，统计产品/测试删行，提交 `refactor: consolidate stream transitions and document validation`。

最终实现 `0835925`；验收中发现的 helper 就绪修复 `7e66c92`。完整门禁及同机四轮结果见[验收报告](../../../benchmarks/2026-11-11-architecture-consolidation/README.md)。局部指标回退（独立 compaction +13.1%、十行写 p99 +8.6%）如实保留，未宣称全部性能无回退。
