# 架构收敛正确性验收

实现版本 `0835925`，基线 `83c36af`。本轮不要求旧 RPC/持久格式兼容，保留多 Region、PITR、WriterSession、持久 ReadView、幂等回执与多数派持久 ACK。独立整分支审阅覆盖 `7b9144d..0835925`，未发现 Critical / Important / Minor 问题。

产品编译和测试全部在远程开发机执行；主测试机 `10.132.0.5`，真实三机门禁使用 `.5/.6/.7`。Rust 1.99.1，SQLite 源码 ID `eaec2f7f3744d4cdf0cdafce22e1909208f93734bf55263a042938919bd81310`，vendored SQLite 未修改。正常路径 Compute 缓存开启，Keeper 显式 1 GiB。测试内部的容量、淘汰、损坏、禁缓存降级以及 UnsafeLocal 专项保持其明确的测试配置。

| 门禁 | 结果 / 范围 |
| --- | --- |
| `cargo test --locked --offline --all-features` | 273 库测试 + 1 CLI + 1 shell 通过，11 ignored，0 失败 |
| `cargo test --locked --offline` | 266 库测试 + 1 CLI + 1 shell 通过，10 ignored，0 失败 |
| fmt / all-targets all-features clippy `-D warnings` | 通过 |
| 分层结构、测试目录安全、SQLTest gate 自测 | 91 个生产模块；全部通过 |
| SQL / sparse VFS 集成 | WAL、MAIN、TEMP、Region 恢复及边界通过 |
| 常规故障门禁 | 2 EmptyBase + 4 WAL rebuild + 4 Compute commit 边界通过 |
| 原生 SQLite checkpoint 故障 | `native_checkpoint_crash_process_matrix` 在 all-features 套件内通过 |
| 本机拓扑三进程 Raft（运行在远程 .5） | SQL、leader SIGKILL、少数派读取拒绝、重启通过 |
| 真实三台机器 Raft | 200 个 ACK 行在 SIGKILL 后保留，新 leader 写第 201 行，全节点重启后 count/sum/integrity 正确 |
| 确定性 chaos | seed `0x5a172026`，30 批、137 行、70 blobs，通过 |
| SQLTest | 74 文件、2030 通过、21 skipped、0 failed/errors；维持 12 个精确 ATTACH 例外 |
| SQLite upstream veryquick | 383025 用例，383024 通过；仅既有 allowlist `zipfile-25.0` 失败，该扩展不编入产品 |
| 真实 S3：6 项 ignored 测试 | 多库、多 Region、三层后台读取重启、compaction 旧读者、PITR + 回执、丢失全部本地状态后的物理 GC 均通过 |
| 真实 S3：Journal | 6 个发布/本地回收崩溃边界通过 |
| 真实 S3：RecoveryRoot / 请求 | 5 个恢复根边界 + 首个根未发布即永久丢失 + 4 个请求/file-apply 边界通过 |
| 真实 S3：compaction | plan/output/before-install/after-install 四边界通过 |
| 大事务 / 累积归档专项 | 50–100 MiB 事务边界、累计归档超过 128 MiB 通过，独立单线程运行 |
| 默认 / benchmarks 跨构建协议 | 实际 TCP status/SQL 可互通；默认构建拒绝 Diagnostic，未知 CLI 不创建库 |

新增回归直接覆盖实际行为：错误/缺失/错序的批量页面不能部分填入缓存，已知引用必须匹配版本与校验值；预取取消唤醒等待者且为前台保留名额；stale compaction 只重试明确拒绝；在线与恢复在相同归档切点比较完整 head、writer、回执、页版本、截断后扩容，并验证未归档 ACK 不进入恢复投影。

11 个 ignored 中，8 个外部存储/大负载专项已显式运行；另 2 个是父测试启动的子进程入口，不应独立运行；1 个为手动 codec 微基准，不属于功能门禁。默认构建少一个故障注入辅助入口。

环境准备与失败处理：旧系统 Python 3.6 不支持现有测试语法，使用任务目录内 Python 3.12；上游 SQLite 使用精确源码、Tcl 8.6 和非 root 用户。曾因 default 构建覆盖正在测试的 all-features CLI 使一个 failpoint 未命中，随后冻结专用 gate 二进制并完整重跑对应门禁通过。100 MiB UnsafeLocal 测试先因继承 S3 环境拒绝启动，清除 S3 环境后通过。性能第三轮开始前还发现测试 helper 只等待 Raft leader、未等待 Region route 就绪；恢复为 ready-gated Diagnostic stats 检查。失败发生在加载前，未产生计时样本；失败记录保留，有效轮次不重跑。产品二进制不受该脚本修复影响。没有通过放宽断言或修改产品协议绕过这些失败。

上游 SQLite 套件只验证 SQLite 内核；Granatum VFS 由 SQLTest、Rust、集成和故障门禁覆盖。本轮没有穷举所有调度、100 GiB 单库极限或生产长时间容量，因此通过记录不是数学意义的无缺陷证明。初次远程验收采用上述真实 S3 路径，未运行完整 `make test-minio`；该脚本的串联缺陷随后被 CI 检出，补验见下文。

## PR #5 MinIO CI 补验

`91dcf35` 的 [PR CI](https://github.com/krun-dev/granatum/actions/runs/42984279233) 中，Storage core、SQLTest、SQLite upstream 通过，MinIO 门禁失败：`journal-after-segment` 返回 0，预期为故障注入退出码 86。`test-minio.sh` 中途运行默认 features、未限定 target 的 `cargo test`，会为新增的 CLI 集成测试重新构建并覆盖 `target/debug/granatum`，把后续检查依赖的故障注入编译掉。初次验收使用冻结 gate 二进制，没有覆盖这条完整调用链。

修复将该库测试命令限定为 `--features test-failpoints --lib`。没有修改产品代码、退出码断言或跳过用例。远程 `.5` 使用与 CI 相同的固定 MinIO 版本 `RELEASE.2025-09-07T16-13-09Z`（SHA-256 `7c5bd8512c6e966455b1d198209358b2d191c77a83ab377c4073281065fb855f`），保持正常缓存及 Keeper 1 GiB，串行执行完整 `make test-minio`：

| 版本 | 结果 |
| --- | --- |
| 原脚本 | 23.41 秒，退出 2；复现相同的退出码 0/86 错误 |
| 修复脚本 | 157.91 秒，退出 0；5 项 S3 库测试、6 个 Journal、4 个 compaction、5 个 RecoveryRoot、首根永久丢失、4 个请求/file-apply 崩溃边界，以及 S3 三进程换主/全节点重启均通过 |

上述耗时是门禁整体执行时间，包含编译和不同的执行范围，不用于性能比较。远程默认端口 19100 被 `node_exporter` 占用，初次复现因此连接了错误服务；正式前后复验均使用空闲的 29100/29101。修复后日志保留了多节点启动阶段的两次既有 readiness 重试，最终数据断言通过。完整日志、执行环境和二进制指纹见 [MinIO 补验附件](minio-ci-validation.tar.gz)。

原始日志、测试二进制指纹和真实三机运行记录保存在本目录验收附件；性能结果另见 [README](README.md)。
