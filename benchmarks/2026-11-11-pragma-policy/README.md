# PRAGMA 策略远程验收

基线 `41f2bef`，验收使用提交前工作区快照。Rust 产品实现完成后未再修改；最后调整拒绝测试输入和 SQLTest 边界适配，全功能套件通过后又完成提交前范围复核。功能测试使用当前工作区快照，包含任务开始前已有的 Keeper trace 改动；不是性能基线。本次 Rust 和 SQLTest 适配文件的 SHA-256 与远程测试源码逐项匹配，见 [provenance.json](provenance.json)。

主机 `10.132.0.5`，独立目录 `/mnt/vdb/granatum-pragma-20261111`，Rust 1.99.1，仓库 vendored SQLite。正常路径 Compute 缓存显式 64 MiB，Keeper 对象磁盘缓存显式 1 GiB；各测试使用独立新目录，并在需要时测试连接/Runtime 重开。既有缓存容量、关闭和损坏专项保留自己的配置。没有改动其他任务的目录、进程或配置。

| 顺序 / 检查 | 结果 | 日志 |
| --- | --- | --- |
| 新回归 RED，旧实现 | 3 项按预期失败：无具体拒绝原因、请求元数据被整类拦截、事务内 foreign_keys 静默成功 | [red](logs/red.log) |
| 连接层测试 | 11 通过，0 失败；其中新增 4 个表驱动/行为回归 | [green](logs/green.log) |
| 全功能 `cargo test --locked --offline --all-features` | 279 库测试 + 1 CLI + 1 shell 通过，11 ignored，0 失败；doc-tests 无用例且成功 | [all-features-final](logs/all-features-final.log) |
| 默认 `cargo test --locked --offline` | 272 库测试 + 1 CLI + 1 shell 通过，10 ignored，0 失败；doc-tests 成功 | [default](logs/default.log) |
| SQL / sparse VFS / Region 恢复集成 | 通过；兼容 SQL、TEMP 溢写、恢复、WAL 边界 | [integration](logs/integration.log) |
| SQLTest（74 文件，4 workers） | 2024 passed / 0 failed / 27 skipped / 0 errors；27 中 18 为精确产品边界（12 ATTACH + 5 SQLite PRAGMA + 1 非 SQLite 范围过滤），9 为既有上游 skip | [sqltest-final](logs/sqltest-final.log) |
| SQLTest 适配器自身回归 | 8 通过，0 失败 | [sqltest-gate-final](logs/sqltest-gate-final.log) |
| 本次 Rust 文件 rustfmt / 模块边界 | 通过，93 个生产模块 | [fmt](logs/fmt.log)、[structure](logs/structure.log) |
| 干净基线叠加本次四个 Rust 文件，all-targets / all-features Clippy `-D warnings` | 通过 | [clippy-scoped-final](logs/clippy-scoped-final.log) |

新增回归覆盖：

- 表结构、索引、外键、完整性检查及 `pragma_*` 表函数；查询参数不被误判为设置。
- 30 项只读设置可查、不可改；`=value` / `(value)`、大小写、注释、schema 与引号形式一致，拒绝后原值不变。
- 未知、废弃、维护类 PRAGMA 明确报错，包含名称、原因与 `Hint:`；延迟到表函数执行阶段的拒绝也带具体错误，错误不污染后续语句。
- `foreign_keys` 实际约束、`defer_foreign_keys` 事务内延后校验、`query_only` 实际阻止写入、连接开关读回和非法布尔值拒绝。
- `user_version` / `application_id` 请求提交与 Runtime 重开；错误请求回滚此前的 metadata 和业务写入；重试返回相同拒绝回执。
- ATTACH、DETACH、VACUUM / VACUUM INTO 拒绝；已有并发相同请求仅执行一次的测试继续通过。

过程中的问题和处理：

1. 首轮全功能测试的 Rust/CLI/shell 测试通过，但远程 `rustdoc` 未在 PATH，文档测试未启动；明确设置已有工具链路径后完整重跑通过。未将该环境失败计为产品通过记录。
2. 一个新增测试误用 `pragma_integrity_check(1)`：SQLite 将表函数参数引用为字符串，解释为表名 `1`。改成 `pragma_integrity_check('child')` 验证局部检查，直接 `PRAGMA quick_check(1)` 验证数量参数，文档说明此区别。
3. 包含已有工作区改动的全量 Clippy 在 `src/keeper/node/service.rs:253` 报 `double_ended_iterator_last`，来自已有 trace 代码。保留该 [失败日志](logs/clippy.log)。另建 `lint-source`，用干净 `41f2bef` 加本次四个文件严格检查通过；没有改动原工作区的 trace 文件或放宽 lint。

4. SQLTest 首轮 2025 passed / 5 failed / 21 skipped：4 个关闭 CHECK 的用例被预定策略拒绝，另 1 个依赖 Turso 专有 CDC（[初次结果](logs/sqltest.log)）；另发现 1 个预期错误用例因提前被拒绝而假通过。将这 6 个具体用例标注为不支持（包括该假通过用例），不删除文件、不修改上游语料，不将 skipped 计为兼容通过。新增 Python 适配器测试先 RED，再 8/8 通过，校验精确匹配、原因标签、上游用例变化和只读 PRAGMA 不足以排除用例。最终 SQLTest 以 4 个隔离 worker 复测，不用于性能对比。

独立只读代码审阅未发现 Critical / Important / Minor 问题，检查了 SQLite 授权回调、TVF 重入、事务性 header 写入、错误状态清理和文档。审阅未独立复跑测试，也未评估测量性能；测试结果由本记录及日志承担。

边界：本轮没有运行 ignored 的外部 S3/大负载专项，也没有重跑 Jepsen 或生产长时间高并发。新测试是 SQL/VFS/请求语义回归，不能据此声称 S3 存储没有数据丢失风险。没有性能基准结论。命令环境见 [remote-runner.py](remote-runner.py)，其路径只用于复现本次远程环境。

提交前按用户要求将支持清单与产品专项测试限定为原生 SQLite PRAGMA，移除专有 CDC 项。语料中的该扩展用例仅按“非 SQLite 范围”过滤，通用 SQLite 用例继续运行；最终复核日志见 `logs/commit-*`，源码校验值已更新。上述早期日志保留原始结果。

提交前最终复核：连接层 11/11、适配器 8/8；SQLTest 2024 passed、0 failed/errors、27 skipped。日志：[连接层](logs/commit-connection.log)、[适配器](logs/commit-gate.log)、[SQLTest](logs/commit-sqltest.log)。

仓库中的文本日志仅去除了行尾空白和多余的文件末尾空行，测试输出内容及结果保持不变。
