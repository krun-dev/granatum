# SQLite PRAGMA 支持范围

Granatum 使用未修改的 SQLite，但持久化、缓存预算和维护任务由服务管理。本清单适用于 `Database` 普通 SQL 与 `execute_request` 幂等请求；不是原生 SQLite 的完整能力清单。未列入允许清单的 PRAGMA 明确报错，不能依赖 SQLite 对未知名字的静默忽略。

HTTP Compute (`serve-http`) 在启动时关闭 SQLite 的进程级内存分配统计。该进程中的 SQLite 全局内存计数和 soft/hard heap limit 接口随之停用。运维可通过进程 RSS、cgroup 内存及 Granatum 的缓存用量与预算观察内存。SQL 的堆限额设置仍由服务的 PRAGMA 授权策略管理。

## 支持矩阵

“查询”包括 `PRAGMA name`；带表名/索引名/检查范围的参数仍属于查询。`pragma_*` 表函数若存在，也经过同一授权策略；其参数形式仍遵循 SQLite，例如检查数量使用 `PRAGMA integrity_check(1)`，表函数可使用 `pragma_integrity_check` 或 `pragma_integrity_check('orders')`。直接 PRAGMA 的设置形式 `=value` 和 `(value)` 等价，名称不区分大小写，可使用 SQLite 支持的引号和 schema 前缀。

| PRAGMA | 普通 SQL | 幂等请求 | 说明 / 限制 |
| --- | --- | --- | --- |
| `table_info`, `table_xinfo`, `table_list` | ✅ 可查询 | ✅ 可查询 | 表结构；参数是表名，不是写入 |
| `index_list`, `index_info`, `index_xinfo` | ✅ 可查询 | ✅ 可查询 | 索引结构 |
| `foreign_key_list`, `foreign_key_check` | ✅ 可查询 | ✅ 可查询 | 外键定义和违规行；不自动开启外键约束 |
| `quick_check`, `integrity_check` | ✅ 可查询 | ✅ 可查询 | 可传检查数量/表名；受执行预算限制，较大数据库建议运维时运行 |
| `database_list`, `collation_list`, `compile_options`, `function_list`, `module_list`, `pragma_list` | ✅ 可查询 | ✅ 可查询 | 不接受多余参数；`pragma_list` 是 SQLite 内核清单，包含被 Granatum 禁用的项 |
| `page_count`, `freelist_count`, `data_version` | ✅ 只读 | ✅ 只读 | `data_version` 是 SQLite 连接观察值，不是全局提交 LSN；全局位置用 `granatum_commit_lsn()` |
| `user_version`, `application_id` | ✅ 可查询、可修改 | ✅ 可查询、可修改 | 主库的有符号 32 位十进制整数；与事务一起提交、回滚和恢复 |
| `foreign_keys` | ✅ 可查询、可修改 | ✅ 可查询 / ⛔ 不可修改 | 连接初始化时设置；显式事务内设置也报错，避免 SQLite 静默不生效。当前保留 SQLite 默认 OFF，业务需显式开启 |
| `defer_foreign_keys` | ✅ 可查询、可修改 | ✅ 可查询 / ⛔ 不可修改 | 普通显式事务中可延后校验，事务结束复位；请求模式先不开放设置，可在 DDL 使用 `DEFERRABLE INITIALLY DEFERRED` |
| `recursive_triggers`, `query_only`, `automatic_index`, `legacy_alter_table`, `reverse_unordered_selects`, `cell_size_check` | ✅ 可查询、可修改 | ✅ 可查询 / ⛔ 不可修改 | 连接级布尔值：`0/1`, `ON/OFF`, `YES/NO`, `TRUE/FALSE`；请求重试不承诺重放连接状态 |
| `cache_size` | ✅ 可查询；仅 `temp` 可在限额内修改 | ✅ 可查询 / ⛔ 不可修改 | `PRAGMA temp.cache_size` 允许 `-64..-1` KiB 或 `0..16` 页；主库由平台管理 |
| `journal_mode`, `synchronous`, `wal_autocheckpoint`, `locking_mode`, `page_size`, `auto_vacuum` | ✅ 可查询 / ⛔ 不可修改 | 同左 | 存储协议拥有这些设置；即使设置为当前值也拒绝 |
| `mmap_size`, `journal_size_limit`, `max_page_count`, `cache_spill`, `temp_store`, `threads`, `soft_heap_limit`, `hard_heap_limit`, `busy_timeout` | ✅ 可查询 / ⛔ 不可修改 | 同左 | 服务管理内存、空间、等待和临时文件预算；`busy_timeout` 当前由维护代码固定管理 |
| `checkpoint_fullfsync`, `fullfsync`, `trusted_schema`, `writable_schema`, `schema_version`, `encoding`, `read_uncommitted`, `ignore_check_constraints`, `secure_delete` | ✅ 可查询 / ⛔ 不可修改 | 同左 | 不允许修改安全/隔离/格式设置；schema 版本用 DDL 更新，业务迁移版本用 `user_version` |
| `analysis_limit` | ✅ 可查询 / ⛔ 不可修改 | 同左 | 尚未开放优化配置；不是持久化正确性必需项 |
| `count_changes`, `empty_result_callbacks`, `full_column_names`, `short_column_names` | ✅ 可查询 / ⛔ 不可修改 | 同左 | 旧兼容选项不开放修改；使用 `RETURNING`、结果行数和明确列别名 |
| `wal_checkpoint` | ⛔ 不开放 | ⛔ 不开放 | 包括无参数形式；使用平台 checkpoint / 归档维护入口 |
| `optimize`, `incremental_vacuum`, `shrink_memory` | ⛔ 暂不开放 | ⛔ 暂不开放 | 无参数也可能执行维护；待独立验证预算、事务和恢复行为。需要统计信息时使用受正常 SQL 预算约束的 `ANALYZE` |
| `default_cache_size`, `case_sensitive_like`, `temp_store_directory`, `data_store_directory`, `legacy_file_format` | ⛔ 不开放 | ⛔ 不开放 | 废弃、全局或平台不支持的功能；分别使用平台缓存配置、显式比较语义、平台临时目录管理 |
| 调试/特定构建项：`activate_extensions`, `lock_proxy_file`, `lock_status`, `parser_trace`, `sql_trace`, `stats`, `vdbe_*` | ⛔ 不开放 | ⛔ 不开放 | 产品构建不承诺支持 |
| 其他名称、拼写错误、未来新增 PRAGMA | ⛔ 默认拒绝 | ⛔ 默认拒绝 | 新增项需要明确评审和测试后加入允许清单 |

`ATTACH` / `DETACH` 不开放：一个 Runtime 对应一个数据库流。`VACUUM` / `VACUUM INTO` 使用内部 ATTACH，也不开放。跨库业务分别访问数据库；空间维护交给平台。普通多语句 SQL 沿用 SQLite 语义，后面遇到错误不会自动撤销前面已提交的语句；需要整批原子性请使用显式事务或幂等请求。

## 错误契约

拒绝返回包含名称、原因和 `Hint:` 的 `GranatumPragmaDenied` 错误；普通 `exec` / `query_text` 返回错误，幂等请求返回被拒绝回执（`receipt.error`），同 key 重试返回原回执。拒绝不会被包装成成功的空结果。

例如，修改 `journal_mode` 应提示该设置由 Granatum 管理，读取当前值或使用平台配置；请求内设置 `foreign_keys` 应提示在请求前初始化连接。未知名字应提示检查拼写并查本清单。不存在的 `pragma_*` 表函数由 SQLite 返回 `no such table`，同样不会静默成功。

开启约束的普通连接示例：

```sql
PRAGMA foreign_keys = ON;
PRAGMA table_xinfo('orders');
SELECT name FROM pragma_table_info('orders');
```

外键开关只影响该连接，新连接必须重新初始化；本次不改变已有默认值。`quick_check` / `integrity_check` 检查 SQLite 当前可见页面结构，不能单独证明 S3 归档完整、所有已确认提交可恢复或故障切换正确。

## 验证记录

详见 [远程验收记录](../benchmarks/2026-11-11-pragma-policy/README.md)，包含测试命令、结果、日志和源码校验值。需区分功能回归通过与尚未开放的维护能力。PRAGMA 策略在语句准备/授权阶段检查，每次 SQL 执行还会清理连接级错误信息；不在逐行或逐页读写路径增加检查。本次不据此宣称有经过测量的性能结论。

兼容性范围仅包含原生 SQLite PRAGMA。外部 SQLTest 中，12 个既有 ATTACH 用例和 5 个关闭 CHECK 的用例按精确名称标记 skipped，并显示原因；其中一个 CHECK 用例原本会因提前拒绝而假通过。此外，1 个非 SQLite 扩展用例按范围过滤，不纳入产品支持矩阵。同文件其他通用 SQLite 用例仍执行，对应不支持的 SQLite 操作由 Granatum 的拒绝行为回归测试覆盖；skipped 不计为兼容通过。
