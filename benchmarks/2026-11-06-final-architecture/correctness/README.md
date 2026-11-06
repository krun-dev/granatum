# 日志归属

最终冻结生产源码为 `e2b90fb5e4c6aa1ee882e0b007a27df1bd9354ab`。本次最终运行记录为：`gates.json`、`rust-macos.log`、`rust-linux.log`、`sqltest.json`、`ci-final.json`、`minio-final-ci.log`、`tos-final.log`、`tos-summary.json`、`100mib.log`、`cumulative-journal.log`、`clippy.log`、`cache-admission-off.log` 和 `cache-concurrency-repeat.log`。

其余文件为早期架构验收、故障复现和修复过程的历史诊断，不能替代最终源码的测试结果。特别是 `historical-e69-gates.json`、旧 TOS 分项日志、MinIO 本机失败、碎片回收与 pin 回收修复前后的日志均保留其历史含义。最终 TOS 的六组结果及测试二进制哈希以 `tos-summary.json` 和 `tos-final.log` 为准。

日志保留工具原有空白格式；仅对此目录的日志关闭 Git 空白告警，不改变代码或文档的空白检查。性能指标属于独立验收，`gates.json` 的 passed 表示正确性门禁通过，不能解释为 CPU 或吞吐参考线全部通过。
