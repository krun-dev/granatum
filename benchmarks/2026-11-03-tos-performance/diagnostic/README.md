# 独立 CPU 诊断

这些数据均不计入正式 64/256 MiB 跑分。使用被停止的 64 MiB repeat=1 作为临时诊断数据，原正式 repeat=0 不受影响。

- `perf-window-report.txt`：perf 从启动时继承所有工作线程，延迟 2 秒启用计数；约 32 秒时主动停止尚在运行的 100,000 次计划循环，实际采样约 30 秒。未计入启动和最后聚合校验。
- `window-summary.json`：窗口方法、提交水位和完成的更新数。随后归档并核对全部受影响行的 n 聚合，见 `validation.json`。
- `full-process-*`：此前的全进程采样，包含启动、100 次 SQL 以及最后聚合校验，只用于辅助判断校验开销，不能当作纯写入路径 profile。

窗口 CPU 样本：decode_envelope 60.52%，encode_envelope 29.89%，合计 90.41%；wal_checksum_update 2.75%，SHA256 digest_blocks 2.35%。这些百分比是用户态 CPU 样本占比，不是 wall time，也不是对所有延迟的因果分解。原始 perf.data 保留在测试机本轮目录的 diagnostic 中，没有采集用户栈或进程环境。
