# 2026-11-11 远程开发机性能对照

结论、比较表和限制统一见[性能分析](../../docs/performance.md)。本目录保存本轮可追溯的精简证据，不把整理文档当成新一轮测试。

| 项目 | 条件 |
| --- | --- |
| 重构前 | `b97febee3cf64d96014172fd20bc7360f0c36087` |
| 当前 | `83c36af2d1c5b5a98df0122197b16fa337a3921f` |
| 远程主机 | `10.132.0.5`、`10.132.0.6`、`10.132.0.7` |
| 主引擎对照 | `.6` 上的原生 SQLite、单 Keeper 前后版本、自建 Neon |
| 归档恢复 | `.5`，两种流程 × 两版本 × 四轮，共 16 组 |
| 三机 Keeper | `.5` 为 Compute，Keeper 分布于三台；四轮前后配对 |
| 负载 | 65,536 行 × 1 KiB，单客户端串行；具体请求数见方法记录 |
| 读写缓存 | Compute 4 MiB、SQLite pager 2000 KiB、Keeper 每节点 1 GiB |
| 归档恢复缓存 | Compute 64 MiB、Keeper 1 GiB |
| 顺序与统计 | 四轮交替顺序，报告单轮统计值的中位数，保留最小值、最大值及每轮值 |

- [methodology.json](methodology.json)：完整版本、负载、缓存、冷读边界、正确性覆盖与限制。
- [performance.csv](performance.csv)：262 行统计，其中读写 234 行、维护 28 行；每行包含四轮值。`one-before/after` 为单 Keeper，`three-before/after` 为三机；三机行的 `host` 是 Compute 所在主机，不是 Keeper 数量。维护使用 `before/after`。
- [binary-hashes.json](binary-hashes.json)：正式计时二进制 SHA-256，已核对三机一致；额外 HTTP 计数探针的耗时排除在对照之外。

完整任务产物保留在工作区的 `benchmarks/results/master-review-20261111/remote/`（被 Git 忽略），包括原始运行记录、聚合 JSON、计数探针和验证记录。本目录只提交方法与逐轮统计，不包含访问凭证，也不把聚合 CSV 当作逐请求原始日志。

正常缓存始终开启；冷读使用初始为空的缓存，不清 OS page cache。Neon 是固定镜像的同机自建单 Safekeeper，使用 PG wire protocol，并有不同的 Pageserver 缓存与本地 layer；不是托管 Neon 或等高可用、等缓存的容量排名。`.7` 受无关磁盘 I/O 干扰，其独立对照不纳入主排名，三机结果仍保留该限制。

读写校验与 16 组维护校验通过；本轮没有重跑完整故障注入套件。后续重构按 [AGENT.MD](../../AGENT.MD) 在远程重新验证，不沿用历史通过记录代替当前验收。
