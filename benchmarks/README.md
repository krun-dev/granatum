# 真实对象存储性能对照方案

最新实现与容量测量：[全内存状态机与 500 库内存占用](2026-11-04-memory-state-machine.md)。该报告衡量 Keeper 状态机，不是一次新的完整 S3 性能矩阵。

本轮目标：在同一台机器、同一份 SQLite amalgamation、相同 SQL/参数和数据分布下，对比 Granatum 与本地 SQLite。MinIO 只用于验证测试工具，不作为真实 OSS 的性能结果。

后续写入路径改造方向见[Keeper 文件存储复核](2026-11-04-write-path-review.md)。该轮对照已按用户要求中止，不作为新的完整性能报告。

最新结果见[Compute 提交与前台读取优化复测](2026-11-04-foreground-performance.md)：仅重跑 Granatum 单节点与三节点，两档各三轮；SQLite、PostgreSQL、Neon 沿用上次数据。上一轮完整对照：[内存状态机：本地、单节点与三节点同机对照](2026-11-04-memory-performance.md)。历史结果：[磁盘状态机的单节点与三节点对照](2026-11-03-multinode-performance.md)、[完整性能与正确性验证：两档各三轮](2026-11-03-full-performance-validation.md)、[compaction 物理窗口与后台预取复测](2026-11-03-compaction-prefetch-performance.md)、[归档与 compaction 优化复测](2026-11-03-archive-compaction-performance.md)、[读链路优化复测](2026-11-03-read-path-performance.md)、[顺序文件存储复测](2026-11-03-file-storage-performance.md)、[首轮 TOS 内网性能报告](2026-11-03-tos-performance.md)、[编解码优化复测及写放大诊断](2026-11-03-tos-codec-rerun.md)、[本地 WAL 编解码简化](2026-11-03-codec-review.md)。

## 当前测试目标：火山北京 TOS，限内网

按用户最新指定，正式测试改为 TOS：bucket `example-benchmark-bucket`，授权前缀 `dev/sqlite/`，region `cn-beijing`，S3 endpoint `https://tos-s3-cn-beijing.ivolces.com`。仅在该前缀下创建随机运行目录，不使用公网 `volces.com` 存储端点。端点对应关系见[火山官方地域文档](https://docs.volcengine.com/docs/TorchObjectStorage/Regionsandendpoints?lang=zh)。下文阿里 OSS 的不兼容结论属于先前实测记录，不能套用到 TOS。

正式测试机为 `指定 Linux 测试机`。该机能解析内网端点的 11 个 `100.64.*` 地址，TCP 约 2–5 ms，TLS 约 14–41 ms；全部连通。真实 Rust/OpenDAL 预检已验证不可变对象重复上传、内容冲突拒绝、Range GET、首次条件创建、ETag 条件更新和过期更新拒绝。完整冒烟通过后再开始正式采样。此前其他机器的内网超时属于网络条件差异。

实测同时发现 OpenDAL 0.59.5 对 TOS 的 HTTP 412 / `ConditionNotMet` 错误码分类不正确；存储适配现根据带条件 PUT 的实际 412 状态返回条件冲突，保留服务端条件写。回归测试覆盖其他方法及状态，不关闭条件头。

不带凭证、不执行对象读写的网络预检：

```sh
python3 scripts/perf-s3-preflight.py \
  --endpoint https://tos-s3-cn-beijing.ivolces.com \
  --bucket example-benchmark-bucket --prefix dev/sqlite \
  --allowed-host-suffix ivolces.com --no-proxy --network-only \
  --report benchmarks/results/tos-network-preflight.json
```

网络打通后，去掉 `--network-only`，加 `--samples 100 --microbench`，执行标准 S3 协议及服务微基准。凭证仅通过关闭回显的终端输入或现有 S3 环境变量传入。`--no-proxy` 禁用 SDK HTTP 代理，`--allowed-host-suffix ivolces.com` 检查每次发送（包括 SDK 重定向）的目标地址，拒绝公网域名。TOS 不启用 `--oss-native-probe`。

## 先完成接入门禁

正式跑分前验证普通 PUT、HEAD、完整 GET、Range GET、只创建不覆盖、过期 ETag 写入拒绝、条件读取。仅有普通读写成功，不能证明当前数据库协议可以运行。

阿里云北京的 S3 兼容内网端点为 `https://s3.oss-cn-beijing-internal.aliyuncs.com`，region 为 `cn-beijing`，使用 virtual-host 寻址。端点与寻址方式见[官方接入文档](https://help.aliyun.com/zh/oss/developer-reference/use-aws-sdks-to-access-oss)。

本轮已发现的前置问题：真实 OSS 普通 PUT、Range GET 成功，但 `PutObject` 的 `If-None-Match`、`If-Match` 返回 `400 NotImplemented`。[官方说明](https://help.aliyun.com/en/oss/user-guide/0017-00000245)明确指出 PutObject 不支持这些条件参数。目前 Granatum 的不可变上传和 RecoveryRoot 发布依赖它们，因此完整应用压测暂不具备接入条件。OSS 原生 `x-oss-forbid-overwrite: true` 已实测创建成功、重复创建返回 409、原内容不变；它能提供只创建语义，但不能直接替代 CAS。实测记录见 [2026-11-03 预检报告](2026-11-03-oss-preflight.md)。

TOS 已实测支持所需条件写，本轮继续使用现有 RecoveryRoot CAS 协议。OSS 适配候选及元数据 DB 请求预算保留在[历史预检记录](2026-11-03-oss-preflight.md#oss-后续适配候选本轮未实现)，不属于本次 TOS 跑分的实现范围。

## 对照条件

- 正式对照使用 `指定 Linux 测试机`，两端在该机串行运行。已确认 Linux x86_64、Xeon Platinum 8582C、64 个可用逻辑 CPU、约 247.5 GiB 内存，cgroup v1 未设置 CPU/内存上限；文件系统报告为 ext2/ext3 家族。磁盘型号和共享宿主机争用未知，不将结果视为硬件规格保证。记录 CPU、内存、磁盘、操作系统、编译器、Git commit、SQLite source id、endpoint、DNS/代理/VPN 条件。Mac 的预检仅用于诊断。
- 两端使用同一份 SQLite 源码与 release 构建。page size 4096、WAL、`synchronous=FULL`、mmap 关闭、相同 SQLite pager 预算；列出本地 SQLite 的 checkpoint 设置。
- 数据使用固定种子，主键均匀随机/热点分布分别生成；payload 使用不可压缩的确定性字节。加载后校验全库行数及 n 列聚合值；每次点查校验 payload 长度和前 8 字节，每次范围查询校验长度和；写入阶段核对所有会被更新的前 1,024 行的累计 n 值。此轮未计算全库 payload 摘要。
- 使用常驻进程与连接测稳态延迟；初始化、连接打开、重启恢复独立计时。禁止把每次启动 CLI 的耗时混入普通查询延迟。
- 不声称已经清空操作系统 page cache。本地 SQLite 的“pager 冷”与 Granatum 的“需要 OSS 读取”分开命名和报告。
- 旧报告使用进程内单 voter；最新报告分别运行独立的单 Keeper、三个 Keeper 进程，均通过 TCP 访问。三个副本共用同机磁盘，不代表跨机独立磁盘的部署。HTTP 尚未接通，本轮测 SQLite/VFS 路径，不计尚未接通的 HTTP 层；请求幂等 API 留待后续专项测试。

## 数据与次数

先用约 1 MiB 数据校验整条流程；正式使用约 64 MiB、256 MiB 两档，均超过配置缓存。SQLite pager 使用约 2 MiB，两端一致；Granatum 本地页缓存另设 4 MiB；另有 Segment 索引缓存最多 8 MiB、Page Base 索引缓存最多 8 MiB、最多 128 个 64 KiB 的 Base chunk 缓存（总计最多 8 MiB）。当前实现另有节点共享的前台 Segment 物理范围缓存，至多 8 MiB、128 个条目（含在途预留）、4 个 Range 在途；后台预取至多 1 个在途和 1 个排队。执行 compaction 时另使用 32 MiB 的物理窗口缓存，执行结束后释放。缓存预算并不相等，需披露内存峰值和命中率。

正式验证为每档固定 SQL trace、3 次独立重复。早期退化阶段先交付各档一轮的历史报告；最新完整报告已补齐两档各三轮，并展示各轮统计的中位数和最小/最大值。各组样本数仍为：热读每次 10,000 次，冷读每次 500 次，batch=1/10 各 1,000 笔事务，batch=100 为 100 笔事务（10,000 行更新）。该组 p99 样本有限，不作为 SLA。保留每轮结果和原始样本，不将独立重复池化；失败/超时单列，不计成成功请求。

首轮先完成点查、范围查询、三层读取、小事务/批量写、读写混合这五组；幂等与多库并发放到第二轮。1 MiB 冒烟通过后先测 64 MiB，再扩展 256 MiB；任一阶段数据校验或来源校验失败都停止该阶段跑分。

## 场景矩阵

| 场景 | 本地 SQLite | Granatum | 主要回答的问题 |
| --- | --- | --- | --- |
| 常驻连接热主键点查 | 热 pager、固定热点集 | 热 pager/页缓存，核对无额外 OSS GET | VFS、路由及请求层的固定开销 |
| 新连接与进程重开 | pager 冷，OS cache 状态披露 | pager、页缓存和索引缓存重置 | 首次查询和恢复的代价 |
| 本地未归档尾部读取 | 相同数据的 WAL 视图 | live Region tail，核对来源 | 本地 Keeper 读取代价 |
| 归档后冷随机点查 | 相同主键 trace | 轮转本地 WAL，固定归档水位并验证实际 Segment GET | 冷页每次需要多少请求和字节 |
| Page Base 后冷随机点查 | 相同主键 trace | compaction 后清空读缓存 | 64 KiB chunk 与 1 MiB 顺序预取的收益、读放大 |
| 顺序范围与聚合 | 本轮覆盖 100、1,000 行 | 同范围，分别测 Segment/Base | 合并 Range、顺序读取和 CPU 开销 |
| 小事务与批量写 | 每笔 1、10、100 行，FULL | 相同事务，计 ACK 与归档滞后 | 批处理收益及提交固定成本 |
| 幂等请求与重试 | 普通 SQLite 事务，语义差异明确标出 | 新 key、重复 key、冲突 key | 幂等层的增量成本，不能算作纯 VFS 差距 |
| 读写混合 | 90/10 与 50/50 | 自动归档开/关对照，固定同样 trace | 归档对前台 p95/p99 的影响 |
| 多库并发 | 1、4、16 个独立 SQLite 文件 | 同样数据库数；同 Region/多 Region 分开 | 共享 Raft、调度与存储带宽争用 |

本地读取、Segment、Page Base 三阶段使用同一逻辑数据。只有确认来源、水位和本地副本状态达到该阶段条件后，才开始计时。compaction 构建过程单列，不能把构建时暖出的缓存直接当成冷读。

## 指标与报告

每场景记录完成数、错误/超时数、总耗时、QPS、p50/p95/p99、最大延迟；记录启动耗时、CPU、RSS、磁盘占用、WAL 大小、三水位和后台任务状态。

冷读还记录页缓存命中、索引/Chunk 缓存命中、成功 Range GET 次数、下载字节、GET/查询、字节/查询。现有 `archive_read_stats` 仅覆盖页面读取路径；若未添加 HTTP 传输观测，不能把它标成含 HEAD、元数据操作、重试的完整计费请求数。

写入分别报告客户端 ACK 与 OSS ArchiveCommit 已发布的时间，以及归档滞后、归档吞吐和 compaction 吞吐。异步 ACK 不代表已经落 OSS；本地 SQLite 与云端灾备的持久性差异单独说明。

最终交付 CSV/JSON 原始数据、环境快照、场景对照表、延迟与读放大图、失败记录及瓶颈结论。真实数据只写入用户指定前缀下本轮随机子目录；不覆盖已有对象，不修改 bucket 配置，不执行批量清理其他前缀。

## 预检与 OSS 服务微基准

`scripts/perf-s3-preflight.py` 从现有 S3 环境变量或关闭回显的终端输入读取凭证，不接受 AK/SK 命令行参数。完整 SDK 预检需 Python 3.9+ 及包含 PutObject 条件参数的新版本 boto3；旧 SDK 缺少参数定义时不能据此判断服务不支持。SQL 对照编排只需标准库（支持测试机的 Python 3.7），协议门禁走实际 Rust/OpenDAL 实现。不要把凭证写入仓库或报告。

```sh
python3 scripts/perf-s3-preflight.py \
  --endpoint https://s3.oss-cn-beijing-internal.aliyuncs.com \
  --bucket YOUR_TEST_BUCKET --prefix YOUR_AUTHORIZED_PREFIX/perf \
  --oss-native-probe --samples 12 --microbench --report benchmarks/results/oss-preflight.json
```

脚本会创建随机子目录，并且只清理本次已知对象/版本，不使用 LIST。若 PUT 响应丢失，无法确认版本的键会列入 `unresolved_put_keys`，报告清理未完成，不盲目删除其他版本。条件语义不满足时退出码为 2，完整应用压测应停止；请求或清理异常为 1。`--microbench` 的普通 PUT/GET/Range 耗时仅表示当前网络下的 OSS API 服务微基准，不是 Granatum 的 SQL 性能；12 个样本也不足以作为正式 p99/SLA 结论。

## 执行 SQL 对照

跨机 Raft 对照沿用同一个 SQL 负载，Compute 在编排机、三个 Keeper 分别启动在指定机器上。三台机器须预先部署同一绝对路径的二进制及 `scripts/performance-remote-node.py`，开放私网 Keeper 端口，并允许编排机使用 SSH 管理测试进程。SQL 和 Raft 直接走 TCP；SSH 仅用于启动和停止。

```sh
python3 scripts/run-raft-performance.py \
  --binary /YOUR_DEPLOYMENT/granatum --workdir /YOUR_TEST_DISK/raft-perf \
  --bucket YOUR_BENCHMARK_BUCKET --topologies three \
  --remote-keepers NODE_1 NODE_2 NODE_3 --repeats 3
```

`--topologies native one three` 选择同机对照，默认即这三种；`--start-repeat` 用于跨多次调用交替版本顺序。跨机总 RSS 尚未同步采样，结果为空，不填零。`--profile` 仅支持同机，且采样阶段与正式计时分开。

只验证单行提交路径时可使用较短的专项负载：每轮加载 64 MiB、热读 10,000 次、单行写 1,000 笔。它不包含混合负载、冷读或 compaction，不能作为完整矩阵的替代结果。

```sh
python3 scripts/run-keeper-write-performance.py \
  --binary /YOUR_DEPLOYMENT/granatum --workdir /YOUR_TEST_DISK/write-perf \
  --bucket YOUR_BENCHMARK_BUCKET --hosts NODE_1 NODE_2 NODE_3 --repeats 3
```

第一个节点负责初始引导，但 Raft 仍可切换 Leader；分析时以原始样本中的实际 Leader 为准。

```sh
cargo build --release --features benchmarks
python3 scripts/run-performance.py \
  --binary target/release/granatum --workdir /YOUR_TEST_DISK/granatum-perf \
  --bucket YOUR_BENCHMARK_BUCKET \
  --rows 65536 262144 --repeats 1
```

脚本只允许本轮已选的 TOS 内网端点和前缀，bucket 必须显式传入，清除子进程代理变量。凭证从隐藏输入传给子进程环境，不写入命令行或报告。`--smoke` 使用 1,024 行、每组少量样本；正式默认两档、各三次重复，两种后端交替先后顺序。每阶段单独启动一个 Rust 进程，查询循环内复用连接，启动与预热分开计时。写入每 10 次循环关闭并重新打开连接，允许产品的本地 WAL 会话轮转；此项维护耗时不计入 SQL 延迟，计入工作负载总耗时。

混合负载在测量前为两个变体都预热归档投影，准备耗时单列。自动归档间隔设为 1 秒，属于压力设置；需检查实际归档次数，不能仅凭开关认为发生了竞争。未归档数据达到约 32 MiB 时前台测试工具会主动排空，耗时单列，不能称为产品纯后台吞吐。Segment/Base 阶段均检查归档水位，正式冷读必须实际产生远端页面请求；Base 还须确认已安装 Base 且产生 Base chunk 请求。进程重开清空应用读缓存，不清空 OS cache。

`range` 查询是 `sum(length(payload))`，SQLite 可以根据记录头读取 BLOB 长度，不等价于把全部 payload 返回客户端。每次点查读取 payload 前 8 字节，SQL 解析、产品授权和执行预算包含在延迟中；Python 只编排进程，不参与 SQL 循环。

结果目录含运行状态、原始逐请求样本与已脱敏的命令输出。`s3_http` 计数来自 OpenDAL 传输入口，覆盖该入口观察到的请求和重试，包含 HEAD/元数据操作；它不是云账单核对结果，也不保证反映底层客户端内部重定向。页面 `archive_reads` 为成功页面范围读取计数，需与 HTTP 计数分别报告。

汇总不合并独立重复的原始分布：

```sh
python3 scripts/summarize-performance.py /YOUR_RUN_DIRECTORY \
  --output benchmarks/results/summary
```

`per-repeat.csv` 保留各次分位数，`summary.json` 给出各次指标的中位数、最小值和最大值；各次 p99 的中位数不是所有请求合并后的 p99。运行结束后，可用 `scripts/cleanup-performance.py /YOUR_RUN_DIRECTORY/run.json` 清理本次对象（依赖 boto3）。清理只接受本轮固定 bucket/内网端点下、已结束的 UUID 运行前缀，列举并删除该前缀的对象版本，再验证为空；它不是数据库热路径的一部分。

## 单节点与三节点对照

```sh
cargo build --locked --release --features benchmarks
python3 scripts/run-raft-performance.py \
  --binary target/release/granatum --workdir /YOUR_TEST_DISK/granatum-raft-perf \
  --bucket YOUR_BENCHMARK_BUCKET --rows 65536 262144 --repeats 3 --profile
python3 scripts/summarize-raft-performance.py /YOUR_RUN_DIRECTORY \
  --output benchmarks/results/raft-summary
python3 scripts/plot-raft-performance.py benchmarks/results/raft-summary/summary.json \
  --output benchmarks/results/raft-summary
```

新编排器把 native SQLite、独立单 Keeper、独立三 Keeper 三组串行运行，每轮轮换先后顺序。Compute 与 Keeper 均为独立进程、使用同一份二进制。每个 Segment/Base 冷阶段同时重启 Compute 和 Keeper，以清空进程内页面与索引缓存；不清空 OS cache。后台归档开关通过重启 Keeper 应用，显式排空与重启耗时另列。

本地 SQLite 基线启用 `BENCH_NATIVE_PERSISTENT=true`，在每个阶段内复用连接；Granatum 保留产品需要的 WAL 会话轮转。旧编排器为两组都强制每 100 条加载/10 笔写入重开连接，这会让 native 反复重建 WAL 索引。新旧报告的加载与总耗时不能直接比较；旧工具默认行为保持可复现。

新增诊断仅在 `benchmarks` feature 下编译：通过实际 TCP 协议读取节点 CPU、内核 I/O 记账、归档、页面读取和持久化计时。正常构建不提供此诊断操作。开启该 feature 的全部节点和客户端必须使用同一二进制；独立的 wire version 防止误混用。采样覆盖所有 Keeper，汇总时按三种拓扑分别分组。CPU 与写入计数覆盖计时窗口中的循环维护；`/proc` 写入字节不是物理设备写放大或云账单。

`--profile` 在正式计时之外追加单行写入采样。`perf` 原始 DWARF 栈数据可能含进程内存，只保留在私有测试目录，不提交仓库；公开结果只含审查过的符号统计。正式查询延迟、QPS 不包含这组采样。
