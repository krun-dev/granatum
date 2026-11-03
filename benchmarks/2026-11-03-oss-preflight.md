# 2026-11-03 阿里云 OSS 历史接入预检

后续已切换到火山 TOS 并完成 SQL 对照，见 [TOS 内网首轮报告](2026-11-03-tos-performance.md)。本文只记录此前阿里 OSS 阶段。

更新：已在用户指定的 Linux SSH 测试机完成预检；下方 Mac 数据仅作接入诊断。正式参考远端结果。

结论：真实 OSS 可访问，但当前 Granatum 的条件写协议与该服务不兼容，尚未开始完整 Granatum / 本地 SQLite 对照压测。下面均为 OSS API 微基准，不是 SQL 性能。

## 环境与范围

- macOS 14.4.1 / arm64，Python 3.13.5，boto3 1.43.105。
- 时间：2026-11-03 02:51:31–02:51:43 UTC。
- 北京 OSS：`https://s3.oss-cn-beijing-internal.aliyuncs.com`，region `cn-beijing`，SigV4、virtual-host 寻址。
- bucket `example-benchmark-bucket`，用户指定前缀 `dev/sqlite/perf` 下的独立随机测试目录。
- 本机存在代理环境变量；访问内网端点不等于测试机位于北京 ECS。网络路径、连接复用及本机状态会影响结果，不能外推为同地域生产性能。
- 串行请求，SDK 自动重试关闭；GET 计时包含完整读取响应体。数据生成与内容校验不计入请求时间。4 KiB、64 KiB、1 MiB 均为固定种子的随机字节。

## 协议预检

| 操作 | 实测 | 结论 |
| --- | --- | --- |
| 普通 PUT / HEAD / GET | 200，内容和长度一致 | 成功 |
| Range GET | 206，切片一致 | 成功 |
| GET If-Match，当前 / 错误 ETag | 200 / 412 | 成功 |
| PUT If-None-Match，键不存在 / 已存在 | 均为 400 NotImplemented | 当前不可变上传不可用 |
| PUT If-Match，当前 / 错误 ETag | 均为 400 NotImplemented | 当前 CAS 发布不可用 |
| PUT x-oss-forbid-overwrite，新建 / 重复 | 200 / 409 FileAlreadyExists；GET 原内容不变 | 可作为 OSS 只创建适配的基础 |

这与[官方的 PutObject 条件参数限制](https://help.aliyun.com/en/oss/user-guide/0017-00000245)一致。原生禁止覆盖语义不能替代更新已有对象的 CAS；RecoveryRoot 发布需要独立改造及并发、崩溃恢复验证。预检脚本按设计返回 2，没有移除条件写来强行运行 Granatum。

## 服务微基准

每个大小、每个操作 12 个成功样本；表中为中位数，单位 ms。样本顺序固定为 PUT → HEAD → 完整 GET → 4 KiB Range GET，客户端复用连接。样本量仅用于确认数量级，不报告 p99，也不据此推导完整查询性能。

| 对象大小 | PUT | HEAD | 完整 GET | 读取前 4 KiB |
| --- | ---: | ---: | ---: | ---: |
| 4 KiB | 51.55 | 21.97 | 19.87 | 23.06 |
| 64 KiB | 55.52 | 23.03 | 33.40 | 18.23 |
| 1 MiB | 195.97 | 22.97 | 233.72 | 25.33 |

144 次微基准请求全部成功。1 MiB Range GET 只传输前 4 KiB，因此不能将它的耗时解释为完整下载 1 MiB。正式 SQL 对照会进一步计量一次查询实际触发的请求数量和读取字节。

## 清理与复现

本轮记录的 38 个对象/版本全部清理成功，无版本不确定的 PUT、无请求错误；未 LIST、未清理其他前缀、未修改 bucket 配置。凭证未写入文件、脚本参数或报告。

原始逐次耗时与服务错误保存在本机被 Git 忽略的 `benchmarks/results/oss-preflight.json`；可用 `scripts/perf-s3-preflight.py` 复现。完整场景与对照约束见 [性能测试方案](README.md)。该 OSS 预检阶段没有修改生产存储协议。后续 TOS SQL 对照见 [测试方案](README.md)，不要将本文的历史状态作为当前实现进度。

## 指定 Linux 测试机结果

Linux 6.8 x86_64，cgroup CPU 配额 8 核、内存上限 16 GiB；宿主机资源不能等同于容器配额。该机使用北京 OSS 内网端点，但未据此断言与存储同地域。环境快照保存在本机 `benchmarks/results/host-environment.json`。

远端微基准时间：2026-11-03 02:59:00–02:59:26 UTC。每个对象大小、每个操作 100 个样本，串行请求并复用连接，零请求错误、重试关闭。每格为中位数 / p95，单位 ms；这仍是 API 微基准，不能当成 SQL 查询延迟。

| 对象大小 | PUT | HEAD | 完整 GET | 读取前 4 KiB |
| --- | ---: | ---: | ---: | ---: |
| 4 KiB | 19.42 / 29.32 | 14.14 / 22.71 | 8.04 / 14.64 | 7.87 / 15.43 |
| 64 KiB | 19.85 / 30.06 | 13.86 / 23.02 | 14.25 / 19.77 | 8.28 / 17.13 |
| 1 MiB | 42.22 / 61.96 | 14.34 / 22.71 | 23.20 / 34.51 | 13.64 / 24.00 |

1,200 次微基准请求全部成功，302 个本轮已知对象/版本全部清理，无未决 PUT。S3 PUT 条件写仍为 400 NotImplemented，原生禁止覆盖成功；原始样本在 `benchmarks/results/oss-preflight-remote.json`。

## 原生 OSS 接口追加验证

为排除 S3 兼容层因素，另外使用原生北京 OSS 内网端点和原生 OSS V1 签名做功能探测（签名过程依照官方说明，不用于生产适配建议）。普通 PUT 成功，PUT If-Match 正确/错误 ETag 均为 400 NotImplemented，禁止覆盖的新建/重复分别为 200/409。

追加 API 的实测如下：

| 步骤 | 返回 | 最终长度 |
| --- | --- | ---: |
| 从 position=0 写入 8 字节 | 200 | 8 |
| 从 position=8 追加 8 字节 | 200 | 16 |
| 再从过期的 position=8 追加 | 409 PositionNotEqualToLength | 16 |
| 两个并发请求均从 position=16 追加 8 字节 | 一个 200，一个 409 | 24 |
| GET 校验 | 初始内容与唯一胜者内容一致 | 24 |

三个本轮原生探测对象全部清理成功。原始响应摘要在 `benchmarks/results/oss-native-probe.json`。临时原生探测脚本不含凭证，保留在远端独立测试目录；未修改生产代码。

[官方 AppendObject 文档](https://help.aliyun.com/zh/oss/developer-reference/appendobject)支持上述长度条件语义。它可以作为只依赖 OSS 的发布日志原语；这尚不是已经实现并验证的完整 RecoveryRoot 协议。接口是 OSS 原生 API，不属于通用 S3 API；容量上限、尾部格式、重试、轮换、发布者切换等仍需设计和故障验证。

## OSS 后续适配候选（本轮未实现）

不能把条件写关闭后得到的结果称为当前可靠性协议的性能。可选前置改动是：

1. 数据对象使用经过真实验证的 OSS 原生禁止覆盖能力，维持 `put_immutable` 的语义；
2. 将可变 RecoveryRoot 的 ETag CAS 改为只创建的不可变发布序列，用连续、不可覆盖的发布槽和父引用确定唯一恢复前缀；初始根也必须由原子只创建操作决定；
3. 验证并发初次发布、并发后继发布、旧发布者迟到、上传成功但响应丢失、发布中断、仅凭 OSS 恢复。GET 后再无条件 PUT 不能充当 CAS；
4. 该项会改变发布协议，需要独立实现和故障测试，然后再测完整 Granatum。它不是用于跑分的临时绕过路径。

另一条 OSS 原生适配路径已经实测：`AppendObject` 使用 `position` 检查当前长度，过期位置返回 409；两个并发请求使用同一位置时，一次成功、一次拒绝。可以据此设计小型 RecoveryRoot 追加发布日志，根与数据对象仍不可变，无需另加数据库。这是条件追加，不是 PUT 的 ETag 条件覆盖，也不是通用 S3 API。完整日志方案还需定义定长记录/尾部读取、首次发布竞争、响应丢失重试、日志容量与轮换、崩溃恢复及发布者切换；原语测试通过不能替代协议测试。参见 [AppendObject 官方文档](https://help.aliyun.com/zh/oss/developer-reference/appendobject)。两条方案均未修改生产代码，等待确定适配范围。

### 元数据 DB 候选及请求预算

按用户提出的方向，可将最新 Root 入口放入独立元数据 DB，每个 Region/ incarnation 一行；大检查点、Root 和页面数据仍在 OSS。现有 Raft 已有 current/pending Root，不需要每次发布前远程 SELECT；正常一次发布预计执行一次条件 UPDATE，初次创建使用唯一键 INSERT。冲突、响应丢失时才额外查询或重试。这会把灾备依赖改为 OSS 加元数据 DB；本方案尚未实现，也未测量实际 DB QPS。

这项功能的元数据 DB 操作必须离开 SQL 热路径：稳态 SELECT、冷页读取、SQL 事务提交、幂等重试不查询或更新 RecoveryRoot 表；已有本地状态的 Runtime 打开也不为恢复入口增加 DB 请求。只有后台发布及显式灾备恢复访问该表。这里不代表其他独立的路由/管理功能没有元数据操作。

以每个有新归档进展的 Region 每 60 秒一次成功发布估算，正常 UPDATE QPS 约为活跃 Region 数除以 60：1,000 个约 17/s，10,000 个约 167/s，100,000 个约 1,667/s；不随每个 Region 的 SQLite 库数或 SQL QPS 等比例增长。空闲且无待重试发布的 Region 为零。单次正常恢复预计读取该 Region 一行，PITR 后续历史遍历仍按 Root/归档协议进行。

当前代码的 60 秒判断使用归档事件时间差，补积压时不是墙钟限流；首次发布、显式 checkpoint、故障重试也不在上述稳态预算中。适配时应采用后台实际时间节流、退避及有界并发，避免这些情况形成请求尖峰。

压测验收需记录各场景的实际 Root 表查询/更新计数：前台 SQL 路径为零，正常发布每次一个条件更新（不含驱动协议往返）。加入元数据 DB 延迟、断连及恢复场景，检查前台不会直接等待 DB 网络操作。现有 Root 错误会使归档调度退避，应避免新增 DB 故障扩大这种耦合；后台仍可能争用 CPU/磁盘/Raft，需用混合负载测 p95/p99。持续故障造成积压达到本地容量上限时，仍必须安全背压，不承诺无限写入。
