# 写入、查询与恢复链路

协议、数据归属与默认容量见[当前架构](architecture.md)。

## 前台写入

1. 客户端进入 Rust API、CLI 或 SQL HTTP。HTTP 先鉴权并解析库路由。RuntimeManager 获取或复用目标库的 Runtime，SQLite 解析并执行事务。HTTP D1 的执行槽和同库写等待队列限制并发。
2. SQLite 更新页面并写本地 WAL。VFS 的 WAL xSync 捕获可提交帧，按该 SQLite 连接的 pager 跟踪写锁，构造完整事务。Compute 维护数据库身份、前序 LSN、writer epoch 和请求身份。
3. Compute 对可用的已确认完整基页计算 XOR 差分并做 LZ4 压缩，比较编码大小后选择差分或整页。一个差分页最多依赖一张完整基页。事务发往对应 Region leader，路由失效时按错误提示刷新。
4. Keeper 用请求中的 Region ID 路由，校验 RPC 声明的数据库身份与 WAL 一致。每笔写入都进同一个 Region 网关，同库保持提交顺序。一笔事务也可以单独成批。
5. 网关在提议前按整批 WAL 的大小检查 Journal 容量。容量充足时直接编码原批次并提交 Raft。容量不足时先核对请求状态，保留已提交事务的回执，在同一截止时间内只重试因容量被拒的事务。Raft 将日志写到副本，等待多数派持久化后提交。
6. 状态机按序 apply。它校验 WAL 页与校验链，更新数据库 head、LSN 和回执，生成 Journal 事件并维护页面索引。对应结果返回 Compute，SQLite 完成 COMMIT，客户端收到成功。

单个事务的端到端耗时包括执行槽等待、SQLite 执行、WAL 构造、RPC、网关排队、日志持久化和复制、apply 以及回包。Raft 副本刷盘可并行，分析 trace 时避免把重叠时段相加。等待日志写槽还可能受到前一批 fsync 的影响。[VFS](../src/sqlite/vfs.rs) · [事务编码](../src/runtime/engine/wal.rs) · [网关](../src/keeper/node/gateway.rs) · [Raft 日志](../src/keeper/log.rs) · [apply](../src/keeper/state/apply.rs)

## 查询与取页

1. 客户端进入 Compute，SQLite 建立读取事务。Runtime 使用固定的 ReadView、LSN 和逻辑页数，使一次读取对应一个可解释的数据库版本。
2. SQLite pager 命中时直接复用其页。MAIN VFS 需要页面时，Compute 检查节点页缓存中与该视图兼容的版本。缓存命中无需远端取页。
3. 缓存未命中时，Compute 发起 ReadPages，携带数据库身份、页面号、Base LSN、目标 LSN 与保留凭证。Keeper 校验身份、历史保留及读取范围，依据页面索引规划本地状态中的记录和已归档数据中的版本。
4. 若需要的版本位于已归档 Segment 或 Page Base，读取路径使用有界对象缓存及对象存储。差分页按引用的完整基页解码并校验。结果返回 Compute 并可进入页缓存，SQLite 继续执行 SQL。
5. 相邻页读取可以触发有界预取。统计时分别观察当前请求必需的页面、预取请求和对象存储 GET，记录冷缓存初始化、排队和远端读取。

Keeper 对找不到 ReadView 或 stream 的本地副本会在适用情况下经 leader 复核，旧路由可能触发重定向。快照有效性、GC floor 和身份不匹配依然会拒绝请求。需要最新状态的操作与固定 LSN 的数据读取使用各自的检查。[Compute MAIN](../src/runtime/engine/virtual_main.rs) · [预取](../src/runtime/engine/prefetch.rs) · [Keeper ReadPages](../src/keeper/node/service.rs) · [页面读取计划](../src/keeper/state/reads.rs)

## 后台归档与页面合并

Region leader 从已提交的连续 Journal 前缀读取事件，按目标大小构造 Segment，并包含差分所需基页。上传对象后，通过复制的 Decide 与 Confirm 状态发布归档，推进 archived sequence 并释放逻辑积压。归档失败或对象存储速度低于写入会积压，达到上限会影响前台准入。

Compaction 读取指定版本的历史页面并生成 Page Base，安装后更新可用基线和索引。ReadView、恢复根和 GC 水位共同约束历史能否回收。Raft 本地快照和日志回收服务于副本恢复，与对象存储归档和 Page Base 的发布各有边界。[归档](../src/keeper/node/archive.rs) · [compaction](../src/keeper/node/compaction.rs) · [快照](../src/keeper/state/snapshots.rs)

## 故障恢复

保留多数派持久数据时，leader 选举与 Raft 重放恢复已提交状态。Compute 重启重新打开 Runtime、获取可用写会话和读取凭证，然后按需加载页。网络超时造成的未知提交结果要沿用原请求身份查询。

全部 Region 副本丢失时，恢复从对象存储 RecoveryRoot、checkpoint 与已确认归档链重建新的 Region。未归档末尾可能不在恢复前缀中。单节点丢盘与多数副本仍可用的故障应分别演练。[状态打开](../src/keeper/state/open.rs) · [对象恢复](../src/storage/recovery.rs)

## 性能观察

| 阶段 | 建议记录 |
| --- | --- |
| Compute | 成功数、错误、p99/p99.9、执行槽等待、SQL/WAL 构造时间、CPU 与 RSS |
| Keeper | 各 Region 排队、批次宽度、在途批次、日志写槽、fsync、复制、apply、会话过期 |
| 设备与网络 | 每块 NVMe 的写入带宽、IOPS、等待和队列；按宿主采集网络 |
| 归档 | 单 Region 积压和容量等待、上传成功/失败、S3 请求数及耗时 |
| 读取 | SQLite 和 Compute 缓存命中、前台取页、预取、对象存储 GET、冷启动与热读 |
| 正确性 | 每库确认数、结果未知数、换主后及重启后逐行核账 |

最新一次写入容量复测与测试方法分别见[报告](../benchmarks/latest/README.md)和[性能测试流程](../benchmarks/README.md)。
