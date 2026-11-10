# 提交路径性能瓶颈归因（2026-11-10，refactor 分支）

数据来源：`benchmarks/2026-11-10-refactor-baseline/`（`604327b`）与
`step1-vfs-mirror` 轮（`cd48af7`），三拓扑 × 三轮，TOS 北京内网，
10.132.0.5/.6/.7，/dev/vdb ext4。写预算：单 Keeper ≤2x，三 Keeper ≤3x。
本报告解释每一毫秒来自哪里，并给出不引入脏机制的优化清单。

## 1 p50：已经贴着物理下限

单 Keeper write_1 p50 = 1.19ms，构成（Keeper 打点，1.68 万次提交平均）：

| 阶段 | 耗时 | 说明 |
| --- | ---: | --- |
| `payload_sync`（Raft 日志 fsync） | **1.008 ms** | 云盘 ext4 的物理 fsync 延迟 |
| `raft_append`（含上面 fsync） | 1.080 ms | 编码 + write + fsync，fsync 占 93% |
| `raft_wait`（append→commit→apply 回执） | 1.411 ms | 与 append 部分重叠；apply 仅 0.070 ms |
| `apply_command`（redb 事务 + arena） | 0.070 ms | **redb 不是瓶颈** |
| VFS 捕获（Step1 优化对象） | ~0.02 ms | 前人已优化到极致，Step1 实测 ±5% 噪声内 |

三 Keeper write_1 p50 = 2.33ms：追加的 ~1.4ms 是跨机多数派
（leader→follower 复制 + 两地 fsync 的较大者），由机房网络与云盘决定。

结论：
- **单 K 写 1.19ms（1.42x vs SQLite FULL 0.84ms）已达标**，剩余差距就是
  “多一次 Raft 日志 fsync” 对 “SQLite 单次 fsync”，属架构固有成本。
- **三 K write_1/10（3.15x/3.34x vs 新预算 3x）轻微超标、write_100（5.9x）明显超标**，
  超标部分见 §3。
- 想再压 p50 只剩三条路，全部是部署/硬件级而非代码级：本地 NVMe（fsync 1ms→0.1ms）、
  group commit（并发写摊薄，当前基准是单连接串行最坏情况）、`ack=leader` 级别（改持久性语义，需要单独立项决策）。

## 2 p99：三类尖刺，各有明确来源

write_1（1000 样本/轮）延迟直方图：主体 1.1–1.3ms（p95=1.56），
p99 由 55 个 3–10ms 样本 + 19 个 >10ms 样本贡献。尖刺聚簇分析：

| 簇形态 | 周期 | 来源 | 证据 |
| --- | --- | --- | --- |
| 大簇（样本 81–246，56 个尖刺，max 19–114ms） | 每阶段 1 次 | **归档窗口**：64MiB 积压触发上传（872ms，其中 S3 PUT 694ms），与写事务重叠 | 簇起始 t≈0.17s，与归档 872ms 窗口对齐；期间 backlog 48.5→49.1MiB 说明写未停 |
| 小簇（2–4 个连续尖刺，max 6–19ms） | ~450–575ms 与 ~200ms 两类 | **openraft tick（450ms = heartbeat×3/2）与 heartbeat（300ms）**：Raft core 单线程逐条处理消息，tick/heartbeat 到来时 client_write 排队 | 簇间隔与 450/300ms 吻合；openraft 0.9 tick.rs 确认周期 |
| 单发（首个样本 89–105ms） | 每阶段 1 次 | Compute 冷启动（首个事务建立连接/会话） | 恒为首样本 |

## 3 write_100 三 K 5.9x 的构成

p50 4.10ms = 单条 1.08（append）+ 2.74（多数派等待随 payload 变大而上升）
+ 批次 100 行的编码/传输放大。Raft 打点显示三副本 `raft_append` 均 ~1.1ms/call，
`raft_wait` 2.73ms/call：**等待侧占大头**，即“大 payload 跨机复制 + 两地 fsync”
的物理时间，协议开销（apply 0.075ms）可忽略。

## 4 优化清单（按收益/风险排序，全部为“删繁”而非“加巧”）

### A. 归档移出提交临界区（收益：消掉 §2 第一类大簇，p99 从 ~10–17ms 压向 ~3ms）
现状：归档决定在 Region 写锁内分析整批 Journal（`archive_decide` 47ms/次），
上传虽异步但决策与状态写共享锁窗口。改为：
- 归档决策只读不可变 Journal 尾部快照（apply 已提交后数据不可变），完全无锁；
- 归档状态回写（ArchiveCommit）作为独立 Raft 命令在后台提交，不与前台 Commit 争锁。
这正是 Step2（BTreeMap 状态机）顺带完成的：apply 0.07ms 证明 redb 不是性能问题，
但**状态机重构让“读侧无锁快照”成为自然结构**，归档决策从“锁内事务”退化为“纯读”。
预计 -800 行（归档/快照路径简化），p99 大簇消失。

### B. tick/heartbeat 干扰（收益：小簇 3–10ms → 边缘化）
单连接串行提交下，openraft 每条 client_write 都可能撞上 450ms tick。
这是使用方式问题而非 openraft 缺陷：**生产负载是多连接并发**，单提交撞 tick 概率被摊薄；
基准脚本应增加并发写矩阵（4/8 连接），预期 p99 显著改善且吞吐反超 SQLite（group commit）。
代码侧可做：`enable_heartbeat` 保持，但评估 follower 上 `enable_tick=false`（ follower 无超时职责时）。
零代码改动，先改基准口径再下结论。

### C. 三 K write_100：批量编码与传输
100 行事务 payload ~400KB，bincode Entry 克隆两道（client 编码 + storage append clone）。
在 `DurableLog::append` 的 `Mutation::Entry` 处用字节切片替代 `Entry` 克隆
（openraft 支持 `EntryPayload::Normal(bytes)` 直传），预计削减 ~0.5ms。
顺带删掉 `append_entries` 的整批 `Vec` 重建。属于 Step2 范围内的编码路径清理。

### D. 不做的
- 不给 Raft 加“本地提交即返回”（ack=leader）—— 改持久性语义，需单独立项。
- 不为 fsync 引入 io_uring/direct-io 花活 —— ext4 云盘的 1ms 是物理下限，
  换 NVMe 是部署答案，不是代码答案。
- 不加任何新缓存层、新协议概念。

## 5 与砍代码计划的关系

性能归因反过来支持原砍除清单：apply 仅 0.07ms 说明 redb 内存事务纯属结构复杂度
（-1200 行无性能代价）；VFS 捕获 0.02ms 说明 Step1 属概念清理而非性能优化；
归档锁内决策是唯一“复杂度与尖刺同源”的点，Step2 的 BTreeMap 重构同时解决两者。

## 6 并发写矩阵与 group commit 实测（2026-11-10 追加）

`cwrites` 基准（BENCH_WRITERS 独立 stream 共享单 Keeper；native 为独立
SQLite 文件），1000 事务/组，三组关键数据：

| 配置 | granatum TPS | native TPS | 比值 |
| --- | ---: | ---: | ---: |
| w1 b1（改动前） | 1386 | 2730 | 1.97x |
| w8 b1（改动前） | 1347 | 2760 | 2.05x |
| w8 b1（group commit 后） | 1322 | 2468-2688 | ~2x |

结论修正：

1. **串行基准的 p99 尖刺在并发负载下不存在**（p99 ≈ 3ms）：归档窗口与
   tick 干扰只在单连接独占时可见。§2 的 p99 优先级据此大幅下调。
2. **group commit 网关已生效**（raft_append 从 4000 次/节点降至 ~1000，
   平均 4 笔/批）但 TPS 持平：每批延迟随字节线性增长（ext4 fsync 时长与
   写入量相关），省次数不省字节。**单 Region 写吞吐被云盘 fsync 带宽封顶
   （~1300 提交/s），与批次无关**；native 多文件高吞吐来自并行 fsync。
3. 吞吐扩展的正确单位是多 Region（各自独立 Raft 日志与 fsync），与
   百万库多租户部署形态一致。网关保留：对延迟无害、fsync 次数降 4x。

## 7 修订后的优化优先级

- ~~p99 归档窗口~~（并发下不可见，降级）
- ~~write_100 编码克隆~~（b=100 与 b=1 无差，证伪）
- **保持**：单 K 2x 达标；三 K 3.15x→group commit 后预计贴线，待复测
- **新重点**：多 Region 并行写基准（吞吐扩展验证）；继续砍代码
  （frozen generation、缓存合一）——性能已无低垂果实，复杂度还有
