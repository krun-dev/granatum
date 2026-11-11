# Granatum 架构现状：缓存层级、协议复杂度与完整流程

日期：2026-11-11。基于 refactor 分支 `340fac2`（Linux 277/0 + 集成 + failpoint +
多节点全绿状态）的代码盘点，回答三个问题：现在有几级缓存、是否都有必要、
"修补感"是否源于协议设计缺陷。

## 1 读路径：一次查询从 SQL 到 TOS 的全部缓存层

```
SQL 查询
  │
  ▼
L0  SQLite pager cache（进程内，PRAGMA cache_size=-2000 即 2MiB）
    命中：0 RPC、0 网络 —— 热读 1.07x 的来源
  │ miss（本 WAL 会话没见过这页，或 checkpoint 后换版本）
  ▼
L1  Compute 页缓存 page_cache.rs（1,848 行；RAM 分级 + 磁盘 extents，键=(page_no, LSN)）
    命中：读本地盘/内存，0 RPC —— 重启后温读的来源
  │ miss
  ▼
L2  Compute→Keeper ReadPages RPC（批量取页，一次往返）
  │
  ▼
L3  Keeper BaseReader chunk 缓存（内存 LRU，64KiB 校验块，8MiB）
    + PageIndex 索引缓存（64 项/8MiB）
    命中：免 S3 请求
  │ miss
  ▼
L4  Keeper object_cache.rs（400 行；整对象磁盘驻留，1GiB）
    命中：读本地盘，0 GET —— 冷读 0.12ms 的来源
  │ miss（真正冷）
  ▼
L5  TOS Range GET / 整对象流式下载（下载后进 L4，同轮 0 GET）
```

旁路两个小缓存：`range_cache`（228 行，journal 段范围读——只服务崩溃恢复/追赶，
不在查询路径）和 `prefetch`（187 行，顺序扫描时的 1MiB 窗口合并）。

## 2 写路径：一次提交经过的全部环节

```
SQL INSERT/COMMIT
  ▼
VFS xWrite：本地 WAL 文件写入 + SQLite checksum（帧链）
  ▼
VFS xSync（FULL）→ capture_commits：
    读回未捕获 tail → decode_new_wal_frames（验证 salt/checksum 链/commit 帧）
    → 组装 payload（32B header + 本事务帧）
  ▼
runtime.append_record：
    prepare_capture（帧切片、元数据校验、XXH3 request_digest、编码）
    → CommitBatch 网关（并发合批：4 笔共享一次 Raft append）
  ▼
Keeper leader（TCP RPC）：
    inspect（元数据级）→ 归档准入预检（未归档字节预算）
    → openraft client_write → RaftAppend（write + fsync ~1ms）
    → 复制到 follower（多数派，三 K ~+1.3ms）
  ▼
Keeper apply（redb 内存事务，0.07ms）：
    ValidatedWalTxn（digest 校验）→ head/journal/receipts 原子更新
  ▼
回执 CommitReceipt → VFS 放行 xSync → SQLite 提交完成

后台（不在提交关键路径）：
  归档器：journal → 64MiB Segment → TOS PUT（异步，背压预算 128MiB）
  压缩器：归档前缀 → Page Base manifest（新不可变对象）
  恢复线程：RecoveryRoot checkpoint（S3-only 灾备指针）
```

## 3 各缓存的判定：必要 / 可合并 / 可简化

| 层 | 行数 | 判定 | 依据 |
| --- | ---: | --- | --- |
| L0 pager | SQLite 自带 | **必要** | 热读 1.07x 的唯一来源，删了热读崩到毫秒级 |
| L1 page_cache | 1,848 | 必要但**过度工程** | 功能必要（重启温读），但 extent 文件池/合并/证书队列是自研微型 page server，可简化为"哈希文件+RAM 索引"约 500 行 |
| L3 chunk/index | ~100 | **可删** | L4 整对象驻留后，chunk 缓存命中几乎不发生（冷读实测 2 GET/轮全在 L4 兜住）；它是 L4 出现前的过渡层 |
| L4 object_cache | 400 | **必要** | 冷读 62x 提升的载体；Neon 同款（层文件驻留） |
| range_cache | 228 | 必要（恢复路径） | journal 追赶读的去重，不在查询路径 |
| prefetch | 187 | 边际 | 顺序扫描收益小；L4 之后可删，优先级低 |
| node_budget | 449 | 必要（多进程部署） | 多 Compute 共享节点磁盘/内存预算；单进程版可退化但多租户需要 |

**结论：查询路径上真正需要的缓存是 3 级（pager → page_cache → object_cache），
现状是 5 级。L3（chunk/index）是历史过渡层，删除约 -300 行且不影响性能。**

## 4 "修补感"的根源：协议设计缺陷分析

这个判断基本成立。三个具体证据：

**A. 校验算法用了五种，各有历史理由但没有统一设计。**
SQLite WAL checksum（帧链）→ XXH3-128（request digest）→ CRC32C（chunk/extent/raft 帧）
→ SHA-256（S3 对象身份）→ 又一个 XXH3（wire digest）。同一份页字节在提交路径上
被完整校验 2-3 次。这是"每层各自加保险"而不是"信任边界处校验一次"的设计缺失。

**B. 身份与水位概念 10+ 个。**
`commit_lsn / archived_lsn / base_lsn / generation_start_lsn / region_seq /
archived_seq / writer_epoch / wal_generation / shard_incarnation / placement_epoch /
raft log index`。docs 自己写道"各子系统有自己的进度，不能共用一个轮转概念"——
这本身就是协议没做正交性设计的自供状态。frozen generation 就是这种概念的直接产物
（一个"冻结"状态机去协调三个不同进度的转换），我们这轮试图删它时发现删除会破坏
WAL 轮转——不是它设计得好，而是它把三个概念耦合死了。

**C. 我们的镜像回退是最新例证。**
capture 语义（读回 vs 镜像）之所以反复出 bug，因为 VFS 层协议只定义了
"wal_written_end 高水位"，而 SQLite 实际写序（帧头/页体分离写、savepoint 回退、
auto_vacuum 重写）远比高水位模型丰富。协议没有把"未捕获前缀"定义为可寻址的
数据结构，导致每个实现尝试都要重新猜 SQLite 的行为。

**架构层面的替代设计**（如果要 v2）：
- 单一内容寻址页存储：页 = (lsn, page_no) → bytes，一切缓存都是这一个键空间的
  驻留策略（Neon/LSM 的做法），L1/L3/L4 自然合并
- 一个 LSN 单调序 + 一个 term（Raft），其余水位全部改为派生值
- 校验统一为两级：对象级 digest（入口一次）+ 传输 CRC（库自带）

## 5 长文警告的平衡

以上"过度复杂"判断要对照两个事实：其一，性能指标已全部达标（写 1.4-1.6x、
冷读超 Neon 4.8x、热读 1.07x），复杂度换来了正确性边界（截断栅栏、恢复链、
快照隔离在故障注入下全部通过）；其二，5.3 万行里有 1.6 万是测试。真正的
简化空间在 L3 删除（-300 行）、page_cache 内部简化（-1,000 行级）和 v2 协议
重设计，而后者是重写而非重构，需要单独立项。
