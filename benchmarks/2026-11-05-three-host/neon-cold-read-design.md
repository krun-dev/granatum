# 参考 Neon 降低冷读 S3 请求量

2026-11-05。研究基于已压测 Neon 镜像对应的存储提交 77e22e4bf09d88b70b4a83a38c2f6de6301816b4，并核对公开 main 相同读取入口。本记录保留源码研究阶段的拟议方案；后续已实现第一版，代码说明及数据盘压测见[实现与验证](../2026-11-05-cold-object-cache/README.md)。下文“拟议”项不表示全部已经实现。Granatum 对照为独立 clone 的 ee96535；当前开发分支可能已有后续变化。

Neon 的核心机制是以不可变层文件为远端下载和磁盘驻留单位。读取某页前获得层的 resident guard；本地已有完整文件则复用，否则下载整个对象到临时文件，核对大小、完成同步后改名安装。并发请求通过同一个 Layer 的初始化许可等待同一次下载。使用中的文件由 guard 保持驻留，淘汰和读取协调，避免读过程中移除文件。不能把它简单概括成无限内存缓存或把全部数据库一次下载。

来源：[层驻留与并发下载](https://github.com/neondatabase/neon/blob/77e22e4bf09d88b70b4a83a38c2f6de6301816b4/pageserver/src/tenant/storage_layer/layer.rs#L894)、[整对象流式下载与安装](https://github.com/neondatabase/neon/blob/77e22e4bf09d88b70b4a83a38c2f6de6301816b4/pageserver/src/tenant/remote_timeline_client/download.rs#L51)。

磁盘不是无限驻留。Pageserver 有全局磁盘空间压力淘汰，按访问热度组织候选，并有租户弱保留量；timeline 也能按访问时间阈值淘汰层。重启后仍存在的层可重新作为本地层加载，临时或缺失下载不能当成完整数据使用。其 S3 客户端有并发限制、限流响应下的 adaptive 模式和失败退避；并发限制与每秒请求预算是不同约束。

来源：[全局磁盘淘汰](https://github.com/neondatabase/neon/blob/77e22e4bf09d88b70b4a83a38c2f6de6301816b4/pageserver/src/disk_usage_eviction_task.rs)、[空闲层淘汰](https://github.com/neondatabase/neon/blob/77e22e4bf09d88b70b4a83a38c2f6de6301816b4/pageserver/src/tenant/timeline/eviction_task.rs)、[S3 adaptive 与并发许可](https://github.com/neondatabase/neon/blob/77e22e4bf09d88b70b4a83a38c2f6de6301816b4/libs/remote_storage/src/s3_bucket.rs#L116)。

我们本轮 500 次随机冷点查为 681 GET / 44.69 MiB，Neon 为 7 GET / 270.43 MiB；20 次冷范围聚合为 99 GET / 47.81 MiB，Neon 为 9 GET / 270.48 MiB。Neon 同 trace 第二遍是 0 GET / 0 下载。具体口径与不同缓存预算见 [缓存基线](cold-read-cache-baseline.md)。这些数据说明减少 GET 的关键是下载较大连续数据后保留，而不是单纯增加在途小请求。

当前 Granatum Page Base 的校验单元为 16 页/64 KiB，Bundle 上传目标 64 MiB（含格式头的上限略大）。BaseReader 索引与 chunk 缓存各 8 MiB，主要是内存 LRU；随机缺页通常拉一个校验块。已有连续读取的 1 MiB 合并，Segment 前台也有范围缓存、并发合并与预取，但 Page Base 的 chunk/index miss 在释放锁后直接下载，没有独立的同块下载状态机。源文件：src/formats/page_base.rs、src/storage/base_reader.rs、src/storage/range_cache.rs。校验单元可以保持 64 KiB，下载和驻留单元可以扩大，不必为减少 GET 改变磁盘格式。

拟议实现顺序：

1. 在 Keeper 节点建立不可变对象磁盘缓存，按存储 namespace、对象 key、size、digest 标识；节点统一容量、磁盘空闲水位和租户公平性。对现有约 64 MiB Bundle 验证整对象下载模式，同时测试 4/8 MiB 对齐窗口作为更大对象的分块策略。窗口大小是待测参数，不是已确定的最优值。索引作为小型完整对象保留，避免索引反复 GET。
2. 同一个对象或物理窗口只有一个下载任务；其他请求等待或读取已安装的数据，不能各发一个相同 GET。下载完成前预留容量与在途字节；临时文件不能命中缓存。缓存失败不改变权威数据和提交语义，保留完整性校验、快照选取与 truncate fence。物理不可变字节缓存可以跨不同读视图共享，逻辑页可见性仍由读计划决定。
3. 下载后保留到磁盘供跨连接和进程重启复用；热数据再进入小内存缓存。被读取的数据持有引用期间不能被容量淘汰；缓存容量不足时允许受控淘汰和背压，避免下载、淘汰、再次下载的循环。已有缓存可淘汰，但不能清除未知路径或权威对象。
4. 在 endpoint/bucket 维度配置请求速率预算和并发/带宽预算，计入重试、HEAD 与 GET。多个 Keeper 的预算之和应受总配额约束，为元数据和恢复留额度，推测预取优先级低于需求读取；429/503 使用退避，避免重试放大。尚未取得本桶实际额度，本文不虚构限制值。

S3 请求预算应作为一等验收指标：当前这组 cold trace 下，500 次点查平均每 SQL 1.362 GET，范围聚合平均每 SQL 4.95 GET。这是固定工作负载的观测系数，不能在改变缓存/并发后仍当作不变常数外推。增加下载块但不增加驻留容量会导致容量抖动，甚至只增加带宽而不降低 GET。

验证矩阵：旧实现、4/8 MiB 窗口、完整 Bundle 三组，对照相同的节点磁盘预算；记录第一次、同 trace 第二次、新连接、仅 Compute 重启、Keeper 重启五种情况。冷读准备必须分别区分删除物理缓存和只清应用缓存，不能把新缓存保留后的成绩称作完全无缓存首次访问。

每组同时记录完整 SQL 墙钟、首次查询、p50/p99、GET/HEAD/重试/429/503、唯一对象和窗口数、重复下载字节、总下载量、磁盘/内存驻留、淘汰、在途合并等待、预取有效率。缓存有效且未淘汰时，同 trace 第二遍的数据 GET 目标为 0；对本次首次冷点查把 GET 降低至少 80% 作为第一阶段实验目标，尚不是实测结论。并发同块、故障/取消、短响应、缓存损坏、容量压力、跨 namespace 和不同快照/截断边界都需要正确性检查。
