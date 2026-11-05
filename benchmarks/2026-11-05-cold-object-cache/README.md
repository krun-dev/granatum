# Keeper 不可变对象磁盘缓存：实现与数据盘对照

2026-11-05。基于远程提交 `ee96535ad0679264bb160f77335c69f035734052` 的独立副本实现；原开发目录不参与本轮构建或修改。构建使用 `--release --features benchmarks`，三台部署二进制 SHA-256 均为 `a2359bd8a058dd9a68ec349b76290466d2eccba7a291fa7d0baebb9e7d7740b7`。

## 实现范围

参考 [Neon 的层文件驻留与下载合并](https://github.com/neondatabase/neon/blob/77e22e4bf09d88b70b4a83a38c2f6de6301816b4/pageserver/src/tenant/storage_layer/layer.rs)，在 Keeper Host 增加共享的 Page Base 磁盘缓存。完整对象下载、大小和 digest 验证、临时文件同步及原子安装、跨重启复用、访问时块 CRC 验证、损坏重取、LRU 容量淘汰和同对象并发缺页下载合并均已实现。未改变快照选取、truncate fence 或持久数据格式。

`GRANATUM_BASE_DISK_CACHE_BYTES` 默认 0；本轮开启组设为 1073741824（每 Keeper 1 GiB）。缓存位于 Keeper root 的 `object-cache-v1/`，覆盖不超过 64 MiB + 64 B 的不可变 Base 对象；过大或放不进预算时仍走原范围读取。最多 4096 个对象，下载前腾出磁盘空间。同 Host 目前同时只允许一个整对象下载，磁盘命中不持有下载锁。安装失败返回本次已验证的数据并停用本进程后续整对象缓存下载。

可审阅补丁：[implementation.patch](implementation.patch)。

代码：[缓存](../../src/storage/object_cache.rs)、[BaseReader 接入](../../src/storage/base_reader.rs)、[Keeper 初始化](../../src/keeper/node/mod.rs)、[配置和边界](../../docs/operations.md#缓存temp-与固定限制)。更细的窗口下载、按磁盘剩余空间淘汰、租户公平配额、跨 Keeper 的 S3 QPS 预算及独立队列指标尚未实现。该并发限制不能当作 QPS 限速。

## 数据盘与对照口径

按本轮要求，所有测试 SQL 数据、Keeper Raft/状态文件、Compute 文件和新磁盘缓存均位于三台机器的 `/mnt/vdb/granatum-bench-20261105-cold-cache/`。挂载为独立的 `/dev/vdb`，ext4，约 1000 GiB；源代码和二进制放在原任务的独立 `cache-v1/` 目录。设备和部署校验见 [hosts.json](hosts.json)。

Compute/客户端、SQLite、单 Keeper 在 10.132.0.5；三 Keeper 分布在 10.132.0.5/.6/.7，专用端口 29451。TOS 使用北京内网端点。机器仍承载其他服务，未独占硬件，OS page cache 未清理，延迟结果不能视为隔离环境上限。

缓存关闭组与开启组使用同一个新二进制、相同数据盘，各三轮。每轮 262144 行 × 1024 B payload（256 MiB），同一 vendored SQLite、4 KiB 页、WAL/FULL。按原顺序完成装载、热读和写入，随后归档、合并、停止后台归档再测冷查询。原系统盘结果仅作历史参考，不用于此次优化百分比。

每个冷阶段停止 Keeper 并删除本测试节点的 `object-cache-v1/`，再启动 Keeper 和全新 Compute。点查、范围查询分别从空磁盘对象缓存开始。随后重放相同随机种子和 SQL：先仅重启 Compute，再同时重启 Keeper 和 Compute，保留磁盘对象缓存。每次启动 Compute 都建立新 SQLite 连接，清空其应用内存/页缓存；这些重复阶段不是同一连接中的 pager 热命中。

点查 500 次：`SELECT length(payload)||':'||hex(substr(payload,1,8)) FROM kv WHERE id=...`。范围查询 20 次：`SELECT sum(length(payload)) FROM kv WHERE id BETWEEN low AND high`，每次覆盖 1000 行，不返回 1000 行完整 payload。结果逐条验证。

HTTP 请求同时提供两个口径：`measured_after - measured_before` 为 SQL 查询循环；`process_s3_http` 为整次 Compute 进程（累计 after 减去进程启动前所有 Keeper 累计值），包含连接初始化。`archive_reads` 与 `s3_http` 已合并 Compute 和 Keeper，不再叠加 `keeper_nodes`。范围下载字节来自物理范围读取计数，不包含小型元数据响应的字节。完整进程耗时包含 Compute 启动和统计开销，不包含先行 Keeper 重启耗时。

## 实测结果

三轮结果表明，请求量显著下降；代价是首次多下载数据，不能概括为所有冷查询都更快。以下数值为三轮中位数，计数在三轮、单 Keeper 与三机 Keeper 间一致。

| 首次空缓存负载 | 查询期 GET：关闭 → 开启 | 整进程 GET：关闭 → 开启 | 整进程 HEAD | 范围读取 MiB：关闭 → 开启 |
| --- | --- | --- | --- | --- |
| 500 次随机点查 | 681 → 6 | 685 → 10 | 2 → 2 | 45.83 → 347.03 |
| 20 次 1000 行聚合 | 99 → 6 | 102 → 9 | 1 → 1 | 48.96 → 347.03 |

点查查询期 GET 降低 99.12%，范围查询降低 93.94%；包含初始化后分别降低 98.54% 和 91.18%。开启组每次首次冷阶段共下载 8 个 Base 对象，驻留 347.03 MiB；其中 2 个对象已在连接初始化中下载，因此不能只把查询循环内的 6 GET 当成全部冷启动请求。所有正式冷读样本的 HTTP/传输错误均为 0，开启组无淘汰、损坏和安装失败。

| 拓扑 | 首次负载 | 查询循环 QPS：关闭 → 开启 | 完整 Compute 进程 ms：关闭 → 开启 |
| --- | --- | --- | --- |
| 单 Keeper | 500 点查 | 80.50 → 142.70 | 6654.41 → 4687.92 |
| 单 Keeper | 20 范围聚合 | 14.07 → 5.60 | 1782.32 → 4589.74 |
| 三机 Keeper | 500 点查 | 82.43 → 137.48 | 6612.58 → 5137.73 |
| 三机 Keeper | 20 范围聚合 | 16.09 → 5.57 | 1568.08 → 4643.31 |

500 次点查的总耗时降低，但第一次 SQL 的等待增加：单 Keeper 74.53 → 791.75 ms，三机 60.55 → 804.60 ms；另有约 1.2 秒 Compute 初始化。单 Keeper 点查 p99 降到 1.16 ms，不能据此声称首次冷查询达到毫秒级：少数查询承担了整 Bundle 下载，最大值约 792 ms。首次范围聚合也从约 1.6–1.8 秒/整进程增加到 4.6 秒。

| 缓存已驻留，同 trace | 仅 Compute 重启 QPS | Keeper + Compute 重启 QPS | Keeper 重启后整进程 ms |
| --- | --- | --- | --- |
| 单 Keeper 点查 | 4089.81 | 2681.61 | 344.27 |
| 单 Keeper 范围聚合 | 111.14 | 77.05 | 411.71 |
| 三机 Keeper 点查 | 2140.65 | 1692.90 | 505.97 |
| 三机 Keeper 范围聚合 | 91.65 | 68.78 | 488.44 |

开启组所有 24 个正式重复/重启阶段均为 **0 次 Base 下载、0 次查询期 GET、0 范围下载字节**；每次 Compute 初始化仍有 1 GET + 1 HEAD。关闭组重复点查仍有 680/681 次查询期 GET，重复范围查询为 98/99 次。重启后会重新校验已驻留对象，因此存在本地读和校验成本。三机组的 15 次启动/重启均选出 node 1（10.132.0.5）；本轮没有证明切换到无缓存的另一个 leader 后仍可零下载，节点缓存不通过 Raft 复制。

### 本轮数据盘 SQLite / 原路径基线

同一次缓存关闭组测量，QPS/TPS 为三轮中位数。热读和写入仅用于补齐用户要求的对照，不将不同阶段的吞吐变化归因于新缓存。

| 阶段 | SQLite | 单 Keeper | 三机 Keeper |
| --- | --- | --- | --- |
| 热读 QPS | 210081.67 | 206287.60 | 196683.20 |
| 1 行/事务 TPS | 1177.18 | 627.78 | 175.84 |
| 10 行/事务 TPS | 1072.20 | 586.59 | 354.09 |
| 100 行/事务 TPS | 661.66 | 316.35 | 200.31 |
| 冷点查 QPS | 105461.49 | 80.50 | 82.43 |
| 冷范围聚合 QPS | 1943.87 | 14.07 | 16.09 |

SQLite 未清 OS page cache，也无需远端恢复，不能把这些冷读直接当成相同持久缓存预算的较量。Neon 仍参考[前次源码和历史测量](../2026-11-05-three-host/neon-cold-read-design.md)，本轮没有重跑 Neon，也不把不同拓扑、文件格式和磁盘条件的历史耗时当作同条件胜负。

### 结论与下一阶段

本版完成了持久驻留和请求合并，适用于反复读取同一工作集、希望压低远端请求量的场景；默认仍为关闭。下一阶段应在同一基准下比较 4/8 MiB 对齐窗口或自适应下载，保留磁盘驻留与并发合并，同时降低首次请求的传输量和等待。还需补齐初始化元数据复用及 bucket/endpoint 维度的显式 QPS 预算；本轮不能说明已满足任何尚未配置的 TOS QPS 额度。

原始数据：[关闭组](disk-off-256/samples.jsonl.gz)、[开启组](disk-on-256/samples.jsonl.gz)、[聚合 JSON](cold-read-comparison.json)、[源码指纹](source-provenance.json)、[三轮状态](status.json)。执行 `python3 analyze.py` 可重新生成聚合 JSON；其中同时保留每轮值和 min/max。

## 验证

- `make test-all` 全部通过：默认 228 项通过、8 项 ignored，SQL 集成、11 个崩溃边界、多进程换主/重启/少数派读门禁、确定性混沌、模块边界、格式与 Clippy。
- `cargo test --locked --features benchmarks`：230 项通过，8 项 ignored。
- 新增 8 项对象缓存测试和 1 项 Keeper 集成测试，覆盖并发缺页一次下载、跨进程复用、短响应与错误 digest、运行中和重启后损坏重取、LRU/容量、namespace/内容标识隔离、独占锁与临时文件清理、符号链接、缓存安装失败，以及 snapshot/truncate 的可见性。
- 详细日志和两处测试环境/压测断言修正见 [validation/checks.json](validation/checks.json)。ignored 的外部存储/长测不计为已通过。

冒烟加正式对照共 223 个阶段、158 个计时阶段、202232 次计时操作，SQL 校验全部通过。三机 Keeper 29451 监听和本轮进程均已退出；三个正式/冒烟临时 S3 前缀合计删除 458 个对象版本，并逐一验证为空，见各组 `cleanup.json`。数据盘上保留报告与测试文件（约 .5 为 4.4 GiB，.6/.7 各 583 MiB）；这些测试前缀已清理，不能将其作为仍有完整 S3 后备的运行数据库。
