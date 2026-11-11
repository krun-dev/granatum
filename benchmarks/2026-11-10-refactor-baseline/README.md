# 重构基线（refactor/simplify-architecture 起点）

日期：2026-11-10。源码：`604327b` + 基准脚本修复（`aa1c68e`，cold 阶段显式清 Compute
node-pages 缓存）。二进制同源构建于 10.132.0.5，`--release --features benchmarks`。

环境：三台 64C/495G（10.132.0.5/.6/.7），数据盘 /dev/vdb ext4；TOS 北京内网端点、
transfersh bucket、virtual-host-style；非独占机器。拓扑 three 使用 --remote-keepers
三机各一 Keeper，端口 29464；正式 65536 行 × 1024B，3 轮中位数。

这是后续所有"砍代码不砍性能"步骤的对照基线。

| 拓扑 | 阶段 | p50 ms | p99 ms | QPS/TPS | 对 SQLite 倍数（吞吐倒数） |
| --- | --- | ---: | ---: | ---: | ---: |
| native | hot_point | 0.00432 | 0.00553 | 203857 | 1.00x |
| native | write_1 | 0.80516 | 1.37353 | 1192 | — |
| native | write_10 | 0.92878 | 1.66619 | 949 | — |
| native | write_100 | 1.43504 | 2.17448 | 677 | — |
| native | cold_point | 0.00745 | 0.01751 | 116936 | — |
| native | cold_range_1000 | 0.37186 | 0.83998 | 2336 | — |
| one | hot_point | 0.00463 | 0.00918 | 186014 | 1.10x |
| one | write_1 | 1.16708 | 12.57353 | 663 | 1.80x |
| one | write_10 | 1.29323 | 8.57320 | 585 | 1.62x |
| one | write_100 | 2.23346 | 12.14265 | 392 | 1.73x |
| one | cold_point | 7.44959 | 49.39157 | 109 | 1072x（冷读含 S3 往返，非同类比较） |
| one | cold_range_1000 | 54.34702 | 121.29366 | 18 | 128x（同上） |
| three | hot_point | 0.00464 | 0.00923 | 187245 | 1.09x |
| three | write_1 | 2.34152 | 8.01755 | 379 | 3.15x |
| three | write_10 | 2.53349 | 5.43774 | 284 | 3.34x |
| three | write_100 | 4.09869 | 111.94642 | 114 | 5.91x |
| three | cold_point | 7.83151 | 51.47840 | 110 | — |
| three | cold_range_1000 | 50.11139 | 111.91591 | 20 | — |

要点：
- 热读两个拓扑均 ≤1.10x，达标（预算 ≤1.25x）。
- 单 Keeper 写 1.62–1.80x，达标但方差大（p99 8–12ms，背景归档干扰）。
- 三 Keeper 写 3.15–5.91x，超标（云盘 fsync + 跨机 RTT），后续单独归因。
- 冷读数字与 SQLite 不同类（SQLite 是本页缓存，Granatum 是远端取页），只作回归对照。
