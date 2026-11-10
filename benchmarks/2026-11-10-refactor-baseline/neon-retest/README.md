# Neon 复测（2026-11-10，refactor 分支期间）

目的：为"读写做到与 Neon 类似水平"提供当日对照。环境与 2026-11-04/06 相同：
10.132.0.7，官方 Neon storage 镜像（git-env:77e22e4b），单 Safekeeper，
pageserver page_cache 8192 pages（64MiB），PG16 compute（shared_buffers 2MB +
neon file cache 4MiB，fsync=off，synchronous_commit=on），TOS 北京内网 transfersh
桶独立前缀 dev/neon-retest-*。262144 行 × 1024B payload。单连接串行。

编排：本目录 neon-orchestrate.py（宿主 python3.6 + containerd exec），
boot 流程复刻 harness/neon.py：location_config → timeline → basebackup → pg_ctl。

| 阶段 | p50 ms | p99 ms | ops/s | 11-04 历史 p50 |
| --- | ---: | ---: | ---: | ---: |
| write_1 | 0.877 | 22.62 | 475.8 | 0.740 |
| write_10 | 4.625 | 34.68 | 136.6 | 3.775 |
| write_100 | 66.94 | 373.93 | 10.0 | 44.01 |
| cold_random | 1.328 | 1.76 | 769.2 | 0.570* |
| cold_range | 35.10 | 50.02 | 28.7 | 26.66* |
| warm_random | 1.245 | 1.78 | 832.4 | — |

*11-04 的 remote_layer_* 带显式层逐出（真冷）与 gate 机制；本轮 cold_* 是
热身后的随机点查/范围（层多半已驻留），口径介于 warm 与真冷之间，p50 更接近
历史 local_layer 水平。write_100 的 p99 373ms 为 L0 上传窗口。

结论：
1. Neon 写劣化（vs 本地 PG 0.50/1.38/9.26ms）：1.75x / 3.35x / 7.2x —— 与
   11-04 一致，大批次写劣化严重。
2. 点查冷热差距小（1.33 vs 1.25ms）：页缓存在 pageserver 内存中命中；
   真冷（层逐出后）历史数据是 0.57ms p50 / 7 GET 整层下载。
3. 范围读 p50 35ms（历史真冷 26.7ms）。

对照 Granatum（gateway-full 轮，同数据量 65536 行小集与 256MiB 集不同，仅量级参考）：
write_1 1.19（Neon 0.88）——Granatum 逼近 Neon；write_100 2.31 vs Neon 66.9 —— Granatum 大批次显著优于 Neon。
