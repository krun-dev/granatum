# 性能测试流程

当前保留一套可执行的 SQLite 对照流程。它运行仓库中的 release 二进制，按选择测试原生 SQLite、单 Keeper 和三 Keeper，覆盖热读、冷读、不同事务规模与恢复阶段。实际阶段和参数以脚本帮助为准。输出包含版本、环境、逐次样本和汇总。

## 测试前

1. 在远程测试机准备隔离目录、Rust stable、C 编译器、Python 3 和 Docker，或使用专用 S3 兼容 bucket。数据目录所在盘即为测试盘，比较时使用相同的盘和缓存预算。
2. 保持被比较版本的数据集、硬件、副本数和缓存初始状态一致。涉及两版对照时交替运行，分别保存原始结果。冷缓存指缓存功能开启但目录初始为空。
3. 常规测试为每个 Keeper 显式配置 1 GiB Base 磁盘缓存。不要将与待比较版本不同的旧原生样本当作同轮基线。

## 执行

在仓库根目录运行，冒烟使用少量数据验证链路。

```sh
./scripts/compare-sqlite.sh --help
./scripts/compare-sqlite.sh --smoke --base-disk-cache-mib 1024
```

正式同机比较使用默认 65,536 行、每行 1 KiB、三轮、原生 SQLite 与三 Keeper。

```sh
./scripts/compare-sqlite.sh --base-disk-cache-mib 1024 --output /path/on/test-disk/results
```

单 Keeper 可用以下命令，与原生 SQLite 同轮执行。

```sh
./scripts/compare-sqlite.sh --topologies native one --base-disk-cache-mib 1024 --output /path/on/test-disk/results
```

默认使用临时 Docker MinIO。使用已有的测试 bucket 时，通过环境变量提供 S3_ACCESS_KEY_ID 和 S3_SECRET_ACCESS_KEY，并传入 endpoint、bucket 与 region；参数不包含凭据。

```sh
./scripts/compare-sqlite.sh --topologies native one --base-disk-cache-mib 1024 \
  --endpoint "$S3_ENDPOINT" --bucket "$S3_BUCKET" --region "$S3_REGION" \
  --virtual-host-style --output /path/on/test-disk/results
```

该脚本创建独立运行目录和对象前缀。外部 bucket 中的测试对象需要按本次 run.json 记录的前缀清理。脚本只管理自己启动的测试进程。

## 记录和判断

每次至少记录成功吞吐、错误、延迟分位数、版本、负载、缓存预算及测试顺序。该脚本的现成汇总提供 p50 和 p99；需要 p99.9 时须由负载侧记录足够的逐请求样本并说明口径。排查容量时同步采集 Compute/Keeper CPU 和内存、每块磁盘 IOPS、带宽和等待、网络、归档积压及对象存储请求；测试结束后按已确认事务核对数据。慢事务需要将 Compute、Keeper 排队、Raft、apply 和回包关联到同一请求。

上述脚本测量同机 SQLite 对照及其支持的三 Keeper 模式，不能直接重现 16 Compute、数百至数千库的分布式容量测试。分布式测试需另行部署实际 Compute 和 Region，并记录入口、活跃库、每库并发、Region 路由、Keeper 副本位置及准入设置。最新容量结果的测试专用进程内入口和配置见[最新报告](latest/README.md)，数据不能与默认 HTTP 入口直接混为一个基线。

输出默认保存在忽略的 benchmarks/results 目录。正式报告应保留成功、失败、未知结果、核账结果和采样覆盖，不把失败窗口当作稳定容量。
