# 多节点 Keeper

按 2026-11-05 当前实现核对。通用语义见[当前架构](sqlite-remote-storage-production-design.md)，参数见[运行与配置](operations.md)。

Keeper 通过真实 TCP RPC 发送 OpenRaft 的 AppendEntries、Vote 和 InstallSnapshot。Meta 与各 Region 各有独立的成员集合、leader、日志和快照；每个 Region 承载多条数据库 stream。Compute 使用 `RuntimeManager::open_remote` 连接多个 seed，不再启动本地 Keeper。

SQL 写入经过 Region 多数派持久化、commit 和状态机 apply 后才返回成功；前台提交不等待 S3。需要最新状态的读取执行线性化检查，失去多数派时拒绝读取。大批复制使用每 group/peer 一个有界传输槽，投票和心跳独立进行；重试会向 follower 确认相同 vote 下的精确日志位置，避免已落盘的大事务因心跳超时而反复重传，不缓存成功回执。超时写入返回结果未知，必须沿用原请求 key/内部 request ID 查询或重试。不能用新 key 猜测重做事务。

```mermaid
flowchart LR
    C["Compute：种子发现与 leader 路由"] --> M["Meta group：独立多数派"]
    C --> R["Region group：独立多数派"]
    M --> A["Keeper 1：独立目录"]
    M --> B["Keeper 2：独立目录"]
    M --> D["Keeper 3：独立目录"]
    R --> A
    R --> B
    R --> D
```

图示初始成员相同的部署；Meta 与每个 Region 的成员变更仍分别进行，不是一个跨 group 的原子操作。

## 启动三个节点

每个节点需要独立数据目录、固定且可被其他节点和 Compute 访问的 TCP 地址，以及唯一正整数 node ID。以下示例在本机使用三个端口；跨机器部署时替换地址。

`node-1.json`：

```json
{
  "node_id": 1,
  "listen": "127.0.0.1:7101",
  "advertise": "tcp://127.0.0.1:7101",
  "initial_members": {
    "1": "tcp://127.0.0.1:7101",
    "2": "tcp://127.0.0.1:7102",
    "3": "tcp://127.0.0.1:7103"
  },
  "regions": [{
    "tenant_id": "tenant-default",
    "db_id": "db-000001",
    "timeline_id": "main",
    "storage_shard_id": 1,
    "shard_incarnation": 1,
    "placement_epoch": 1
  }],
  "bootstrap": true
}
```

为节点 2、3 复制配置，分别修改 `node_id`、`listen`、`advertise`，并设置 `bootstrap: false`。首次初始化只允许一个节点 bootstrap；所有节点使用相同的初始成员和 Region seed。启动不等待选主，可以依次启动各节点。

```sh
granatum keeper-node /data/node-1 example-cluster node-1.json
granatum keeper-node /data/node-2 example-cluster node-2.json
granatum keeper-node /data/node-3 example-cluster node-3.json
```

S3Required 模式使用[运行说明中的 `S3_*` 配置](operations.md)，各节点指向同一 bucket/root。Archiver 和 compactor 只在相应 Region 的 leader 上运行；切换后新 leader 接续已复制的 pending 决定。首次 bootstrap 会检查指定 Region 的 S3 历史，拒绝覆盖已使用的命名空间。只做本地测试时，可以设置 `GRANATUM_UNSAFE_LOCAL_NO_S3=1`，并移除 `S3_BUCKET`。

`keeper/node.json` 持久化 cluster/node ID、advertise 地址和本机已创建的 Region。重启必须保留原目录和身份；显式多节点目录不能通过旧的嵌入式启动入口打开。已有 node ID 的地址不可通过 add-learner 修改。磁盘永久丢失时，使用**新的 node ID** 加入 learner、追赶、提升，再移除旧 voter；禁止用空目录冒充原 voter。

## 查询和成员变更

管理命令接收 JSON 文件，`group` 为 `"meta"` 或 `{"region":{"region_id":1,"incarnation":1}}`。

```json
{"group":"meta","action":"status"}
```

```sh
granatum raft-admin tcp://127.0.0.1:7101 example-cluster admin.json
```

`status` 是本机诊断信息，可以在 follower 上调用；`read_status` 需要 leader 完成线性化检查。返回 leader、term、voters、joint 配置、成员地址，以及日志、apply、snapshot、purge 位置。变更发送给对应 group 的 leader；遇到 `NotLeader` 后重新查询，遇到结果未知先检查当前配置。

替换节点 1 的示例：先用独立目录和 node ID 4 启动新节点，`bootstrap: false`，Region seed 与原节点一致。

```json
{"group":"meta","action":{"add_learner":{"node_id":4,"endpoint":"tcp://127.0.0.1:7104"}}}
```

```json
{"group":"meta","action":{"change_membership":{"voters":[2,3,4]}}}
```

先加入 Meta learner，再加入各 Region。AddLearner 等待 OpenRaft 的追赶条件，并等待 Meta 发布包含新节点的发现信息；落后于已清理日志的节点通过快照追赶，快照按 1 MiB 分块传输。ChangeMembership 使用 joint consensus 完成新旧多数派过渡。Meta 和每个相关 Region 都必须分别执行加入和变更；这不是整集群原子替换操作，变更应串行进行，期间必须保留所需的新旧多数派。

ChangeMembership 会完整移除旧 voter，包含旧 leader。如果退出 Meta 投票的节点仍承载其他 Region，向新 Meta leader 用相同 node ID/地址重新执行 AddLearner，让它继续接收注册表和路由；这期间先暂停该节点的新增 Region/成员管理。节点退出所有 Region 后，可以对 Meta leader 提交 `{"group":"meta","action":{"remove_learner":{"node_id":1}}}`；仍是 voter 或仍被 Region 路由引用时会拒绝删除。Region 的 ChangeMembership 会移除旧 voter；`remove_learner` 也可清理未提升的 Region learner。

新增 Region 发送给 Meta leader：

```json
{"group":"meta","action":{"register_region":{"identity":{"tenant_id":"tenant-default","db_id":"db-second","timeline_id":"main","storage_shard_id":2,"shard_incarnation":1,"placement_epoch":1}}}}
```

新 Region 使用当时 Meta 的 voter 集合。Meta 注册提交后，其他节点创建相应 group 并接收复制。`snapshot` action 触发本机快照构建；返回仅表示触发已接受，可查询 `snapshot_index` 等待完成。

## 连接 Compute

`seeds.json`：

```json
["tcp://127.0.0.1:7101","tcp://127.0.0.1:7102","tcp://127.0.0.1:7103"]
```

```sh
CLUSTER_ID=example-cluster granatum remote-run /data/compute seeds.json input.sql
```

身份和 S3 配置沿用现有环境变量。`remote-run` 是 SQL 调试入口；嵌入式业务调用应使用 `RuntimeManager::open_remote` 和 `Database::execute_request` 获得完整请求幂等语义。同一个 Compute 连接可以根据 ClusterMap、NotLeader 和原请求回执转向新 leader；选主期间仍可能返回可重试错误或结果未知，调用方必须保留请求身份。归档、恢复检查点和 compaction 的本机管理方法在 Keeper 上执行。

## 验证与当前边界

```sh
cargo test --locked keeper::node::tests::multi
make test-multinode
MINIO_BIN=/path/to/minio make test-minio
```

单元测试通过真实 TCP 覆盖三节点复制、停机换主、少数派不 ACK、同请求重试、SQL 连接和幂等回执跨 leader、快照 learner 追赶、joint membership、移除 leader/learner、8 MiB 单事务、动态第二 Region，以及归档决定在换主后的接续和冷页读取。进程测试启动三个独立 Keeper，SIGKILL leader，验证已确认 SQL、后续写入、原节点重启追赶和完整性检查；MinIO 门禁额外运行相同的 S3Required 场景。

当前 peer/admin RPC 用于受信任内网，尚无 TLS 或 RPC 鉴权。节点地址、初始放置和成员变更由操作者提供；自动调度、Compute writer lease/迁移、HTTP 服务和故障域放置仍属于后续控制面。完整 Region 同时失去本地持久副本时，既有 S3-only 恢复可以导入新的隔离嵌入式目标；从恢复结果直接 bootstrap 多节点、原地切回和旧 writer fencing 尚未接入。

快照**传输**已经分块，但构建和安装仍使用现有有界内存快照；大型 Region 的流式快照构建、分片 checkpoint、长时间网络分区/丢包与跨机容量压测仍需后续完成。这些验证不构成大规模生产容量结论。
