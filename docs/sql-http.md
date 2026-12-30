# SQL over HTTP

一个 Granatum 进程可以同时提供 Turso/libSQL 的 Hrana HTTP 和 Cloudflare D1 SQL REST。两套接口使用同一份 SQLite 数据和同一条 Keeper 提交路径。

```sh
# 按运行文档配置 S3 和缓存。可选的 seeds.json 与 remote-run 格式一致。
export TENANT_ID=my-account DB_ID=my-database
# 将 GRANATUM_HTTP_TOKEN 设置为服务使用的 Bearer token。
granatum serve-http /path/to/granatum 127.0.0.1:8080
```

如需连接远程 Keeper，在命令末尾加上 `seeds.json` 的路径。Hrana 和默认 D1 地址使用启动时配置的数据库与 timeline。D1 也可以按地址路由到同一 Compute 上的其他库。对外访问时可用反向代理提供 HTTPS；若有多个 Compute 进程，Hrana 客户端的同一个事务必须始终路由到持有连接的进程。两套接口均要求 `Authorization: Bearer <token>`。

## Turso / libSQL

将现有 `@libsql/client` 或 `@tursodatabase/serverless` 的数据库地址和 token 改成 Granatum 的即可：

```js
import { createClient } from "@libsql/client";

const client = createClient({
  url: process.env.GRANATUM_HTTP_URL,
  authToken: process.env.GRANATUM_HTTP_TOKEN,
});
const tx = await client.transaction("write");
try {
  await tx.execute({ sql: "INSERT INTO kv VALUES (?, ?)", args: [1, "hello"] });
  await tx.commit();
} catch (error) {
  await tx.rollback();
  throw error;
} finally {
  tx.close();
}
```

支持 [Hrana](https://github.com/tursodatabase/libsql/blob/main/docs/HRANA_3_SPEC.md) v2/v3 JSON pipeline 和 v3 JSON cursor。服务器在返回 cursor 前执行查询并暂存有大小上限的结果。客户端沿用 `baton` 继续同一连接，旧 baton 用过即失效；连接空闲 30 秒后关闭并回滚未提交事务。WebSocket、Protobuf、嵌入式副本同步，以及 Turso 扩展 SQL（例如 `BEGIN CONCURRENT`）不在此兼容范围内。

## Cloudflare D1

使用 [D1 SQL REST](https://developers.cloudflare.com/api/resources/d1/subresources/database/methods/query/) 的路径和请求体。其中 account ID 对应 Granatum 的 `TENANT_ID`，database ID 对应 `DB_ID`。官方 `cloudflare` SDK 的 `baseURL` 填 `https://<granatum-host>/client/v4`。

```sh
curl "$GRANATUM_HTTP_URL/client/v4/accounts/$TENANT_ID/d1/database/$DB_ID/query" \
  -H "Authorization: Bearer $GRANATUM_HTTP_TOKEN" \
  -H 'Content-Type: application/json' \
  --data '{"sql":"SELECT value FROM kv WHERE id = ?","params":["1"]}'
```

`/query` 返回按列名组织的对象，`/raw` 返回列名和数组行。可以传 `{ "batch": [...] }` 或以分号分隔的多条 SQL；多条 SQL 共用一个事务，任一条失败时整批回滚。默认启用外键检查，批处理中可以使用 `PRAGMA defer_foreign_keys = ON` 延迟到提交时检查。多条 SQL 共用同一数组时，按各条语句的参数位置依次消费参数。D1 REST 请求不支持跨请求保留事务，也不提供 Cloudflare Workers 的 `env.DB` 绑定或 Cloudflare 的 D1 管理 API。Granatum 自有的管理接口见下文。

### 幂等写入和结果确认

D1 的 `/query` 和 `/raw` 支持可选的 `Idempotency-Key` 请求头。未提供该头时沿用普通 D1 路径。以下扩展适合写入结果不确定时确认是否已提交。客户端应在发送前保存数据库身份、键和完整请求体，每个新的业务请求生成一个新键。

```sh
db_url="$GRANATUM_HTTP_URL/client/v4/accounts/$TENANT_ID/d1/database/$DB_ID"
key=$(granatum request-key)
body='{"batch":[{"sql":"CREATE TABLE IF NOT EXISTS events(value TEXT)"},{"sql":"INSERT INTO events VALUES(?)","params":["hello"]}]}'
call_d1() {
  curl -sS -w '\nHTTP %{http_code}\n' "$db_url/$1" \
    -H "Authorization: Bearer $GRANATUM_HTTP_TOKEN" \
    -H "Idempotency-Key: $key" \
    -H 'Content-Type: application/json' --data "$body"
}
call_d1 query
call_d1 request-status
call_d1 query
```

第一次成功执行返回正常 D1 结果及 `receipt`。上述最后一次请求返回 `receipt.replayed=true`、`result=[]`，表中只增加一行。Keeper 保存回执和错误，不保存原始行、`RETURNING` 结果或语句统计。需要这些数据时应使用可再次读取的业务主键。只读请求也会占用回执额度，通常无需加键。

`POST .../request-status` 使用相同的凭证、键和请求体，校验数据库和请求摘要，直接向 Keeper 查询回执，不执行 SQL、不初始化数据库，也不申请 WriterSession。状态查询本身成功时返回 200 或 202，按 `receipt.state` 判断业务结果。

| 状态 | 含义与客户端处理 |
| --- | --- |
| `completed` | 请求成功，`commit_lsn` 为记录的提交位置，`had_wal` 表示此次请求是否写入 WAL |
| `rejected` | 语法、约束、授权、参数或结果限制等确定性错误已记录。查状态时读取 `error`，用原键重试 SQL 时仍返回 400 |
| `unknown`（202） | 尚未查到回执，请求仍可能在执行。稍后查询或使用同一键和请求体重试，不能据此判定回滚 |

请求键由 8 字节大端 Unix 微秒时间和 8 字节非零随机值组成，编码为 32 位十六进制。每个数据库和 timeline 独立去重。`/query`、`/raw` 和 `/request-status` 共享按 SQL 文本、顺序和解析后参数类型计算的摘要。键与请求不匹配返回 409，键格式错误或时间超前超过 5 秒返回 400。回执窗口从键的创建时间起算 1 小时，过期返回 410。每个 Region 共享最多 65536 条、16 MiB 的回执额度，容量不足返回 429。类型化请求序列化后也受 4 MiB 限制。

I/O 失败、空间不足、锁争用和执行中断等暂时性错误不会写入拒绝回执。发生网络超时或 503 时，仍使用原键确认或重试。若窗口已过且未取得确定结果，先核对业务数据，避免用新键重复写入。多版本部署时，先确保所有目标 Compute 均支持此扩展。旧版会忽略该请求头。

### 在一个 Compute 上承载多个库

设置 `GRANATUM_COMPUTE_ID` 和 `GRANATUM_HTTP_ROUTES_DIR`。Compute 启动时读取该目录下的 JSON 文件，按 account ID 和 database ID 精确匹配分配给自己的路由。静态 `GRANATUM_HTTP_TOKEN` 可访问分配给此监听器的全部库。可选的 `GRANATUM_HTTP_AUTH_KEYS` 使用与 Keeper RPC 相同的 `kid:secret,...` 或单个 secret 格式，验证签名 token：Cluster scope 可访问全部库，Tenant scope 只能访问 account ID 相同的 D1 库，且不能访问 Hrana 或受保护的指标接口。`GRANATUM_MAX_D1_JOBS_PER_TENANT` 限制每个 account 的并发请求，默认 64，范围为 1 至 256；超过时返回 HTTP 429。D1 在租户和全局并发限制内解析请求。每个请求最多 1024 条语句，所有语句合计最多 65536 个绑定参数，一个 BLOB 计一个参数。每个库的目标 Region 须先在 Keeper 注册。修改静态路由后需要重启相关 Compute。

```json
{"databases":[{"compute":"compute-1","identity":{"tenant_id":"my-account","db_id":"orders","timeline_id":"main","storage_shard_id":1,"shard_incarnation":1,"placement_epoch":1}}]}
```

库首次打开时由 Keeper 验证放置身份并授予写会话。同一 Compute 的后续请求可复用身份完全匹配的常驻实例，SQLite 操作继续检查会话有效性，Keeper 在提交时校验写者 epoch 和前序 LSN。实例淘汰后，下次访问重新执行打开流程。

Compute 同时跟踪 SQLite 原生 WAL 文件和当前 WAL generation 累计的逻辑字节。后台到达轮转阈值时尝试 checkpoint。若复用的 D1 连接遇到任一预算已达 75%，会在开始下一条语句前尝试一次 PASSIVE checkpoint，能够立即重置时才截断 WAL。长读事务仍可固定旧快照，写入实际触及硬上限时可能返回 `SQLITE_FULL`。若超出逻辑预算的提交尚未送达 Keeper，Compute 会在 SQLite 写锁内丢弃该次未提交的本地尾帧，之后重开连接可从最后确认帧继续。

### 在线管理数据库

管理功能默认关闭。启用后，当前 Compute 可在运行时登记、停用和恢复 D1 路由。账号和数据库 ID 分别为 `tenant_id`、`db_id`，均为 1–255 个 ASCII 字母、数字、点、下划线或连字符，不能是 `.` 或 `..`。登记时继承启动库的 timeline、Region、incarnation 和 placement epoch，首次 SQL 或用量查询时才向 Keeper 打开该库。创建成功仅表示路由已持久化。

按运行文档先配置 S3、缓存及启动库，使用凭据管理系统分别注入 `GRANATUM_HTTP_TOKEN`、`GRANATUM_HTTP_ADMIN_TOKEN` 和 `GRANATUM_HTTP_AUTH_KEYS`。前两个必须不同。管理接口与 SQL 共用监听地址，只应允许受信任管理端访问 `/admin/`。外部入口应限制路径并提供 TLS。

```sh
export GRANATUM_COMPUTE_ID=compute-1
export GRANATUM_HTTP_CATALOG_DIR=/var/lib/granatum/d1-compute-1
install -d -m 700 "$GRANATUM_HTTP_CATALOG_DIR"
granatum serve-http /var/lib/granatum/node 127.0.0.1:8080
```

`GRANATUM_HTTP_CATALOG_DIR` 和 `GRANATUM_HTTP_ADMIN_TOKEN` 必须同时配置。每个 Compute 使用独占的持久目录，须放在节点根目录和静态路由目录之外。目录路径、目录文件和临时文件均不允许使用符号链接。服务锁定该目录，校验集群、Compute 和启动库身份。首次启动在空目录初始化 `catalog.json`，更新时写入临时文件、同步、原子替换并同步目录。损坏、身份不匹配或与静态配置冲突会阻止启动。目录最多登记 4096 个库（含停用库），应单独备份。它不随 Keeper Raft 或 S3 数据归档复制。多 Compute 部署仍需上层保证每个库只有一个所有者，防止在不同 Compute 的独立目录里重复登记。

全部请求都使用独立的管理 Bearer 凭证。管理接口只操作动态登记的库。启动库和静态路由（含分给其他 Compute 的路由）保留原配置。

| 方法与路径 | 结果 |
| --- | --- |
| `POST /admin/v1/databases` | JSON 提交 `tenant_id` 和 `db_id`。首次返回 201，已启用返回 200，停用或保留的 ID 返回 409 |
| `GET /admin/v1/databases?tenant_id=acme&after=orders` | 按 ID 升序列出该租户的库，含停用项。每页最多 100 个，第一页省略 `after`，末页 `next_after` 为 null |
| `GET /admin/v1/databases/{tenant}/{db}` | 返回 `tenant_id`、`db_id` 和 `enabled` |
| `GET /admin/v1/databases/{tenant}/{db}/usage` | 返回启用库当前的 `logical_db_bytes` 和 `commit_lsn`，可能触发冷启动 |
| `DELETE /admin/v1/databases/{tenant}/{db}` | 等该库的 SQL、用量查询和 WAL 维护结束后，释放运行时、空闲连接和写会话，清理可重建的本地文件，阻止旧队列继续执行。停用后 SQL 返回 404，保留全部数据 |
| `POST /admin/v1/databases/{tenant}/{db}/enable` | 恢复同一库。重复停用或恢复均返回 200，未知库返回 404 |

以下命令登记一个库并验证查询，成功时响应中的 `ready` 为 1。管理请求若返回 503，先查询登记状态并用相同 ID 重试。SQL 写入响应丢失时不能据此假定写入失败。

```sh
base=http://127.0.0.1:8080
curl -fsS "$base/admin/v1/databases" \
  -H "Authorization: Bearer $GRANATUM_HTTP_ADMIN_TOKEN" \
  -H 'Content-Type: application/json' -d '{"tenant_id":"acme","db_id":"orders"}'
db_token=$(granatum d1-token acme orders 300)
curl -fsS "$base/client/v4/accounts/acme/d1/database/orders/query" \
  -H "Authorization: Bearer $db_token" \
  -H 'Content-Type: application/json' -d '{"sql":"SELECT 1 AS ready"}'
unset db_token
```

`d1-token` 在可信签发端使用 `GRANATUM_HTTP_AUTH_KEYS` 的首个签名密钥，TTL 范围为 1–86400 秒。校验剩余时长时允许 5 秒时钟偏差，过期时间不延长。建议只签发数分钟的令牌，例如 300 秒。令牌只授权该账户和库的 `/query`、`/raw` 和 `/request-status`，也适用于启动库和静态库。跨库访问返回 403，令牌过期返回 401。停用后再启用时，尚未过期的令牌仍可访问原库。令牌不授权管理接口、Hrana、受保护指标或 Keeper RPC。

## 验证

在远程开发机使用 Rust stable 和带 sqlite3 模块的 Python 3 运行。下列进程测试使用独立目录和 UnsafeLocal。管理测试按固定随机种子生成 64 批语句，每批与 SQLite 比对全部行，中途强制终止并重启服务。三进程测试在换主前、换主后和集群重启后分别用新 Compute 工作目录重开同一份管理目录，核对已提交的数据和原键回执。

```sh
cargo build --locked --release
export GRANATUM_BASE_DISK_CACHE_BYTES=1073741824
python3 tests/sql_http.py ./target/release/granatum
python3 tests/d1_management.py ./target/release/granatum
python3 tests/multinode_process.py ./target/release/granatum
```

`make test` 还会启用 `test-failpoints`，在提交后且响应发出前终止进程。单独运行这组测试使用以下命令。

```sh
cargo build --locked --features test-failpoints
GRANATUM_BASE_DISK_CACHE_BYTES=1073741824 python3 tests/d1_management.py target/debug/granatum --failpoints
```

`tests/sql_http_sdk.cjs` 可对一个新启动的测试数据库验证三个 SDK。设置 `GRANATUM_TEST_HTTP_URL`、`GRANATUM_HTTP_TOKEN`、`TENANT_ID` 和 `DB_ID`，并在 `NODE_PATH` 提供 `@libsql/client`、`@tursodatabase/serverless` 和 `cloudflare`。
