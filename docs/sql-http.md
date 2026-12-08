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

`/query` 返回按列名组织的对象，`/raw` 返回列名和数组行。可以传 `{ "batch": [...] }` 或以分号分隔的多条 SQL；多条 SQL 共用一个事务，任一条失败时整批回滚。默认启用外键检查，批处理中可以使用 `PRAGMA defer_foreign_keys = ON` 延迟到提交时检查。多条 SQL 共用同一数组时，按各条语句的参数位置依次消费参数。D1 REST 请求不支持跨请求保留事务，也不提供 Cloudflare Workers 的 `env.DB` 绑定或 D1 管理 API。

### 在一个 Compute 上承载多个库

设置 `GRANATUM_COMPUTE_ID` 和 `GRANATUM_HTTP_ROUTES_DIR`。Compute 启动时读取该目录下的 JSON 文件，按 account ID 和 database ID 精确匹配分配给自己的路由。静态 `GRANATUM_HTTP_TOKEN` 可访问分配给此监听器的全部库。可选的 `GRANATUM_HTTP_AUTH_KEYS` 使用与 Keeper RPC 相同的 `kid:secret,...` 或单个 secret 格式，验证签名 token：Cluster scope 可访问全部库，Tenant scope 只能访问 account ID 相同的 D1 库，且不能访问 Hrana 或受保护的指标接口。`GRANATUM_MAX_D1_JOBS_PER_TENANT` 限制每个 account 的并发请求，默认 64，范围为 1 至 256；超过时返回 HTTP 429。每个库的目标 Region 须先在 Keeper 注册。修改静态路由后需要重启相关 Compute。

```json
{"databases":[{"compute":"compute-1","identity":{"tenant_id":"my-account","db_id":"orders","timeline_id":"main","storage_shard_id":1,"shard_incarnation":1,"placement_epoch":1}}]}
```

库首次打开时由 Keeper 验证放置身份并授予写会话。同一 Compute 的后续请求可复用身份完全匹配的常驻实例，SQLite 操作继续检查会话有效性，Keeper 在提交时校验写者 epoch 和前序 LSN。实例淘汰后，下次访问重新执行打开流程。

Compute 同时跟踪 SQLite 原生 WAL 文件和当前 WAL generation 累计的逻辑字节。后台到达轮转阈值时尝试 checkpoint。若复用的 D1 连接遇到任一预算已达 75%，会在开始下一条语句前尝试一次 PASSIVE checkpoint，能够立即重置时才截断 WAL。长读事务仍可固定旧快照，写入实际触及硬上限时可能返回 `SQLITE_FULL`。若超出逻辑预算的提交尚未送达 Keeper，Compute 会在 SQLite 写锁内丢弃该次未提交的本地尾帧，之后重开连接可从最后确认帧继续。

## 验证

在远程开发机运行：

```sh
GRANATUM_BASE_DISK_CACHE_BYTES=1073741824 python3 tests/sql_http.py ./target/release/granatum
```

`tests/sql_http_sdk.cjs` 可对一个新启动的测试数据库验证三个 SDK。设置 `GRANATUM_TEST_HTTP_URL`、`GRANATUM_HTTP_TOKEN`、`TENANT_ID` 和 `DB_ID`，并在 `NODE_PATH` 提供 `@libsql/client`、`@tursodatabase/serverless` 和 `cloudflare`。
