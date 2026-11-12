# SQL over HTTP

一个 Granatum 进程可以同时提供 Turso/libSQL 的 Hrana HTTP 和 Cloudflare D1 SQL REST。两套接口使用同一份 SQLite 数据和同一条 Keeper 提交路径。

```sh
# 按运行文档配置 S3 和缓存。可选的 seeds.json 与 remote-run 格式一致。
export TENANT_ID=my-account DB_ID=my-database
# 将 GRANATUM_HTTP_TOKEN 设置为服务使用的 Bearer token。
granatum serve-http /path/to/granatum 127.0.0.1:8080
```

如需连接远程 Keeper，在命令末尾加上 `seeds.json` 的路径。一个监听器对应一个 database/timeline。对外访问时可用反向代理提供 HTTPS；若有多个 Compute 进程，Hrana 客户端的同一个事务必须始终路由到持有连接的进程。两套接口均要求 `Authorization: Bearer <token>`。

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

## 验证

在远程开发机运行：

```sh
GRANATUM_BASE_DISK_CACHE_BYTES=1073741824 python3 tests/sql_http.py ./target/release/granatum
```

`tests/sql_http_sdk.cjs` 可对一个新启动的测试数据库验证三个 SDK。设置 `GRANATUM_TEST_HTTP_URL`、`GRANATUM_HTTP_TOKEN`、`TENANT_ID` 和 `DB_ID`，并在 `NODE_PATH` 提供 `@libsql/client`、`@tursodatabase/serverless` 和 `cloudflare`。
