// Run against a fresh test database with the packages @libsql/client,
// @tursodatabase/serverless and cloudflare available on NODE_PATH.
const assert = require("node:assert/strict");
const { createClient } = require("@libsql/client");
const { connect } = require("@tursodatabase/serverless");
const Cloudflare = require("cloudflare");

async function main() {
  const url = process.env.GRANATUM_TEST_HTTP_URL;
  const authToken = process.env.GRANATUM_HTTP_TOKEN;
  const account_id = process.env.TENANT_ID || "test";
  const db = process.env.DB_ID || "testdb";
  assert(url && authToken, "Set GRANATUM_TEST_HTTP_URL and GRANATUM_HTTP_TOKEN");

  const libsql = createClient({ url, authToken, intMode: "bigint" });
  const turso = connect({ url, authToken });
  const cf = new Cloudflare({ apiToken: authToken, baseURL: url + "/client/v4", maxRetries: 0 });
  const query = (sql, params) => cf.d1.database.query(db, { account_id, sql, params });
  const raw = (sql) => cf.d1.database.raw(db, { account_id, sql });

  try {
    await query("CREATE TABLE sdk_items(id INTEGER PRIMARY KEY, name TEXT UNIQUE)");
    const tx = await libsql.transaction("write");
    await tx.execute({ sql: "INSERT INTO sdk_items(id, name) VALUES (?, ?)", args: [1, "libsql"] });
    const uncommitted = await tx.execute("SELECT name FROM sdk_items");
    assert.equal(uncommitted.rows[0].name, "libsql");
    assert.deepEqual((await query("SELECT name FROM sdk_items")).result[0].results, []);
    await tx.commit();
    assert.deepEqual((await raw("SELECT id, name FROM sdk_items")).result[0].results,
      { columns: ["id", "name"], rows: [[1, "libsql"]] });

    const failed = await libsql.transaction("write");
    await failed.execute("INSERT INTO sdk_items VALUES (2, 'rollback')");
    await failed.rollback();
    assert.equal((await libsql.execute("SELECT count(*) AS n FROM sdk_items")).rows[0].n, 1n);

    await query("INSERT INTO sdk_items VALUES (?, ?)", ["2", "d1"]);
    await assert.rejects(cf.d1.database.query(db, { account_id, batch: [
      { sql: "INSERT INTO sdk_items VALUES (3, 'rolled back')" },
      { sql: "INSERT INTO sdk_items VALUES (1, 'duplicate')" },
    ] }), { status: 400 });
    const rows = [];
    const list = await turso.prepare("SELECT name FROM sdk_items ORDER BY id");
    for await (const row of list.iterate()) {
      rows.push(row.name);
    }
    assert.deepEqual(rows, ["libsql", "d1"]);
    await turso.transaction(async () => {
      await turso.run("INSERT INTO sdk_items VALUES (3, 'turso')");
    }).immediate();
    assert.deepEqual((await query("SELECT name FROM sdk_items WHERE id = 3")).result[0].results,
      [{ name: "turso" }]);
    console.log("Passed: @libsql/client, @tursodatabase/serverless, and cloudflare against one Granatum database");
  } finally {
    libsql.close();
    await turso.close();
  }
}

main().catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
