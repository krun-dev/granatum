PRAGMA foreign_keys = ON;

CREATE TABLE account(
  id INTEGER PRIMARY KEY,
  email TEXT NOT NULL UNIQUE,
  balance INTEGER NOT NULL CHECK(balance >= 0),
  profile TEXT NOT NULL DEFAULT '{}',
  label TEXT GENERATED ALWAYS AS (email || ':' || balance) VIRTUAL
) STRICT;
CREATE INDEX account_balance_idx ON account(balance DESC);
CREATE TABLE transfer(
  id INTEGER PRIMARY KEY,
  account_id INTEGER NOT NULL REFERENCES account(id),
  amount INTEGER NOT NULL,
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
) STRICT;
CREATE TABLE audit(message TEXT NOT NULL);
CREATE TRIGGER transfer_audit AFTER INSERT ON transfer BEGIN
  INSERT INTO audit VALUES('transfer:' || NEW.id);
END;

INSERT INTO account(id,email,balance,profile) VALUES
  (1,'a@example.test',100,json_object('tier','gold')),
  (2,'b@example.test',200,json_object('tier','silver')),
  (3,'c@example.test',300,json_object('tier','gold'));

BEGIN;
INSERT INTO transfer(id,account_id,amount) VALUES(1,1,20);
UPDATE account SET balance=balance-20 WHERE id=1;
SAVEPOINT discarded;
UPDATE account SET balance=0 WHERE id=2;
ROLLBACK TO discarded;
RELEASE discarded;
COMMIT;

SELECT granatum_assert((SELECT balance FROM account WHERE id=1)=80,'committed update missing');
SELECT granatum_assert((SELECT balance FROM account WHERE id=2)=200,'savepoint rollback failed');
SELECT granatum_assert((SELECT count(*) FROM audit)=1,'trigger did not fire');

BEGIN;
INSERT INTO account(id,email,balance) VALUES(9,'rollback@example.test',9);
ROLLBACK;
SELECT granatum_assert((SELECT count(*) FROM account WHERE id=9)=0,'transaction rollback failed');

INSERT INTO account(id,email,balance) VALUES(2,'ignored@example.test',5)
ON CONFLICT(id) DO UPDATE SET balance=excluded.balance+account.balance
RETURNING id,balance;
SELECT granatum_assert((SELECT balance FROM account WHERE id=2)=205,'upsert failed');

CREATE TEMP TABLE lsn_probe(value INTEGER NOT NULL);
INSERT INTO lsn_probe VALUES(granatum_commit_lsn());
BEGIN;
INSERT INTO account(id,email,balance) VALUES(10,'rollback-lsn@example.test',10);
ROLLBACK;
SELECT granatum_assert(
  granatum_commit_lsn()=(SELECT value FROM lsn_probe),
  'rollback incorrectly entered durable WAL log'
);
DELETE FROM lsn_probe;
INSERT INTO lsn_probe VALUES(granatum_commit_lsn());
BEGIN;
INSERT INTO account(id,email,balance) VALUES(10,'commit-lsn@example.test',10);
COMMIT;
SELECT granatum_assert(
  granatum_commit_lsn()=(SELECT value FROM lsn_probe)+1,
  printf('one SQLite transaction did not produce one durable commit: before=%d after=%d',
         (SELECT value FROM lsn_probe),granatum_commit_lsn())
);
DELETE FROM account WHERE id=10;

ALTER TABLE account ADD COLUMN note TEXT NOT NULL DEFAULT '';
ALTER TABLE account RENAME COLUMN note TO memo;
CREATE VIEW gold_accounts AS
  SELECT id,email FROM account WHERE json_extract(profile,'$.tier')='gold';
SELECT granatum_assert((SELECT count(*) FROM gold_accounts)=2,'JSON/view failed');

CREATE TABLE disposable(id INTEGER PRIMARY KEY, value TEXT);
CREATE INDEX disposable_value_idx ON disposable(value);
INSERT INTO disposable VALUES(1,'delete-me'),(2,'keep-me');
DELETE FROM disposable WHERE id=1;
SELECT granatum_assert((SELECT group_concat(value ORDER BY value) FROM disposable)='keep-me','DELETE/ORDER BY failed');
DROP INDEX disposable_value_idx;
DROP TABLE disposable;

WITH ranked AS (
  SELECT id,balance,row_number() OVER (ORDER BY balance DESC) AS rn FROM account
), totals AS (
  SELECT sum(balance) AS total FROM account
)
SELECT granatum_assert(
  (SELECT rn FROM ranked WHERE id=3)=1
  AND (SELECT total FROM totals)=585,
  'CTE/window/aggregate failed'
);

SELECT granatum_assert(
  (SELECT count(*) FROM (
    SELECT account_id FROM transfer
    UNION
    SELECT id FROM account WHERE balance>100
  ))=3,
  'UNION failed'
);

SELECT granatum_assert(
  (SELECT count(*) FROM account a JOIN transfer t ON a.id=t.account_id)=1,
  'join failed'
);

SELECT granatum_assert(
  (SELECT count(*) FROM (
    SELECT json_extract(profile,'$.tier') AS tier,count(*) AS n
    FROM account GROUP BY tier HAVING n>=1 ORDER BY tier
  ))=2,
  'GROUP BY/HAVING failed'
);

PRAGMA temp.cache_size=-64;
CREATE TEMP TABLE temp_numbers(n INTEGER PRIMARY KEY, payload BLOB);
WITH RECURSIVE n(x) AS (
  VALUES(1) UNION ALL SELECT x+1 FROM n WHERE x<400
) INSERT INTO temp_numbers SELECT x,zeroblob(2048) FROM n;
SELECT granatum_assert((SELECT count(*) FROM temp_numbers)=400,'TEMP/recursive CTE failed');
SELECT granatum_assert((SELECT count(*) FROM (SELECT DISTINCT length(payload) FROM temp_numbers))=1,'DISTINCT failed');

CREATE VIRTUAL TABLE docs USING fts5(body);
INSERT INTO docs VALUES('remote sqlite storage'),('ordinary unrelated text');
SELECT granatum_assert((SELECT count(*) FROM docs WHERE docs MATCH 'sqlite')=1,'FTS5 failed');

SELECT granatum_assert((SELECT integrity_check FROM pragma_integrity_check)='ok','integrity_check failed');
