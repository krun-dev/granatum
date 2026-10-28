BEGIN IMMEDIATE;
WITH RECURSIVE seq(i) AS (
  VALUES(1)
  UNION ALL
  SELECT i + 1 FROM seq WHERE i < 6000
)
INSERT INTO wal_limit_probe(id, payload)
SELECT i, zeroblob(4096) FROM seq;
COMMIT;
