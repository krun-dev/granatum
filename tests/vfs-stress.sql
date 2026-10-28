CREATE TABLE vfs_stress(
  id INTEGER PRIMARY KEY,
  bucket INTEGER NOT NULL,
  payload BLOB NOT NULL,
  label TEXT GENERATED ALWAYS AS (printf('%d:%d', id, bucket)) VIRTUAL
) STRICT;
CREATE INDEX vfs_stress_bucket_idx ON vfs_stress(bucket, id DESC);
CREATE INDEX vfs_stress_even_idx ON vfs_stress(id) WHERE bucket % 2 = 0;

BEGIN IMMEDIATE;
WITH RECURSIVE seq(i) AS (
  VALUES(1) UNION ALL SELECT i + 1 FROM seq WHERE i < 1200
)
INSERT INTO vfs_stress(id, bucket, payload)
SELECT i, i % 17, zeroblob(3072) FROM seq;

SAVEPOINT discard_large_update;
UPDATE vfs_stress SET payload = zeroblob(6144) WHERE id <= 300;
ROLLBACK TO discard_large_update;
RELEASE discard_large_update;

UPDATE vfs_stress
SET bucket = (bucket + 3) % 17, payload = zeroblob(3584)
WHERE id <= 400;
DELETE FROM vfs_stress WHERE id > 1100;
COMMIT;

CREATE TABLE vfs_without_rowid(
  tenant INTEGER NOT NULL,
  item INTEGER NOT NULL,
  value TEXT NOT NULL,
  PRIMARY KEY(tenant, item)
) WITHOUT ROWID;
INSERT INTO vfs_without_rowid VALUES
  (1, 1, 'one'), (1, 2, 'two'), (2, 1, 'other');

CREATE TEMP TABLE vfs_sort_spill(k INTEGER, v BLOB);
INSERT INTO vfs_sort_spill
SELECT id % 31, payload FROM vfs_stress;
SELECT poc_assert(
  (SELECT count(*) FROM (
    SELECT k, count(*) AS n
    FROM vfs_sort_spill
    GROUP BY k
    ORDER BY n DESC, k
  )) = 31,
  'TEMP sort/group spill failed'
);

SELECT poc_assert((SELECT count(*) FROM vfs_stress) = 1100, 'large transaction row count');
SELECT poc_assert((SELECT length(payload) FROM vfs_stress WHERE id = 1) = 3584, 'committed update missing');
SELECT poc_assert((SELECT length(payload) FROM vfs_stress WHERE id = 500) = 3072, 'savepoint rollback failed');
SELECT poc_assert((SELECT value FROM vfs_without_rowid WHERE tenant = 1 AND item = 2) = 'two', 'WITHOUT ROWID failed');
SELECT poc_assert((SELECT integrity_check FROM pragma_integrity_check) = 'ok', 'stress integrity check failed');
