CREATE TABLE sparse_cache_probe(
  id INTEGER PRIMARY KEY,
  payload BLOB NOT NULL
) STRICT;

-- About 16 MiB of logical payload. Keep each durable transaction near 1 MiB:
-- this test targets a large remote database and bounded local cache, not one
-- unusually large Raft entry. The TEMP seed table remains local/disposable.
CREATE TEMP TABLE sparse_cache_digit(i INTEGER PRIMARY KEY);
WITH RECURSIVE digit(i) AS (
  VALUES(0)
  UNION ALL
  SELECT i + 1 FROM digit WHERE i < 63
)
INSERT INTO sparse_cache_digit SELECT i FROM digit;

INSERT INTO sparse_cache_probe(id, payload)
SELECT high.i * 64 + low.i + 1, zeroblob(4096)
FROM sparse_cache_digit AS high CROSS JOIN sparse_cache_digit AS low
WHERE high.i BETWEEN 0 AND 3;
INSERT INTO sparse_cache_probe(id, payload)
SELECT high.i * 64 + low.i + 1, zeroblob(4096)
FROM sparse_cache_digit AS high CROSS JOIN sparse_cache_digit AS low
WHERE high.i BETWEEN 4 AND 7;
INSERT INTO sparse_cache_probe(id, payload)
SELECT high.i * 64 + low.i + 1, zeroblob(4096)
FROM sparse_cache_digit AS high CROSS JOIN sparse_cache_digit AS low
WHERE high.i BETWEEN 8 AND 11;
INSERT INTO sparse_cache_probe(id, payload)
SELECT high.i * 64 + low.i + 1, zeroblob(4096)
FROM sparse_cache_digit AS high CROSS JOIN sparse_cache_digit AS low
WHERE high.i BETWEEN 12 AND 15;
INSERT INTO sparse_cache_probe(id, payload)
SELECT high.i * 64 + low.i + 1, zeroblob(4096)
FROM sparse_cache_digit AS high CROSS JOIN sparse_cache_digit AS low
WHERE high.i BETWEEN 16 AND 19;
INSERT INTO sparse_cache_probe(id, payload)
SELECT high.i * 64 + low.i + 1, zeroblob(4096)
FROM sparse_cache_digit AS high CROSS JOIN sparse_cache_digit AS low
WHERE high.i BETWEEN 20 AND 23;
INSERT INTO sparse_cache_probe(id, payload)
SELECT high.i * 64 + low.i + 1, zeroblob(4096)
FROM sparse_cache_digit AS high CROSS JOIN sparse_cache_digit AS low
WHERE high.i BETWEEN 24 AND 27;
INSERT INTO sparse_cache_probe(id, payload)
SELECT high.i * 64 + low.i + 1, zeroblob(4096)
FROM sparse_cache_digit AS high CROSS JOIN sparse_cache_digit AS low
WHERE high.i BETWEEN 28 AND 31;
INSERT INTO sparse_cache_probe(id, payload)
SELECT high.i * 64 + low.i + 1, zeroblob(4096)
FROM sparse_cache_digit AS high CROSS JOIN sparse_cache_digit AS low
WHERE high.i BETWEEN 32 AND 35;
INSERT INTO sparse_cache_probe(id, payload)
SELECT high.i * 64 + low.i + 1, zeroblob(4096)
FROM sparse_cache_digit AS high CROSS JOIN sparse_cache_digit AS low
WHERE high.i BETWEEN 36 AND 39;
INSERT INTO sparse_cache_probe(id, payload)
SELECT high.i * 64 + low.i + 1, zeroblob(4096)
FROM sparse_cache_digit AS high CROSS JOIN sparse_cache_digit AS low
WHERE high.i BETWEEN 40 AND 43;
INSERT INTO sparse_cache_probe(id, payload)
SELECT high.i * 64 + low.i + 1, zeroblob(4096)
FROM sparse_cache_digit AS high CROSS JOIN sparse_cache_digit AS low
WHERE high.i BETWEEN 44 AND 47;
INSERT INTO sparse_cache_probe(id, payload)
SELECT high.i * 64 + low.i + 1, zeroblob(4096)
FROM sparse_cache_digit AS high CROSS JOIN sparse_cache_digit AS low
WHERE high.i BETWEEN 48 AND 51;
INSERT INTO sparse_cache_probe(id, payload)
SELECT high.i * 64 + low.i + 1, zeroblob(4096)
FROM sparse_cache_digit AS high CROSS JOIN sparse_cache_digit AS low
WHERE high.i BETWEEN 52 AND 55;
INSERT INTO sparse_cache_probe(id, payload)
SELECT high.i * 64 + low.i + 1, zeroblob(4096)
FROM sparse_cache_digit AS high CROSS JOIN sparse_cache_digit AS low
WHERE high.i BETWEEN 56 AND 59;
INSERT INTO sparse_cache_probe(id, payload)
SELECT high.i * 64 + low.i + 1, zeroblob(4096)
FROM sparse_cache_digit AS high CROSS JOIN sparse_cache_digit AS low
WHERE high.i BETWEEN 60 AND 63;
DROP TABLE sparse_cache_digit;

SELECT granatum_assert((SELECT count(*) FROM sparse_cache_probe) = 4096,
                  'sparse cache seed row count mismatch');
