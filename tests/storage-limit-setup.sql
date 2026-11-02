CREATE TABLE wal_limit_probe(
  id INTEGER PRIMARY KEY,
  payload BLOB NOT NULL
) STRICT;
INSERT INTO wal_limit_probe VALUES(0, x'00');
SELECT granatum_assert((SELECT integrity_check FROM pragma_integrity_check) = 'ok', 'limit setup integrity');
