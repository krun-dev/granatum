CREATE TABLE durability_probe(
  id INTEGER PRIMARY KEY,
  value TEXT NOT NULL
) STRICT;
INSERT INTO durability_probe VALUES(1, 'base');
SELECT granatum_assert((SELECT integrity_check FROM pragma_integrity_check) = 'ok',
                  'setup integrity check failed');
