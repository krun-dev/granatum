SELECT granatum_assert((SELECT count(*) FROM durability_probe) IN (1, 2),
                  'an unacknowledged commit was partially applied');
SELECT granatum_assert(
  NOT EXISTS(SELECT 1 FROM durability_probe WHERE id = 2)
  OR (SELECT value FROM durability_probe WHERE id = 2) = 'crash-boundary',
  'an unacknowledged commit has partial contents'
);
SELECT granatum_assert((SELECT integrity_check FROM pragma_integrity_check) = 'ok',
                  'database was damaged before the durability boundary');
