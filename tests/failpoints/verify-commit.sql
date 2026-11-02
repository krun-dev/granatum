SELECT granatum_assert((SELECT count(*) FROM durability_probe) = 2,
                  'durable unacknowledged commit was lost');
SELECT granatum_assert((SELECT value FROM durability_probe WHERE id = 2) = 'crash-boundary',
                  'durable commit contents differ');
SELECT granatum_assert((SELECT integrity_check FROM pragma_integrity_check) = 'ok',
                  'database was damaged at a durability boundary');
