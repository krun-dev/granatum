SELECT poc_assert((SELECT count(*) FROM durability_probe) = 1,
                  'unpublished partial command became visible');
SELECT poc_assert((SELECT value FROM durability_probe WHERE id = 1) = 'base',
                  'base row was lost');
SELECT poc_assert((SELECT integrity_check FROM pragma_integrity_check) = 'ok',
                  'database was damaged by a partial command');
