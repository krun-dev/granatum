SELECT granatum_assert((SELECT count(*) FROM sparse_cache_probe) = 4112,
                  'sparse cache full row count mismatch');
SELECT granatum_assert((SELECT sum(length(payload)) FROM sparse_cache_probe) = 16908288,
                  'sparse cache payload size mismatch');
SELECT granatum_assert((SELECT integrity_check FROM pragma_integrity_check) = 'ok',
                  'sparse cache database integrity check failed');
