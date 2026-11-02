-- Keep this probe to a point lookup. A table scan or integrity_check would
-- intentionally fetch the whole database and defeat the sparse-cache check.
SELECT granatum_assert(
  (SELECT length(payload) FROM sparse_cache_probe WHERE id = 2048) = 4096,
  'sparse page-cache point lookup failed'
);
