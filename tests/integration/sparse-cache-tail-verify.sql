SELECT granatum_assert(
  (SELECT length(payload) FROM sparse_cache_probe WHERE id = 2048) = 4096,
  'S3 base page was not recovered after cache loss'
);
SELECT granatum_assert(
  (SELECT length(payload) FROM sparse_cache_probe WHERE id = 4097) = 8192,
  'Region tail page was not recovered after cache loss'
);
SELECT granatum_assert(
  (SELECT length(payload) FROM sparse_cache_probe WHERE id = 4112) = 8192,
  'last paginated Region tail page was not recovered after cache loss'
);
SELECT granatum_assert(
  (SELECT count(*) FROM sparse_cache_probe WHERE id BETWEEN 4097 AND 4112) = 16,
  'paginated Region tail row count mismatch'
);
