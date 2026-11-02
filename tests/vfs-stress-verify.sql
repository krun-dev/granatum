SELECT granatum_assert((SELECT count(*) FROM vfs_stress) = 1100, 'recovered row count mismatch');
SELECT granatum_assert((SELECT count(*) FROM vfs_stress INDEXED BY vfs_stress_bucket_idx WHERE bucket = 3) > 0, 'recovered index missing');
SELECT granatum_assert((SELECT length(payload) FROM vfs_stress WHERE id = 1) = 3584, 'recovered payload mismatch');
SELECT granatum_assert((SELECT length(payload) FROM vfs_stress WHERE id = 500) = 3072, 'rolled-back payload became visible');
SELECT granatum_assert((SELECT count(*) FROM vfs_without_rowid) = 3, 'WITHOUT ROWID recovery failed');
SELECT granatum_assert((SELECT integrity_check FROM pragma_integrity_check) = 'ok', 'recovered integrity check failed');
