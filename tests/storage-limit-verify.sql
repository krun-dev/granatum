SELECT granatum_assert((SELECT count(*) FROM wal_limit_probe) = 1, 'oversize WAL transaction became visible');
SELECT granatum_assert((SELECT id FROM wal_limit_probe) = 0, 'baseline row changed after oversize WAL transaction');
SELECT granatum_assert((SELECT integrity_check FROM pragma_integrity_check) = 'ok', 'oversize WAL damaged database');
