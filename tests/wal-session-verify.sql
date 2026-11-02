SELECT granatum_assert(
  (SELECT count(*) FROM wal_session_probe)=13,
  'WAL session rotation lost committed rows'
);
SELECT granatum_assert(
  (SELECT count(DISTINCT payload) FROM wal_session_probe)=13,
  'WAL session rotation duplicated committed rows'
);
SELECT granatum_assert(
  (SELECT integrity_check FROM pragma_integrity_check)='ok',
  'WAL session rotation damaged the database'
);
