PRAGMA foreign_keys = ON;
SELECT granatum_assert((SELECT count(*) FROM account)=3,'Raft/S3 restore row count mismatch');
SELECT granatum_assert((SELECT sum(balance) FROM account)=585,'Raft/S3 restore aggregate mismatch');
SELECT granatum_assert((SELECT count(*) FROM transfer)=1,'Raft/S3 restore transfer mismatch');
SELECT granatum_assert((SELECT count(*) FROM docs WHERE docs MATCH 'sqlite')=1,'Raft/S3 restore FTS mismatch');
SELECT granatum_assert((SELECT integrity_check FROM pragma_integrity_check)='ok','Raft/S3 restore integrity check failed');
