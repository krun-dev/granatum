PRAGMA foreign_keys = ON;
SELECT granatum_assert((SELECT count(*) FROM account)=4,'S3 restore row count mismatch');
SELECT granatum_assert((SELECT sum(balance) FROM account)=980,'S3 restore aggregate mismatch');
INSERT INTO account(id,email,balance) VALUES(5,'s3@example.test',500);
SELECT granatum_assert((SELECT count(*) FROM account)=5,'write after S3 restore failed');
SELECT granatum_assert((SELECT integrity_check FROM pragma_integrity_check)='ok','integrity check after S3 restore failed');
