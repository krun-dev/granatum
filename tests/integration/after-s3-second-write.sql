BEGIN IMMEDIATE;
INSERT INTO account(id,email,balance) VALUES(6,'s3-r4@example.test',600);
COMMIT;
SELECT granatum_assert((SELECT count(*) FROM account)=6,'r4 write row count mismatch');
SELECT granatum_assert((SELECT sum(balance) FROM account)=2080,'r4 write aggregate mismatch');
SELECT granatum_assert((SELECT integrity_check FROM pragma_integrity_check)='ok','r4 write integrity check failed');
