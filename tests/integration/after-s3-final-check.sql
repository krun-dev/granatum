SELECT poc_assert((SELECT count(*) FROM account)=5,'second S3 restore row count mismatch');
SELECT poc_assert((SELECT sum(balance) FROM account)=1480,'second S3 restore aggregate mismatch');
SELECT poc_assert((SELECT integrity_check FROM pragma_integrity_check)='ok','second S3 restore integrity check failed');
