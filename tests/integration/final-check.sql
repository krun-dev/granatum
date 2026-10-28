SELECT poc_assert((SELECT count(*) FROM account)=4,'final row count mismatch');
SELECT poc_assert((SELECT sum(balance) FROM account)=980,'final aggregate mismatch');
SELECT poc_assert((SELECT integrity_check FROM pragma_integrity_check)='ok','final integrity check failed');
