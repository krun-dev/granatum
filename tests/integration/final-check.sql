SELECT granatum_assert((SELECT count(*) FROM account)=4,'final row count mismatch');
SELECT granatum_assert((SELECT sum(balance) FROM account)=980,'final aggregate mismatch');
SELECT granatum_assert((SELECT integrity_check FROM pragma_integrity_check)='ok','final integrity check failed');
