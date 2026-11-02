SELECT granatum_assert((SELECT count(*) FROM account)=6,'r4 restore row count mismatch');
SELECT granatum_assert((SELECT sum(balance) FROM account)=2080,'r4 restore aggregate mismatch');
SELECT granatum_assert((SELECT integrity_check FROM pragma_integrity_check)='ok','r4 restore integrity check failed');
