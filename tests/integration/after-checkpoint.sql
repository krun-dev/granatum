PRAGMA foreign_keys = ON;
SELECT granatum_assert((SELECT count(*) FROM account)=3,'row count lost after checkpoint');
SELECT granatum_assert((SELECT balance FROM account WHERE id=1)=80,'value lost after checkpoint');
SELECT granatum_assert((SELECT count(*) FROM docs WHERE docs MATCH 'sqlite')=1,'FTS index lost after checkpoint');
SELECT granatum_assert((SELECT integrity_check FROM pragma_integrity_check)='ok','integrity check failed after checkpoint');

INSERT INTO transfer(id,account_id,amount) VALUES(2,2,5);
UPDATE account SET balance=balance-5 WHERE id=2;
SELECT granatum_assert((SELECT balance FROM account WHERE id=2)=200,'post-checkpoint write failed');
