PRAGMA foreign_keys = ON;
SELECT poc_assert((SELECT count(*) FROM account)=3,'row count lost after rollover');
SELECT poc_assert((SELECT balance FROM account WHERE id=1)=80,'value lost after rollover');
SELECT poc_assert((SELECT count(*) FROM docs WHERE docs MATCH 'sqlite')=1,'FTS index lost after rollover');
SELECT poc_assert((SELECT integrity_check FROM pragma_integrity_check)='ok','integrity check failed after rollover');

INSERT INTO transfer(id,account_id,amount) VALUES(2,2,5);
UPDATE account SET balance=balance-5 WHERE id=2;
SELECT poc_assert((SELECT balance FROM account WHERE id=2)=200,'post-rollover write failed');
