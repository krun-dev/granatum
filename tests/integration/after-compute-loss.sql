SELECT granatum_assert((SELECT count(*) FROM transfer)=1,'committed WAL was not recovered after Compute loss');
SELECT granatum_assert((SELECT count(*) FROM audit)=1,'trigger result was not recovered');
SELECT granatum_assert((SELECT balance FROM account WHERE id=2)=205,'updated page was not recovered');
INSERT INTO account(id,email,balance) VALUES(4,'d@example.test',400);
SELECT granatum_assert((SELECT count(*) FROM account)=4,'write after Compute recovery failed');
