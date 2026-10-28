SELECT poc_assert((SELECT count(*) FROM transfer)=2,'committed WAL was not recovered after Compute loss');
SELECT poc_assert((SELECT count(*) FROM audit)=2,'trigger result was not recovered');
SELECT poc_assert((SELECT balance FROM account WHERE id=2)=200,'updated page was not recovered');
INSERT INTO account(id,email,balance) VALUES(4,'d@example.test',400);
SELECT poc_assert((SELECT count(*) FROM account)=4,'write after Compute recovery failed');
