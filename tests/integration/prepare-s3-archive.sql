SELECT granatum_assert((SELECT count(*) FROM account)=3,
                  'S3 archive source row count mismatch');
SELECT granatum_assert((SELECT sum(balance) FROM account)=585,
                  'S3 archive source aggregate mismatch');
INSERT INTO account(id,email,balance)
VALUES(4,'s3-source@example.test',395);
SELECT granatum_assert((SELECT count(*) FROM account)=4,
                  'S3 archive source preparation failed');
SELECT granatum_assert((SELECT sum(balance) FROM account)=980,
                  'S3 archive source preparation aggregate mismatch');
