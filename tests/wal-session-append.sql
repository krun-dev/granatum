INSERT INTO wal_session_probe(payload)
VALUES(printf('session-%d', (SELECT count(*) FROM wal_session_probe)));
