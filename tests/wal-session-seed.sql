CREATE TABLE wal_session_probe(
  id INTEGER PRIMARY KEY,
  payload TEXT NOT NULL
) STRICT;
INSERT INTO wal_session_probe VALUES(0, 'seed');
