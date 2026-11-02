-- Keep these as separate autocommit transactions so a test-only one-record
-- fetch limit must traverse several Region RPC pages.
INSERT INTO sparse_cache_probe(id, payload) VALUES(4097, zeroblob(8192));
INSERT INTO sparse_cache_probe(id, payload) VALUES(4098, zeroblob(8192));
INSERT INTO sparse_cache_probe(id, payload) VALUES(4099, zeroblob(8192));
INSERT INTO sparse_cache_probe(id, payload) VALUES(4100, zeroblob(8192));
INSERT INTO sparse_cache_probe(id, payload) VALUES(4101, zeroblob(8192));
INSERT INTO sparse_cache_probe(id, payload) VALUES(4102, zeroblob(8192));
INSERT INTO sparse_cache_probe(id, payload) VALUES(4103, zeroblob(8192));
INSERT INTO sparse_cache_probe(id, payload) VALUES(4104, zeroblob(8192));
INSERT INTO sparse_cache_probe(id, payload) VALUES(4105, zeroblob(8192));
INSERT INTO sparse_cache_probe(id, payload) VALUES(4106, zeroblob(8192));
INSERT INTO sparse_cache_probe(id, payload) VALUES(4107, zeroblob(8192));
INSERT INTO sparse_cache_probe(id, payload) VALUES(4108, zeroblob(8192));
INSERT INTO sparse_cache_probe(id, payload) VALUES(4109, zeroblob(8192));
INSERT INTO sparse_cache_probe(id, payload) VALUES(4110, zeroblob(8192));
INSERT INTO sparse_cache_probe(id, payload) VALUES(4111, zeroblob(8192));
INSERT INTO sparse_cache_probe(id, payload) VALUES(4112, zeroblob(8192));
SELECT granatum_assert(
  (SELECT count(*) FROM sparse_cache_probe WHERE id BETWEEN 4097 AND 4112) = 16,
  'Region tail write failed'
);
